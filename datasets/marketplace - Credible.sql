/* marketplace - Credible - grouped - v1.2.2
 *	Cesar
 *	2026-09-11
 *
 *	
 * epc31094	- Credible Marketplace bid win/loss report
 *			- Credible posts back to DOIS via the Marketplace Auction Win Feedback API (DOIS-2560)
 * epc34031	- adding bid attempt ct
 * epc35263	- data change...
 *			- no longer linked via private trk code as of 2026-06-17 09:00
 *	v1.1.1	- fix: lead -> result link is now anchored on the result app's OWN keys, so the
 *			  result's revenue spans the full window regardless of its vertical. Downstream
 *			  callctr/dyndec apps are unioned in as separate revenue, parent-linked to the result.
 *	v1.2.0	- restructure: dat is now a UNION ALL of cost rows (cst, group='bid') and revenue
 *			  rows (rev). Cost and revenue are separate rows — cost rows null the result/cnv
 *			  columns; revenue rows null the bid columns but keep lead_* context (via the
 *			  timestamp link rule) for grouping/filtering. All rows from both sides are kept.
 *	v1.2.1	- corrected lead <- result link
 *			  was mapping result.client_affiliate_click_id to lead.client_applicant_id instead of lead.uuid
 *			  keeping that map as a fallback, as some results seem to use that for some reason...
 *	v1.2.2	- added bid conversion info to the revenue rows (like, what campaign they came from)
 *
 *	Even-style revenue grouping (hybrid / callctr / dyndec / boosted / terminate / internal)
 *	ported onto the Credible data model. Row-level output, same columns as the source
 *	Credible query plus a "group" tag per revenue event.
 *
 *	Core logic still follows 'marketplace - Credible.sql':
 *		- date handling: options/date_params backfill window + the two dt_* change timestamps
 *		- lead -> bidres and lead -> result links keep their timestamp-dependent rules
 */

WITH
/* query window: -15 days incremental, -75 days backfill (first run and weekly on Mondays at 4am)
 *	single st..ed window for everything (no Even-style funded sieve), so downstream callctr/dyndec apps + their conversions must land inside the same window.
 *	Given the -15/-75d window that's usually fine, but late-funding downstream revenue could fall out.
 */
date_params AS (
	SELECT
		IF (NOW() < TIMESTAMP '2026-09-14 11:30:00 US/Pacific',
			date_add('day',   -77, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -21, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS st,

		IF (NOW() < TIMESTAMP '2026-09-14 11:30:00 US/Pacific',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS ed,

		(TIMESTAMP '2026-03-26 09:00:00 US/Pacific')	AS dt_bidres_id_changed,
		(TIMESTAMP '2026-06-17 08:00:00 US/Pacific')	AS dt_lead_to_result_link_changed
),
/* Credible affiliates; step='lead' = lead submitters, step='result' = marketplace result receivers */
relevant_affs AS (
	SELECT
		id,
		client_id,
		private,
		public,
		tier_name,
		name,
		status_name,
		CASE
			WHEN NOT REGEXP_LIKE(name, '(?i)Marketplace Results')	THEN 'lead'
			WHEN REGEXP_LIKE(name, '(?i)Marketplace Results')		THEN 'result'
			ELSE '?'
			END AS step
	FROM
		dois_prod_curated_parquet.dim_affiliate
	WHERE
		-- REGEXP_LIKE(name, '(?i)credible')
		id IN (
			3818,
			3884, 3885, 3886, 4553
		)
),

/* attempts for marketplace leads */
bidatt AS (
	SELECT
		a.application_id,
		a.campaign_id,
		a.processed,
		a.approved
	FROM
		dois_prod_curated_parquet.fact_attempt a
		JOIN relevant_affs ON relevant_affs.id = a.affiliate_id AND relevant_affs.step = 'lead'
	WHERE
		a.timezone = 'US_Pacific'
		AND concat(to_iso8601(a.date), ' ', a.hour)
			BETWEEN (SELECT date_format(st AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H') FROM date_params)
				AND (SELECT date_format(ed AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H') FROM date_params)
		AND a.partner_id = 260 -- internal marketplace
),
/* conversions for Credible affiliates; used as bid (lead cnv) and as the result-side revenue cnv.
 *	partner/campaign dims are joined here once so downstream CTEs don't repeat them. */
cnv AS (
	SELECT
		q.*,
		dim_partner.name			AS cnv_partner,
		dim_campaign.name			AS cnv_campaign,
		dim_campaign.threshold		AS cnv_threshold,
		dim_campaign.tier_threshold	AS cnv_tier_threshold
	FROM (
		SELECT
			id,
			application_id,
			created_at,
			funded_at,
			uuid,
			TRY(CAST(external_id AS uuid)) AS external_id,
			client_application_id,
			partner_id,
			campaign_id,
			price,
			price_adjustment,
			payout,
			boosted,
			json_extract_scalar(flags, '$.request_terminate')	AS cnv_request_terminate,
			json_extract_scalar(flags, '$.internal')			AS cnv_internal,
			json_extract_scalar(flags, '$.secure_price_reject')	AS cnv_secure_price_reject,
			concat(year, '-', month, '-', day, ' ', hour) AS part,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS rn
		FROM
			dois_prod_processed_parquet.conversion
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
			AND affiliate_id IN (SELECT id FROM relevant_affs)
	) q
		LEFT JOIN dois_prod_curated_parquet.dim_partner		ON dim_partner.id = q.partner_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign	ON dim_campaign.id = q.campaign_id
	WHERE
		q.rn = 1
),
/* applications for Credible affiliates; lead + result steps in one pull.
 * adds vertical_id (group classification) and the two downstream parent-link keys:
 *	scs_uuid					<- data_client_reference_id	(call-center child -> parent)
 *	client_application_id_int	<- data_client_application_id	(dynamic-decline child -> parent)
 */
app AS (
	SELECT
		relevant_affs.step,
		relevant_affs.name			AS aff_name,
		relevant_affs.public		AS aff_public,
		relevant_affs.private		AS aff_private,
		q.*,
		dim_tracking_code.private	AS trk_private,
		dim_tracking_code.public	AS trk_public,
		dim_ping_tree.vertical_id	AS vertical_id,
		dim_ping_tree.name			AS ping_tree
	FROM (
		SELECT
			id,
			CAST(uuid AS UUID)		AS uuid,
			created_at,
			affiliate_id,
			tracking_code_id,
			ping_tree_id,

			data_state,
			TRY(date(data_dob))											AS data_dob,
			TRY(CAST(data_net_monthly_income AS DECIMAL(10,2)))			AS data_NMI,
			TRY(CAST(data_requested_loan_amount AS DECIMAL(10,2)))		AS data_RLA,
			TRY(from_base(data_bank_account_type, 10))					AS data_bank_account_type,
			TRY(from_base(data_credit_score, 10))						AS data_credit_score,
			TRY(data_home_owner = 'true')								AS data_home_owner,
			TRY(from_base(data_income_type, 10))						AS data_income_type,
			TRY(from_base(data_loan_reason, 10))						AS data_loan_reason,

			TRY(CAST(data_client_applicant_id AS UUID))					AS cl_applicant_id,
			TRY(CAST(data_client_affiliate_click_id AS UUID))			AS cl_affiliate_click_id,
			TRY(CAST(data_client_reference_id AS UUID))					AS scs_uuid,					-- parent SCS link (call-center child)
			TRY(CAST(data_client_application_id AS BIGINT))				AS client_application_id_int,	-- parent app id (dynamic-decline child)

			concat(year, '-', month, '-', day, ' ', hour) AS part,
			ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) AS rn
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
			AND affiliate_id IN (SELECT id FROM relevant_affs)
	) q
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON dim_tracking_code.id = q.tracking_code_id
		LEFT JOIN relevant_affs									ON relevant_affs.id = q.affiliate_id
		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree		ON dim_ping_tree.id = q.ping_tree_id
	WHERE rn = 1
),
/* Credible bid win/loss postbacks via Marketplace Auction Win Feedback API (external_event); matched to lead by trk_private subid */
bidres AS (
	SELECT
		CAST(uuid AS UUID) AS uuid,
		type,
		CAST(identifier AS UUID) AS identifier,
		created_at,
		json_extract_scalar(data, '$.subid')							AS data_subid,
		json_extract_scalar(data, '$.bid_accepted') = '1'				AS data_bid_accepted,
		CAST(json_extract_scalar(data, '$.bid_value') AS DECIMAL(10,2))	AS data_bid_value,
		concat(year, '-', month, '-', day, ' ', hour) AS part
	FROM
		dois_prod_processed_parquet.external_event
	WHERE
		date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
			BETWEEN (SELECT st FROM date_params)
				AND (SELECT ed FROM date_params)
),

/* cost rows: one per lead (bid attempt + bid conversion + bidres postback).
 *	group = 'bid'; all result/cnv revenue columns are nulled so cost stays a separate row.
 */
cst AS (
	SELECT
		lead.created_at						AS data_dt,

		lead.id								AS lead_id,
		lead.uuid							AS lead_uuid,
		lead.created_at						AS lead_dt,
		lead.affiliate_id					AS lead_aff_id,
		lead.aff_name						AS lead_affiliate,
		lead.aff_public						AS lead_aff_public,
		lead.aff_private					AS lead_aff_private,
		lead.trk_public						AS lead_trk_public,
		lead.trk_private					AS lead_trk_private,
		lead.ping_tree_id					AS lead_ping_tree_id,
		lead.ping_tree						AS lead_ping_tree,
		lead.vertical_id					AS lead_vertical_id,

		lead.data_state						AS lead_state,
		lead.data_dob						AS lead_dob,
		lead.data_NMI						AS lead_NMI,
		lead.data_RLA						AS lead_RLA,
		lead.data_bank_account_type			AS lead_bank_account_type,
		lead.data_credit_score				AS lead_credit_score,
		lead.data_home_owner				AS lead_home_owner,
		lead.data_income_type				AS lead_income_type,
		lead.data_loan_reason				AS lead_loan_reason,
		date_diff('year', lead.data_dob, lead.created_at)					AS lead_age,

		ROW_NUMBER() OVER(PARTITION BY lead.id ORDER BY bid.id)				AS ith_lead,	-- dedup bid revenue

		-- bid
		CAST(bidatt.processed AS BIGINT)	AS bid_attempted,
		CAST(bidatt.approved AS BIGINT)		AS bid_success,
		bid.external_id						AS bid_external_id,
		bid.client_application_id			AS bid_client_application_id,
		bid.campaign_id						AS bid_campaign_id,
		bid.cnv_campaign					AS bid_campaign,
		bid.price + bid.price_adjustment	AS bid_rev,					-- direct revenue
		bid.payout							AS bid_amount,
		bidres.type							AS bid_type,
		bidres.identifier					AS bid_identifier,
		bidres.created_at					AS bid_dt,
		bidres.data_subid					AS bid_subid,
		bidres.data_bid_accepted			AS bid_accepted,
		bidres.data_bid_value				AS bid_value,
		1 = ROW_NUMBER() OVER(PARTITION BY bidres.identifier ORDER BY bid.id)	AS count_cost,	-- dedup spend

		'bid'								AS "group",

		-- result / cnv (revenue side — nulled on cost rows)
		NULL	AS result_id,
		NULL	AS result_uuid,
		NULL	AS result_dt,
		NULL	AS result_aff_id,
		NULL	AS result_trk_public,
		NULL	AS result_trk_private,
		NULL	AS result_ping_tree_id,
		NULL	AS result_ping_tree,
		NULL	AS result_vertical_id,
		NULL	AS ith_result,
		NULL	AS cnv_uuid,
		NULL	AS cnv_external_id,
		NULL	AS cnv_client_application_id,
		NULL	AS cnv_partner_id,
		NULL	AS cnv_partner,
		NULL	AS cnv_dt,
		NULL	AS fnd_dt,
		NULL	AS cnv_campaign_id,
		NULL	AS cnv_campaign,
		NULL	AS cnv_threshold,
		NULL	AS cnv_tier_threshold,
		NULL	AS cnv_rev,
		NULL	AS cnv_payout,

		lead.part							AS lead_part,
		bid.part							AS bid_part,
		bidres.part							AS bidres_part,
		NULL	AS result_part,
		NULL	AS cnv_part
	FROM
		app lead
		LEFT JOIN bidatt		ON (bidatt.application_id = lead.id)
		LEFT JOIN cnv bid		ON (bid.application_id = lead.id AND bid.campaign_id = bidatt.campaign_id)
		LEFT JOIN bidres		ON (
									(
										bidres.created_at >  (SELECT dt_bidres_id_changed FROM date_params)
										AND bidres.identifier = lead.uuid
									  OR
										bidres.created_at <= (SELECT dt_bidres_id_changed FROM date_params)
										AND bidres.data_subid = lead.trk_private
									)
									AND bidatt.approved = 1
								)
	WHERE
		lead.step = 'lead'
),

/* Even-style revenue grouping (result side), anchored on the result app.
 *	Every row exposes the *anchor result's own* keys as link_* so the lead -> result
 *	join in dat keeps the Credible timestamp-dependent rule (cl_applicant_id /
 *	trk_private subid) untouched — regardless of the result's own vertical.
 *
 *	Three sources of result-side revenue, unioned:
 *		(a) the result app's OWN conversion(s)        -> hybrid / boosted / terminate / securePR / internal
 *		(b) downstream call-center apps (vertical 22) -> parent-linked via scs_uuid
 *		(c) downstream dyn-decline apps (vertical 23) -> parent-linked via client_application_id
 *	For (b)/(c) the result_* columns describe the downstream revenue app; link_* still
 *	carries the parent (anchor) result's keys so it ties back to the same lead.
 */
rev AS (
	-- (a) the result app's own conversion(s)
	SELECT
		CASE
			WHEN app.vertical_id = 22							THEN 'callctr_'
			WHEN app.vertical_id = 23							THEN 'dyndec_'
			WHEN cnv.boosted = true							THEN 'hyb_boosted'
			WHEN cnv.cnv_request_terminate = 'true'			THEN 'hyb_terminate'
			WHEN cnv.cnv_secure_price_reject = 'true'		THEN 'hyb_securePR'
			WHEN cnv.cnv_internal = 'true'					THEN 'hyb_internal'
			ELSE 'hybrid'
		END AS "group",

		app.id						AS result_id,
		app.uuid					AS result_uuid,
		app.created_at				AS result_dt,
		app.affiliate_id			AS result_aff_id,
		app.trk_public				AS result_trk_public,
		app.trk_private				AS result_trk_private,
		app.ping_tree_id			AS result_ping_tree_id,
		app.ping_tree				AS result_ping_tree,
		app.vertical_id				AS result_vertical_id,
		app.part					AS result_part,

		cnv.id						AS cnv_id,			-- used only for dedup ordering in dat
		cnv.uuid					AS cnv_uuid,
		cnv.external_id				AS cnv_external_id,
		cnv.client_application_id	AS cnv_client_application_id,
		cnv.partner_id				AS cnv_partner_id,
		cnv.cnv_partner				AS cnv_partner,
		cnv.created_at				AS cnv_dt,
		cnv.funded_at				AS fnd_dt,
		cnv.campaign_id				AS cnv_campaign_id,
		cnv.cnv_campaign			AS cnv_campaign,
		cnv.cnv_threshold			AS cnv_threshold,
		cnv.cnv_tier_threshold		AS cnv_tier_threshold,
		CAST(cnv.price + COALESCE(cnv.price_adjustment, 0) AS DECIMAL(12, 2)) AS cnv_rev,
		cnv.payout					AS cnv_payout,
		cnv.part					AS cnv_part,

		-- link keys = the result's OWN keys
		app.cl_affiliate_click_id	AS link_cl_affiliate_click_id,
		app.trk_private				AS link_trk_private,
		app.created_at				AS link_created_at
	FROM
		app
		LEFT JOIN cnv ON cnv.application_id = app.id
	WHERE
		app.step = 'result'
		AND app.vertical_id NOT IN (22, 23)

	UNION ALL

	-- (b) downstream call-center apps (vertical 22), parent-linked to the result via scs_uuid
	SELECT
		'callctr'					AS "group",

		c.id						AS result_id,
		c.uuid						AS result_uuid,
		c.created_at				AS result_dt,
		c.affiliate_id				AS result_aff_id,
		c.trk_public				AS result_trk_public,
		c.trk_private				AS result_trk_private,
		c.ping_tree_id				AS result_ping_tree_id,
		c.ping_tree					AS result_ping_tree,
		c.vertical_id				AS result_vertical_id,
		c.part						AS result_part,

		cnv.id						AS cnv_id,
		cnv.uuid					AS cnv_uuid,
		cnv.external_id				AS cnv_external_id,
		cnv.client_application_id	AS cnv_client_application_id,
		cnv.partner_id				AS cnv_partner_id,
		cnv.cnv_partner				AS cnv_partner,
		cnv.created_at				AS cnv_dt,
		cnv.funded_at				AS fnd_dt,
		cnv.campaign_id				AS cnv_campaign_id,
		cnv.cnv_campaign			AS cnv_campaign,
		cnv.cnv_threshold			AS cnv_threshold,
		cnv.cnv_tier_threshold		AS cnv_tier_threshold,
		CAST(cnv.price + COALESCE(cnv.price_adjustment, 0) AS DECIMAL(12, 2)) AS cnv_rev,
		cnv.payout					AS cnv_payout,
		cnv.part					AS cnv_part,

		-- link keys = the PARENT (anchor) result's keys
		hyb.cl_affiliate_click_id	AS link_cl_affiliate_click_id,
		hyb.trk_private				AS link_trk_private,
		hyb.created_at				AS link_created_at
	FROM
		app hyb
		JOIN app c ON (
			c.vertical_id = 22
			AND c.id <> hyb.id
			AND c.scs_uuid = hyb.scs_uuid
			AND c.step = 'result'
		)
		LEFT JOIN cnv ON cnv.application_id = c.id
	WHERE
		hyb.step = 'result'
		AND hyb.vertical_id = 10	-- parent is the hybrid result the child came from

	UNION ALL

	-- (c) downstream dynamic-decline apps (vertical 23), parent-linked to the result via client_application_id
	SELECT
		'dyndec'					AS "group",

		c.id						AS result_id,
		c.uuid						AS result_uuid,
		c.created_at				AS result_dt,
		c.affiliate_id				AS result_aff_id,
		c.trk_public				AS result_trk_public,
		c.trk_private				AS result_trk_private,
		c.ping_tree_id				AS result_ping_tree_id,
		c.ping_tree					AS result_ping_tree,
		c.vertical_id				AS result_vertical_id,
		c.part						AS result_part,

		cnv.id						AS cnv_id,
		cnv.uuid					AS cnv_uuid,
		cnv.external_id				AS cnv_external_id,
		cnv.client_application_id	AS cnv_client_application_id,
		cnv.partner_id				AS cnv_partner_id,
		cnv.cnv_partner				AS cnv_partner,
		cnv.created_at				AS cnv_dt,
		cnv.funded_at				AS fnd_dt,
		cnv.campaign_id				AS cnv_campaign_id,
		cnv.cnv_campaign			AS cnv_campaign,
		cnv.cnv_threshold			AS cnv_threshold,
		cnv.cnv_tier_threshold		AS cnv_tier_threshold,
		CAST(cnv.price + COALESCE(cnv.price_adjustment, 0) AS DECIMAL(12, 2)) AS cnv_rev,
		cnv.payout					AS cnv_payout,
		cnv.part					AS cnv_part,

		hyb.cl_affiliate_click_id	AS link_cl_affiliate_click_id,
		hyb.trk_private				AS link_trk_private,
		hyb.created_at				AS link_created_at
	FROM
		app hyb
		JOIN app c ON (
			c.vertical_id = 23
			AND c.id <> hyb.id
			AND c.client_application_id_int = hyb.id
			AND c.step = 'result'
		)
		LEFT JOIN cnv ON cnv.application_id = c.id
	WHERE
		hyb.step = 'result'
		AND hyb.vertical_id = 10
),

/* union everything: cost rows (cst) + revenue rows (rev). Revenue rows are joined back
 *	to their lead via the timestamp-dependent link rule so they carry lead_* context for
 *	grouping/filtering; bid columns are nulled. All revenue is kept even when no lead links.
 */
dat AS (
	SELECT * FROM cst

	UNION ALL

	SELECT
		rev.result_dt						AS data_dt,

		lead.id								AS lead_id,
		lead.uuid							AS lead_uuid,
		lead.created_at						AS lead_dt,
		lead.affiliate_id					AS lead_aff_id,
		lead.aff_name						AS lead_affiliate,
		lead.aff_public						AS lead_aff_public,
		lead.aff_private					AS lead_aff_private,
		lead.trk_public						AS lead_trk_public,
		lead.trk_private					AS lead_trk_private,
		lead.ping_tree_id					AS lead_ping_tree_id,
		lead.ping_tree						AS lead_ping_tree,
		lead.vertical_id					AS lead_vertical_id,

		lead.data_state						AS lead_state,
		lead.data_dob						AS lead_dob,
		lead.data_NMI						AS lead_NMI,
		lead.data_RLA						AS lead_RLA,
		lead.data_bank_account_type			AS lead_bank_account_type,
		lead.data_credit_score				AS lead_credit_score,
		lead.data_home_owner				AS lead_home_owner,
		lead.data_income_type				AS lead_income_type,
		lead.data_loan_reason				AS lead_loan_reason,
		date_diff('year', lead.data_dob, lead.created_at)	AS lead_age,

		NULL								AS ith_lead,

		-- bid (nulled on revenue rows)
		CAST(NULL AS BIGINT)				AS bid_attempted,
		CAST(NULL AS BIGINT)				AS bid_success,
		bid.external_id						AS bid_external_id,
		bid.client_application_id			AS bid_client_application_id,
		bid.campaign_id						AS bid_campaign_id,
		bid.cnv_campaign					AS bid_campaign,
		NULL								AS bid_rev,					-- direct revenue
		bid.payout							AS bid_amount,

		bidres.type							AS bid_type,
		bidres.identifier					AS bid_identifier,
		bidres.created_at					AS bid_dt,
		bidres.data_subid					AS bid_subid,
		bidres.data_bid_accepted			AS bid_accepted,
		bidres.data_bid_value				AS bid_value,

		FALSE								AS count_cost,

		-- group tag (describes the result-side revenue event)
		rev."group"							AS "group",

		-- result
		rev.result_id						AS result_id,
		rev.result_uuid						AS result_uuid,
		rev.result_dt						AS result_dt,
		rev.result_aff_id					AS result_aff_id,
		rev.result_trk_public				AS result_trk_public,
		rev.result_trk_private				AS result_trk_private,
		rev.result_ping_tree_id				AS result_ping_tree_id,
		rev.result_ping_tree				AS result_ping_tree,
		rev.result_vertical_id				AS result_vertical_id,
		IF (rev.result_id IS NULL, NULL, ROW_NUMBER() OVER(PARTITION BY rev.result_id ORDER BY rev.cnv_id ASC)) AS ith_result,	-- dedup result leads

		rev.cnv_uuid						AS cnv_uuid,
		rev.cnv_external_id					AS cnv_external_id,
		rev.cnv_client_application_id		AS cnv_client_application_id,
		rev.cnv_partner_id					AS cnv_partner_id,
		rev.cnv_partner						AS cnv_partner,
		rev.cnv_dt							AS cnv_dt,
		rev.fnd_dt							AS fnd_dt,
		rev.cnv_campaign_id					AS cnv_campaign_id,
		rev.cnv_campaign					AS cnv_campaign,
		rev.cnv_threshold					AS cnv_threshold,
		rev.cnv_tier_threshold				AS cnv_tier_threshold,
		rev.cnv_rev							AS cnv_rev,
		rev.cnv_payout						AS cnv_payout,

		lead.part							AS lead_part,
		NULL	AS bid_part,
		NULL	AS bidres_part,
		rev.result_part						AS result_part,
		rev.cnv_part						AS cnv_part
	FROM
		rev
		LEFT JOIN app lead		ON (
									lead.step = 'lead'
									AND (
										rev.link_created_at >= (SELECT dt_lead_to_result_link_changed FROM date_params)
										AND (
											rev.link_cl_affiliate_click_id = lead.uuid
											OR
											lead.cl_applicant_id IS NOT NULL
											AND rev.link_cl_affiliate_click_id = lead.cl_applicant_id
										)
									  OR
										rev.link_created_at  < (SELECT dt_lead_to_result_link_changed FROM date_params)
										AND element_at(split(rev.link_trk_private, ':'), -1) = lead.trk_private
									)
								)
		LEFT JOIN cnv bid		ON (bid.application_id = lead.id)
		LEFT JOIN bidres		ON (
									bidres.created_at >  (SELECT dt_bidres_id_changed FROM date_params)
									AND bidres.identifier = lead.uuid
									OR
									bidres.created_at <= (SELECT dt_bidres_id_changed FROM date_params)
									AND bidres.data_subid = lead.trk_private
								)
)

SELECT
	data_dt,

	lead_id,
	CAST(lead_uuid AS varchar) lead_uuid,
	lead_dt,
	lead_aff_id,
	lead_affiliate,
	lead_aff_public,
	lead_aff_private,
	lead_trk_public,
	lead_trk_private,
	lead_ping_tree_id,
	lead_ping_tree,
	lead_vertical_id,

	lead_state,
	lead_dob,
	lead_NMI,
	lead_RLA,
	lead_bank_account_type,
	lead_credit_score,
	lead_home_owner,
	lead_income_type,
	lead_loan_reason,
	lead_age,

	ith_lead,

	-- bid
	bid_attempted,
	bid_success,

	CAST(bid_external_id AS varchar) bid_external_id,
	bid_client_application_id,
	bid_campaign_id,
	bid_campaign,
	if(ith_lead = 1, bid_rev, NULL)		AS bid_rev,			-- direct revenue
	if(ith_lead = 1, bid_amount, NULL)	AS bid_amount,

	bid_type,
	CAST(bid_identifier AS varchar) bid_identifier,
	bid_dt,
	bid_subid,
	bid_accepted,
	bid_value,
	IF(bid_accepted AND count_cost, bid_value, 0) AS spend,

	-- group tag (hybrid / callctr / dyndec / hyb_boosted / hyb_terminate / hyb_internal)
	"group",

	-- result
	result_id,
	CAST(result_uuid AS varchar) result_uuid,
	result_dt,
	result_aff_id,
	result_trk_public,
	result_trk_private,
	result_ping_tree_id,
	result_ping_tree,
	result_vertical_id,
	ith_result,

	CAST(cnv_uuid AS varchar) cnv_uuid,
	CAST(cnv_external_id AS varchar) cnv_external_id,
	cnv_client_application_id,
	cnv_partner_id,
	cnv_partner,
	cnv_dt,
	fnd_dt,

	cnv_campaign_id,
	cnv_campaign,
	cnv_threshold,
	cnv_tier_threshold,
	cnv_rev,
	cnv_payout,

	-- partition details for debug
	lead_part,
	bid_part,
	bidres_part,
	result_part,
	cnv_part
FROM
	dat