/* marketplace - Credible - v0.1
 *	Cesar
 *	2026-03-24
 *
 *	See ENG-31094
 *	Credible Marketplace bid win/loss report
 *	Credible posts back to DOIS via the Marketplace Auction Win Feedback API (DOIS-2560)
 */

WITH
date_params AS (
	SELECT
		-- TIMESTAMP '2026-02-11 00:00:00 US/Pacific' AT TIME ZONE 'UTC' AS st,
		IF (NOW() > TIMESTAMP '2026-02-26 14:00:00 US/Pacific',
			date_add('day',   -15, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -40, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS st,

		-- TIMESTAMP '2026-02-17 23:59:59 US/Pacific' AT TIME ZONE 'UTC' AS ed
		IF (NOW() > TIMESTAMP '2026-02-26 14:00:00 US/Pacific',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -12, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS ed
),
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
		REGEXP_LIKE(name, '(?i)credible')
),

cnv AS (
	SELECT
		application_id,
		uuid,
		TRY(CAST(external_id AS uuid)) AS external_id,
		client_application_id,
		partner_id,
		campaign_id,
		price,
		price_adjustment,
		payout,
		concat(year, '-', month, '-', day, ' ', hour) AS part,
		ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS rn
	FROM
		dois_prod_processed_parquet.conversion
	WHERE
		date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
			BETWEEN (SELECT st FROM date_params)
				AND (SELECT ed FROM date_params)
		-- AND partner_id IN (123)
		AND affiliate_id IN (SELECT id FROM relevant_affs)
),
app AS (
	SELECT
		relevant_affs.step,
		q.*,
		dim_tracking_code.private AS trk_private,
		dim_tracking_code.public AS trk_public
	FROM (
		SELECT
			id,
			uuid,
			created_at,
			affiliate_id,
			tracking_code_id,
			ping_tree_id,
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
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code ON dim_tracking_code.id = q.tracking_code_id
		LEFT JOIN relevant_affs ON relevant_affs.id = q.affiliate_id
	WHERE rn = 1
),
bidres AS (
	SELECT
		uuid,
		type,
		identifier,
		created_at,
		json_extract_scalar(data, '$.subid')		AS data_subid,
		json_extract_scalar(data, '$.bid_accepted')	AS data_bid_accepted,
		json_extract_scalar(data, '$.bid_value')	AS data_bid_value,
		concat(year, '-', month, '-', day, ' ', hour) AS part
	FROM
		dois_prod_processed_parquet.external_event
	WHERE
		date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
			BETWEEN (SELECT st FROM date_params)
				AND (SELECT ed FROM date_params)
)

	SELECT
		lead.id								AS lead_id,
		lead.uuid							AS lead_uuid,
		lead.created_at						AS lead_dt,
		lead.affiliate_id					AS lead_aff_id,
		dim_affiliate.name					AS lead_affiliate,
		dim_affiliate.public				AS lead_aff_public,
		dim_affiliate.private				AS lead_aff_private,
		lead.ping_tree_id					AS lead_ping_tree_id,
		dim_ping_tree.name					AS lead_ping_tree,
		dim_ping_tree.vertical_id			AS lead_vertical_id,

		-- bid
		bid.external_id						AS bid_external_id,
		bid.client_application_id			AS bid_client_application_id,
		-- bid.partner_id					AS bid_partner_id,
		bid.campaign_id						AS bid_campaign_id,
		bid_cpg.name						AS bid_campaign,
		bid.price + bid.price_adjustment	AS bid_rev,					-- direct revenue
		bid.payout							AS bid_amount,

		bidres.type							AS bid_type,
		bidres.identifier					AS bid_identifier,
		bidres.created_at					AS bid_dt,
		bidres.data_subid					AS bid_subid,
		bidres.data_bid_accepted = '1'		AS bid_accepted,
		bidres.data_bid_value				AS bid_value,

		-- result
		result.id							AS result_id,
		result.uuid							AS result_uuid,
		result.created_at					AS result_dt,

		cnv.uuid							AS cnv_uuid,
		cnv.external_id						AS cnv_external_id,
		cnv.client_application_id			AS cnv_client_application_id,
		cnv.partner_id						AS cnv_partner_id,
		dim_partner.name					AS cnv_partner,

		cnv.campaign_id						AS cnv_campaign_id,
		cnv_cpg.name						AS cnv_campaign,
		cnv_cpg.threshold					AS cnv_threshold,
		cnv_cpg.tier_threshold				AS cnv_tier_threshold,
		cnv.price + cnv.price_adjustment	AS cnv_rev,
		cnv.payout							AS cnv_payout,


		lead.part							AS lead_part,
		bid.part							AS bid_part,
		bidres.part							AS bidres_part,
		result.part							AS result_part,
		cnv.part							AS cnv_part
	FROM
		app lead
		LEFT JOIN cnv bid		ON bid.application_id = lead.id
		LEFT JOIN bidres		ON bidres.data_subid = lead.trk_private

		LEFT JOIN app result	ON result.step = 'result' AND element_at(split(result.trk_private, ':'), -1) = lead.trk_private
		LEFT JOIN cnv			ON bid.application_id = result.id

		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree			ON dim_ping_tree.id = lead.ping_tree_id
		LEFT JOIN dois_prod_curated_parquet.dim_affiliate			ON dim_affiliate.id = lead.affiliate_id
		LEFT JOIN dois_prod_curated_parquet.dim_partner				ON dim_partner.id = cnv.partner_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign bid_cpg	ON bid_cpg.id = bid.campaign_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign cnv_cpg	ON cnv_cpg.id = cnv.campaign_id
	WHERE
		lead.step = 'lead'