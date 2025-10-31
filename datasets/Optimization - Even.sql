/* Optimization - Even - v0.0.5
*	Cesar
*	2025-10-24
*/

WITH
utc_sieve AS (
	SELECT
		dt,
		date_format(dt, '%Y') yr,
		date_format(dt, '%m') mo,
		date_format(dt, '%d') dy,
		date_format(dt, '%H') hr
	FROM UNNEST(
		SEQUENCE(
			/*
			CAST(TIMESTAMP '2025-09-24 00:00:00 US/Pacific' AT TIME ZONE 'UTC' AS TIMESTAMP),
			CAST(TIMESTAMP '2025-09-27 23:59:59 US/Pacific' AT TIME ZONE 'UTC' AS TIMESTAMP),
			*/
			
			IF (NOW() > TIMESTAMP '2025-10-28 16:45:00 US/Pacific',
				CAST(date_add('month', -2,	date_trunc('month',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP),	-- CAST(date_add('day', -4,	date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP),
				CAST(date_add('month', -2,	date_trunc('month',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP)
			),
			IF (NOW() > TIMESTAMP '2025-10-28 16:45:00 US/Pacific',
				CAST(date_add('second', -1,	date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP),
				CAST(date_add('second', -1,	date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP)
			),
			
			INTERVAL '1' HOUR
		)
	) AS t(dt)
),
aff_meta AS (
	SELECT
		a.id,
		a.private,
		a.public,
		a.name,
		a.tier,
		a.tier_name,
		a.status,
		a.client_id,
		REGEXP_LIKE(m.manager, '(?i)art barov|adam shapira|james yum|george beridze|michael elias') AS is_ppc,
		m.manager
	FROM dois_prod_curated_parquet.dim_affiliate a
		LEFT JOIN (
			SELECT
				CAST(affiliate_id AS VARCHAR) AS aff_private_id,
				CONCAT(amd.first_name, ' ', amd.last_name) AS manager
			FROM
				traffic_router_prod_curated_iceberg.epcvip_account_managers amd
				JOIN traffic_router_prod_curated_iceberg.affiliates afd on amd.id = afd.manager_id
		) m ON m.aff_private_id = a.private
),
prule_timeline AS (
	WITH
	prule AS (
		SELECT
			q.*,
			ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at ASC) AS row_number
		FROM (
			SELECT
				id,
				campaign_id,
				date_trunc('second', created_at) AS created_at,
				type_name,
				rate,
				rate_type,
				COALESCE(has_fund_settings, FALSE) AS has_fund_settings,
				fund_rate,
				fund_rate_type,
				
				updated_at,
				(
					rate IS DISTINCT FROM LAG(rate) OVER chron
					OR rate_type IS DISTINCT FROM LAG(rate_type) OVER chron
					OR fund_rate IS DISTINCT FROM LAG(fund_rate) OVER chron
					OR fund_rate_type IS DISTINCT FROM LAG(fund_rate_type) OVER chron
				) AS changed
			FROM
				dois_prod_processed_parquet.campaign_payout_rule
			WINDOW chron AS (PARTITION BY id ORDER BY updated_at ASC)
		) q
		WHERE changed != FALSE
	)
	SELECT
		p1.id,
		p1.campaign_id,
		p1.type_name,
		p1.rate,
		p1.rate_type,
		p1.has_fund_settings,
		p1.fund_rate,
		p1.fund_rate_type,
		if(p1.row_number = 1, p1.created_at, p1.updated_at) AS dt_start,
		p2.updated_at AS dt_end
	FROM
		prule p1
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number - 1)
),
dispo AS (
	WITH
	dispo_raw_ AS (
		SELECT *
		FROM (
			SELECT
				created_at,
				max_date,
				TRY(CAST(
					with_timezone(
						CAST(COALESCE(data_attributed_date, data_request_date) AS timestamp),
						COALESCE(file_meta_data_timezone_data, 'UTC')	-- falling back to UTC where data_tz is unknown
					) AT TIME ZONE 'UTC' AS TIMESTAMP
				))													AS request_date,

				data_sub_account_name								AS sub_account_name,
				TRY(CAST(data_child_value AS DECIMAL(12,2)))		AS child_value,
				TRY(CAST(data_parent_value AS DECIMAL(12,2)))		AS parent_value,
				COALESCE(data_lead_uuid, data_leadid)				AS uuid,
				try(from_base(data_approved_count, 10))				AS approved_count,
				try(from_base(data_clicks, 10))						AS clicks,
				REGEXP_EXTRACT(file_name, '(.+2LM_SubID)_', 1)		AS file_group,

				CAST(regexp_extract(replace(data_total_payout, ',', ''), '([0-9]+(\.[0-9]+)?)', 1) AS decimal(12,2)) AS total_payout,
				data_demand_sub_account_name_associated_with_a_payout AS demand_sub_account,
				ROW_NUMBER() OVER(PARTITION BY hash ORDER BY max_date DESC) AS row_number
			FROM
				dois_prod_processed_disposition_reports_parquet.even_financial
				JOIN (SELECT yr, mo, dy FROM utc_sieve GROUP BY 1,2,3) ON (
					year = yr AND month = mo AND day = dy
				)
			WHERE
				REGEXP_LIKE(file_name, '2LM_SubID')
				AND partner_id = 28
		) q
		WHERE row_number = 1
	),
	dispo_ AS (
		SELECT *
		FROM (
			SELECT
				uuid,
				request_date,
				sub_account_name,
				child_value,
				parent_value,
				file_group,
				demand_sub_account,

				approved_count,
				clicks,
				total_payout,

				ROW_NUMBER() OVER(
					PARTITION BY uuid, demand_sub_account, total_payout
					ORDER BY created_at DESC, max_date DESC
				) AS row_number
			FROM dispo_raw_
		) q
		WHERE row_number = 1
	)

	SELECT
		uuid,

		MIN(request_date)										AS request_date,
		ARRAY_JOIN(ARRAY_AGG(DISTINCT sub_account_name), '|')	AS sub_account_name,
		ARRAY_JOIN(ARRAY_AGG(DISTINCT child_value), '|')		AS child_value,
		ARRAY_JOIN(ARRAY_AGG(DISTINCT parent_value), '|')		AS parent_value,
		ARRAY_JOIN(ARRAY_AGG(DISTINCT file_group), '|')			AS file_groups,
		ARRAY_JOIN(ARRAY_AGG(DISTINCT demand_sub_account), '|')	AS demand_sub_account,

		SUM(approved_count)										AS total_approved,
		SUM(clicks)												AS total_clicks,
		SUM(total_payout)										AS total_payout,
		IF(SUM(total_payout) > 0, 1, 0)							AS payout_events
	FROM
		dispo_
	GROUP BY 1
),
raw_decline_report AS (
	SELECT
		ro.rollup_date,
		ro.affiliate_id,
		ro.campaign_id,
		ro.engagement_tier_number,
		ro.RTIER,
		ro.PSAC,
		ad.company						AS affiliate_name,
		am.first_name					AS account_manager_first_name,
		am.last_name					AS account_manager_last_name,
		cd.name						AS campaign_name,
		cd.affiliate_campaign_id,
		etd.name						AS engagement_tier_name,
		ed.name						AS engagement_name,
		ed.description					AS engagement_description,
		SUM(RAW_T0)					AS raw_t0,
		SUM(J1_RAW_T0)					AS j1_raw_t0,
		SUM(WEB_LEAD_T0)				AS web_lead_t0,
		SUM(LEAD_SOLD_T0)				AS lead_sold_t0,
		SUM(GROSS_REVENUE_T0)			AS gross_revenue_t0
	FROM
		traffic_router_prod_curated_iceberg.ru_day_affiliate_campaign_engagement_psac_rtier ro
		INNER JOIN traffic_router_prod_curated_iceberg.affiliates ad				ON(ro.affiliate_id = ad.affiliate_id)
		LEFT JOIN traffic_router_prod_curated_iceberg.epcvip_account_managers am	ON(am.id = ad.manager_id)
		INNER JOIN traffic_router_prod_curated_iceberg.campaigns cd				ON (cd.campaign_id = ro.campaign_id)
		INNER JOIN traffic_router_prod_curated_iceberg.engagements ed				ON (ed.engagement_id = ro.engagement_id)
		LEFT JOIN traffic_router_prod_curated_iceberg.engagement_tiers etd			ON (etd.tier_number = ed.tier_number AND etd.campaign_id = cd.campaign_id)
	WHERE
		rollup_date BETWEEN (SELECT MIN(request_date) FROM dispo) AND (SELECT MAX(request_date) FROM dispo)
		AND cd.type in (0, 1, 2, 3)
		AND ro.ENGAGEMENT_TIER_NUMBER in (1, 2, 3, 11, 130)
		AND ro.RTIER in ('0', '1', '2', '93')
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
declined_report AS (
	SELECT
		rollup_date AS date_full,
		affiliate_id,
		affiliate_name,
		account_manager_first_name,
		account_manager_last_name,
		campaign_id,
		campaign_name,
		engagement_tier_name,
		engagement_tier_number,
		engagement_name,
		--
		engagement_description,
		affiliate_campaign_id,

		SUM(raw_t0)					AS raw_t0,
		SUM(j1_raw_t0)				AS j1_raw_t0,
		SUM(web_lead_t0)			AS web_lead_t0,
		SUM(lead_sold_t0)			AS lead_sold_t0,
		SUM(gross_revenue_t0)		AS gross_revenue_t0,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 1)					AS gross_revenue_t1,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 2)					AS gross_revenue_t2,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 3)					AS gross_revenue_t3,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 11)					AS gross_revenue_t11,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 130)					AS gross_revenue_t130,
		SUM(web_lead_t0)		FILTER (WHERE engagement_tier_number = 1)					AS t1_leads,
		SUM(lead_sold_t0)		FILTER (WHERE engagement_tier_number = 1)					AS t1_sold,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number IN (2, 3, 130))		AS t2_t3_t130_rev,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number IN (2, 3, 11, 130))	AS t2_t3_t11_t130_rev
	FROM
		raw_decline_report
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12
),
decline_epi_df AS (
	SELECT
		affiliate_id,
		affiliate_campaign_id,
		date(date_full)					AS date,
		campaign_name					AS epcvip_campaign_name,

		SUM(coalesce(t1_leads, 0))
		- SUM(coalesce(t1_sold, 0))		AS decline_impressions,
		SUM(t2_t3_t11_t130_rev)			AS t2_t3_t11_t130_rev,
		SUM(t2_t3_t130_rev)				AS t2_t3_t130_rev
	FROM
		declined_report
	GROUP BY 1,2,3,4
),
campaign_name_mapping AS (
	SELECT affiliate_id, affiliate_campaign_id, epcvip_campaign_name FROM decline_epi_df GROUP BY 1,2,3
),
dois AS (
	WITH
	cnv AS (
		SELECT *
		FROM (
			SELECT
				id,
				created_at,
				funded_at,
				vertical_id,
				integration_vertical_id,
				application_id,
				partner_id,
				campaign_id,
				integration_id,
				campaign_payout_rule_id,
				price,
				price_adjustment,
				payout,
				boosted,
				response_time,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.conversion
				JOIN utc_sieve ON (
					year = yr AND month = mo AND day = dy AND hour = hr
				)
			WHERE
				partner_id IN (28)
				AND campaign_id IN (SELECT id FROM dois_prod_curated_parquet.dim_campaign WHERE REGEXP_LIKE(dim_campaign.name, '(?i)Fiona'))
		) q
		WHERE row_number = 1
	),
	cnv_f AS (
		SELECT *
		FROM (
			SELECT
				id,
				created_at,
				funded_at,
				vertical_id,
				integration_vertical_id,
				application_id,
				partner_id,
				campaign_id,
				integration_id,
				campaign_payout_rule_id,
				price,
				price_adjustment,
				payout,
				boosted,
				response_time,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.conversion_funded
				JOIN utc_sieve ON (
					year = yr AND month = mo AND day = dy AND hour = hr
				)
			WHERE
				partner_id IN (28)
				AND campaign_id IN (SELECT id FROM dois_prod_curated_parquet.dim_campaign WHERE REGEXP_LIKE(dim_campaign.name, '(?i)Fiona'))
		) q
		WHERE row_number = 1
	),
	app AS (
		SELECT *
		FROM (
			SELECT
				created_at,
				id,
				uuid,
				affiliate_id,
				tracking_code_id,
				ping_tree_id,
				site_id,

				data_state,
				CAST(flags_min_price AS DECIMAL(12,2))	AS flags_min_price,
				data_client_affiliate_campaign_id		AS affiliate_campaign_id,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.application_normalized a
				INNER JOIN (
					SELECT DISTINCT date_trunc('hour', created_at) dt FROM cnv
					UNION
					SELECT DISTINCT date_trunc('hour', date_add('DAY', -1, created_at)) dt FROM cnv
					UNION
					SELECT DISTINCT date_trunc('hour', created_at) dt FROM cnv_f
					UNION
					SELECT DISTINCT date_trunc('hour', date_add('DAY', -1, created_at)) dt FROM cnv_f
				) sieve ON (
						a.year =	date_format(sieve.dt, '%Y') AND
						a.month =	date_format(sieve.dt, '%m') AND
						a.day =		date_format(sieve.dt, '%d') AND
						a.hour =	date_format(sieve.dt, '%H')
					)
		) q
		WHERE row_number = 1
	),
	out_cnv AS (
		SELECT
			app.created_at						AS data_dt,

			app.created_at						AS app_dt,
			cnv.created_at						AS cnv_dt,
			cnv.funded_at						AS fnd_dt,
			app.ping_tree_id,
			cnv.integration_vertical_id			AS integration_vertical_id,
			app.id								AS app_id,
			app.uuid							AS app_uuid,
			app.affiliate_id,
			app.tracking_code_id,
			app.site_id,
			app.data_state,
			app.flags_min_price,
			app.affiliate_campaign_id,
			cnv.partner_id,
			cnv.campaign_id,
			cnv.integration_id,
			cnv.campaign_payout_rule_id,
			cnv.boosted							AS cnv_boosted,
			ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.id ASC) AS ith_cnv,

			cnv.response_time					AS cnv_response_time,
			1									AS app_ct,
			if(cnv.created_at IS NULL, 0, 1)	AS cnv_ct,
			if(
				cnv.funded_at IS NOT NULL
				AND
				date(app.created_at AT TIME ZONE 'US/Pacific') = date(cnv.funded_at AT TIME ZONE 'US/Pacific'),
				1, 0
			)									AS fnd_ct,
			if(
				cnv.funded_at IS NOT NULL
				AND
				date(app.created_at AT TIME ZONE 'US/Pacific') = date(cnv.funded_at AT TIME ZONE 'US/Pacific'),
				cnv.price + cnv.price_adjustment, 0
			)									AS cnv_rev,
			cnv.payout							AS cnv_payout
		FROM
			app
			JOIN cnv ON cnv.application_id = app.id
	),
	out_cnv_f AS (
		SELECT
			cnv.funded_at						AS data_dt,

			app.created_at						AS app_dt,
			cnv.created_at						AS cnv_dt,
			cnv.funded_at						AS fnd_dt,
			app.ping_tree_id,
			cnv.integration_vertical_id			AS integration_vertical_id,
			app.id								AS app_id,
			app.uuid							AS app_uuid,
			app.affiliate_id,
			app.tracking_code_id,
			app.site_id,
			app.data_state,
			app.flags_min_price,
			app.affiliate_campaign_id,
			cnv.partner_id,
			cnv.campaign_id,
			cnv.integration_id,
			cnv.campaign_payout_rule_id,
			cnv.boosted							AS cnv_boosted,
			NULL								AS ith_cnv,

			NULL								AS cnv_response_time,
			NULL								AS app_ct,
			NULL								AS cnv_ct,
			1									AS fnd_ct,
			cnv.price + cnv.price_adjustment	AS cnv_rev,
			cnv.payout							AS cnv_payout
		FROM
			cnv_f cnv
			LEFT JOIN app ON app.id = cnv.application_id
		WHERE
			app.id NOT IN (SELECT c.app_id FROM out_cnv c WHERE c.fnd_ct = 1)
	)

	-- every application in period
	SELECT * FROM out_cnv
	-- and everything that funded in period (already excludes what funded in out_cnv)
	UNION
	SELECT * FROM out_cnv_f
),
dat AS (
	SELECT
		dois.data_dt,
		dois.app_dt,
		dois.cnv_dt,
		dois.fnd_dt,
		dois.ping_tree_id,
		  dim_ping_tree.name			AS ping_tree,
		  dim_ping_tree.vertical_id		AS vertical_id,
		  dim_integration.vertical_id	AS integration_vertical_id,
		dois.app_id,
		dois.app_uuid,
		dois.data_state,
		dois.flags_min_price			AS min_price,
		dois.affiliate_id,
		dim_affiliate.private			AS aff_private,
		dim_affiliate.public			AS aff_public,
		dim_affiliate.name				AS affiliate_name,
		dim_affiliate.tier_name			AS affiliate_tier,
		dim_affiliate.is_ppc			AS aff_is_ppc,
		dim_affiliate.manager			AS aff_manager,
		-- dois.tracking_code_id,
		dim_tracking_code.private		AS trk_private,
		dim_tracking_code.public		AS trk_public,
		dois.affiliate_campaign_id,
		dois.partner_id,
		dois.campaign_id,
		dois.cnv_boosted,
		dois.cnv_response_time,
		dois.cnv_rev,
		dois.cnv_payout,
		dim_campaign.name				AS campaign_name,
		dim_partner.name				AS partner_name,
		dim_site.url					AS site_url,
		dim_site.domain					AS site_domain,
		prule.type_name					AS prule_type_name,
		prule.rate_type					AS prule_rate_type,
		prule.fund_rate_type			AS prule_fund_rate_type,
		prule.rate						AS payout_rate,
		dois.app_ct,
		dois.cnv_ct,
		dois.fnd_ct,

		dispo.request_date,
		dispo.sub_account_name,
		dispo.child_value,
		dispo.parent_value,
		dispo.file_groups,
		dispo.demand_sub_account,

		dispo.total_approved,
		dispo.total_clicks,
		dispo.total_payout,
		dispo.payout_events,

		m.epcvip_campaign_name,
		e.decline_impressions,
		e.t2_t3_t11_t130_rev,
		e.t2_t3_t130_rev
	FROM
		dois
		LEFT JOIN dois_prod_curated_parquet.dim_campaign		ON(dim_campaign.id = dois.campaign_id)
		LEFT JOIN dois_prod_curated_parquet.dim_integration		ON(dim_integration.id = dim_campaign.integration_id)
		LEFT JOIN aff_meta dim_affiliate						ON(dim_affiliate.id = dois.affiliate_id)
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON(dim_tracking_code.id = dois.tracking_code_id)
		LEFT JOIN dois_prod_curated_parquet.dim_partner			ON(dim_partner.id = dois.partner_id)
		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree		ON(dim_ping_tree.id = dois.ping_tree_id)
		LEFT JOIN dois_prod_curated_parquet.dim_site			ON(dim_site.id = dois.site_id)
		LEFT JOIN prule_timeline prule ON (
					prule.id = dois.campaign_payout_rule_id
					AND dois.cnv_dt >= prule.dt_start
					AND COALESCE(dois.cnv_dt < prule.dt_end, TRUE)
				)
		LEFT JOIN dispo						ON dois.app_uuid = dispo.uuid
												AND dois.app_ct = 1
												AND dois.ith_cnv = 1

		LEFT JOIN campaign_name_mapping m	ON m.affiliate_id =					try(from_base(dim_affiliate.private, 10))
												AND m.affiliate_campaign_id =	try(from_base(dois.affiliate_campaign_id, 10))
		LEFT JOIN decline_epi_df e			ON e.affiliate_id =					try(from_base(dim_affiliate.private, 10))
												AND e.affiliate_campaign_id =	try(from_base(dois.affiliate_campaign_id, 10))
												AND e.date =					date(dois.app_dt AT TIME ZONE 'US/Pacific')
												AND dois.app_ct = 1
												AND dois.ith_cnv = 1
)
/* Aggregate the optimization report */
SELECT
	date_trunc('hour', dat.data_dt) AS data_dt,
	date_trunc('hour', dat.app_dt) AS app_dt,
	date_trunc('hour', dat.cnv_dt) AS cnv_dt,
	date_trunc('hour', dat.fnd_dt) AS fnd_dt,
	dat.ping_tree_id,
	dat.ping_tree,
	dat.vertical_id,
	dat.integration_vertical_id,
	dat.app_id,
	dat.app_uuid,
	--
	dat.data_state,
	dat.min_price,
	dat.affiliate_id,
	dat.trk_private,
	dat.trk_public,
	dat.affiliate_campaign_id,
	dat.partner_id,
	dat.campaign_id,
	dat.cnv_boosted,
	dat.site_url,
	--
	dat.site_domain,
	dat.epcvip_campaign_name,

	ARBITRARY(dat.aff_private)		AS aff_private,
	ARBITRARY(dat.aff_public)		AS aff_public,
	ARBITRARY(dat.affiliate_name)	AS affiliate_name,
	ARBITRARY(dat.affiliate_tier)	AS affiliate_tier,
	ARBITRARY(dat.aff_is_ppc)		AS aff_is_ppc,
	ARBITRARY(dat.aff_manager)		AS aff_manager,

	ARBITRARY(dat.campaign_name)	AS campaign_name,
	ARBITRARY(dat.partner_name)		AS partner_name,

	-- DOIS
	SUM(cnv_rev)					AS cnv_rev,
	SUM(cnv_payout)					AS cnv_payout,
	SUM(payout_rate)				AS payout_rate,
	ARBITRARY(prule_type_name)		AS prule_type_name,
	ARBITRARY(prule_rate_type)		AS prule_rate_type,
	ARBITRARY(prule_fund_rate_type)	AS prule_fund_rate_type,
	SUM(app_ct)						AS app_ct,
	SUM(cnv_ct)						AS cnv_ct,
	SUM(fnd_ct)						AS fnd_ct,
	COUNT(*)						AS ct,
	AVG(cnv_response_time)			AS avg_response_time,

	-- DISPO
	ARBITRARY(request_date)			AS dispo_request_date,
	ARBITRARY(sub_account_name)		AS dispo_sub_account_name,
	ARBITRARY(child_value)			AS dispo_child_value,
	ARBITRARY(parent_value)			AS dispo_parent_value,
	ARBITRARY(file_groups)			AS dispo_file_groups,
	ARBITRARY(demand_sub_account)	AS dispo_demand_sub_account,

	SUM(total_approved)				AS total_approved,
	SUM(total_payout)				AS total_payout,
	SUM(total_clicks)				AS total_clicks,
	SUM(payout_events)				AS payout_events,

	-- ETC
	SUM(decline_impressions)		AS decline_impressions,
	SUM(t2_t3_t11_t130_rev)			AS t2_t3_t11_t130_rev,
	SUM(t2_t3_t130_rev)				AS t2_t3_t130_rev
FROM
	dat
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22