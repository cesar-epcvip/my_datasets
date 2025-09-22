/* Optimization - Even
*	Cesar
*	v0.0.0
*	2025-09-22
*/

WITH
prule_timeline AS (
	WITH
	prule AS (
		SELECT
			id,
			campaign_id,
			updated_at,
			type_name,
			rate,
			rate_type,
			COALESCE(has_fund_settings, FALSE) AS has_fund_settings,
			fund_rate,
			fund_rate_type,
			ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at ASC) AS row_number
		FROM
			dois_prod_processed_parquet.campaign_payout_rule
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
		p1.updated_at AS dt_start,
		p2.updated_at AS dt_end
	FROM
		prule p1
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number + 1)
),

dispo_ AS (
	SELECT
		TRY(CAST(
					with_timezone(
						CAST(json_extract_scalar(data, '$["Attributed Date"]') AS timestamp),
						COALESCE(json_extract_scalar(file_meta_data, '$.time_zone_data'), 'UTC')	-- falling back to UTC where data_tz is unknown
					) AT TIME ZONE 'UTC' AS TIMESTAMP
				))	AS partner_date,
		json_extract_scalar(data, '$["leadid"]') AS uuid,
		NULLIF(json_extract_scalar(data, '$["Demand Sub Account Name associated with a Payout"]'), '') AS demand_sub_account_name_associated_with_a_payout,
		CAST(json_extract_scalar(data, '$["Clicks"]') AS int) AS clicks,
		TRY(CAST(regexp_extract(json_extract_scalar(data, '$["Total Payout"]'), '\$([0-9.]+)', 1) AS DECIMAL(12,2))) AS total_payout,
		ROW_NUMBER() OVER (PARTITION BY hash ORDER BY max_date DESC, created_at DESC) AS row_number
	FROM
		dois_prod_raw.partner_disposition_reports
	WHERE
		date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -2, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		AND REGEXP_LIKE(file_name, '2LM_SubID')
		AND partner_id = 28
),
dispo AS (
	SELECT *
	FROM (
		SELECT
			partner_date,
			uuid,
			demand_sub_account_name_associated_with_a_payout,
			clicks,
			total_payout,
			ROW_NUMBER() OVER(
						PARTITION BY uuid, demand_sub_account_name_associated_with_a_payout, total_payout
						ORDER BY partner_date DESC, demand_sub_account_name_associated_with_a_payout DESC, total_payout DESC
					) AS row_number
		FROM
			dispo_
		WHERE
			row_number = 1
	) q
	WHERE row_number = 1
),

grouped_partner AS (
	SELECT
		uuid,
		ARRAY_AGG(DISTINCT demand_sub_account_name_associated_with_a_payout) AS demand_sub_account_name_associated_with_a_payout,
		SUM(clicks)						AS total_clicks,
		SUM(total_payout)					AS total_payout,
		IF(SUM(total_payout) > 0, 1, 0)	AS clicks
	FROM
		dispo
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
		rollup_date BETWEEN (SELECT MIN(partner_date) FROM dispo) AND (SELECT MAX(partner_date) FROM dispo)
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
		engagement_description,
		affiliate_campaign_id,
		SUM(raw_t0) as raw_t0,
		SUM(j1_raw_t0) as j1_raw_t0,
		SUM(web_lead_t0) as web_lead_t0,
		SUM(lead_sold_t0) as lead_sold_t0,
		SUM(gross_revenue_t0) as gross_revenue_t0,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 1)					AS gross_revenue_t1,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 2)					AS gross_revenue_t2,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 3)					AS gross_revenue_t3,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 11)					AS gross_revenue_t11,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number = 130)					AS gross_revenue_t130,
		SUM(web_lead_t0)		FILTER (WHERE engagement_tier_number = 1)					AS t1_leads,
		SUM(lead_sold_t0)		FILTER (WHERE engagement_tier_number = 1)					AS t1_sold,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number IN (2, 3, 130))		AS t2_t3_t130_rev,
		SUM(gross_revenue_t0)	FILTER (WHERE engagement_tier_number IN (2, 3, 11, 130))	AS t2_t3_t11_t130_rev,
		SUM(COALESCE(web_lead_t0, 0) - COALESCE(lead_sold_t0, 0))
										FILTER (WHERE engagement_tier_number = 1)					AS decline_impressions
	FROM
		raw_decline_report
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12
),
decline_epi_df AS (
	SELECT
		affiliate_id,
		affiliate_campaign_id,
		CAST(date_full AS DATE)		AS date,
		campaign_name					AS epcvip_campaign_name,
		SUM(decline_impressions)		AS decline_impressions,
		SUM(t2_t3_t11_t130_rev)		AS t2_t3_t11_t130_rev,
		SUM(t2_t3_t130_rev)			AS t2_t3_t130_rev
	FROM
		declined_report
	GROUP BY 1,2,3,4
),
campaign_name_mapping AS (
	SELECT affiliate_id, affiliate_campaign_id, epcvip_campaign_name FROM decline_epi_df GROUP BY 1,2,3
),
dois_raw AS (
	SELECT
		CAST(dat.timezone_created_at AT TIME ZONE 'US/Pacific' AS DATE) AS created_at_pst,
		DATE(dat.timezone_created_at)	AS created_at_utc,
		DATE(dat.date)					AS conversion_date,
		date_format(dat.date, '%b')	AS month,
		dat.application_uuid,
		dat.affiliate_id,
		dat.application_state,
		split_part(split_part(dim_campaign.name, '$', 2), ' ', 1) AS min_price,
		CAST(dat.date AS DATE)			AS date,
		from_base(dat.affiliate_private_id, 10)	AS private_affiliate_id,
		CAST(COALESCE(CAST(dat.application_client_affiliate_campaign_id AS INTEGER),0) AS VARCHAR) AS ac_id,
		dat.partner_id,
		dat.campaign_id,
		dat.conversion_response_time	AS response_time,
		dim_campaign.name				AS campaign_name,
		dim_affiliate.name				AS affiliate_name,
		dim_affiliate.tier_name		AS affiliate_tier,
		dim_partner.name				AS partner_name,
		dim_site.url					AS site_url,
		dim_site.domain				AS site_domain,
		prule.rate						AS payout_rate,
		gp.demand_sub_account_name_associated_with_a_payout,
		gp.total_clicks,
		gp.total_payout,
		gp.clicks,
		m.epcvip_campaign_name,
		e.decline_impressions,
		e.t2_t3_t11_t130_rev,
		e.t2_t3_t130_rev
	FROM
		dois_prod_innovation_parquet.report_partner_conversion dat
		LEFT JOIN dois_prod_curated_parquet.dim_campaign		ON(dim_campaign.id = dat.campaign_id)
		LEFT JOIN dois_prod_curated_parquet.dim_affiliate		ON(dim_affiliate.id = dat.affiliate_id)
		LEFT JOIN dois_prod_curated_parquet.dim_partner		ON(dim_partner.id = dat.partner_id)
		LEFT JOIN dois_prod_curated_parquet.dim_site			ON(dim_site.id = dat.site_id)
		LEFT JOIN prule_timeline prule ON (
												prule.id = dat.campaign_payout_rule_id
												AND prule.dt_start <= dat.timezone_created_at
												AND COALESCE(dat.timezone_created_at < prule.dt_end, TRUE)
				)
		LEFT JOIN grouped_partner gp		ON dat.application_uuid = gp.uuid
		LEFT JOIN campaign_name_mapping m	ON m.affiliate_id =				from_base(dat.affiliate_private_id, 10)
													AND m.affiliate_campaign_id =	from_base(dat.application_client_affiliate_campaign_id, 10)
		LEFT JOIN decline_epi_df e			ON e.affiliate_id =				from_base(dat.affiliate_private_id, 10)
													AND e.affiliate_campaign_id =	from_base(dat.application_client_affiliate_campaign_id, 10)
													AND e.date =					dat.date
	WHERE
		timezone = 'UTC'
		AND dat.date BETWEEN (SELECT MIN(partner_date) FROM dispo) AND (SELECT MAX(partner_date) FROM dispo)
		AND dat.partner_id in (28)
		AND REGEXP_LIKE(dim_campaign.name, 'Fiona')
)

/* Aggregate the optimization report */
SELECT
	dois_raw.created_at_pst,
	dois_raw.created_at_utc,
	dois_raw.private_affiliate_id,
	dois_raw.campaign_name,
	dois_raw.affiliate_name,

	dois_raw.affiliate_tier,
	dois_raw.partner_name,
	dois_raw.min_price,
	dois_raw.affiliate_id,
	dois_raw.partner_id,
	
	dois_raw.campaign_id,
	dois_raw.month							AS dois_month,
	dois_raw.site_url
	dois_raw.site_domain
	dois_raw.epcvip_campaign_name,

	SUM(total_payout)						AS total_payout,
	SUM(total_clicks)						AS total_clicks,
	SUM(clicks)							    AS clicks,
	SUM(payout_rate)						AS payout_rate,
	COUNT(*)								AS Count,
	AVG(response_time)						AS response_time,
	SUM(dois_raw.decline_impressions)		AS decline_impressions,
	SUM(dois_raw.t2_t3_t11_t130_rev)		AS t2_t3_t11_t130_rev,
	SUM(dois_raw.t2_t3_t130_rev)			AS t2_t3_t130_rev
FROM
	dois_raw
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15