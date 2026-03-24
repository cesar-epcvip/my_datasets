/* ENG-27248 - 2025-06-12
*  Cesar
*/
WITH
par_att AS (
	SELECT
		to_unixtime(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')) AS dt,
		vertical_id,
		partner_id,
		affiliate_id,

		sum(num_attempts)				AS num_attempts,
		sum(num_attempts_processed)		AS num_attempts_processed,
		sum(num_applications)			AS num_applications,
		sum(num_approved)				AS num_approved
	FROM
		dois_prod_curated_parquet.mtx_attempt_partner_affiliate
	WHERE
		timezone = 'US_Pacific'
		AND (
			(
				date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -3, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific'))
			) OR (
				NOW() <= TIMESTAMP '2025-07-01 16:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= TIMESTAMP '2025-05-05 00:00:00'
			)
		)
	GROUP BY 1,2,3,4
),
att AS (
	SELECT
		to_unixtime(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')) AS dt,
		vertical_id,
		partner_id,
		campaign_id,
		ping_tree_id,
		affiliate_id,

		sum(num_attempts)				AS num_attempts,
		sum(num_attempts_processed)		AS num_attempts_processed,
		sum(num_applications)			AS num_applications,
		sum(num_approved)				AS num_approved
	FROM
		dois_prod_curated_parquet.mtx_attempt_overall
	WHERE
		timezone = 'US_Pacific'
		AND (
			(
				date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -3, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific'))
			) OR (
				NOW() <= TIMESTAMP '2025-07-01 16:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= TIMESTAMP '2025-05-05 00:00:00'
			)
		)
	GROUP BY 1,2,3,4,5,6
),
cnv AS (
	SELECT
		to_unixtime(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')) AS dt,
		vertical_id,
		partner_id,
		campaign_id,
		ping_tree_id,
		affiliate_id,

		sum(total_revenue) AS total_revenue
	FROM
		dois_prod_curated_parquet.mtx_conversion
	WHERE
		timezone = 'US_Pacific'
		AND (
			(
				date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -3, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific'))
			) OR (
				NOW() <= TIMESTAMP '2025-07-01 16:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= TIMESTAMP '2025-05-05 00:00:00'
			)
		)
	GROUP BY 1,2,3,4,5,6
)

SELECT
	from_unixtime(COALESCE(att.dt, cnv.dt))			AS app_dt,
	COALESCE(att.vertical_id, cnv.vertical_id)		AS vertical_id,
	COALESCE(att.partner_id, cnv.partner_id)		AS partner_id,
	COALESCE(att.campaign_id, cnv.campaign_id)		AS campaign_id,
	COALESCE(att.ping_tree_id, cnv.ping_tree_id)	AS ping_tree_id,
	COALESCE(att.affiliate_id, cnv.affiliate_id)	AS affiliate_id,

	dim_affiliate.name								AS affiliate,
	dim_affiliate.private							AS aff_private,
	dim_affiliate.public							AS aff_public,
	dim_campaign.name								AS campaign,
	dim_partner.name								AS partner,

	par_att.num_attempts							AS num_attempts_partner_level,
	par_att.num_attempts_processed					AS num_attempts_processed_partner_level,
	ROW_NUMBER() OVER(PARTITION BY att.dt, att.vertical_id, att.partner_id, att.affiliate_id ORDER BY att.campaign_id ASC) AS ith_cpg_in_partner,

	att.num_attempts,
	att.num_attempts_processed,
	att.num_applications,
	att.num_approved,

	cnv.total_revenue
FROM
	att
	LEFT JOIN par_att ON (
		par_att.dt =			att.dt AND
		par_att.vertical_id =	att.vertical_id AND
		par_att.partner_id =	att.partner_id AND
		par_att.affiliate_id =	att.affiliate_id
	)
	FULL OUTER JOIN cnv ON (
		cnv.dt =			att.dt AND
		cnv.vertical_id =	att.vertical_id AND
		cnv.partner_id =	att.partner_id AND
		cnv.campaign_id =	att.campaign_id AND
		cnv.ping_tree_id =	att.ping_tree_id AND
		cnv.affiliate_id =	att.affiliate_id
	)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate ON (dim_affiliate.id = COALESCE(att.affiliate_id, cnv.affiliate_id))
	LEFT JOIN dois_prod_curated_parquet.dim_campaign ON (dim_campaign.id = COALESCE(att.campaign_id, cnv.campaign_id))
	LEFT JOIN dois_prod_curated_parquet.dim_partner ON (dim_partner.id = COALESCE(att.partner_id, cnv.partner_id))