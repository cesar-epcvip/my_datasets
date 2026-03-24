/* Purchase Patterns - v0.0.1
 *  Cesar
 *  2026-01-13
 *
 *  Basically joins curated attempt and conversion data for a broad overview of purchase patterns
 */
WITH
tiers AS (
	SELECT *
	FROM (VALUES
			(300.0,	'$ 300.0'),
			(130.0,	'$ 130.0'),
			(100.0,	'$ 100.0'),
			( 60.0,	'$  60.0'),
			( 30.0,	'$  30.0'),
			( 20.0,	'$  20.0'),
			(  2.0,	'$   2.0'),
			(  0.5,	'$   0.5'),
			(  0.0,	'$   0.0')
		) AS t(val, name)
),
att AS (
	SELECT
		CAST(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific') AS TIMESTAMP) AS dt,
		vertical_id,
		ping_tree_id,
		partner_id,
		campaign_id,
		affiliate_id,
		sum(num_attempts)				AS attempts,
		sum(num_attempts_processed)		AS attempts_p,
		sum(num_applications)			AS applications,
		sum(num_duped)					AS dupes,
		sum(num_timeouts)				AS timeouts,
		sum(num_errors)					AS errors
	FROM
		dois_prod_curated_parquet.mtx_attempt_overall
	WHERE
		timezone = 'US_Pacific'
		AND (
			(
				NOW() > TIMESTAMP '2026-01-01 00:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('hour', -24, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2026-01-01 00:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -7*40, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
	GROUP BY 1,2,3,4,5,6
),
cnv AS (
	SELECT
		CAST(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific') AS TIMESTAMP) AS dt,
		vertical_id,
		ping_tree_id,
		partner_id,
		campaign_id,
		affiliate_id,
		sum(num_conversions)						AS accepts,
		sum(num_funded)								AS fundeds,
		sum(num_redirected)							AS redirects,
		sum(CAST(total_revenue AS DECIMAL(12,2)))	AS revenue,
		sum(CAST(payout AS DECIMAL(12,2)))			AS payout
	FROM
		dois_prod_curated_parquet.mtx_trend_conversion
	WHERE
		timezone = 'US_Pacific'
		AND (
			(
				NOW() > TIMESTAMP '2026-01-01 00:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('hour', -24, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2026-01-01 00:00:00 US/Pacific'
				AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -7*40, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
	GROUP BY 1,2,3,4,5,6
),
dat AS (
	SELECT
		COALESCE(att.dt, cnv.dt)						AS dt,
		COALESCE(att.vertical_id, cnv.vertical_id)		AS vertical_id,
		COALESCE(att.ping_tree_id, cnv.ping_tree_id)	AS ping_tree_id,
		COALESCE(att.partner_id, cnv.partner_id)		AS partner_id,
		COALESCE(att.campaign_id, cnv.campaign_id)		AS campaign_id,
		COALESCE(att.affiliate_id, cnv.affiliate_id)	AS affiliate_id,

		CAST(att.attempts AS INTEGER)		AS attempts,
		CAST(att.attempts_p AS INTEGER)		AS attempts_p,
		CAST(att.applications AS INTEGER)	AS applications,
		CAST(att.dupes AS INTEGER)			AS dupes,
		CAST(att.timeouts AS INTEGER)		AS timeouts,
		CAST(att.errors AS INTEGER)			AS errors,
		CAST(cnv.accepts AS INTEGER)		AS accepts,
		CAST(cnv.fundeds AS INTEGER)		AS fundeds,
		CAST(cnv.redirects AS INTEGER)		AS redirects,
		cnv.revenue,
		cnv.payout
	FROM
		att
		FULL OUTER JOIN cnv ON att.dt = cnv.dt AND att.vertical_id = cnv.vertical_id AND att.ping_tree_id = cnv.ping_tree_id AND att.partner_id = cnv.partner_id AND att.campaign_id = cnv.campaign_id AND att.affiliate_id = cnv.affiliate_id
)

/* attach metadata */
SELECT
	dat.*,
	dim_holidays.name						AS holiday,
	dim_affiliate.client_id					AS client_id,
	dim_affiliate.name						AS affiliate,
	from_base(dim_affiliate.private, 10)	AS aff_private,
	dim_affiliate.public					AS aff_public,
	dim_ping_tree.name						AS ping_tree,
	dim_partner.name						AS partner,
	dim_integration.vertical_id				AS cpg_vertical_id,
	dim_campaign.name						AS campaign,
	dim_campaign.threshold					AS cpg_threshold,
	dim_campaign.tier_threshold				AS cpg_tier_threshold,
	CAST(dim_campaign.aggregator AS TINYINT) AS cpg_is_aggregator,
	CAST(dim_campaign.negotiable AS TINYINT) AS cpg_is_negotiable,
	(SELECT MAX(t.val) FROM tiers t WHERE t.val <= LEAST(dim_campaign.threshold, dim_campaign.tier_threshold)) AS min_tier
FROM
	dat
	LEFT JOIN dois_prod_curated_parquet.dim_holidays ON dim_holidays.date = date(dat.dt AT TIME ZONE 'US/Pacific')
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate ON dim_affiliate.id = dat.affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree ON dim_ping_tree.id = dat.ping_tree_id
	LEFT JOIN dois_prod_curated_parquet.dim_partner ON dim_partner.id = dat.partner_id
	LEFT JOIN dois_prod_curated_parquet.dim_campaign ON dim_campaign.id = dat.campaign_id
	LEFT JOIN dois_prod_curated_parquet.dim_integration ON dim_integration.id = dim_campaign.integration_id
