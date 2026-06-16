/* marketplace - Credible - Verification
 *	Cesar
 *	2026-06-16
 */

WITH
/* query window: -15 days incremental, -75 days backfill */
options AS (
	SELECT
		(NOW() < TIMESTAMP '2026-06-16 11:00:00 US/Pacific') AS backfill
),
date_params AS (
	SELECT
		IF ((SELECT backfill FROM options),
			date_add('day',   -75, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -15, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS st,

		IF ((SELECT backfill FROM options),
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS ed
),

true_cost AS (
	SELECT
		date_trunc('hour', created_at) AS click_date,
		SUM(if(data_bid_accepted, CAST(data_bid_value AS DECIMAL(12,2)), 0)) 	AS total_spend,
		COUNT(*) FILTER (WHERE data_bid_accepted) AS accepts,
		COUNT(*) AS records
	FROM (
		SELECT
			uuid,
			type,
			identifier,
			created_at,
			json_extract_scalar(data, '$.subid')				AS data_subid,
			json_extract_scalar(data, '$.bid_accepted') = '1'	AS data_bid_accepted,
			json_extract_scalar(data, '$.bid_value')			AS data_bid_value
		FROM
			dois_prod_processed_parquet.external_event
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE
		created_at
			BETWEEN (SELECT st FROM date_params)
				AND (SELECT ed FROM date_params)
	GROUP BY 1
	ORDER BY click_date DESC
),
true_rev AS (
	SELECT
		DATE(te.creation_ts AT TIME ZONE 'US/Pacific') AS dt,
		te.affiliate_id,
		te.tier_number,
		c.name					AS campaign_name,
		SUM(te.gross_revenue)	AS gross_revenue
	FROM
		traffic_router_prod_curated_iceberg.traffic_event te
		LEFT JOIN traffic_router_prod_curated_iceberg.user_agent ua	ON (ua.hash_user_agent = te.hash_user_agent)
		LEFT JOIN traffic_router_prod_curated_iceberg.campaigns c	ON (c.campaign_id = te.campaign_id)
	WHERE
		te.creation_ts
			BETWEEN (SELECT st FROM date_params)
				AND (SELECT ed FROM date_params)
		AND te.gross_revenue > 0
		AND ((c.type = 3) or (c.type <> 3 and coalesce(ua.is_bot, false) = false))
		AND c.type <= 3

		AND (
			te.affiliate_id = 506053 AND c.name = 'Direct Post - Marketplace - RTB'
			OR
			te.affiliate_id = 506054
		)
	GROUP BY
		1,2,3,4
)

SELECT
	click_date		AS date,

	total_spend		AS cost_total,
	accepts			AS cost_accepts,
	record			AS cost_record,

	NULL			AS rev_affiliate,
	NULL			AS rev_tier,
 	NULL			AS rev_campaign,
	NULL			AS rev_total
FROM
	true_cost

UNION ALL
SELECT
	dt				AS date,

	NULL			AS cost_total,
	NULL			AS cost_accepts,
	NULL			AS cost_record,

	affiliate_id	AS rev_affiliate,
	tier_number		AS rev_tier,
	campaign_name	AS rev_campaign,
	gross_revenue	AS rev_total
FROM
	true_rev