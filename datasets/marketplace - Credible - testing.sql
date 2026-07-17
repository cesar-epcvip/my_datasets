WITH
/* query window: -15 days incremental, -75 days backfill (first run and weekly on Mondays at 4am)
 *	single st..ed window for everything (no Even-style funded sieve), so downstream callctr/dyndec apps + their conversions must land inside the same window.
 *	Given the -15/-75d window that's usually fine, but late-funding downstream revenue could fall out.
 */
options AS (
	SELECT
		(NOW() < TIMESTAMP '2026-07-13 18:00:00 US/Pacific'
		OR
		date_format(NOW() AT TIME ZONE 'US/Pacific', '%a %H') = 'Mon 04') AS backfill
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
		) AS ed,

		(TIMESTAMP '2026-03-26 09:00:00 US/Pacific')	AS dt_bidres_id_changed,
		(TIMESTAMP '2026-06-17 08:00:00 US/Pacific')	AS dt_lead_to_result_link_changed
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
		-- REGEXP_LIKE(name, '(?i)credible')
		id IN (
    	    3818,
    	    3884, 3885, 3886, 4553
    	)
)

SELECT
	q.*,
	CAST(q.price + COALESCE(q.price_adjustment, 0) AS DECIMAL(12, 2)) AS cnv_rev,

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