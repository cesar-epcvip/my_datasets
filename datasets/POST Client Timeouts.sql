/* POST client timeouts - v0.0.5 - 2025-08-22
 * Cesar
 */

WITH
/* ping tree name shortening from Adam */
ping_tree_meta AS (
		WITH
	name_processing AS (
		-- Step 1: Standardize all dashes with spaces
		SELECT 
			dt.*,
			REGEXP_REPLACE(dt.name, '\\s*-+\\s*', ' - ') as standardized_name
		FROM dois_prod_curated_parquet.dim_ping_tree dt
	),
	name_processing_2 AS (
		-- Step 2: Clean up multiple spaces
		SELECT 
			*,
			REGEXP_REPLACE(standardized_name, '\\s+', ' ') as cleaned_name
		FROM name_processing
	),
	name_processing_3 AS (
		-- Step 3: Remove prefixes with standard pattern
		SELECT 
			*,
			REGEXP_REPLACE(
				cleaned_name,
				'^(?:Affiliate|Internal)'
				|| '(?: - (?:Regular|Special|Default))?'
				|| '(?: - (?:Hybrid Loans|Offer Hub|Marketplace(?! Shortform)|POST|WEB))?'
				|| '(?: - (?:POST|WEB))?'
				|| ' - ',
				''
			) as name_without_prefix
		FROM name_processing_2
	),
	name_processing_final AS (
		-- Step 4: Final cleanup of any remaining leading/trailing spaces or dashes
		SELECT 
			*,
			TRIM(REGEXP_REPLACE(name_without_prefix, '^[\\s-]+|[\\s-]+$', '')) as final_name
		FROM name_processing_3
	)
	
	SELECT
		npf.*,
		-- Use the processed name from our step-by-step CTEs
		COALESCE(
			NULLIF(npf.final_name, ''),
			npf.name
		) AS ping_tree_name_short,
		-- Extract affiliate information from standardized name format
		CASE
			WHEN npf.standardized_name LIKE 'Affiliate%'
				AND REGEXP_COUNT(npf.standardized_name, '-') >= 4
			THEN TRIM(
				SPLIT_PART(
					npf.standardized_name,
					'-',
					5
				)
			)
			ELSE ''
		END AS pt_affiliate,
		-- Flag remarketing trees
		LOWER(npf.name) LIKE '%remarketing%' AS is_remarketing_tree
	FROM name_processing_final npf
),

req AS (
	SELECT *
	FROM (
		SELECT
			id,
			server_hostname,
			route_name,
			json_extract_scalar(payload, '$.original_timeout') AS original_timeout,
			json_extract_scalar(payload, '$.timeout') AS timeout,
			created_at,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.request
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-08-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			AND client_id = 1   -- EPCVIP
	) q
	WHERE
		row_number = 1
		AND timeout IS NOT NULL
),
res AS (
	SELECT *
	FROM (
		SELECT
			id,
			request_id,
			response_time,
			created_at,
			response_code,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.response
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					--AND request_id IN (SELECT id FROM req)
				) OR (
					NOW() <= TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-08-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
app AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			request_id,
			affiliate_id,
			ping_tree_id,
			vertical_id,

			flags_min_price,
			status_name,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					--AND request_id IN (SELECT id FROM req)
				) OR (
					NOW() <= TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-08-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
cnv AS (
	SELECT
		application_id,

		ARRAY_JOIN(ARRAY_SORT(ARRAY_DISTINCT(ARRAY_AGG(integration_vertical_id))), '|') AS integration_vertical_id,
		ARBITRARY(redirect_status) FILTER (WHERE boosted = FALSE) AS redirect_status,
		SUM(price) + SUM(price_adjustment) AS revenue
	FROM (
		SELECT
			application_id,
			integration_vertical_id,
			price,
			price_adjustment,
			boosted,
			IF(evaluate_redirect = TRUE, redirect_status_name, 'not_evaluated') AS redirect_status,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					--AND request_id IN (SELECT id FROM req)
				) OR (
					NOW() <= TIMESTAMP '2025-08-22 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-08-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
	GROUP BY 1
),
dat AS (
	SELECT
		app.id											AS app_id,
		app.uuid										AS app_uuid,
		app.affiliate_id,
		app.ping_tree_id,
		app.vertical_id,
		app.status_name									AS app_status,
		TRY(CAST(app.flags_min_price AS DECIMAL(8,2)))	AS app_min_price,
		
		-- req.id										AS req_id,
		-- date_trunc('hour', req.created_at)				AS req_dt,
		from_unixtime(1800 * floor(to_unixtime(req.created_at) / 1800)) AS req_dt,		/* date_trunc, 30 minute */
		req.server_hostname,
		req.route_name,
		TRY(CAST(req.original_timeout AS DECIMAL(8,2)))	AS req_original_timeout,
		TRY(CAST(req.timeout AS DECIMAL(8,2)))			AS req_timeout,

		-- res.created_at								AS res_dt,
		res.response_code,
		-- res.response_time,
		date_diff('millisecond', req.created_at, res.created_at) * .001	AS response_time,

		IF(cnv.application_id IS NOT NULL, 1, 0)		AS ct_accepts,
		cnv.redirect_status,
		cnv.integration_vertical_id,
		cnv.revenue
	FROM req
		LEFT JOIN res	ON res.request_id = req.id
		LEFT JOIN app	ON app.request_id = req.id
		LEFT JOIN cnv	ON cnv.application_id = app.id
)

SELECT
	dat.affiliate_id,
	  dim_affiliate.name							AS affiliate,
	  dim_affiliate.public							AS affiliate_public,
	  dim_affiliate.private							AS affiliate_private,
	dat.ping_tree_id,
	  ping_tree_meta.name							AS ping_tree,
	  ping_tree_meta.ping_tree_name_short			AS ping_tree_short,
	  ping_tree_meta.pt_affiliate					AS ping_tree_affiliate,
	dat.app_status,
	dat.app_min_price,

	COALESCE(ping_tree_meta.vertical_id, dat.vertical_id) AS vertical_id,
	dat.integration_vertical_id,
	dat.redirect_status,
	dat.req_dt,
	dat.server_hostname,
	dat.route_name,
	dat.response_code,
	dat.req_original_timeout,
	dat.req_timeout,
	(dat.response_time > dat.req_timeout)			AS timed_out,

	COUNT(req_dt)									AS ct_requests,
	AVG(dat.response_time)							AS avg_response_time,
	stddev_samp(dat.response_time)					AS sd_response_time,
	MIN(dat.response_time)							AS min_response_time,
	MAX(dat.response_time)							AS max_response_time,
	SUM(ct_accepts)									AS ct_accepts,
	SUM(dat.revenue)								AS tot_revenue,
	arbitrary(app_uuid)								AS app_uuid_sample
FROM
	dat
	LEFT JOIN ping_tree_meta							ON ping_tree_meta.id = dat.ping_tree_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate	ON dim_affiliate.id = dat.affiliate_id
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20