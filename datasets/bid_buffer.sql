/* bid_buffer - v0.0.1
 *	2026-02-04
 *	Cesar
 */

WITH
partner_param AS (
	SELECT * FROM (VALUES
		300
	) AS t(partner)
),
date_params AS (
	SELECT
		IF (NOW() > TIMESTAMP '2026-02-04 17:00:00 US/Pacific',
			date_add('day',    -2, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -40, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS st,
		
		(
			date_add('minute', -1, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS ed
),
cnv AS (
	SELECT
		q.*,
		count(id) over (PARTITION BY q.application_id ORDER BY id asc) AS n_cnv,
		row_number() over (PARTITION BY q.application_id ORDER BY id asc) AS nth_cnv
	FROM (
		SELECT
			cv.id,
			cv.application_id,
			cv.campaign_id,
			cast(cv.price AS DECIMAL(10,2)) AS price,
			cast(cv.price_adjustment AS DECIMAL(10,2)) AS price_adjustment,
			row_number() over (PARTITION BY cv.id ORDER BY cv.updated_at desc) AS rn
		FROM
			dois_prod_processed_parquet.conversion cv
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE rn = 1
),
app AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			created_at,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS rn
		FROM
			dois_prod_processed_parquet.application_normalized
			JOIN (SELECT DISTINCT application_id app_id FROM cnv) c ON app_id = id
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE rn = 1
),
tcb AS (
	SELECT *
	FROM (
		SELECT
			uuid,
			application_id,
			campaign_id,
			parent_campaign_id,
			status_name,
			cast(price AS DECIMAL(10,2)) AS price,
			cast(price_adjustment AS DECIMAL(10,2)) AS price_adjustment,
			row_number() over (PARTITION BY uuid ORDER BY updated_at desc) AS rn
		FROM
			dois_prod_processed_parquet.tier_campaign_buffer
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
			and partner_id IN (SELECT partner FROM partner_param)
	) q
	WHERE rn = 1
),
att_neg_res AS (
	SELECT *
	FROM (
		SELECT
			att.id,
			att.application_id,
			att.campaign_id,
			cast(json_extract_scalar(att.request_data, '$.finalPrice') AS DECIMAL(10,2))		as final_price,
			cast(json_extract_scalar(att.request_data, '$.originalPrice') AS DECIMAL(10,2))		as original_price,
			cast(json_extract_scalar(att.request_data, '$.competitorPrice') AS DECIMAL(10,2))	as competitor_price,
			cast(json_extract_scalar(att.request_data, '$.isLender') AS DECIMAL(10,2))			as is_lender,
			-- att.request_data,
			-- att.request_uri,
			row_number() over (PARTITION BY att.id ORDER BY att.updated_at desc) AS rn
		FROM
			dois_prod_processed_parquet.attempt_negotiation_result att
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
			and att.partner_id IN (SELECT partner FROM partner_param)
	) q
	WHERE rn = 1
),
att AS (
	SELECT
		application_id,
		campaign_id,
		CAST(element_at(split(response_data, ','), 2) AS DECIMAL(10,2))	bid_range_a,
		CAST(element_at(split(response_data, ','), 3) AS DECIMAL(10,2))	bid_range_b,
		CAST(element_at(split(response_data, ','), 4) AS DECIMAL(10,2))	bid_range_c
	FROM (
		SELECT
			application_id,
			campaign_id,
			response_data,
			row_number() over (PARTITION BY id ORDER BY updated_at desc) AS rn
		FROM
			dois_prod_processed_parquet.attempt
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
			and partner_id IN (SELECT partner FROM partner_param)
			and negotiated = TRUE
	) q
	WHERE rn = 1
)

SELECT
	app.created_at												app_dt,
	app.uuid													app_uuid,
	COALESCE(att_neg_res.application_id, tcb.application_id)	app_id,
	n_cnv,
	nth_cnv,
	COALESCE(att_neg_res.campaign_id, tcb.campaign_id)			campaign_id,

	tcb.parent_campaign_id,
	att.bid_range_a,
	att.bid_range_b,
	att.bid_range_c,

	att_neg_res.original_price,
	att_neg_res.competitor_price,
	att_neg_res.is_lender,
	att_neg_res.final_price,

	tcb.status_name												tcb_status,
	tcb.price + tcb.price_adjustment							tcb_tot_price,

	cnv.price + cnv.price_adjustment							cnv_tot_price
FROM
	att_neg_res
	LEFT JOIN tcb	ON (tcb.application_id = att_neg_res.application_id
						AND tcb.campaign_id = att_neg_res.campaign_id
						)
	LEFT JOIN cnv	ON (cnv.application_id = att_neg_res.application_id
						AND cnv.campaign_id = att_neg_res.campaign_id
						)
	LEFT JOIN app	ON (app.id = att_neg_res.application_id
						)
	LEFT JOIN att	ON (att.application_id = att_neg_res.application_id
						AND att.campaign_id = tcb.parent_campaign_id
						)
ORDER BY
	app_id, nth_cnv