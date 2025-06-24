/* Client Error Data - 2024-10-25
 *	Cesar
 */
WITH
err AS (
	SELECT *
	FROM (

	SELECT
		created_at,
		id,
		uuid,
		payload,
		request_id,
		response_code,
		response_time,
		TRY(json_extract_scalar(payload, '$.version')) AS version,
		array_join(
			array_sort(map_keys(
				TRY(CAST(json_extract(payload, '$.errors') AS MAP(VARCHAR, VARCHAR)))
			)),
			'|'
		) AS error_head,
		array_join(
			array_sort(array_distinct(map_values(
				TRY(CAST(json_extract(payload, '$.errors') AS MAP(VARCHAR, VARCHAR)))
			))),
			'|'
		) AS error_detail,
		TRY(json_format(json_extract(payload, '$.errors'))) AS errors_full,

		ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
	FROM
		dois_prod_processed_parquet.response res
	WHERE
		res.response_code NOT IN (200, 404)
		AND (
			(
				/* small daterange for periodic incremental updates */
				date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					BETWEEN date_add('hour', -48, NOW())
					AND NOW()
			) OR (
				/* large daterange for dataset creation */
				NOW() <= TIMESTAMP '2024-10-25 16:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					BETWEEN TIMESTAMP '2024-10-08 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
					AND NOW()
			)
		)

	) q
	WHERE q.row_number = 1
),
req AS (
	SELECT *
	FROM (

	SELECT
		id,
		created_at,
		client_id,
		parent_id,
		payload,
		uuid,

		TRY(json_extract_scalar(payload, '$.application_id'))			AS application_id,
		TRY(json_extract_scalar(payload, '$.affiliate'))				AS affiliate,
		TRY(json_extract_scalar(payload, '$.affiliate_campaign_id'))	AS affiliate_campaign_id,
		TRY(json_extract_scalar(payload, '$.vertical'))					AS vertical,
		TRY(json_extract_scalar(payload, '$.test_mode'))				AS test_mode,

		ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
	FROM
		dois_prod_processed_parquet.request
	WHERE
		id IN (SELECT e.request_id FROM err e)
		AND (
			(
				/* small daterange for periodic incremental updates */
				date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					BETWEEN date_add('hour', -48, NOW())
					AND NOW()
			) OR (
				/* large daterange for dataset creation */
				NOW() <= TIMESTAMP '2024-10-25 16:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					BETWEEN TIMESTAMP '2024-10-08 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
					AND NOW()
			)
		)

	) q
	WHERE q.row_number = 1
),
dim_aff AS (
	/* since this is just for labeling, i'm just taking the most recent row to ensure uniqueness */
	SELECT
		private,
		client_id,
		ROW_NUMBER() OVER(PARTITION BY private, client_id ORDER BY updated_at DESC) AS row_number,

		name
	FROM
		dois_prod_curated_parquet.dim_affiliate
)

SELECT
	err.request_id											AS req_id,
	req.created_at											AS req_dt,
	req.client_id											AS req_client_id,
	dim_client.name											AS client_name,
	req.parent_id											AS req_parent_id,
	req.payload											    AS req_payload,
	req.uuid												AS req_uuid,
	req.application_id										AS req_application_id,
	dim_aff.name											AS req_affiliate_name,
	req.affiliate											AS req_affiliate,
	req.affiliate_campaign_id								AS req_affiliate_campaign_id,
	req.vertical											AS req_vertical,
	req.test_mode											AS req_test_mode,

	err.created_at											AS err_dt,
	err.id													AS err_id,
	err.response_code										AS err_response_code,
	err.response_time										AS err_response_time,
	err.version												AS client_version,
	err.error_head,
	err.error_detail,
	err.errors_full,

	ROW_NUMBER() OVER(PARTITION BY err.request_id ORDER BY err.created_at DESC) AS ith_error
FROM
	err
	LEFT JOIN
		req ON (req.id = err.request_id)
	LEFT JOIN
		dois_prod_curated_parquet.dim_client ON (dim_client.id = req.client_id)
	LEFT JOIN
		dim_aff ON (dim_aff.private = req.affiliate AND dim_aff.client_id = req.client_id AND dim_aff.row_number = 1)