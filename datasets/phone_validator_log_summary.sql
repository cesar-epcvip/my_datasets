/* csm - phone_validator_log_summary - v2024.12.16 */
WITH
client AS (
	/* client to us */
	SELECT *
	FROM (
		SELECT
			request_uuid,
			created_at,
			request_blueprint					AS provider,
			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))							AS x_api_key,
			TRY(CAST(COALESCE(json_extract_scalar(request_payload, '$.timeout'), '3') AS DECIMAL(16,4)) < response_time) AS response_timed_out,

			TRY(json_extract_scalar(response_headers, '$["X-Cache"]') = 'True')					AS is_cached,
			TRY(json_extract_scalar(response_payload, '$.data.validation_data.valid') = 'true')	AS is_valid,
			TRY(json_extract_scalar(response_payload, '$.data.validation_data.status'))         AS validation_status,

			TRY(regexp_extract(json_extract_scalar(request_payload, '$.phone_number'), '(\+1)?(.{3}).{7}$', 2)) AS area_code,
			TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))		AS request_timeout,

			TRY(json_extract_scalar(response_payload, '$.data.data.type'))						AS phone_type,
			TRY(json_extract_scalar(response_payload, '$.data.data.carrier_name'))				AS carrier,
			-- TRY(json_extract_scalar(response_payload, '$.data.data.city'))					AS city,
			TRY(json_extract_scalar(response_payload, '$.data.data.state'))						AS state,
			TRY(json_extract_scalar(response_payload, '$.message'))								AS response_message,
			TRY(json_extract(response_payload, '$.errors'))										AS response_errors,
			response_code,
			response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.api_log
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= date_add('hour', -4, NOW())
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2024-12-16 18:30:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
srvc AS (
	/* us to service */
	SELECT *
	FROM (
		SELECT
			created_at,
			request_uuid,
			provider																					AS api_provider,
			TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
			api_result																					AS api_result,
			TRY(json_extract_scalar(api_data, '$.request_uri'))											AS api_request_uri,
			TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.phone_validator
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= date_add('hour', -4, NOW())
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2024-12-16 18:30:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
)
SELECT
	from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, srvc.created_at)) / 900))								AS dt,		/* date_trunc, 15 minute */
	date_format(from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, srvc.created_at)) / 900)) AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s')	AS dt_pac,
	COALESCE(client.provider, srvc.api_provider)	AS provider,
	client.x_api_key,
	client.request_timeout,
	/* 5 */
	client.response_timed_out,
	client.is_cached,
	client.is_valid,
	client.validation_status,
	client.area_code,
	/* 10 */
	client.phone_type,
	client.carrier,
	client.state,
	client.response_message,
	client.response_errors,
	/* 15 */
	client.response_code,
	
	srvc.api_response_code,
	srvc.api_result,
	srvc.api_request_uri,
	/* 19 */

	COUNT(COALESCE(client.request_uuid, srvc.request_uuid))	AS ct,
	AVG(client.response_time) AS response_time,
	AVG(srvc.api_response_time) AS service_response_time
FROM
	client
	FULL OUTER JOIN srvc ON client.request_uuid = srvc.request_uuid
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19