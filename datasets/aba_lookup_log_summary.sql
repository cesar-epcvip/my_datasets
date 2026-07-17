/* aba_lookup_log_summary - v2025.04.14
	Cesar
*/
WITH
client AS (
	/* client to us */
	SELECT * FROM (
		SELECT
			request_uuid,
			created_at,
			request_blueprint																			AS provider,
			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))									AS x_api_key,
			TRY(json_extract_scalar(request_headers, '$["User-Agent"]'))								AS request_user_agent,
			TRY(json_extract_scalar(response_headers, '$["X-Cache"]') = 'True')							AS is_cached,
			TRY(json_extract_scalar(request_payload, '$.aba'))											AS request_aba,
			TRY(json_extract_scalar(response_payload, '$.data.credit_data.vantage_score_rating'))		AS response_vantage_score_rating,
			TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
			TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
			response_code,
			response_time,
			TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
			TRY(CAST(COALESCE(json_extract_scalar(request_payload, '$.timeout'), '3') AS DECIMAL(16,4)) < response_time) AS response_timed_out,
			
			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			bank_aba_validator_prod_processed_parquet.api_log
		WHERE
			(
				(
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= date_add('hour', -3, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-04-14 15:30:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-03-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q WHERE row_number = 1
),
srvc AS (
	/* us to service */
	SELECT * FROM (
		SELECT
			request_uuid,
			created_at,
			TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
			api_result																					AS api_result,
			TRY(json_extract_scalar(api_data, '$.request_uri'))											AS api_request_uri,
			TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			bank_aba_validator_prod_processed_parquet.bank_aba_validator
		WHERE
			(
				(
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= date_add('hour', -3, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-04-14 15:30:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-03-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q WHERE row_number = 1
)
SELECT
	from_unixtime(900 * floor(to_unixtime(coalesce(client.created_at, srvc.created_at)) / 900))	AS dt,	/* date_trunc, 15 minute */
	client.provider,
	client.x_api_key,
	client.request_user_agent,
	client.is_cached,

	client.response_message,
	client.response_errors,
	client.response_code,
	client.request_timeout,
	client.response_timed_out,

	client.request_aba,
	srvc.api_response_code,
	srvc.api_result,
	srvc.api_request_uri,

	
	COUNT(client.request_uuid) AS ct,
	AVG(client.response_time) AS response_time,
	AVG(srvc.api_response_time) AS service_response_time
FROM
	client
	FULL OUTER JOIN srvc ON client.request_uuid = srvc.request_uuid
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14