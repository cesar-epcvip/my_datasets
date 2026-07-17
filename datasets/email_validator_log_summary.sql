/* email_validator_log_summary - v2025.05.12
 *	Cesar
 *	
 */
WITH
client AS (
	SELECT *
	FROM (
		SELECT
			e.request_uuid,
			e.created_at,
			e.request_blueprint																			AS provider,
			TRY(json_extract_scalar(e.request_headers, '$["X-Api-Key"]'))								AS x_api_key,
			TRY(CAST(COALESCE(json_extract_scalar(e.request_payload, '$.timeout'), '3') AS DECIMAL(16,4)) < response_time) AS response_timed_out,
			TRY(CAST(json_extract_scalar(e.request_payload, '$.timeout') AS DECIMAL(16, 4)))			AS request_timeout,

			TRY(json_extract_scalar(e.response_headers, '$["X-Cache"]') = 'True')						AS is_cached,
			TRY(json_extract_scalar(e.response_payload, '$.data.validation_data.valid') = 'true')		AS is_valid,
			TRY(json_extract_scalar(e.response_payload, '$.data.validation_data.reason'))				AS validation_reason,
			json_extract_scalar(e.request_payload, '$.email')                                           AS email,
			TRY(lower(element_at(split(json_extract_scalar(e.request_payload, '$.email'), '@'), -1)))	AS email_domain,
			TRY(json_extract_scalar(e.response_payload, '$.message'))									AS response_message,
			TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
			e.response_code,
			response_time,
			
			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
		FROM
			email_validator_prod_processed_parquet.api_log e
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
						AND NOW()
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2025-05-12 12:05:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-11-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
						AND NOW()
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
			email_validator_prod_processed_parquet.email_validator
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
						AND NOW()
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2025-05-12 12:05:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-11-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
						AND NOW()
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
	/*  5 */
	client.response_timed_out,
	client.is_cached,
	client.is_valid,
	client.validation_reason,	/* ENG-27072 */
	client.email_domain,
	/* 10 */
	client.response_message,
	client.response_code,
	client.response_errors,

	srvc.api_response_code,
	srvc.api_result,
	/* 15 */
	srvc.api_request_uri,

	COUNT(COALESCE(client.request_uuid, srvc.request_uuid))	AS ct,
	AVG(client.response_time)								AS response_time,
	AVG(srvc.api_response_time)								AS service_response_time,
	
	ARRAY_JOIN(SLICE(ARRAY_DISTINCT(ARRAY_AGG(lower(client.email))), 1, 10), ', ')	AS sample_emails	/* ENG-27072 */
FROM
	client
	FULL OUTER JOIN srvc ON client.request_uuid = srvc.request_uuid
GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16