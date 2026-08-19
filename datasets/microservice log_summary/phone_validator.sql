/* microservice_smry - phone_validator - v2026.08.19
 *	Cesar
 */
WITH
date_params AS (
	SELECT
		IF(NOW() <= TIMESTAMP '2026-08-19 13:30:00 US/Pacific',	-- backfill?
			at_timezone(at_timezone(date_add('month', -2, date_trunc('month', NOW())), 'US/Pacific'), 'UTC'),
			date_add('hour', -4, NOW())
			) AS st,
		NOW() AS ed
),
client AS (
	/* client to microservice */
	SELECT *
	FROM (
		SELECT
			request_uuid,
			created_at,
			request_blueprint																			AS provider,
			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))									AS x_api_key,
			TRY(CAST(COALESCE(json_extract_scalar(request_payload, '$.timeout'), '3') AS DECIMAL(16,4)) < response_time) AS response_timed_out,
			TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
			response_time,
			response_code,

			TRY(json_extract_scalar(response_headers, '$["X-Cache"]') = 'True')							AS is_cached,
			TRY(json_extract_scalar(response_payload, '$.data.validation_data.valid') = 'true')			AS is_valid,
			TRY(json_extract_scalar(response_payload, '$.data.validation_data.status'))         		AS validation_status,
			TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
			TRY(json_extract(response_payload, '$.errors'))												AS response_errors,


			TRY(regexp_extract(json_extract_scalar(request_payload, '$.phone_number'), '(\+1)?(.{3}).{7}$', 2)) AS area_code,

			TRY(json_extract_scalar(response_payload, '$.data.data.type'))								AS phone_type,
			TRY(json_extract_scalar(response_payload, '$.data.data.carrier_name'))						AS carrier,
			TRY(json_extract_scalar(response_payload, '$.data.data.state'))								AS state,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.api_log
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE row_number = 1
),
prov AS (
	/* microservice to provider */
	SELECT *
	FROM (
		SELECT
			created_at,
			request_uuid,
			provider																					AS api_provider,
			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))								AS api_x_api_key,
			TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
			api_result																					AS api_result,
			TRY(json_extract_scalar(api_data, '$.request_uri'))											AS api_request_uri,
			TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.phone_validator
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE row_number = 1
)
SELECT
	from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / 900))								AS dt,		/* date_trunc, 15 minute */
	date_format(from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / 900)) AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s')	AS dt_pac,
	COALESCE(client.provider, prov.api_provider)	AS provider,
	COALESCE(client.x_api_key, prov.api_x_api_key)	AS x_api_key,

	client.request_timeout,
	client.response_timed_out,
	client.is_cached,
	client.is_valid,
	client.validation_status,
	client.area_code,
	client.phone_type,
	client.carrier,
	client.state,
	client.response_message,
	client.response_errors,
	client.response_code,

	prov.api_response_code,
	prov.api_result,
	prov.api_request_uri,

	COUNT(COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
	AVG(client.response_time) AS response_time,
	AVG(prov.api_response_time) AS service_response_time
FROM
	client
	FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19