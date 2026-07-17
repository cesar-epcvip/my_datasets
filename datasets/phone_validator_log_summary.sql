/* microservice_smry - phone_validator - v2026.07.14
 *	Cesar Sanchez
 *
 */
WITH
options AS (
	SELECT NOW() < TIMESTAMP '2026-07-14 17:00:00 US/Pacific' AS backfill
),
date_params AS (
	SELECT
		IF ((SELECT backfill FROM options),
			date_trunc('month', date_add('day',  -45, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_trunc('hour',  date_add('hour',  -4, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS st,

		date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS ed
),
client AS (
	/* client to us */
	SELECT
		request_uuid,
		created_at,
		provider,
		x_api_key,
		is_cached,
		response_code,
		response_time,

		TRY(CAST(json_extract_scalar(p__request, '$.timeout') AS DECIMAL(16, 4)))			AS request_timeout,
		TRY(regexp_extract(json_extract_scalar(p__request, '$.phone_number'), '(\+1)?(.{3}).{7}$', 2)) AS area_code,
		TRY(CAST(COALESCE(json_extract_scalar(p__request, '$.timeout'), '3') AS DECIMAL(16,4)) < response_time) AS response_timed_out,

		TRY(json_extract_scalar(p__response, '$.data.validation_data.valid') = 'true')	AS is_valid,
		TRY(json_extract_scalar(p__response, '$.data.validation_data.status'))			AS validation_status,
		TRY(json_extract_scalar(p__response, '$.data.validation_data.sms_eligible'))	AS validation_sms_eligible,
		TRY(json_extract_scalar(p__response, '$.data.validation_data.litigator'))		AS validation_litigator,
		TRY(json_extract_scalar(p__response, '$.data.data.type'))						AS phone_type,
		TRY(json_extract_scalar(p__response, '$.data.data.carrier_name'))				AS carrier,
		-- TRY(json_extract_scalar(p__response, '$.data.data.city'))					AS city,
		TRY(json_extract_scalar(p__response, '$.data.data.state'))						AS state,
		TRY(json_extract_scalar(p__response, '$.message'))								AS response_message,
		TRY(json_extract(p__response, '$.errors'))										AS response_errors,
	FROM (
		SELECT
			request_uuid,
			created_at,
			request_blueprint					AS provider,

			json_parse(response_payload)		AS p__response,
			json_parse(request_payload)			AS p__request,

			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))					AS x_api_key,
			TRY(json_extract_scalar(response_headers, '$["X-Cache"]') = 'True')			AS is_cached,

			response_code,
			response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.api_log
		WHERE
			concat(year, month, day, hour)
				BETWEEN (SELECT date_format(st, '%Y%m%d%H') FROM date_params)
					AND (SELECT date_format(ed, '%Y%m%d%H') FROM date_params)
	) q
	WHERE row_number = 1
),
srvc AS (
	/* us to service */
	SELECT
		created_at,
		request_uuid,
		api_provider,
		api_response_code,
		api_result,
		TRY(json_extract_scalar(p__api_data, '$.request_uri'))								AS api_request_uri,
		TRY(CAST(json_extract_scalar(p__api_data, '$.response_time') AS DECIMAL(16, 4)))	AS api_response_time,
		TRY(json_extract_scalar(p__api_data, '$.request_data.litigatorfilter')) = '1'		AS api_request_litigatorfilter
	FROM (
		SELECT
			created_at,
			request_uuid,
			provider																		AS api_provider,
			TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))				AS api_response_code,
			api_result																		AS api_result,

			json_parse(api_data)															AS p__api_data,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_validator_prod_processed_parquet.phone_validator
		WHERE
			concat(year, month, day, hour)
				BETWEEN (SELECT date_format(st, '%Y%m%d%H') FROM date_params)
					AND (SELECT date_format(ed, '%Y%m%d%H') FROM date_params)
	) q
	WHERE row_number = 1
)
SELECT
	from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, srvc.created_at)) / 900))								AS dt,		/* date_trunc, 15 minute */
	date_format(from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, srvc.created_at)) / 900)) AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s')	AS dt_pac,
	
	COALESCE(client.provider, srvc.api_provider)	AS provider,
	client.x_api_key,
	client.request_timeout,
	client.response_timed_out,
	client.is_cached,
	client.is_valid,
	client.validation_status,
	client.validation_sms_eligible,
	client.validation_litigator,
	client.area_code,
	client.phone_type,
	client.carrier,
	client.state,
	client.response_message,
	client.response_errors,
	client.response_code,

	srvc.api_request_litigatorfilter,	-- when true, should double the cost
	srvc.api_response_code,
	srvc.api_result,
	srvc.api_request_uri,

	COUNT(COALESCE(client.request_uuid, srvc.request_uuid))	AS ct,
	AVG(client.response_time) AS response_time,
	AVG(srvc.api_response_time) AS service_response_time
FROM
	client
	FULL OUTER JOIN srvc ON client.request_uuid = srvc.request_uuid
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22