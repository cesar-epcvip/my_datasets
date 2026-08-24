/* microservice_smry - phone_litigator - v2026.07.15
 *	Cesar Sanchez
 *
 */
WITH
options AS (
	SELECT NOW() < TIMESTAMP '2026-07-15 15:00:00 US/Pacific' AS backfill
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
		is_cached,
		response_code,
		response_time,

		TRY(regexp_extract(json_extract_scalar(p__request, '$.phone_number'), '(\+1)?(.{3}).{7}$', 2)) AS area_code,

		TRY(json_extract_scalar(p__response, '$.data.litigator_data.litigator') = 'true')	AS is_litigator,
		TRY(json_extract_scalar(p__response, '$.message'))									AS response_message,
		TRY(json_extract(p__response, '$.errors'))											AS response_errors
	FROM (
		SELECT
			request_uuid,
			created_at,
			request_blueprint					AS provider,

			json_parse(response_payload)		AS p__response,
			json_parse(request_payload)			AS p__request,

			TRY(json_extract_scalar(response_headers, '$["X-Cache"]') = 'True')			AS is_cached,

			response_code,
			response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
		FROM
			phone_litigator_prod_processed_parquet.api_log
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
		TRY(CAST(json_extract_scalar(p__api_data, '$.response_time') AS DECIMAL(16, 4)))	AS api_response_time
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
			phone_litigator_prod_processed_parquet.phone_litigator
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
	client.is_cached,
	client.is_litigator,
	client.area_code,
	client.response_message,
	client.response_errors,
	client.response_code,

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
	1,2,3,4,5,6,7,8,9,10,11,12
