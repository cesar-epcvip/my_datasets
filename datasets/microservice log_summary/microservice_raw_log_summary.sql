/* microservice_raw_log_summary - v0.0.9
 *	Cesar
 */

WITH
fraud_detector AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,			-- date_parse(created_at)
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,

				-- TRY(json_extract_scalar(response_payload, '$.data.risk_data.score'))						AS risk_score,
				-- TRY(json_extract_scalar(response_payload, '$.data.risk_data.assessment'))				AS risk_assessment,
				-- TRY(json_extract_scalar(response_payload, '$.data.risk_data.ip_score'))					AS risk_ip_score,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				fraud_detector_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,			-- date_parse(created_at)
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(regexp_extract(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				fraud_detector_prod_raw.fraud_detector
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
email_validator AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,

				-- TRY(json_extract_scalar(response_payload, '$.data.validation_data.reason'))				AS validation_reason,
				-- json_extract_scalar(request_payload, '$.email')											AS email,
				-- TRY(lower(element_at(split(json_extract_scalar(request_payload, '$.email'), '@'), -1)))	AS email_domain,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				email_validator_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				email_validator_prod_raw.email_validator
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
credit_lookup AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,

				-- TRY(json_extract_scalar(request_payload, '$.consent_url'))								AS request_consent_url,
				-- TRY(json_extract_scalar(response_payload, '$.data.credit_data.vantage_score_rating'))	AS response_vantage_score_rating,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				credit_lookup_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				credit_lookup_prod_raw.credit_lookup
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
aba_validator AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				bank_aba_validator_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				bank_aba_validator_prod_raw.bank_aba_validator
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
phone_validator AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				phone_validator_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				phone_validator_prod_raw.phone_validator
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
address_validator AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				address_validator_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				address_validator_prod_raw.address_validator
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
personal_info_lookup AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				personal_information_lookup_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				personal_information_lookup_prod_raw.personal_information_lookup
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
phone_litigator AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				phone_litigator_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				phone_litigator_prod_raw.phone_litigator
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
/*
ekata_verification AS (
	WITH
	client AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				request_blueprint																			AS provider,
				TRY(json_extract_scalar(request_headers, '$["x-api-key"]'))									AS x_api_key,
				TRY(CAST(json_extract_scalar(request_payload, '$.timeout') AS DECIMAL(16, 4)))				AS request_timeout,
				response_time,
				response_code,

				TRY(json_extract_scalar(response_headers, '$["x-cache"]') = 'True')							AS is_cached,
				TRY(json_extract_scalar(response_headers, '$["x-unavailable"]') = 'True')					AS is_unavailable,
				NULL																						AS is_valid,
				-- 																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) as row_number
			FROM
				ekata_identity_verification_prod_raw.api_log
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	),
	prov AS (
		SELECT *
		FROM (
			SELECT
				request_uuid,
				from_iso8601_timestamp_nanos(created_at)													AS created_at,
				provider																					AS api_provider,
				TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))							AS api_response_code,
				api_result																					AS api_result,
				TRY(REGEXP_EXTRACT(json_extract_scalar(api_data, '$.request_uri'), '^[^?]+'))				AS api_request_uri,
				TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))				AS api_response_time,

				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS row_number
			FROM
				ekata_identity_verification_prod_raw.account_opening
			WHERE
				(
					(
						date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('hour', -3, date_trunc('hour', NOW()))
					) OR (
						NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					)
				)
		) q
		WHERE row_number = 1
	)
	SELECT
		from_unixtime({trunc_secs} * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / {trunc_secs})) AS dt,
		COALESCE(client.provider, prov.api_provider) AS provider,
		client.x_api_key,
		client.request_timeout,
		COALESCE(client.request_timeout, 3) < client.response_time			AS response_timed_out,
		client.is_cached,
		client.is_unavailable,
		client.is_valid,
		client.response_message,
		client.response_code,
		client.response_errors,

		prov.api_response_code,
		prov.api_result,
		prov.api_request_uri,

		COUNT(DISTINCT COALESCE(client.request_uuid, prov.request_uuid))	AS ct,
		AVG(client.response_time)											AS response_time,
		AVG(prov.api_response_time)											AS service_response_time
	FROM
		client
		FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14
),
*/
unionized AS (
	SELECT *, 'fraud_detector' AS microservice			FROM fraud_detector
	UNION ALL
	SELECT *, 'email_validator' AS microservice			FROM email_validator
	UNION ALL
	SELECT *, 'credit_lookup' AS microservice			FROM credit_lookup
	UNION ALL
	SELECT *, 'aba_validator' AS microservice			FROM aba_validator
	UNION ALL
	SELECT *, 'phone_validator' AS microservice			FROM phone_validator
	UNION ALL
	SELECT *, 'address_validator' AS microservice		FROM address_validator
	UNION ALL
	SELECT *, 'personal_info_lookup' AS microservice	FROM personal_info_lookup
	UNION ALL
	SELECT *, 'phone_litigator' AS microservice			FROM phone_litigator
	-- UNION ALL
	-- SELECT *, 'ekata_verification' AS microservice		FROM ekata_verification
)

SELECT
	dt AT TIME ZONE 'US/Pacific' AS dt_pac,
	*
FROM unionized
WHERE
	(
		(
			dt >= date_add('hour', -3, date_trunc('hour', NOW()))
		) OR (
			NOW() <= TIMESTAMP '2025-01-01 00:00:00 US/Pacific'
			AND dt >= date_add('day', -31, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		)
	)
	AND dt < date_add('minute', -15, NOW())
