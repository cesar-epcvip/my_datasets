/* credit_lookup_log_summary - v2026.08.18_experimental
 *	Cesar
 */
WITH
date_params AS (
	SELECT
		IF(NOW() <= TIMESTAMP '2026-08-18 17:00:00 US/Pacific',	-- backfill?
			at_timezone(at_timezone(date_add('month', -6, date_trunc('month', NOW())), 'US/Pacific'), 'UTC'),
			date_add('hour', -4, NOW())
			) AS st,
		NOW() AS ed
),
dois_app AS (
	SELECT
		q.id,
		q.uuid,
		q.created_at,
		dim_site.url,
		LOWER(q.data_email) AS email,
		LOWER(q.data_first_name) AS first_name
	FROM (
		SELECT
			id, uuid, created_at, site_id, data_first_name, data_dob, data_email,
			ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) AS rn
		FROM dois_prod_processed_parquet.application_normalized
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st - INTERVAL '1' HOUR FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	LEFT JOIN dois_prod_curated_parquet.dim_site ON dim_site.id = q.site_id
	WHERE rn = 1
),
client AS (
	/* client to microservice */
	SELECT *
	FROM (
		SELECT
			q.*,
			dois_app.id AS dois_id,
			dois_app.uuid AS dois_uuid,
			date_diff('second', dois_app.created_at, q.created_at) AS t__dois_to_uservice,
			ROW_NUMBER() OVER(
				PARTITION BY q.request_uuid, q.request_consent_url, q.email, q.first_name
				ORDER BY abs(date_diff('second', dois_app.created_at, q.created_at)) ASC
				) AS ith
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
				--																							AS is_valid,
				--																							AS validation_status,
				TRY(json_extract_scalar(response_payload, '$.message'))										AS response_message,
				TRY(json_extract(response_payload, '$.errors'))												AS response_errors,

				TRY(json_extract_scalar(request_payload, '$.consent_url'))									AS request_consent_url,
				TRY(json_extract_scalar(response_payload, '$.data.credit_data.vantage_score_rating'))		AS response_vantage_score_rating,

				TRY(LOWER(json_extract_scalar(request_payload, '$.email'))) AS email,
				TRY(LOWER(json_extract_scalar(request_payload, '$.first_name'))) AS first_name,
				
				ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS rn
			FROM
				credit_lookup_prod_processed_parquet.api_log
			WHERE
				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) q
		LEFT JOIN dois_app ON (
				dois_app.url = q.request_consent_url
			AND dois_app.email = q.email
			AND dois_app.first_name = q.first_name
		)
		WHERE rn = 1
	) qq
	WHERE ith = 1
),
prov AS (
	/* microservice to provider */
	SELECT *
	FROM (
		SELECT
			created_at,
			request_uuid,
			provider																			AS api_provider,
			TRY(json_extract_scalar(request_headers, '$["X-Api-Key"]'))							AS api_x_api_key,
			TRY(CAST(json_extract_scalar(api_result, '$.code') AS SMALLINT))					AS api_response_code,
			api_result																			AS api_result,
			TRY(json_extract_scalar(api_data, '$.request_uri'))									AS api_request_uri,
			TRY(CAST(json_extract_scalar(api_data, '$.response_time') AS DECIMAL(16, 4)))		AS api_response_time,

			ROW_NUMBER() OVER(PARTITION BY request_uuid order by updated_at desc) AS rn
		FROM
			credit_lookup_prod_processed_parquet.credit_lookup
		WHERE
			date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
				BETWEEN (SELECT st FROM date_params)
					AND (SELECT ed FROM date_params)
	) q
	WHERE rn = 1
)
SELECT
	from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / 900))								AS dt,		/* date_trunc, 15 minute */
	date_format(from_unixtime(900 * floor(to_unixtime(COALESCE(client.created_at, prov.created_at)) / 900)) AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s')	AS dt_pac,
	COALESCE(client.provider, prov.api_provider)	AS provider,
	COALESCE(client.x_api_key, prov.api_x_api_key)	AS x_api_key,
	client.is_cached,
	client.request_consent_url,
	client.response_message,
	client.response_errors,
	client.response_code,
	client.request_timeout,
	client.response_timed_out,

	prov.api_response_code,
	prov.api_result,
	prov.api_request_uri,

	MIN_BY(COALESCE(client.request_uuid, prov.request_uuid),
								COALESCE(client.created_at, prov.created_at))	AS eg_request_uuid,
	MIN_BY(client.dois_id,		COALESCE(client.created_at, prov.created_at))	AS eg_dois_id,
	MIN_BY(client.dois_uuid,	COALESCE(client.created_at, prov.created_at))	AS eg_dois_uuid,
	MIN_BY(client.email,		COALESCE(client.created_at, prov.created_at))	AS eg_email,
	MIN_BY(client.first_name,	COALESCE(client.created_at, prov.created_at))	AS eg_first_name,
	AVG(client.t__dois_to_uservice) AS t__dois_to_uservice,
	
	COUNT(COALESCE(client.request_uuid, prov.request_uuid)) AS ct,
	AVG(client.response_time) AS response_time,
	AVG(prov.api_response_time) AS service_response_time
FROM
	client
	FULL OUTER JOIN prov ON client.request_uuid = prov.request_uuid
GROUP BY
	1,2,3,4,5,6,7,8,9,10,11,12,13,14,
	client.dois_id IS NULL