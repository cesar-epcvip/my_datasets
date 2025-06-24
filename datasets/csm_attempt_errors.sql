WITH
attempts AS (
	SELECT *
	FROM (
		SELECT
			a.application_id,
			a.affiliate_id,
			a.tracking_code_id,
			a.campaign_id,

			a.partner_id,

			a.id,
			a.error,
			a.timeout,
			a.response_data,
			-- a.request_data,
			a.auth_response_time,
			a.response_time,
			a.created_at,

			ROW_NUMBER() OVER(PARTITION BY a.id order by updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.attempt a
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					NOW() > TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -48, NOW())
						AND NOW()
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-06-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
						AND NOW()
				)
			)
			AND a.error = TRUE
	) q
	WHERE q.row_number = 1
),
applications AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			data_client_application_lookup_context,
			flags_min_price,
			status_name,
			data_email,
			data_phone,
			ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.application_normalized a
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					NOW() > TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -48, NOW())
						AND NOW()
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-06-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
						AND NOW()
				)
			)
			AND id IN (SELECT DISTINCT application_id FROM attempts)
	) q
	WHERE q.row_number = 1
),
conversions AS (
	SELECT *
	FROM (
		SELECT
			id,
			application_id,
			partner_id,
			campaign_id,

			price,
			price_adjustment,
			payout,
			response_time,
			status_name,
			redirect_status_name,

			ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.conversion c
		WHERE
			(
				(
					/* small daterange for periodic incremental updates */
					NOW() > TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -48, NOW())
						AND NOW()
				) OR (
					/* large daterange for dataset creation */
					NOW() <= TIMESTAMP '2024-08-23 15:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-06-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
						AND NOW()
				)
			)
			AND application_id IN (SELECT DISTINCT application_id FROM attempts)
	) q
	WHERE q.row_number = 1
)
SELECT
	att.application_id,
	att.id as attempt_id,
	DATE_FORMAT(att.created_at AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s') AS attempt_date,
	att.partner_id AS attempt_partner_id,
	par_att.name AS attempt_partner,

	att.response_time,
	app.data_client_application_lookup_context as Client_lookup_context,

	dim_client.name AS client_type,

	dim_campaign.name as campaign_name,
	app.uuid AS lead_uuid,
	app.data_email as email,
	app.data_phone,
	dim_affiliate.private as affiliate_private,
	dim_affiliate.public as affiliate_public,
	dim_affiliate.name as affiliate_name,

	dim_tracking_code.public as tracking_code_public,
	app.flags_min_price as min_price,

	/* who bought? */
	cnv.partner_id as conversion_partner_id,
	par_cnv.name as conversion_partner,
	cnv.response_time as conversion_response_time,
	cnv.price as conversion_price,
	cnv.price_adjustment as conversion_price_adjustment,
	cnv.price + cnv.price_adjustment as conversion_total_price,
	cnv.redirect_status_name as redirect_status,

	/* pretty rudimentary error parsing, currently excludes xml */
	COALESCE(
		if(att.timeout, 'timeout', NULL),
		json_extract_scalar(att.response_data, '$.status'),
		json_extract_scalar(att.response_data, '$.Status'),
		'Other'
	) as error_status,
	COALESCE(
		TRY(json_extract_scalar(att.response_data, '$.status_message')),
		TRY(json_extract_scalar(att.response_data, '$.message')),
		TRY(json_extract_scalar(att.response_data, '$.messages')),
		TRY(json_extract_scalar(att.response_data, '$.Message')),
		TRY(json_extract_scalar(att.response_data, '$.reason')),
		TRY(json_extract_scalar(att.response_data, '$.Reason')),
		TRY(json_extract_scalar(att.response_data, '$[1].message')),	/* Even Financial */
		TRY(json_extract_scalar(att.response_data, '$.errors.code')),	/* Evergreen Services */
		TRY(json_extract_scalar(att.response_data, '$.errors')),
		TRY(json_format(json_extract(att.response_data, '$.errors'))),	/* JustLoans */
		TRY(json_extract_scalar(att.response_data, '$.comment')),		/* Creditarium */
		''																/* unparsed are blank */
	) as error_status_message,
	-- att.request_data,
	att.response_data
FROM
	attempts att
	LEFT JOIN applications app									ON (app.id = att.application_id)
	LEFT JOIN conversions cnv									ON (cnv.application_id = att.application_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate			ON (dim_affiliate.id = att.affiliate_id)
	LEFT JOIN dois_prod_curated_parquet.dim_client				ON (dim_client.id = dim_affiliate.client_id)
	LEFT JOIN dois_prod_curated_parquet.dim_tracking_code		ON (dim_tracking_code.id = att.tracking_code_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign			ON (dim_campaign.id = att.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_partner par_cnv		ON (par_cnv.id = cnv.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_partner par_att		ON (par_att.id = att.partner_id)