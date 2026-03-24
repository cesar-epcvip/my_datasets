/* Special Dispo - TMX - v0.0.3
 *	Cesar
 *	2026-02-13
 *	see ENG-30164
 */

WITH
date_params AS (
	SELECT
		IF (NOW() > TIMESTAMP '2026-02-13 16:45:00 US/Pacific',
			date_add('day',    -3, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -31, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS dt_start,
		
		IF (NOW() > TIMESTAMP '2026-02-13 16:45:00 US/Pacific',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',    -1, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS dt_end
),

tmx_data AS (
	SELECT
		*
	FROM (
		SELECT
			*,
			ROW_NUMBER() OVER(PARTITION BY leadid ORDER BY data_date DESC) AS rn
		FROM (
			SELECT
				CAST(data_leadid AS BIGINT)						AS leadid,
				data_campaign									AS campaign,
				data_email										AS email,
				data_firstname									AS firstname,
				data_lastname									AS lastname,
				data_leadprovidername							AS leadprovidername,
				TRY(CAST(data_loanamt AS DECIMAL(12,2)))		AS loanamt,
				if(data_loannum = 'NaN', NULL, data_loannum)	AS loannum,
				if(data_loantype = 'NaN', NULL, data_loantype)	AS loantype,
				data_phone										AS phone,
				data_state										AS state,
				CAST(data_subid AS BIGINT)						AS subid,

				file_meta_data_timezone_data					AS data_tz,
				file_name										AS file_name,
				partner_id										AS partner_id,
				created_at										AS data_date,

				TRY(CAST(
					with_timezone(
						CAST(data_loandate AS timestamp),
						COALESCE(file_meta_data_timezone_data, 'America/Chicago')	-- falling back to America/Chicago where data_tz is unknown
					) AT TIME ZONE 'UTC' AS TIMESTAMP
				))								AS loandate,
				TRY(CAST(
					with_timezone(
						CAST(data_leaddate AS timestamp),
						COALESCE(file_meta_data_timezone_data, 'America/Chicago')	-- falling back to America/Chicago where data_tz is unknown
					) AT TIME ZONE 'UTC' AS TIMESTAMP
				))								AS request_date,

				ROW_NUMBER() OVER(PARTITION BY hash ORDER BY max_date DESC) AS row_number
			FROM
				dois_prod_processed_disposition_reports_parquet.tmx_finance
			WHERE
				date_parse(concat(year, '-', month, '-', day), '%Y-%m-%d')
					BETWEEN (SELECT dt_start FROM date_params)
						AND (SELECT dt_end FROM date_params)
		) q
		WHERE
			row_number = 1
	) qq
	WHERE
		rn = 1
),

dates_in_dispo AS (
	SELECT
        rds AS possible_request_dt,
		date_format(rds, '%Y') AS year,
		date_format(rds, '%m') AS month,
		date_format(rds, '%d') AS day,
		date_format(rds, '%H') AS hour
    FROM (
        SELECT
        	sequence(
    		        request_date,                         -- start time
            		date_add('hour', 23, request_date),   -- end time
                    INTERVAL '1' HOUR                     -- step size
                ) AS request_dates
    	FROM tmx_data
    	GROUP BY 1
    ) h
    CROSS JOIN UNNEST(request_dates) AS t(rds)
    ORDER BY possible_request_dt
),

att AS (
	SELECT *
	FROM (
		SELECT
			id,
			application_id,
			created_at,
			campaign_id,
			error,
			timeout,
			duped,
			negotiated,
			approved,
			price,
			/* response data example:
				"AcceptanceStatus": "Accepted",
				"ReferralId": 112312575,
				"ReferralUrl": "https://lis.ccfi.com/lead/redirect/40tMIvGQC9exqE9mxWHjRBWq8UdnE2Wo2-owC6vLBWk",
				"Errors": null
			*/
			TRY(CAST(json_extract_scalar(response_data, '$.ReferralId') AS BIGINT)) AS response__referal_id,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY created_at ASC) AS row_number
		FROM dois_prod_processed_parquet.attempt
			INNER JOIN dates_in_dispo sieve ON (
					sieve.year =	attempt.year
				AND sieve.month =	attempt.month
				AND sieve.day =		attempt.day
				AND sieve.hour =	attempt.hour
			)
		WHERE
			-- at_timezone(with_timezone(date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H'), 'UTC'), 'US/Pacific')
			-- 	BETWEEN date_add('hour', -12, (SELECT dt_start FROM date_params))
			-- 		AND (SELECT dt_end FROM date_params)
			partner_id = 337
	) q
	WHERE row_number = 1
),
cnv AS (
	SELECT *
	FROM (
		SELECT
			application_id,
			campaign_id,

			price,
			price_adjustment,
			payout,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY created_at ASC) AS row_number
		FROM dois_prod_processed_parquet.conversion
			INNER JOIN dates_in_dispo sieve ON (
					sieve.year =	conversion.year
				AND sieve.month =	conversion.month
				AND sieve.day =		conversion.day
				AND sieve.hour =	conversion.hour
			)
			INNER JOIN (SELECT DISTINCT application_id AS k FROM att) a ON a.k = conversion.application_id
		WHERE
			partner_id = 337
	) q
	WHERE row_number = 1
),

app AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			status,
			request_id,
			created_at,
			affiliate_id,
			tracking_code_id,
			ping_tree_id,
			data_state,
			-- TRY(from_base(element_at(split(data_client_click_id, '~'), 1), 10))	AS private_tracking_code,
			-- TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
			COALESCE(
				array_min(transform(
					CAST(json_extract(flags_previous_applications, '$') AS ARRAY(map<varchar, JSON>)),
					x -> CAST(element_at(x, 'id') AS bigint)
				)),
				id
			) AS original_application_id,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY created_at ASC) AS row_number
		FROM dois_prod_processed_parquet.application_normalized
			INNER JOIN dates_in_dispo sieve ON (
					sieve.year =	application_normalized.year
				AND sieve.month =	application_normalized.month
				AND sieve.day =		application_normalized.day
				AND sieve.hour =	application_normalized.hour
			)
			INNER JOIN (SELECT DISTINCT application_id AS k FROM att) a ON a.k = application_normalized.id
		--WHERE
		--	date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
		--		BETWEEN date_add('hour', -12, (SELECT dt_start FROM date_params))
		--			AND (SELECT dt_end FROM date_params)
	) q
	WHERE row_number = 1
)

SELECT
	tmx_data.leadid,
	tmx_data.campaign,
	tmx_data.email,
	tmx_data.firstname,
	tmx_data.lastname,
	tmx_data.leadprovidername,
	tmx_data.loanamt,
	tmx_data.loandate,
	tmx_data.loannum,
	tmx_data.loantype,
	tmx_data.phone,
	tmx_data.state,
	tmx_data.subid,
	tmx_data.data_tz,
	tmx_data.file_name,
	tmx_data.data_date,
	tmx_data.request_date,

	att.created_at				AS att_dt,
	att.campaign_id				AS att_campaign_id,
	dim_campaign.name			AS att_campaign,
	att.error					AS att_error,
	att.timeout					AS att_timeout,
	att.duped					AS att_duped,
	att.negotiated				AS att_negotiated,
	att.approved				AS att_approved,
	att.price					AS att_price,

	cnv.price					AS cnv_price,
	cnv.price_adjustment		AS cnv_price_adjustment,
	cnv.payout					AS cnv_payout,

	app.id						AS app_id,
	app.original_application_id AS app_id_init,
	app.uuid					AS app_uuid,
	app.created_at				AS app_dt,
	app.data_state				AS app_state,
	-- app.affiliate_id,
	dim_affiliate.name			AS aff_name,
	  dim_affiliate.private		AS aff_private,
	  dim_affiliate.public		AS aff_public,
	-- app.tracking_code_id,
	  dim_tracking_code.private	AS trk_private,
	  dim_tracking_code.public	AS trk_public,
	app.ping_tree_id,
	  dim_ping_tree.name		AS pt_name,
	  dim_ping_tree.vertical_id	AS vertical_id,
	-- app.engagement_payout_rule
	  tr_eng.tier_number		AS tr_engagement_tier,
	  tr_eng.name				AS tr_engagement,
	  tr_camp.name				AS tr_campaign

FROM tmx_data
	FULL OUTER JOIN att ON att.response__referal_id = tmx_data.leadid
	LEFT JOIN app ON app.id = att.application_id
	LEFT JOIN cnv ON cnv.application_id = att.application_id AND cnv.campaign_id = att.campaign_id

	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree								ON dim_ping_tree.id = app.ping_tree_id
	LEFT JOIN dois_prod_curated_parquet.dim_tracking_code							ON dim_tracking_code.id = app.tracking_code_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate								ON dim_affiliate.id = app.affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_campaign								ON dim_campaign.id = att.campaign_id

	LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule
	LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
	LEFT JOIN traffic_router_prod_processed_iceberg.campaign tr_camp				ON tr_camp.campaign_id = tr_eng.campaign_id
