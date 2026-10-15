/* debt_attempt_details - v0.0.12 - 2025-06-17
 *  Cesar Sanchez
 *  ENG-25475 - Comprehensive Debt Dashboard
 */
WITH
prule AS (
	SELECT *
	FROM (
		SELECT
			id,
			campaign_id,
			type,
			rate_type,
			rate,
			has_fund_settings,
			fund_rate_type,
			fund_rate,
			status,
			ROW_NUMBER() OVER(PARTITION BY campaign_id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_curated_parquet.dim_campaign_payout_rule
	) q
	WHERE row_number = 1
),
cpg AS (
	/* using this to filter attempts and as a LUT */
	SELECT
		dim_campaign.id					AS campaign_id,
		dim_campaign.name				AS campaign,
		dim_campaign.threshold			AS threshold,
		dim_campaign.tier_threshold		AS tier_threshold,
		dim_partner.id					AS partner_id,
		dim_partner.name				AS partner,
		dim_integration.id				AS integration_id,
		dim_integration.name			AS integration,
		dim_integration.vertical_id		AS integration_vertical,

		prule.type AS pay_rule,
		prule.has_fund_settings,
		prule.rate_type,
		prule.fund_rate_type
	FROM
		dois_prod_curated_parquet.dim_campaign
		JOIN dois_prod_curated_parquet.dim_integration ON (dim_integration.id = dim_campaign.integration_id)
		LEFT JOIN dois_prod_curated_parquet.dim_partner ON (dim_partner.id = dim_campaign.partner_id)
		LEFT JOIN prule	ON (prule.campaign_id = dim_campaign.id)
	WHERE
		dim_integration.vertical_id IN (7, 22) /* debt, call center */
),
aff AS (
	SELECT *
	FROM (
		SELECT
			dim_affiliate.id,
			dim_affiliate.name,
			dim_affiliate.client_id,
			dim_client.name AS client,
			dim_affiliate.status_name,
			ROW_NUMBER() OVER(PARTITION BY dim_affiliate.id ORDER BY dim_affiliate.updated_at DESC) AS row_number
		FROM
			dois_prod_curated_parquet.dim_affiliate
			LEFT JOIN dois_prod_curated_parquet.dim_client ON dim_client.id = dim_affiliate.client_id
	) q
	WHERE row_number = 1
),
att AS (
	SELECT
		-- id,
		application_id,
		created_at,
		partner_id,
		campaign_id,
		sequence_number,
		-- tier_id,
		negotiated,
		approved,
		price
	FROM
		dois_prod_curated_parquet.fact_attempt
	WHERE
		(
			(
				NOW() > TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
				AND date >= date_add('day', -120, CURRENT_DATE)
				AND date < CURRENT_DATE
			) OR (
				NOW() <= TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
				AND date >= date(date_trunc('month', date_add('day', -240, date_trunc('hour', NOW()))))
			)
		)
		AND timezone = 'US_Pacific'
		AND campaign_id IN (SELECT campaign_id FROM cpg)
),
cnv_disp AS (
	SELECT conversion_id, result_name, status_name
	FROM dois_prod_curated_parquet.dim_conversion_disposition
	WHERE
		(
			(
				NOW() > TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
				AND created_at >= date_add('day', -120, NOW())
			) OR (
				NOW() <= TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
				AND created_at
					>= date_trunc('month', date_add('day', -240, date_trunc('hour', NOW())))
			)
		)
),
cnv AS (
	SELECT
		c.application_id,
		c.campaign_id,
		c.price,
		c.price_adjustment,
		c.payout,
		c.status,
		c.redirect_status,
		c.created_at,
		c.funded_at,
		c.year, c.month,

		/* boost index is 1 for the first conversion, 2 for the second... easier than handling the boosted flag later */
		ROW_NUMBER() OVER(
			PARTITION BY application_id
			ORDER BY c.id
			) AS boost_idx,

		cnv_disp.status_name IS NOT NULL	AS has_disp,
		cnv_disp.result_name				AS disp_result
		-- cnv_disp.status_name				AS disp_status
	FROM
		(
			SELECT
				id,
				application_id,
				campaign_id,
				price,
				price_adjustment,
				payout,
				status,
				redirect_status,
				created_at,
				funded_at,
				boosted,
				year, month,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) as row_number
			FROM
				dois_prod_processed_parquet.conversion
			WHERE
				(
					(
						NOW() > TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_add('day', -120, NOW())
					) OR (
						NOW() <= TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
						AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
							>= date_trunc('month', date_add('day', -240, date_trunc('hour', NOW())))
					)
				)
				AND test = FALSE
	) c
		LEFT JOIN cnv_disp	ON (c.id = cnv_disp.conversion_id)
	WHERE
		c.row_number = 1
),
app AS (
	SELECT
		q.*,
		ROW_NUMBER() OVER(PARTITION BY q.original_application_id ORDER BY q.created_at, q.id ASC) AS ith_app
	FROM (
		/* using this to find the first instance of a lead for retry bids */
		SELECT
			uuid,
			id,
			request_id,
			applicant_id,
			site_id,
			affiliate_id,
			tracking_code_id,
			vertical_id,
			deduplication_hash,
			created_at,
			ping_tree_id,
			COALESCE(
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS array(map<varchar, JSON>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				id
			) AS original_application_id,
			flags_dupes_last_1d,

			/* demo */
			data_email,
			data_state,
			--
			data_phone,
			data_user_agent,
			data_bank_aba,
			flags_bank_aba_valid,
			data_client_application_lookup_context,
			--
			data_net_monthly_income AS data_NMI,
			data_requested_loan_amount AS data_RLA,
			data_client_reference_id_3,

			/* soft pull data */
			data_has_unsecured_revolving,
			data_unsecured_revolving_open_count,
			data_unsecured_revolving_balance,
			data_total_unsecured_revolving_balance,
			data_has_credit_card,
			data_credit_card_balance,
			data_total_credit_card_balance,
			data_has_vehicle_loan,
			data_vehicle_loan_balance,
			data_vantage_score,
			data_vantage_score_rating,
			data_thin_credit_file,
			
			/*
			data_credit_score_name,
			data_home_owner,
			data_debt_amount,
			data_fraud_detector_context_anura_score,
			data_has_unsecured_revolving,
			data_employed,
			data_employer_name,
			data_loan_reason_name,
			data_income_type_name,
			data_job_title,
			data_months_at_bank,
			data_months_at_address,
			data_months_at_employer,
			data_pay_frequency,
			flags_dupes_last_1d,
			flags_email_valid,
			flags_email_verified,
			flags_phone_valid,
			flags_phone_verified,
			data_vehicle_paid_off,
			data_bank_account_type_name,
			data_direct_deposit,
			*/
			
			-- year, month,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -120, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -240, date_trunc('hour', NOW())))
				)
			)
			AND id IN (SELECT application_id FROM att)
	) q
	WHERE row_number = 1
),
nav as (
	SELECT
		*
	FROM (
		/* Adapted from George's query */
		SELECT
			json_extract_scalar(request.payload, '$.id')									AS application_uuid,
			request.created_at																AS funded_postback_date,
			request.id																		AS request_id,
			request.route_name,
			-- request.payload,
			client.name																		AS client,
			-- client.api_key																AS client_api_key,
			CAST(json_extract_scalar(request.payload, '$.price') AS DECIMAL(16,2))			AS funded_price,
			json_extract_scalar(request.payload, '$.enrolled_debt_amt')						AS enrolled_debt_amt,
			json_extract_scalar(request.payload, '$.tags.call_center_id')					AS partner,
			-- json_extract_scalar(response.payload, '$.code')								AS response_code,
			-- json_extract_scalar(response.payload, '$.message')							AS response_message,
			ROW_NUMBER() OVER (PARTITION BY json_extract_scalar(request.payload, '$.id') ORDER BY request.updated_at DESC) AS row_number
		FROM dois_prod_processed_parquet.request request
			LEFT JOIN dois_prod_curated_parquet.dim_client AS client ON client.id = request.client_id
			/*LEFT JOIN (
				select *
				from (
					select resp.payload, resp.request_id, ROW_NUMBER() OVER (PARTITION BY resp.id ORDER BY resp.updated_at DESC) as row_number
					from dois_prod_processed_parquet.response resp
					where
						(DATE_PARSE(CONCAT( resp.year, '-', LPAD(resp.month, 2, '0'), '-', LPAD( resp.day, 2, '0'), ' ', LPAD( resp.hour, 2, '0')), '%Y-%m-%d %H')
							BETWEEN DATE_ADD('day', -120, current_timestamp AT TIME ZONE 'America/Los_Angeles') 
								AND current_timestamp AT TIME ZONE 'America/Los_Angeles')
					) as subqry
				where
					subqry.row_number = 1
			) as response on response.request_id = request.id*/
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -120, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-12-11 14:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -240, date_trunc('hour', NOW())))
				)
			)
			AND client.name = 'navtivo'
	) q
	WHERE row_number = 1
)
SELECT
	app.original_application_id,
	app.ith_app,
	app.uuid				AS dois_uuid,
	app.request_id,
	app.applicant_id,
	app.site_id,
	app.affiliate_id,
	  aff.name				AS affiliate,
	  aff.client_id			AS client_id,
	  aff.client			AS client,
	app.tracking_code_id,
	  dim_tracking_code.private	AS trk_private,
	  dim_tracking_code.public	AS trk_public,
	app.ping_tree_id,
	  dim_ping_tree.name	AS ping_tree,
	COALESCE(app.vertical_id, dim_ping_tree.vertical_id) AS vertical_id,
	-- app.deduplication_hash,
	app.created_at			AS app_dt,
	app.flags_dupes_last_1d,

	/* demo */
	lower(app.data_email)				AS data_email,
	app.data_state,
	app.data_phone,
	app.data_user_agent,
	app.data_bank_aba,
	app.flags_bank_aba_valid,
	app.data_client_application_lookup_context,
	CAST(app.data_NMI AS DECIMAL(16,2)) AS data_NMI,
	CAST(app.data_RLA AS DECIMAL(16,2)) AS data_RLA,
	app.data_client_reference_id_3,

	/* soft pull data */
	app.data_has_unsecured_revolving,
	app.data_unsecured_revolving_open_count,
	app.data_unsecured_revolving_balance,
	app.data_total_unsecured_revolving_balance,
	app.data_has_credit_card,
	app.data_credit_card_balance,
	app.data_total_credit_card_balance,
	app.data_has_vehicle_loan,
	app.data_vehicle_loan_balance,
	app.data_vantage_score,
	app.data_vantage_score_rating,
	app.data_thin_credit_file,

	att.application_id,
	att.created_at			AS att_dt,
	att.partner_id,
	att.campaign_id,
	att.sequence_number,
	-- att.tier_id			AS att_tier_id,
	-- dim_tier.name		AS att_tier,
	att.negotiated			AS att_negotiated,
	att.approved			AS att_approved,
	att.price				AS att_price,

	cpg.campaign,
	cpg.partner,
	cpg.integration,
	cpg.integration_vertical,
	cpg.threshold,
	cpg.tier_threshold,
	cpg.pay_rule,
	cpg.has_fund_settings,
	cpg.rate_type,
	cpg.fund_rate_type,

	/*cnvf.status					AS cnvf_status,		-- 4:completed, 5:approved
	cnvf.redirect_status			AS cnvf_rdr_status,	-- 1:pending, 4:completed
	cnvf.created_at					AS cnvf_created_at,
	cnvf.funded_at					AS cnvf_funded_at,
	cnvf.price						AS cnvf_price,
	cnvf.price_adjustment			AS cnvf_price_adj,
	cnvf.payout						AS cnvf_payout,
	cnvf.boost_idx					AS cnvf_boost_idx,*/

	-- cnv.id						AS conversion_id,
	cnv.status						AS cnv_status,		-- 4:completed, 5:approved
	cnv.redirect_status				AS cnv_rdr_status,	-- 1:pending, 4:completed
	cnv.created_at					AS cnv_created_at,
	cnv.funded_at					AS cnv_funded_at,
	cnv.price						AS cnv_price,
	cnv.price_adjustment			AS cnv_price_adj,
	cnv.payout						AS cnv_payout,
	cnv.boost_idx					AS cnv_boost_idx,
	cnv.has_disp,
	cnv.disp_result,

	/* navtivo specifics */
	nav.route_name					AS nav_route_name,
	nav.client						AS nav_client,
	nav.funded_price				AS nav_funded_price,
	nav.enrolled_debt_amt			AS nav_enrolled_debt_amt,
	nav.partner						AS nav_call_center_partner,
	CASE
		WHEN cpg.partner_id = 371 /* Navtivo */
			THEN CASE
				WHEN nav.partner LIKE '%Simple%'			THEN nav.funded_price / 0.03
				WHEN nav.partner LIKE '%Fitz%'				THEN nav.funded_price / 0.03
				WHEN nav.partner LIKE '%Greenwise%'			THEN nav.funded_price / 0.03
				WHEN nav.partner LIKE '%Century%'			THEN nav.funded_price / 0.04
				WHEN nav.partner LIKE '%Upside%'			THEN nav.funded_price / 0.03
				WHEN nav.partner LIKE '%Brite%'				THEN nav.funded_price / 0.03
				ELSE 0 
				END
		WHEN cpg.partner_id = 225 /* Simple Debt Solutions */
			THEN cnv.price / 0.03
		ELSE 0
		END							AS enrolled_debt,

	ROW_NUMBER() OVER(PARTITION BY app.original_application_id ORDER BY att.created_at DESC) as ith_attempt
FROM
	att
	LEFT JOIN app	ON (att.application_id = app.id)
	LEFT JOIN cnv	ON (att.application_id = cnv.application_id AND att.campaign_id = cnv.campaign_id)
	LEFT JOIN cpg	ON (att.campaign_id = cpg.campaign_id)
	LEFT JOIN nav	ON (nav.application_uuid = app.uuid)
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree		ON (dim_ping_tree.id = app.ping_tree_id)
	LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON (dim_tracking_code.id = app.tracking_code_id)
	LEFT JOIN aff	ON (app.affiliate_id = aff.id)