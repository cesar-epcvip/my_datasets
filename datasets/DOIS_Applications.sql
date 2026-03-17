/* DOIS Applications - v0.0.5
*	@Author: Cesar
*	@Updated: 2026-03-16
*	Intended as a replacement for 'DOIS Data from App_Normalized' dataset
*/

WITH
options AS (
	SELECT NOW() < TIMESTAMP '2026-03-16 17:30:00 US/Pacific' AS backfill
),
date_params AS (
	SELECT
		-- date_format(TIMESTAMP '2026-03-04 00:00:00 US/Pacific' AT TIME ZONE 'UTC', '%Y-%m-%d %H') AS st,
		-- date_format(TIMESTAMP '2026-03-04 23:59:59 US/Pacific' AT TIME ZONE 'UTC', '%Y-%m-%d %H') AS ed

		-- original dataset pulls app_dt >= date_trunc('day', date_add('day', -31, now()))
		
		IF ((SELECT backfill FROM options),
			date_format(date_add('day',   -21, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H'),
			date_format(date_add('hour',   -3, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H')
		) AS st,

		IF ((SELECT backfill FROM options),
			date_format(date_add('hour',   -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H'),
			date_format(date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC', '%Y-%m-%d %H')
		) AS ed
),

app__cnv AS (
	-- this segment includes all applications in daterange, including their conversions
	WITH
	app AS (
		SELECT
			app_id,
			app_uuid,
			app_dt,
			dois_applicant_id,
			app_status,
			TRY(from_base(element_at(data_client_click_id, 1), 10))	AS private_tracking_code,
			TRY(from_base(element_at(data_client_click_id, 2), 16)) AS router_log_id,
			TRY(from_base(element_at(data_client_click_id, 3), 10))	AS engagement_payout_rule,
			original_application_id,
			ping_tree_id,
			affiliate_id,
			tracking_code_id,
			data_user_agent,
			data_job_title,
			site_id,
			min_price,
			keywords,
			data_NMI,
			data_RLA,
			data_client_reference_id,
			data_client_reference_id_2,
			data_client_reference_id_3,
			data_client_advertising_platform,
			data_client_advertising_platform_click_id,
			data_client_affiliate_campaign_id,
			data_dob,
			data_email,
			data_phone,
			data_active_military,
			data_address1,
			data_city,
			data_state,
			data_postal_code,
			data_employed,
			data_employer_name,
			data_bank_account_type,
			data_bank_name,
			data_bank_aba,
			data_credit_score,
			data_home_owner,
			data_income_type,
			data_loan_reason,
			data_direct_deposit,
			data_months_at_bank,
			data_pay_frequency_name,
			data_credit_card_debt_amount,
			data_debt_amount,
			data_geo_ip_isp_name,
			app_part
		FROM (
			SELECT
				id				AS app_id,
				uuid			AS app_uuid,
				created_at		AS app_dt,
				applicant_id	AS dois_applicant_id,
				status			AS app_status,

				/*TRY(from_base(element_at(split(data_client_click_id, '~'), 1), 10))	AS private_tracking_code,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,*/
				split(data_client_click_id, '~') AS data_client_click_id,
				COALESCE(
					array_min(transform(
						CAST(json_extract(flags_previous_applications, '$') AS ARRAY(map<varchar, JSON>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)),
					id
				) AS original_application_id,

				ping_tree_id,
				affiliate_id,
				tracking_code_id,
				data_user_agent,
				data_job_title,
				site_id,
				
				cast(flags_min_price AS DECIMAL(10,2)) AS min_price,
				flags_keywords AS keywords,

				
				TRY(CAST(data_net_monthly_income AS DECIMAL(10,2)))			AS data_NMI,
				TRY(CAST(data_requested_loan_amount AS DECIMAL(10,2)))		AS data_RLA,
				
				data_client_reference_id,
				data_client_reference_id_2,
				data_client_reference_id_3,
				data_client_advertising_platform,
				data_client_advertising_platform_click_id,
				data_client_affiliate_campaign_id,

				TRY(date(data_dob)) AS data_dob,
				data_email,
				data_phone,
				data_active_military,
				data_address1,
				data_city,
				data_state,
				data_postal_code,
				TRY(data_employed = 'true')									AS data_employed,
				data_employer_name,
				TRY(from_base(data_bank_account_type, 10))					AS data_bank_account_type,
				data_bank_name,
				data_bank_aba,
				
				TRY(from_base(data_credit_score, 10))						AS data_credit_score,
				TRY(data_home_owner = 'true')								AS data_home_owner,
				TRY(from_base(data_income_type, 10))						AS data_income_type,
				TRY(from_base(data_loan_reason, 10))						AS data_loan_reason,
				data_direct_deposit,
				data_months_at_bank,
				data_pay_frequency_name,
				data_credit_card_debt_amount,
				data_debt_amount,
				data_geo_ip_isp_name,

				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H') app_part,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM dois_prod_processed_parquet.application_normalized
			WHERE
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) q
		WHERE row_number = 1
	),
	cnv AS (
		SELECT
			*,
			count(cnv_id) OVER (PARTITION BY q.application_id ORDER BY cnv_id asc) AS n_cnv,
			row_number() OVER (PARTITION BY q.application_id ORDER BY cnv_id asc) AS nth_cnv
		FROM (
			SELECT
				id				AS cnv_id,
				application_id,
				created_at		AS cnv_dt,
				funded_at		AS fnd_dt,
				status			AS cnv_status,
				partner_id,
				campaign_id,
				integration_vertical_id,
				client_payout_rule_id,
				campaign_payout_rule_id,
				-- tracking_code_id,
				-- affiliate_id,

				cast(price AS DECIMAL(10,2))				AS price,
				cast(price_adjustment AS DECIMAL(10,2))		AS price_adj,
				cast(payout AS DECIMAL(10,2))				AS payout,

				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H') cnv_part,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM dois_prod_processed_parquet.conversion
			WHERE
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
				AND test = false
		) q
		WHERE row_number = 1
	)
	
	SELECT
		app.app_part		AS part,
		'app__cnv'			AS "group",

		app.*,

		cnv.cnv_id,
		cnv.cnv_dt,
		cnv.fnd_dt,
		cnv.cnv_status,
		cnv.partner_id,
		cnv.campaign_id,
		cnv.integration_vertical_id,
		cnv.client_payout_rule_id,
		cnv.campaign_payout_rule_id,
		cnv.price,
		cnv.price_adj,
		cnv.payout,
		cnv.n_cnv,
		cnv.nth_cnv,
		cnv.cnv_part,

		CAST(1 AS tinyint)					AS app_ct,
		CAST(cnv_id IS NOT NULL AS tinyint)	AS cnv_ct
	FROM
		app
		LEFT JOIN cnv ON cnv.application_id = app.app_id
),

fnd__app AS (
	-- this segment includes all conversions that funded in daterange, including their app data
	-- double-counts where conv and conf_fnd coincide, so must dedup
	WITH
	cnv_fnd AS (
		SELECT
			q.*,
			NULL AS n_cnv,
			NULL AS nth_cnv
		FROM (
			SELECT
				id				AS cnv_id,
				application_id,
				created_at		AS cnv_dt,
				funded_at		AS fnd_dt,
				status			AS cnv_status,
				partner_id,
				campaign_id,
				integration_vertical_id,
				client_payout_rule_id,
				campaign_payout_rule_id,
				-- tracking_code_id,
				-- affiliate_id,

				cast(price AS DECIMAL(10,2))				AS price,
				cast(price_adjustment AS DECIMAL(10,2))		AS price_adj,
				cast(payout AS DECIMAL(10,2))				AS payout,

				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H') cnv_part,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM dois_prod_processed_parquet.conversion_funded
			WHERE
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
				AND created_at != funded_at
				AND test = false
		) q
		WHERE
			row_number = 1
	),
	app_fnd AS (
		SELECT
			app_id,
			app_uuid,
			app_dt,
			dois_applicant_id,
			app_status,
			TRY(from_base(element_at(data_client_click_id, 1), 10))	AS private_tracking_code,
			TRY(from_base(element_at(data_client_click_id, 2), 16)) AS router_log_id,
			TRY(from_base(element_at(data_client_click_id, 3), 10))	AS engagement_payout_rule,
			original_application_id,
			ping_tree_id,
			affiliate_id,
			tracking_code_id,
			data_user_agent,
			data_job_title,
			site_id,
			min_price,
			keywords,
			data_NMI,
			data_RLA,
			data_client_reference_id,
			data_client_reference_id_2,
			data_client_reference_id_3,
			data_client_advertising_platform,
			data_client_advertising_platform_click_id,
			data_client_affiliate_campaign_id,
			data_dob,
			data_email,
			data_phone,
			data_active_military,
			data_address1,
			data_city,
			data_state,
			data_postal_code,
			data_employed,
			data_employer_name,
			data_bank_account_type,
			data_bank_name,
			data_bank_aba,
			data_credit_score,
			data_home_owner,
			data_income_type,
			data_loan_reason,
			data_direct_deposit,
			data_months_at_bank,
			data_pay_frequency_name,
			data_credit_card_debt_amount,
			data_debt_amount,
			data_geo_ip_isp_name,
			app_part
		FROM (
			SELECT
				id				AS app_id,
				uuid			AS app_uuid,
				created_at		AS app_dt,
				applicant_id	AS dois_applicant_id,
				status			AS app_status,

				/*TRY(from_base(element_at(split(data_client_click_id, '~'), 1), 10))	AS private_tracking_code,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,*/
				split(data_client_click_id, '~') AS data_client_click_id,
				COALESCE(
					array_min(transform(
						CAST(json_extract(flags_previous_applications, '$') AS ARRAY(map<varchar, JSON>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)),
					id
				) AS original_application_id,

				ping_tree_id,
				affiliate_id,
				tracking_code_id,
				data_user_agent,
				data_job_title,
				site_id,
				
				cast(flags_min_price AS DECIMAL(10,2)) AS min_price,
				flags_keywords AS keywords,

				
				TRY(CAST(data_net_monthly_income AS DECIMAL(10,2)))			AS data_NMI,
				TRY(CAST(data_requested_loan_amount AS DECIMAL(10,2)))		AS data_RLA,
				
				data_client_reference_id,
				data_client_reference_id_2,
				data_client_reference_id_3,
				data_client_advertising_platform,
				data_client_advertising_platform_click_id,
				data_client_affiliate_campaign_id,

				TRY(date(data_dob)) AS data_dob,
				data_email,
				data_phone,
				data_active_military,
				data_address1,
				data_city,
				data_state,
				data_postal_code,
				TRY(data_employed = 'true')									AS data_employed,
				data_employer_name,
				TRY(from_base(data_bank_account_type, 10))					AS data_bank_account_type,
				data_bank_name,
				data_bank_aba,
				
				TRY(from_base(data_credit_score, 10))						AS data_credit_score,
				TRY(data_home_owner = 'true')								AS data_home_owner,
				TRY(from_base(data_income_type, 10))						AS data_income_type,
				TRY(from_base(data_loan_reason, 10))						AS data_loan_reason,
				data_direct_deposit,
				data_months_at_bank,
				data_pay_frequency_name,
				data_credit_card_debt_amount,
				data_debt_amount,
				data_geo_ip_isp_name,

				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H') app_part,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM dois_prod_processed_parquet.application_normalized
				JOIN (
					SELECT
						date_format(part, '%Y') yr,
						date_format(part, '%m') mo,
						date_format(part, '%d') dy,
						date_format(part, '%H') hr
					FROM (
						SELECT date_trunc('hour', cnv_dt) part FROM cnv_fnd GROUP BY 1
						UNION ALL
						SELECT date_add('hour', -1, date_trunc('hour', cnv_dt)) part FROM cnv_fnd GROUP BY 1
						UNION ALL
						SELECT date_add('hour', -2, date_trunc('hour', cnv_dt)) part FROM cnv_fnd GROUP BY 1
					) cc
					GROUP BY 1,2,3,4
				) app_sieve ON
					app_sieve.yr = application_normalized.year AND
					app_sieve.mo = application_normalized.month AND
					app_sieve.dy = application_normalized.day AND
					app_sieve.hr = application_normalized.hour
			WHERE
				status = 5	-- approved
				AND (
					(SELECT backfill = false FROM options)
					OR (
						year = '2025' AND month IN ('03', '04', '05', '06', '07', '08', '09', '10', '11', '12')
						OR
						year = '2026' AND month IN ('01', '02', '03')
					)
				)
		) q
		WHERE row_number = 1
	)

	SELECT
		cnv_fnd.cnv_part	AS part,
		'fnd__app'			AS "group",

		app_fnd.*,

		cnv_fnd.cnv_id,
		cnv_fnd.cnv_dt,
		cnv_fnd.fnd_dt,
		cnv_fnd.cnv_status,
		cnv_fnd.partner_id,
		cnv_fnd.campaign_id,
		cnv_fnd.integration_vertical_id,
		cnv_fnd.client_payout_rule_id,
		cnv_fnd.campaign_payout_rule_id,
		cnv_fnd.price,
		cnv_fnd.price_adj,
		cnv_fnd.payout,
		cnv_fnd.n_cnv,
		cnv_fnd.nth_cnv,
		cnv_fnd.cnv_part,

		CAST(0 AS tinyint)					AS app_ct,
		CAST(cnv_id IS NOT NULL AS tinyint)	AS cnv_ct
	FROM
		cnv_fnd
		LEFT JOIN app_fnd ON app_fnd.app_id = cnv_fnd.application_id
),

/* construct a payrule timeline */
prule_timeline AS (
	WITH
	prule AS (
		SELECT
			id,
			campaign_id,
			updated_at,
			created_at,
			type_name,
			rate,
			rate_type,

			COALESCE(has_fund_settings, FALSE) AS has_fund_settings,
			fund_rate,
			fund_rate_type,
			ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at ASC) AS row_number
		FROM
			dois_prod_processed_parquet.campaign_payout_rule
	)
	SELECT
		p1.id,
		p1.campaign_id,
		p1.type_name,
		p1.rate,
		p1.rate_type,
		p1.has_fund_settings,
		p1.fund_rate,
		p1.fund_rate_type,
		if(p1.row_number = 1, p1.created_at, p1.updated_at) AS dt_start,
		p2.updated_at AS dt_end
	FROM
		prule p1
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number - 1)
)

SELECT
	dat.*,

	dim_affiliate.name			AS affiliate,
	dim_affiliate.private		AS aff_private,
	dim_affiliate.public		AS aff_public,
	dim_affiliate.client_id		AS client_id,
	dim_ping_tree.vertical_id	AS vertical_id,
	dim_ping_tree.name			AS ping_tree,
	dim_partner.name			AS partner,
	dim_campaign.name			AS campaign,
	dim_campaign.threshold		AS threshold,
	dim_campaign.tier_threshold	AS tier_threshold,

	prl.type_name				AS cpg_payrule,
	
	tr_eng.tier_number			AS tr_engagement_tier,
	tr_eng.name					AS tr_engagement,
	tr_camp.name				AS tr_campaign
FROM
	(
		SELECT app__cnv.*
		FROM app__cnv

		UNION ALL
		SELECT fnd__app.*
		FROM fnd__app
			LEFT JOIN (SELECT DISTINCT cnv_id FROM app__cnv WHERE fnd_dt IS NOT NULL) already_counted
				ON already_counted.cnv_id = fnd__app.cnv_id
		WHERE already_counted.cnv_id IS NULL
	) dat
	LEFT JOIN prule_timeline prl						ON (prl.id = dat.campaign_payout_rule_id
															AND prl.dt_start <= dat.app_dt
															AND COALESCE(prl.dt_end > dat.app_dt, TRUE))
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree	ON (dim_ping_tree.id = dat.ping_tree_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign	ON (dim_campaign.id = dat.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_partner		ON (dim_partner.id = dat.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate	ON (dim_affiliate.id = dat.affiliate_id)
	LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON (tr_epr.engagement_payout_rule_id = dat.engagement_payout_rule)
	LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON (tr_eng.engagement_id = tr_epr.engagement_id)
	LEFT JOIN traffic_router_prod_processed_iceberg.campaign tr_camp				ON (tr_camp.campaign_id = tr_eng.campaign_id)
