/* new_funded_summary - v1.0.0
*	Cesar
*	2025-11-10
*/

WITH
aff_meta AS (
	SELECT
		a.id,
		a.private,
		a.public,
		a.name,
		a.tier,
		a.status,
		a.client_id,
		REGEXP_LIKE(m.manager, '(?i)art barov|adam shapira|james yum|george beridze|michael elias') AS is_ppc,
		m.manager
	FROM dois_prod_curated_parquet.dim_affiliate a
		LEFT JOIN (
			SELECT
				CAST(affiliate_id AS VARCHAR) AS aff_private_id,
				CONCAT(amd.first_name, ' ', amd.last_name) AS manager
			FROM
				traffic_router_prod_curated_iceberg.epcvip_account_managers amd
				JOIN traffic_router_prod_curated_iceberg.affiliates afd on amd.id = afd.manager_id
		) m ON m.aff_private_id = a.private
),
WITH
prule_timeline AS (
	WITH
	prule AS (
		SELECT
			q.*,
			ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at ASC) AS row_number
		FROM (
			SELECT
				id,
				campaign_id,
				date_trunc('second', created_at) AS created_at,
				type_name,
				rate,
				rate_type,
				COALESCE(has_fund_settings, FALSE) AS has_fund_settings,
				fund_rate,
				fund_rate_type,
				
				updated_at,
				(
					rate IS DISTINCT FROM LAG(rate) OVER chron
					OR rate_type IS DISTINCT FROM LAG(rate_type) OVER chron
					OR fund_rate IS DISTINCT FROM LAG(fund_rate) OVER chron
					OR fund_rate_type IS DISTINCT FROM LAG(fund_rate_type) OVER chron
				) AS changed
			FROM
				dois_prod_processed_parquet.campaign_payout_rule
			WINDOW chron AS (PARTITION BY id ORDER BY updated_at ASC)
		) q
		WHERE changed != FALSE
	),
	mrg AS (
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
	),
	kate_table AS (
		SELECT
			partner_id, integration_vertical_id, payout_type,
			
			manager,
			client_relations_buyer_type,
			partner_type,
			
			if(payout_type = 'cpl',
				if((cpl_lqf_rate_2_qualified + cpf_lqf_rate_2_qualified) > 0, 'disposition upload', NULL),
				cpf_data_ingestion_method
			) AS data_ingestion_method,
			
			cf_rate_qualified                                                               AS can_monetized_rate,
			if(payout_type = 'cpl', cpl_lqf_rate_2_qualified, cpf_lqf_rate_2_qualified)     AS can_funded_rate,
			if(payout_type = 'cpl', cpl_lqf_rate_1_qualified, cpf_lqf_rate_1_qualified)     AS can_strict_funded_rate,
			
			importance_for_lead_quality
		FROM
			innovation_test.partner_payout_integration_fund_rate_labels
	)

	SELECT
		dim_campaign.partner_id,
		dim_integration.vertical_id AS cpg_vertical,
		
		mrg.*,

		
		k.manager,
		k.client_relations_buyer_type,
		k.partner_type,
		k.data_ingestion_method,
		k.can_monetized_rate,
		k.can_funded_rate,
		k.can_strict_funded_rate,
		k.importance_for_lead_quality,

		dim_campaign.name
	FROM mrg
		LEFT JOIN dois_prod_curated_parquet.dim_campaign ON dim_campaign.id = mrg.campaign_id
		LEFT JOIN dois_prod_curated_parquet.dim_integration ON dim_integration.id = dim_campaign.integration_id
		LEFT JOIN kate_table k ON k.partner_id = dim_campaign.partner_id
								AND k.integration_vertical_id = dim_integration.vertical_id
								AND k.payout_type = mrg.type_name
	ORDER BY partner_id, campaign_id, dt_start, type_name
),
tcb AS (
	SELECT
		application_id,
		campaign_id,
		ARBITRARY(COALESCE(original_campaign_id, campaign_id)) AS original_campaign_id -- there should only be one, but just in case...
	FROM (
		SELECT
			application_id,
			campaign_id,
			original_application_id,
			original_campaign_id,
			ROW_NUMBER() OVER(PARTITION BY uuid ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.tier_campaign_buffer
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
	GROUP BY 1,2
),
cnv AS (
	SELECT
		q.*,
		FIRST_VALUE(q.campaign_id)	OVER (PARTITION BY q.application_id ORDER BY q.created_at ASC) AS cpg_first_sold_to,
		COALESCE(tcb.original_campaign_id, q.campaign_id) AS original_campaign_id
	FROM (
		SELECT
			cv.created_at,
			cv.redirected_at,
			cv.funded_at,
			cv.funded_cutoff_at,
			cv.id,
			cv.application_id,
			cv.vertical_id,
			cv.campaign_id,
			cv.ping_tree_id,
			cv.affiliate_id,
			cv.client_payout_rule_id,
			cv.campaign_payout_rule_id,
			CAST(cv.price AS DECIMAL(10,2))						AS price,
			CAST(cv.price_adjustment AS DECIMAL(10,2))			AS price_adjustment,
			CAST(cv.payout AS DECIMAL(10,2))					AS payout,
			cv.response_time,
			json_extract_scalar(cv.tags, '$.data.portfolio_id')	AS portfolio,
			json_extract_scalar(cv.tags, '$.data.store_id')		AS store,
			cv.status_name,
			if(cv.evaluate_redirect = true, cv.redirect_status_name, 'not_evaluated') AS redirect_status_name,
			redirect_url,
			fallback_redirect_url,
			cv.boosted,
			cv.test,
			row_number() OVER (PARTITION BY cv.id ORDER BY cv.updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion cv
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
		LEFT JOIN tcb ON tcb.application_id = q.application_id AND tcb.campaign_id = q.campaign_id
	WHERE row_number = 1
),
/*
tr_log AS (
	SELECT
		-- engagement_id,
		-- aquisition_id,
		router_log_id,
		tier_number
		-- affiliate_id,
	FROM
		traffic_router_prod_processed_iceberg.router_log
	WHERE
		(
			(
				NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
				AND creation_ts
					>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
				AND creation_ts
					>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
),
*/
disp AS (
	SELECT *
	FROM (
		SELECT
			conversion_id,
			status,
			result,
			COALESCE(result = 2, FALSE) AS is_funded,
			json_extract_scalar(data, '$.raw.lender_redirect') AS redirected,
			data,
			updated_at,
			CASE
				WHEN json_extract_scalar(data, '$.raw.lender_result_reason_string') = 'Auto-Withdraw' THEN 'Auto Withdraw'
				WHEN json_extract_scalar(data, '$.raw.lender_result_reason_string') = 'MinimumIncomeNotMetÂ' THEN 'Minimum Income Not Met'
				ELSE json_extract_scalar(data, '$.raw.lender_result_reason_string')
				END AS lender_result_reason,
			created_at,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion_disposition
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
app AS (
	SELECT *
	FROM (
		SELECT
			created_at,
			status_name,
			test,
			id,
			uuid,
			request_id,
			applicant_id,
			vertical_id,
			ping_tree_id,
			traffic_source_id,
			affiliate_id,
			tracking_code_id,
			data_client_click_id,

			cast(flags_min_price as decimal(8,2))				AS min_price,
			site_id,

			flags_dupes_last_7d,
			data_fraud_detector_context_anura_fqcn IS NOT NULL	AS has_anura,
			data_fraud_detector_context_anura_source			AS anura_source,
			data_fraud_detector_context_anura_score				AS anura_score,
			data_fraud_detector_context_anura_flags_rule_sets	AS anura_flags_rule_sets,
			flags_ping_tree_processor_version					AS pt_processor_version,
			flags_ping_tree_processor_weight					AS pt_processor_weight,

			/* lookup info */
			json_extract_scalar(data_client_application_lookup_context, '$[0]') AS client_application_lookup_context,
			flags_ping_tree_lookup_processor_successful_lookup_service_id		AS ptlp_successful_lookup_service_id,
			flags_ping_tree_lookup_processor_model_version						AS ptlp_model_version,
			flags_ping_tree_lookup_processor_status_name						AS ptlp_status_name,

			/* demographics */
			data_first_name,
			data_last_name,
			date(data_dob) AS data_dob,
			data_phone,
			data_email,
			data_state,
			data_net_monthly_income,
			data_requested_loan_amount,
			data_client_reference_id_3,
			data_client_advertising_platform,
			data_client_advertising_platform_click_id,
			data_client_external_id,
			data_bank_account_type,
			data_credit_score,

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

			-- TRY(from_base(element_at(split(data_client_click_id, '~'), 1), 10))	AS private_tracking_code,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
			COALESCE(
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS array(map<varchar, json>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				id
			) AS original_application_id,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized a
			/*INNER JOIN (
				SELECT DISTINCT date_trunc('hour', created_at) dt FROM cnv
			) sieve ON (
					a.year =	date_format(sieve.dt, '%Y') AND
					a.month =	date_format(sieve.dt, '%m') AND
					a.day =		date_format(sieve.dt, '%d') AND
					a.hour =	date_format(sieve.dt, '%H')
				)*/
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND id IN (SELECT application_id FROM cnv)
			AND test = FALSE
	) q
	WHERE row_number = 1
),
res AS (
	SELECT *
	FROM (
		SELECT
			request_id,
			response_time,
			response_headers,
			row_number() over (partition by request_id order by updated_at desc) AS row_number
		FROM
			dois_prod_processed_parquet.response
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -32, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-10-30 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_trunc('month', date_add('day', -90, NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND request_id IN (SELECT request_id FROM app)
	) q
	WHERE row_number = 1
)
SELECT
	app.created_at					AS app_dt,
	app.status_name					AS app_status,
	app.test						AS test,
	cnv.test						AS cnv_test,
	app.id							AS app_id,
	app.uuid						AS app_uuid,
	app.original_application_id		AS app_id_original,
	app.data_client_click_id		AS app_client_click_id,
	app.router_log_id				AS app_router_log_id,
	app.engagement_payout_rule		AS app_engagement_payout_rule,
	  tr_eng.tier_number			AS tr_engagement_tier,
	  tr_eng.name					AS tr_engagement,
	  tr_camp.name					AS tr_campaign,
	app.applicant_id,
	app.traffic_source_id,
	app.affiliate_id,
	  dim_affiliate.name			AS affiliate,
	  dim_affiliate.public			AS aff_public,
	  dim_affiliate.private			AS aff_private,
	  dim_affiliate.client_id,
	  dim_affiliate.tier			AS aff_tier_id, /* 1 = default, 2 = vip-20 */
	  dim_affiliate.is_ppc			AS aff_is_ppc,
	  dim_affiliate.manager			AS aff_manager,
	app.tracking_code_id,
	  dim_tracking_code.public		AS trk_public,
	  dim_tracking_code.private		AS trk_private,
	app.min_price					AS app_min_price,
	cnv.vertical_id					AS cnv_vertical_id,
	  dim_integration.vertical_id	AS cnv_cpg_vertical_id,
	cnv.ping_tree_id,
	  dim_ping_tree.name			AS ping_tree,
	cnv.client_payout_rule_id,
	cnv.campaign_payout_rule_id,
	  dim_site.domain				AS app_site_domain,
	app.flags_dupes_last_7d,
	app.has_anura,
	app.anura_source,
	app.anura_score,
	app.anura_flags_rule_sets,
	app.pt_processor_version,
	app.pt_processor_weight,
	app.client_application_lookup_context,
	app.ptlp_successful_lookup_service_id,
	app.ptlp_model_version,
	app.ptlp_status_name,
	app.data_first_name,
	app.data_last_name,
	app.data_dob,
	app.data_phone,
	app.data_email,
	app.data_state,
	app.data_net_monthly_income		AS data_NMI,
	app.data_requested_loan_amount	AS data_RLA,
	app.data_client_reference_id_3,
	app.data_client_advertising_platform,
	app.data_client_advertising_platform_click_id,
	app.data_client_external_id,
	app.data_bank_account_type,		/* 1: checking, 2: savings */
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

	res.request_id,
	res.response_time,
	regexp_extract(replace(json_extract_scalar(res.response_headers, '$.server[0]'), 'DOIS ', ''), '(v.*)') as dois_version,

	cnv.created_at					AS cnv_created_at,
	cnv.redirected_at				AS cnv_redirected_at,
	cnv.funded_at					AS cnv_funded_at,
	cnv.funded_cutoff_at			AS cnv_funded_cutoff_at,
	cnv.id							AS cnv_id,
	cnv.application_id				AS cnv_application_id,
	cnv.portfolio					AS cnv_portfolio,
	cnv.store						AS cnv_store,
	cnv.campaign_id					AS cnv_campaign_id,
	  dim_partner.id				AS cnv_partner_id,
	  dim_partner.name				AS cnv_partner,
	  dim_integration.name			AS cnv_integration,
	  dim_campaign.name				AS cnv_campaign,
	TRY(CAST(dim_campaign.tier_threshold AS decimal(8,2)))	AS cpg_tier_threshold,
	TRY(CAST(dim_campaign.threshold AS decimal(8,2)))		AS cpg_threshold,
	TRY(CAST(dim_campaign.aggregator AS INTEGER))			AS cpg_aggregator,
	TRY(CAST(dim_campaign.negotiable AS INTEGER))			AS cpg_negotiable,

	cnv.redirect_url,
	cnv.fallback_redirect_url,

	prl.id						AS prl_id,
	prl.type_name				AS prl_type_name,
	prl.rate					AS prl_rate,
	prl.rate_type				AS prl_rate_type,
	prl.has_fund_settings		AS prl_has_fund_settings,
	prl.fund_rate				AS prl_fund_rate,
	prl.fund_rate_type			AS prl_fund_rate_type,

	cnv.price,
	cnv.price_adjustment,
	cnv.payout,
	cnv.response_time			AS cnv_response_time,
	cnv.status_name				AS cnv_status,
	cnv.redirect_status_name	AS cnv_redirect_status,
	cnv.boosted,
	COUNT(cnv.price) OVER(PARTITION BY app.id)												AS sold_n_times,
	ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.boosted DESC, cnv.created_at ASC)	AS boost_idx,
	ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.created_at ASC, cnv.id ASC)			AS ith_cnv,
	cnv.cpg_first_sold_to		AS cnv_first_sold_cpg_id,		-- first campaign to buy this lead
	  dim_cpg_first.name		AS cnv_first_sold_cpg,
	  dim_cpg_first.partner_id	AS cnv_first_sold_partner_id,
	  dim_par_first.name		AS cnv_first_sold_partner,
	cnv.original_campaign_id	AS cnv_original_campaign_id,	-- identifies top tier campaign for price reject cases/
	  dim_cpg_TT.name			AS cnv_original_campaign,
	TRY(CAST(dim_cpg_TT.tier_threshold AS decimal(8,2)))	AS cnv_original_cpg_tier_threshold,
	TRY(CAST(dim_cpg_TT.threshold AS decimal(8,2)))			AS cnv_original_cpg_threshold,

	disp.updated_at				AS disp_dt,
	disp.status					AS disp_status,
	disp.result					AS disp_result,
	disp.is_funded				AS disp_is_funded,
	disp.redirected				AS disp_redirected,
	disp.data					AS disp_data,
	disp.lender_result_reason	AS disp_result_reason
FROM
	cnv
	LEFT JOIN app		ON (app.id = cnv.application_id)
	LEFT JOIN disp		ON (disp.conversion_id = cnv.id)
	LEFT JOIN res		ON (res.request_id = app.request_id)
	LEFT JOIN prule_timeline prl									ON (prl.id = cnv.campaign_payout_rule_id
																		AND prl.dt_start <= cnv.created_at
																		AND COALESCE(cnv.created_at < prl.dt_end, TRUE))

	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree				ON (dim_ping_tree.id = cnv.ping_tree_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign				ON (dim_campaign.id = cnv.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign dim_cpg_first	ON (dim_cpg_first.id = cnv.cpg_first_sold_to)
	LEFT JOIN dois_prod_curated_parquet.dim_partner dim_par_first	ON (dim_par_first.id = dim_cpg_first.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign dim_cpg_TT		ON (dim_cpg_TT.id = cnv.original_campaign_id)
	LEFT JOIN aff_meta dim_affiliate								ON (dim_affiliate.id = app.affiliate_id)
	LEFT JOIN dois_prod_curated_parquet.dim_tracking_code			ON (dim_tracking_code.id = app.tracking_code_id)
	LEFT JOIN dois_prod_curated_parquet.dim_integration				ON (dim_integration.id = dim_campaign.integration_id)
	LEFT JOIN dois_prod_curated_parquet.dim_partner					ON (dim_partner.id = dim_campaign.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_site					ON (dim_site.id = app.site_id)

	LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule
	LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
	LEFT JOIN traffic_router_prod_processed_iceberg.campaign tr_camp				ON tr_camp.campaign_id = tr_eng.campaign_id