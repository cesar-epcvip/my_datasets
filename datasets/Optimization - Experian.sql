/* funded_summary for Experian - v0.10.1 - 2025-09-10
	Cesar
	Changelog:
		2025-06-03 - added traffic_event data
		2025-06-10 - added is_ppc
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
/* construct a payrule timeline */
prule AS (
	SELECT
		id,
		campaign_id,
		updated_at,
		type_name,
		rate,
		rate_type,
		COALESCE(has_fund_settings, FALSE) AS has_fund_settings,
		fund_rate,
		fund_rate_type,
		ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at ASC) AS row_number
	FROM
		dois_prod_processed_parquet.campaign_payout_rule
),
prule_timeline AS (
	SELECT
		p1.id,
		p1.campaign_id,
		p1.type_name,
		p1.rate,
		p1.rate_type,
		p1.has_fund_settings,
		p1.fund_rate,
		p1.fund_rate_type,
		p1.updated_at AS dt_start,
		p2.updated_at AS dt_end
	FROM
		prule p1
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number - 1)
),
cnv AS (
	SELECT *
	FROM (
		SELECT
			cv.created_at,
			cv.id,
			cv.uuid,
			cv.application_id,
			cv.vertical_id,
			cv.campaign_id,
			cv.ping_tree_id,
			cv.affiliate_id,
			cv.state,
			cv.client_payout_rule_id,
			cv.campaign_payout_rule_id,
			cv.price,
			cv.price_adjustment,
			cv.payout,
			cv.response_time,
			json_extract_scalar(cv.tags, '$.data.portfolio_id')	AS portfolio,
			json_extract_scalar(cv.tags, '$.data.store_id')		AS store,
			cv.status_name,
			if(cv.evaluate_redirect = true, cv.redirect_status_name, 'not_evaluated') AS redirect_status_name,
			cv.boosted,
			row_number() over (partition by cv.id order by cv.updated_at desc) AS row_number
		FROM
			dois_prod_processed_parquet.conversion cv
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-10 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('month', -4, date_trunc('month', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND cv.partner_id = 239 /* experian */
	) q
	WHERE row_number = 1
),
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
			created_at,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion_disposition
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-10 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('month', -4, date_trunc('month', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
app AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			applicant_id,
			COALESCE(
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS ARRAY(map<varchar, varchar>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				id
			) AS original_application_id,
			created_at,
			test,
			status_name,
			
			-- use these to join w/ traffic event
			data_client_applicant_id		AS client_applicant_id,
			data_client_application_id		AS client_application_id,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,

			vertical_id,
			ping_tree_id,
			affiliate_id,
			tracking_code_id,
			cast(flags_min_price as decimal(8,2))				AS min_price,
			flags_dupes_last_7d,
			data_fraud_detector_context_anura_fqcn IS NOT NULL	AS has_anura,
			data_fraud_detector_context_anura_source			AS anura_source,
			data_fraud_detector_context_anura_score				AS anura_score,
			data_fraud_detector_context_anura_flags_rule_sets	AS anura_flags_rule_sets,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-10 12:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('month', -4, date_trunc('month', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND id IN (SELECT application_id FROM cnv)
	) q
	WHERE row_number = 1
),
te AS (
	SELECT
		router_log_id,
		source_member_id,
		source_transaction_id,

		SUM(COALESCE(IF(event IN ('CPC', 'LSLD', 'LFUND', 'DLSLD') AND tier_number IN (1),		gross_revenue, 0), 0))	AS revenue_T1,
		SUM(COALESCE(IF(event In ('CPC', 'LSLD', 'LFUND', 'DLSLD') AND tier_number IN (30, 31),	gross_revenue, 0), 0))	AS revenue_SMS,
		SUM(COALESCE(IF(event IN ('CPC', 'LSLD', 'LFUND', 'DLSLD') AND tier_number IN (70, 71),	gross_revenue, 0), 0))	AS revenue_pop_under,
		SUM(COALESCE(IF(event In ('CPC', 'LSLD', 'LFUND', 'DLSLD') AND tier_number NOT IN (1, 30, 31, 70, 71),	gross_revenue, 0), 0)) AS revenue_etc,

		SUM(COALESCE(IF(tier_number IN (1),	affiliate_payout, 0), 0))													AS affiliate_payout_T1,
		SUM(affiliate_payout)																							AS affiliate_payout
	FROM
		traffic_router_prod_curated_iceberg.traffic_event
	WHERE
		(
			(
				creation_ts
					>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2025-09-10 12:00:00 US/Pacific'
				AND creation_ts
					>= date_add('month', -4, date_trunc('month', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
		AND router_log_id IN (SELECT app.router_log_id FROM app)
	GROUP BY 1,2,3
)
SELECT
	app.created_at					AS app_dt,
	app.status_name					AS app_status,
	app.test,
	app.id							AS app_id,
	app.uuid						AS app_uuid,
	app.original_application_id		AS app_id_original,
	app.applicant_id,
	app.affiliate_id,
	  aff_meta.name					AS affiliate,
	  aff_meta.private				AS aff_private,
	  aff_meta.public				AS aff_public,
	  aff_meta.client_id,
	  aff_meta.is_ppc				AS aff_is_ppc,
	  aff_meta.manager				AS aff_manager,
	app.tracking_code_id,
	  dim_tracking_code.public		AS trk_public,
	  dim_tracking_code.private		AS trk_private,
	cnv.vertical_id					AS cnv_vertical_id,
	dim_integration.vertical_id		AS cnv_cpg_vertical_id,
	cnv.ping_tree_id,
	  dim_ping_tree.name			AS ping_tree,
	cnv.state,
	cnv.client_payout_rule_id,
	cnv.campaign_payout_rule_id,
	app.flags_dupes_last_7d,
	app.has_anura,
	app.anura_source,
	app.anura_score,
	app.anura_flags_rule_sets,
	cnv.created_at					AS cnv_created_at,
	cnv.id							AS cnv_id,
	cnv.application_id				AS cnv_application_id,
	cnv.campaign_id					AS cnv_campaign_id,
	  dim_campaign.name				AS cnv_campaign,
	  dim_campaign.negotiable		AS cnv_is_negotiable,

	prl.id							AS prl_id,
	prl.type_name					AS prl_type_name,
	prl.rate						AS prl_rate,
	prl.rate_type					AS prl_rate_type,
	prl.has_fund_settings			AS prl_has_fund_settings,
	prl.fund_rate					AS prl_fund_rate,
	prl.fund_rate_type				AS prl_fund_rate_type,
	  dim_partner.id				AS cnv_partner_id,
	  dim_partner.name				AS cnv_partner,

	cnv.price,
	cnv.price_adjustment,
	cnv.payout,
	cnv.response_time				AS cnv_response_time,
	cnv.status_name					AS cnv_status,
	cnv.redirect_status_name		AS cnv_redirect_status,
	ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.boosted DESC, cnv.created_at DESC) AS boost_idx,

	disp.updated_at					AS disp_dt,
	disp.status						AS disp_status,
	disp.result						AS disp_result,
	disp.is_funded					AS disp_is_funded,
	disp.redirected					AS disp_redirected,
	disp.data						AS disp_data,

	te.revenue_T1					AS te_revenue_T1,
	te.revenue_SMS					AS te_revenue_SMS,
	te.revenue_pop_under			AS te_revenue_pop_under,
	te.revenue_etc					AS te_revenue_etc,
	te.affiliate_payout_T1			AS te_affiliate_payout_T1,
	te.affiliate_payout				AS te_affiliate_payout
FROM
	cnv
	LEFT JOIN app					ON (app.id = cnv.application_id)
	LEFT JOIN disp					ON (disp.conversion_id = cnv.id)
	LEFT JOIN aff_meta				ON (aff_meta.id = app.affiliate_id)
	LEFT JOIN prule_timeline prl	ON (
										prl.id = cnv.campaign_payout_rule_id
										AND prl.dt_start <= cnv.created_at
										AND COALESCE(cnv.created_at < prl.dt_end, TRUE)
									)
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree		ON (dim_ping_tree.id =		cnv.ping_tree_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign		ON (dim_campaign.id =		cnv.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON (dim_tracking_code.id =	app.tracking_code_id)
	LEFT JOIN dois_prod_curated_parquet.dim_integration		ON (dim_integration.id =	dim_campaign.integration_id)
	LEFT JOIN dois_prod_curated_parquet.dim_partner			ON (dim_partner.id =		dim_campaign.partner_id)
	LEFT JOIN te					ON (
										(te.router_log_id = app.router_log_id)
										AND (
											(
												-- EPCVIP (not verified)
												aff_meta.client_id = 1
												AND te.source_member_id = app.uuid
												AND te.source_transaction_id = app.uuid
											) OR (
												-- SCS, DPMS
												aff_meta.client_id IN (2, 7)
												AND te.source_member_id = app.uuid
												AND te.source_transaction_id = cnv.uuid
													-- original join was incorrect...
													-- AND te.source_member_id = app.client_applicant_id
													-- AND te.source_transaction_id = app.client_application_id
											) OR (
												-- etc
												aff_meta.client_id NOT IN (1, 2, 7)
												AND te.source_member_id = app.uuid
												AND te.source_transaction_id = cnv.uuid
											)
										)
									)