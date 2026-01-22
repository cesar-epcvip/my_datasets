/* DOIS ANURA v1.1.2 - 2025-08-14
 *	Cesar Sanchez
 *	see ENG-25011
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
app AS (
	SELECT *
	FROM (
		SELECT
			app.created_at,
			app.status_name,
			app.id,
			app.uuid,
			app.applicant_id,
			app.data_email,
			app.site_id,
			-- app.deduplication_hash,

			app.vertical_id,
			app.ping_tree_id,
			app.affiliate_id,
			app.tracking_code_id,

			app.request_id,
			app.data_client_reference_id,
			app.data_client_reference_id_2,
			app.data_client_reference_id_3,
			try(from_base(element_at(split(app.data_client_click_id, '~'), 2), 16)) AS router_log_id,
			try(from_base(element_at(split(app.data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
			COALESCE(
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS array(map<varchar, JSON>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				id
			) AS original_application_id,
			
			app.data_ip_address,
			app.data_geo_ip_isp_name,
			app.flags_dupes_last_7d,
			
			-- Maxmind
			app.data_fraud_detector_context_maxmind_fqcn IS NOT NULL			AS has_maxmind,
			TRY(CAST(app.data_fraud_detector_context_maxmind_score AS DECIMAL(8,2))) AS maxmind_score,
			-- ANURA
			app.data_fraud_detector_context_anura_fqcn IS NOT NULL				AS has_anura,
			app.data_fraud_detector_context_anura_source						AS anura_source,
			app.data_fraud_detector_context_anura_score							AS anura_score,
			app.data_fraud_detector_context_anura_flags_adblocker				AS anura_flags_adblocker,
			app.data_fraud_detector_context_anura_flags_mobile					AS anura_flags_mobile,
			ARRAY_JOIN(CAST(json_extract(app.data_fraud_detector_context_anura_flags_rule_sets, '$') AS ARRAY<VARCHAR>), '|') AS anura_flags_rule_sets,

			ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized app
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day',  -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -28, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND test = FALSE
			AND app.ping_tree_id IN (SELECT pt.id FROM dois_prod_curated_parquet.dim_ping_tree pt WHERE pt.vertical_id NOT IN (23))
	) q
	WHERE q.row_number = 1
),
cnv AS (
	SELECT
		created_at,
		funded_at,
		id,
		application_id,
		partner_id,
		campaign_id,
		status_name,
		redirect_status_name,
		price,
		price_adjustment,
		payout,
		boosted,
		ROW_NUMBER() OVER(PARTITION BY application_id ORDER BY id ASC) AS boost_idx
	FROM (
		SELECT
			created_at,
			id,
			application_id,
			partner_id,
			campaign_id,
			status_name,
			redirect_status_name,
			funded_at,
			price,
			price_adjustment,
			payout,
			boosted,
			ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.conversion
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day',  -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -28, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND test = FALSE
			AND status IN (4, 5)
	) cnv_
	WHERE
		row_number = 1
),
cnv_disp AS (
	SELECT *
	FROM (
		SELECT
			conversion_id,
			result_name,
			status_name,
			COALESCE(result = 2, FALSE) AS is_funded,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion_disposition
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day',  -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-12-18 14:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -28, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
dat AS (
	SELECT
		app.created_at					AS application_dt,
		app.original_application_id,
		app.id							AS application_id,
		app.uuid						AS dois_uuid,
		app.applicant_id,
		app.data_email,
		app.affiliate_id,
		  dim_affiliate.name			AS affiliate_name,
		  dim_affiliate.private   		AS affiliate_private,
		  dim_affiliate.public    		AS affiliate_public,
		  dim_affiliate.tier_name 		AS affiliate_tier,
		  dim_affiliate.client_id,
		  dim_client.name				AS client_name,
		
		app.tracking_code_id			AS trk_id,
		  dim_tracking_code.private		AS trk_private,
		  dim_tracking_code.public		AS trk_public,

		app.request_id,
		app.router_log_id,
		app.data_client_reference_id,	/* SCS aplicant uuid */
		app.data_client_reference_id_2,	/* SCS AdChain id */
		app.data_client_reference_id_3,	/* SCS campaign id */
		tr_eng.tier_number				AS engagement_tier,
		tr_camp.name					AS EPCVIP_campaign,
		tr_eng.name						AS EPCVIP_engagement,

		app.ping_tree_id,
		app.vertical_id,
		app.status_name					AS application_status,
		app.data_ip_address				AS app_ip_address,
		app.data_geo_ip_isp_name		AS app_isp_name,
		app.flags_dupes_last_7d			AS app_dupes_last_7d,
		app.has_maxmind,
		  app.maxmind_score				AS app_maxmind_score,
		app.has_anura,
		  app.anura_score				AS app_anura_score,
		  app.anura_source				AS app_anura_source,
		  app.anura_flags_adblocker		AS app_anura_flags_adblocker,
		  app.anura_flags_mobile		AS app_anura_flags_mobile,
		  app.anura_flags_rule_sets		AS app_anura_flags_rule_sets,

		cnv.partner_id					AS cnv_partner_id,
		cnv.campaign_id					AS cnv_campaign_id,
		cnv.status_name					AS cnv_status,
		cnv.redirect_status_name		AS cnv_redirect_status,
		cnv.price						AS cnv_price,
		cnv.price_adjustment			AS cnv_price_adjusted,
		cnv.payout						AS cnv_payout,
		cnv.boosted						AS cnv_boosted,
		cnv.funded_at					AS cnv_funded_at,

		cnv.price + cnv.price_adjustment AS cnv_total_price,

		prule.type AS pay_rule,
		prule.has_fund_settings,
		prule.rate_type,
		prule.fund_rate_type,
		
		cnv_disp.is_funded					AS disp_is_funded,
		cnv_disp.result_name				AS disp_result,
		cnv_disp.status_name				AS disp_status,
		cnv_disp.status_name IS NOT NULL	AS has_disp,

		/* ignoring boost for now...
		bst.partner_id						AS bst_partner_id,
		bst.campaign_id						AS bst_campaign_id,
		bst.status_name						AS bst_status,
		bst.redirect_status_name			AS bst_redirect_status,
		bst.price							AS bst_price,
		bst.price_adjustment				AS bst_price_adjusted,
		bst.payout							AS bst_payout,
		*/

		app.original_application_id = app.id															AS is_first,
		ROW_NUMBER() OVER(PARTITION BY app.original_application_id ORDER BY app.created_at DESC) = 1	AS is_last
	FROM
		app
		LEFT JOIN cnv			ON cnv.application_id = app.id AND cnv.boost_idx = 1
		-- LEFT JOIN cnv bst	ON bst.application_id = app.id AND bst.boost_idx = 2
		LEFT JOIN prule			ON prule.campaign_id = cnv.campaign_id
		LEFT JOIN cnv_disp		ON cnv_disp.conversion_id = cnv.id

		LEFT JOIN dois_prod_curated_parquet.dim_affiliate		ON dim_affiliate.id = app.affiliate_id
		LEFT JOIN dois_prod_curated_parquet.dim_client			ON dim_client.id = dim_affiliate.client_id
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON dim_tracking_code.id = app.tracking_code_id

		LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule AS tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule 
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp					ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		-- LEFT JOIN tr_log																	ON tr_log.router_log_id = app.router_log_id
		-- LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng				ON tr_eng.engagement_id = tr_log.engagement_id
)
SELECT
	/* application data from the initial app */
	date_parse(date_format(dat_first.application_dt AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s'), '%Y-%m-%d %H:%i:%s') AS application_dt,
	dat_first.original_application_id,
	dat_first.dois_uuid,
	dat_first.applicant_id,
	dat_first.data_email,
	dat_first.affiliate_id,
	dat_first.affiliate_name,
	dat_first.affiliate_private,
	dat_first.affiliate_public,
	dat_first.affiliate_tier,
	dat_first.client_id,
	dat_first.client_name,
	dat_first.trk_id,
	dat_first.trk_private,
	dat_first.trk_public,

	dat_first.request_id,
	dat_first.router_log_id,
	dat_first.data_client_reference_id,		/* SCS aplicant uuid */
	dat_first.data_client_reference_id_2,	/* SCS AdChain id */
	dat_first.data_client_reference_id_3,	/* SCS campaign id */
	dat_first.engagement_tier,
	dat_first.EPCVIP_campaign,
	dat_first.EPCVIP_engagement,

	dat_first.ping_tree_id,
	  dim_ping_tree.name		AS ping_tree_name,
	dat_first.vertical_id,
	dat_first.application_status,
	dat_first.app_ip_address,
	dat_first.app_isp_name,
	dat_first.app_dupes_last_7d,

	dat_first.has_maxmind,
	  dat_first.app_maxmind_score,
	dat_first.has_anura,
	  dat_first.app_anura_source,
	  dat_first.app_anura_score,
	  dat_first.app_anura_flags_adblocker,
	  dat_first.app_anura_flags_mobile,
	  dat_first.app_anura_flags_rule_sets,
	
	/* conversion data from the final app */
	date_parse(date_format(dat_last.application_dt AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s'), '%Y-%m-%d %H:%i:%s') AS last_application_dt,
	dat_last.application_id		AS last_application_id,
	dat_last.dois_uuid			AS last_dois_uuid,
	dat_last.app_ip_address		AS last_ip_address,
	dat_last.cnv_partner_id,
	  dim_partner.name			AS cnv_partner,
	dat_last.cnv_campaign_id,
	  dim_campaign.name			AS cnv_campaign,
	  dim_campaign.threshold	AS cnv_campaign_threshold,
	  dim_campaign.aggregator	AS cnv_campaign_is_aggregator,
	  dim_campaign.negotiable	AS cnv_campaign_is_negotiable,
	dat_last.cnv_status,
	dat_last.cnv_redirect_status,
	dat_last.cnv_price,
	dat_last.cnv_price_adjusted,
	dat_last.cnv_payout,
	dat_last.cnv_boosted,
	dat_last.cnv_funded_at,
	dat_last.cnv_total_price,
	dat_last.pay_rule,
	dat_last.has_fund_settings,
	dat_last.rate_type,
	dat_last.fund_rate_type,
	dat_last.disp_result,
	dat_last.disp_status,
	dat_last.has_disp
FROM
	dat dat_last
	LEFT JOIN dat dat_first ON (
		dat_first.original_application_id = dat_last.original_application_id
		AND dat_first.is_first = TRUE
	)
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree ON (
		dim_ping_tree.id = dat_first.ping_tree_id
	)
	LEFT JOIN dois_prod_curated_parquet.dim_partner ON (
		dim_partner.id = dat_last.cnv_partner_id
	)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign ON (
		dim_campaign.id = dat_last.cnv_campaign_id
	)
WHERE
	dat_last.is_last = TRUE
	AND dat_first.application_dt IS NOT NULL