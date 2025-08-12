/* DOIS ANURA v1.0.11 - 2025-05-07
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
			try(from_base(element_at(split(app.data_client_click_id, '~'), 2), 16)) as router_log_id,
			COALESCE(
				/* lambda function gets the smallest id from the list of previous applications */
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS ARRAY(map<varchar, varchar>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				/* if there is no list of previous applications, the current should be the original */
				id
			) AS original_application_id,
			
			app.data_ip_address,
			app.data_geo_ip_isp_name,
			app.flags_dupes_last_7d,
			app.data_fraud_detector_context_anura_fqcn IS NOT NULL		AS has_anura,
			app.data_fraud_detector_context_anura_source				AS anura_source,
			app.data_fraud_detector_context_anura_score					AS anura_score,
			app.data_fraud_detector_context_anura_flags_adblocker		AS anura_flags_adblocker,
			app.data_fraud_detector_context_anura_flags_mobile			AS anura_flags_mobile,
			ARRAY_JOIN(CAST(json_extract(app.data_fraud_detector_context_anura_flags_rule_sets, '$') AS ARRAY<VARCHAR>), '|') AS anura_flags_rule_sets,

			ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized app
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-05-08 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-04-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE q.row_number = 1
),
req AS (
	SELECT *
	FROM (
		SELECT
			id,
			json_extract_scalar(payload, '$.subid') AS subid,

			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.request
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-05-08 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-04-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE q.row_number = 1
),
/* was using this to check whether or not there was an attempt for the application * /
/ * att AS (
	SELECT
		application_id,
		COUNT(application_id) AS ct
	FROM
		dois_prod_curated_parquet.fact_attempt
	WHERE
		(
			(
				date >= date(date_add('day', -8, NOW()))
			) OR (
				NOW() <= TIMESTAMP '2025-05-08 00:00:00 US/Pacific'
				AND date >= date '2025-03-01'
			)
		)
		AND timezone = 'US_Pacific'
	GROUP BY 1
), */
cnv AS (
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
		ROW_NUMBER() OVER(PARTITION BY application_id ORDER BY boosted DESC, created_at DESC) AS boost_idx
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
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, NOW())
				) OR (
					NOW() <= TIMESTAMP '2025-05-08 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-04-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)

			AND test = FALSE
			AND status IN (4, 5)
	) cnv_
	WHERE
		row_number = 1
),
cnv_disp AS (
	SELECT conversion_id, result_name, status_name
	FROM dois_prod_curated_parquet.dim_conversion_disposition
),
cpf_prule AS (
	SELECT *
	FROM (
		SELECT
			id,
			campaign_id,
			fund_rate				AS cpf_payout,
			fund_rate_type_name	AS cpf_payout_type,
			ROW_NUMBER() OVER(PARTITION BY campaign_id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_curated_parquet.dim_campaign_payout_rule
		WHERE
			type_name = 'cpf'
	) q
	WHERE row_number = 1
),
tr_log AS (
	SELECT
		router_log_id,
		engagement_id,
		tier_number
	FROM
		traffic_router_prod_processed_iceberg.router_log
	WHERE
		(
			(
				creation_ts >= date_add('day', -7, NOW())
			) OR (
				NOW() <= TIMESTAMP '2025-05-08 00:00:00 US/Pacific'
				AND creation_ts >= TIMESTAMP '2025-04-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
			)
		)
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
			dim_affiliate.private   	AS affiliate_private,
			dim_affiliate.public    	AS affiliate_public,
			dim_affiliate.tier_name 	AS affiliate_tier,
			dim_affiliate.client_id,
			dim_client.name				AS client_name,
		
		app.tracking_code_id			AS trk_id,
			dim_tracking_code.private	AS trk_private,
			dim_tracking_code.public	AS trk_public,

		app.request_id,
			req.subid					AS request_subid,
		app.router_log_id,
		tr_log.tier_number				AS engagement_tier,
		app.data_client_reference_id,	/* SCS aplicant uuid */
		app.data_client_reference_id_2,	/* SCS AdChain id */
		app.data_client_reference_id_3,	/* SCS campaign id */
		tr_camp.name					AS EPCVIP_campaign,
		tr_eng.name						AS EPCVIP_engagement,

		app.ping_tree_id,
		app.vertical_id,
		app.status_name					AS application_status,
		app.data_ip_address				AS app_ip_address,
		app.data_geo_ip_isp_name		AS app_isp_name,
		app.flags_dupes_last_7d			AS app_dupes_last_7d,
		app.has_anura,
		app.anura_score					AS app_anura_score,
		app.anura_source				AS app_anura_source,
		app.anura_flags_adblocker		AS app_anura_flags_adblocker,
		app.anura_flags_mobile			AS app_anura_flags_mobile,
		app.anura_flags_rule_sets		AS app_anura_flags_rule_sets,

		cnv.partner_id					AS cnv_partner_id,
		cnv.campaign_id					AS cnv_campaign_id,
		cnv.status_name					AS cnv_status,
		cnv.redirect_status_name		AS cnv_redirect_status,
		cnv.price						AS cnv_price,
		cnv.price_adjustment			AS cnv_price_adjusted,
		cnv.payout						AS cnv_payout,
		cnv.boosted						AS cnv_boosted,

		/* total price is greatest of adjusted conversion price, aff payout from conversion, or cpf revenue */
		ROUND(GREATEST(
			cnv.price + cnv.price_adjustment,
			cnv.payout,
			IF (cnv_disp.result_name = 'funded' AND cpf_prule.cpf_payout_type = 'fixed', cpf_prule.cpf_payout, 0.0)
		), 2) AS cnv_total_price,

		prule.type AS pay_rule,
		prule.has_fund_settings,
		prule.rate_type,
		prule.fund_rate_type,
		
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
		/* LEFT JOIN cnv bst	ON bst.application_id = app.id AND bst.boost_idx = 2 */
		LEFT JOIN req			ON req.id = app.request_id
		LEFT JOIN prule			ON prule.campaign_id = cnv.campaign_id
		LEFT JOIN cnv_disp		ON cnv_disp.conversion_id = cnv.id
		LEFT JOIN cpf_prule		ON cpf_prule.campaign_id = cnv.campaign_id

		LEFT JOIN dois_prod_curated_parquet.dim_affiliate		ON dim_affiliate.id = app.affiliate_id
		LEFT JOIN dois_prod_curated_parquet.dim_client			ON dim_client.id = dim_affiliate.client_id
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code	ON dim_tracking_code.id = app.tracking_code_id
			
		LEFT JOIN tr_log														ON tr_log.router_log_id = app.router_log_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp		ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng	ON tr_eng.engagement_id = tr_log.engagement_id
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
	dat_first.request_subid,
	dat_first.router_log_id,
	dat_first.engagement_tier,
	dat_first.data_client_reference_id,		/* SCS aplicant uuid */
	dat_first.data_client_reference_id_2,	/* SCS AdChain id */
	dat_first.data_client_reference_id_3,	/* SCS campaign id */
	dat_first.EPCVIP_campaign,
	dat_first.EPCVIP_engagement,

	dat_first.ping_tree_id,
		dim_ping_tree.name      AS ping_tree_name,
	dat_first.vertical_id,
	dat_first.application_status,
	dat_first.app_ip_address,
	dat_first.app_isp_name,
	dat_first.app_dupes_last_7d,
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
		dim_partner.name		AS cnv_partner,
	dat_last.cnv_campaign_id,
		dim_campaign.name		AS cnv_campaign,
		dim_campaign.threshold	AS cnv_campaign_threshold,
		dim_campaign.aggregator	AS cnv_campaign_is_aggregator,
		dim_campaign.negotiable	AS cnv_campaign_is_negotiable,
	dat_last.cnv_status,
	dat_last.cnv_redirect_status,
	dat_last.cnv_price,
	dat_last.cnv_price_adjusted,
	dat_last.cnv_payout,
	dat_last.cnv_boosted,
	dat_last.cnv_total_price,
	dat_last.pay_rule,
	dat_last.has_fund_settings,
	dat_last.rate_type,
	dat_last.fund_rate_type,
	dat_last.disp_result,
	dat_last.disp_status,
	dat_last.has_disp
	-- att.ct						AS attempts_on_last
FROM
	dat dat_last
	LEFT JOIN dat dat_first ON (
		dat_first.original_application_id = dat_last.original_application_id
		AND dat_first.is_first = TRUE
	)
	/* LEFT JOIN att ON (
		att.application_id = dat_last.application_id
	) */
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