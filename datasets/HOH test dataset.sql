/* HOH test dataset - v0.2.0
 *  Cesar
 *	2025-12-12
 */
WITH
/* specific list of test trees */
test_trees AS (
	SELECT *
	FROM (VALUES
	--	Treatment	Control
		(4704),		(4655),		-- Internal - Regular - Hybrid Loans - WEB - Teapot Media - NR - C1
		(4705),		(4661),		-- Affiliate - Regular - Hybrid Loans - WEB - FastLoanAdvance - Teapot Media - NR - C1 - fla4ml5
		(4725),		(4708),		-- Affiliate - Regular - Hybrid Loans - WEB - FastLoanAdvance - SE - C1
		(4773),		(4779),		-- QuinStreet
		(4771),		(4778),		-- QuinStreet 2
		(4769),		(4777),		-- GLA
		(4772),		(4552),		-- New Internal
		(4770),		(4652),		-- Even
		(4789),		(4793),		-- Leadsta

		(4995),		(4932)		-- PT on PT init
	) as t(id)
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
),

app AS (
	SELECT *
	FROM (
		SELECT
			vertical_id,
			id,
			uuid,
			status,
			affiliate_id,
			ping_tree_id,
			created_at,
			request_id,
			data_client_click_id,
			flags_min_price AS min_price,
			flags_keywords,
			data_client_reference_id,
			data_client_reference_id_2,
			data_client_reference_id_3,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
			COALESCE(
				/* lambda function gets the smallest id from the list of previous applications */
				array_min(
					transform(
						CAST(json_extract(flags_previous_applications, '$') AS array(map<varchar, JSON>)),
						x -> CAST(element_at(x, 'id') AS bigint)
					)
				),
				/* if there is no list of previous applications, the current should be the original */
				id
			) AS original_application_id,

			CAST(COALESCE(
			    flags_ping_tree_tiers_static_sort_algorithm_exploration,
			    json_extract_scalar(flags_ping_tree_tiers, '$[0].static_sort_algorithm_exploration'),
				'false'
			    ) AS boolean) AS flag_static_sort_algorithm_exploration,
			flags_dupes_last_1d,

			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						-- >= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						BETWEEN date_add('day', -15, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			/* Hybrid, Offer Hub */
			-- AND vertical_id IN (10, 23)
			AND (
				/* Test only includes cases where the campaign has a 133/134 engagement */
				data_client_reference_id_3 IN (
					SELECT DISTINCT CAST(campaign_id AS varchar)
					FROM traffic_router_prod_processed_iceberg.engagement AS eng
					WHERE eng.tier_number IN (133, 134)
				)
				OR
				/* Specified PTs */
				(ping_tree_id IN (SELECT id FROM test_trees) AND created_at > TIMESTAMP '2025-06-25 11:00:00 US/Pacific')
				OR
				/* all OH pts after specified date, later filtered to those with T1 pt in specified list */
				(ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE vertical_id = 23) AND created_at > TIMESTAMP '2025-06-25 11:00:00 US/Pacific')
			)
	) q
	WHERE row_number = 1
),
tr_log AS (
	SELECT
		router_log_id,
		origin_log_id,	-- for t2, should point back to originating t1
		engagement_id,
		tier_number,

		affiliate_id,
		aquisition_id,
		
		-- TRY(json_extract_scalar(passthru_data, '$.xi_resid')) AS resid,
		TRY(json_extract_scalar(passthru_data, '$.xi_appid')) AS t1_app_id -- for t2, 133, 134, should point back to originating lead's SCS UUID
	FROM
		traffic_router_prod_processed_iceberg.router_log
	WHERE
		(
			(
				NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
				AND creation_ts
					>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
				AND creation_ts
					-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' at time zone 'UTC'		/* this is when HOH began */
					-- >= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
					BETWEEN date_add('day', -15, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
		-- AND router_log_id IN (SELECT router_log_id FROM app)
),
res AS (
	SELECT *
	FROM (
		SELECT
			id,
			request_id,
			response_time,
			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.response
		WHERE
			(
				(
					NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						-- >= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						BETWEEN date_add('day', -15, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND request_id IN (SELECT request_id FROM app)
	) q
	WHERE row_number = 1
),
att AS (
	SELECT
		a.*,
		prule.type_name AS payrule
	FROM (
		SELECT
			id,
			application_id,
			created_at,
			partner_id,
			integration_id,
			campaign_id,
			campaign_payout_rule_id,
			tier_id,
			response_time,
			error,
			timeout,
			duped,
			negotiated,
			approved,
			price,
			tier_campaign_sequence_number,

			if (campaign_id IN (SELECT id FROM dois_prod_curated_parquet.dim_campaign c WHERE c.partner_id = 382 AND c.negotiable = TRUE),
				json_extract_scalar(response_data, '$.lead_id'),
				NULL
				) AS ptpt_lead_id,
			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.attempt
		WHERE
			(
				(
					NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						-- >= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						BETWEEN date_add('day', -15, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			-- AND application_id IN (SELECT id FROM app)
	) a
		LEFT JOIN prule_timeline prule ON (
			prule.id = a.campaign_payout_rule_id
			AND prule.dt_start <= a.created_at
			AND COALESCE(a.created_at < prule.dt_end, TRUE)
		)
	WHERE row_number = 1
),
cnv AS (
	SELECT
		c.*,
		prule.type_name AS payrule
	FROM (
		SELECT
			id,
			campaign_id,
			application_id,
			campaign_payout_rule_id,
			price + price_adjustment AS rev,
			payout,
			redirect_status,
			evaluate_redirect,
			redirected_at,
			funded_at,
			boosted,
			created_at,
			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.conversion
		WHERE
			(
				(
					NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -15, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day',  -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			-- AND application_id IN (SELECT id FROM app)
	) c
		LEFT JOIN prule_timeline prule ON (
			prule.id = c.campaign_payout_rule_id
			AND prule.dt_start <= c.created_at
			AND COALESCE(c.created_at < prule.dt_end, TRUE)
		)
	WHERE
		c.row_number = 1
),
disp AS (
	SELECT *
	FROM (
		SELECT
			conversion_id,
			result_name = 'funded' AS funded,
			ROW_NUMBER() over (partition by uuid order by updated_at desc) AS row_number
		FROM
			dois_prod_processed_parquet.conversion_disposition
		WHERE
			(
				(
					NOW() >= TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -187, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() < TIMESTAMP '2025-12-11 11:30:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			-- AND conversion_id IN (SELECT id FROM cnv)
	) q
	WHERE row_number = 1
),
T1_meta AS (
	SELECT
		app.router_log_id,
		tr_log.origin_log_id,
		uuid						AS DOIS_uuid,
		data_client_reference_id	AS SCS_uuid,
		ping_tree_id,
		app.created_at,
		att.ptpt_lead_id,

		tr_log.tier_number          AS engagement_tier,
		tr_camp.name				AS EPCVIP_campaign,
		tr_eng.name					AS EPCVIP_engagement,

		flag_static_sort_algorithm_exploration,
		CASE
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HoH$')		THEN 'HOH'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOnly$')		THEN 'HOnly'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOHA$')		THEN 'HOHA'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)PT on PT$')	THEN 'PT on PT'
			ELSE 'etc'
			END						AS eng_category
		
		-- ROW_NUMBER() OVER(PARTITION BY data_client_reference_id ORDER BY app.created_at ASC) AS ith_SCS_uuid
	FROM
		app
		JOIN tr_log	ON tr_log.router_log_id = app.router_log_id
		LEFT JOIN (SELECT * FROM att WHERE ptpt_lead_id IS NOT NULL) att		ON att.application_id = app.id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp		ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng	ON tr_eng.engagement_id = tr_log.engagement_id
	WHERE
		tr_log.tier_number = 1
)
SELECT
	*,
	ROW_NUMBER() OVER (partition BY id ORDER BY att_created_at ASC, att_id ASC)					AS ith_att,
	ROW_NUMBER() OVER (partition BY id ORDER BY att_created_at DESC, att_id DESC) = 1			AS last_att,
	ROW_NUMBER() OVER (partition BY id, att_tier_id ORDER BY att_created_at ASC, att_id ASC)	AS ith_in_tier
FROM (
	SELECT
		app.original_application_id,
		app.id,
		app.uuid					AS dois_uuid,
		app.router_log_id,
		tr_log.origin_log_id,
		tr_log.t1_app_id,
		COALESCE(app.vertical_id, dim_ping_tree.vertical_id) AS vertical_id,
		app.created_at,
		app.status					AS app_status,
		app.ping_tree_id,
		dim_ping_tree.name			AS ping_tree_name,
		app.affiliate_id,
		dim_affiliate.name			AS affiliate,
		dim_affiliate.private		AS affiliate_private,
		dim_affiliate.public		AS affiliate_public,
		dim_affiliate.client_id,
		tr_log.tier_number          AS engagement_tier,
		-- concat(cast(tr_log.affiliate_id as varchar), '~', to_base(tr_log.router_log_id,16), '~', cast(tr_log.aquisition_id as varchar)) AS te_click_id,
		tr_camp.name				AS EPCVIP_campaign,
		tr_eng.name					AS EPCVIP_engagement,

		-- t1_meta.DOIS_uuid		AS t1_DOIS_uuid,
		COALESCE(t1_meta.engagement_tier, tr_log.tier_number)		AS t1_engagement_tier,
		COALESCE(t1_meta.SCS_uuid, app.data_client_reference_id)	AS t1_SCS_uuid,
		COALESCE(t1_meta.EPCVIP_campaign, tr_camp.name)				AS t1_EPCVIP_campaign,
		COALESCE(t1_meta.EPCVIP_engagement, tr_eng.name)			AS t1_EPCVIP_engagement,
		COALESCE(t1_meta.ping_tree_id, app.ping_tree_id)			AS t1_ping_tree_id,
		dim_ping_tree_t1.name										AS t1_ping_tree_name,
		
		(app.ping_tree_id IN (SELECT id FROM test_trees)) OR (t1_meta.ping_tree_id IN (SELECT id FROM test_trees)) AS test_group,
		app.request_id,
		app.data_client_click_id,
		COALESCE(
			t1_meta.eng_category,
			CASE
				WHEN REGEXP_LIKE(tr_eng.name, '(?i)HoH$')		THEN 'HOH'
				WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOnly$')		THEN 'HOnly'
				WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOHA$')		THEN 'HOHA'
				WHEN REGEXP_LIKE(tr_eng.name, '(?i)PT on PT$')	THEN 'PT on PT'
				ELSE 'etc'
				END
		) AS eng_category,

		app.flags_keywords,
		app.min_price,
		app.data_client_reference_id,	/* SCS aplicant uuid */
		app.data_client_reference_id_2,	/* SCS AdChain id */
		app.data_client_reference_id_3,	/* SCS campaign id */
		app.flag_static_sort_algorithm_exploration		AS flag_static_sort_algorithm_exploration,
		COALESCE(
			t1_meta.flag_static_sort_algorithm_exploration,
			app.flag_static_sort_algorithm_exploration
		)	AS t1_flag_static_sort_algorithm_exploration,
		app.flags_dupes_last_1d,

		res.response_time,


		cnv.campaign_id				AS cnv_campaign_id,
		cnv.rev,
		cnv.payout,
		cnv.redirect_status			AS cnv_redirect_status,
		cnv.evaluate_redirect		AS cnv_evaluate_redirect,
		cnv.redirected_at			AS cnv_redirected_at,
		cnv.funded_at				AS cnv_funded_at,
		disp.funded,
		cnv.boosted					AS cnv_boosted,
		IF(cnv.row_number IS NULL,
			NULL,
			ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.id ASC)
		) AS boost_idx,

		cnv.payrule					AS cnv_payrule,
		att.payrule					AS att_payrule,

		att.campaign_id = cnv.campaign_id AS att_is_conversion,

		att.id						AS att_id,
		att.created_at				AS att_created_at,
		att.tier_id					AS att_tier_id,
		dim_tier.name				AS tier_name,
		dim_tier.threshold			AS tier_threshold,
		att.partner_id				AS att_partner_id,
		dim_partner.name			AS att_partner_name,
		att.campaign_id				AS att_campaign_id,
		dim_campaign.name			AS att_campaign_name,
		dim_integration.vertical_id AS att_campaign_vertical,
		att.response_time			AS att_response_time,
		att.error					AS att_error,
		att.timeout					AS att_timeout,
		att.duped					AS att_duped,
		att.negotiated				AS att_negotiated,
		att.approved				AS att_approved,
		att.price					AS att_price,
		att.tier_campaign_sequence_number AS att_tier_campaign_sequence_number,

		ROW_NUMBER() OVER (partition BY att.id ORDER BY t1_meta.created_at DESC) = 1 AS att_dedup
	FROM
		app
		LEFT JOIN res		ON res.request_id = app.request_id
		LEFT JOIN tr_log	ON tr_log.router_log_id = app.router_log_id
		LEFT JOIN t1_meta	ON t1_meta.created_at < app.created_at		-- t1 came before...
								AND (
									t1_meta.ptpt_lead_id = app.uuid
									OR
									t1_meta.router_log_id = tr_log.origin_log_id	-- this should link back to the corresponding t1, might not even need the other 2
								)
		LEFT JOIN dois_prod_curated_parquet.dim_affiliate						ON dim_affiliate.id = app.affiliate_id

		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree						ON dim_ping_tree.id = app.ping_tree_id
		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree dim_ping_tree_t1		ON dim_ping_tree_t1.id = COALESCE(t1_meta.ping_tree_id, app.ping_tree_id)
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp		ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng	ON tr_eng.engagement_id = tr_log.engagement_id


		/* Note everything before this gets duplicated by this join, so report needs to dedup */
		LEFT JOIN att		ON att.application_id = app.id
		LEFT JOIN cnv		ON cnv.application_id = app.id AND cnv.campaign_id = att.campaign_id
		LEFT JOIN disp		ON disp.conversion_id = cnv.id

		LEFT JOIN dois_prod_curated_parquet.dim_tier							ON dim_tier.id = att.tier_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign						ON dim_campaign.id = att.campaign_id
		LEFT JOIN dois_prod_curated_parquet.dim_partner							ON dim_partner.id = att.partner_id
		LEFT JOIN dois_prod_curated_parquet.dim_integration						ON dim_integration.id = att.integration_id
	WHERE
		app.data_client_reference_id_3 IN (
			SELECT DISTINCT CAST(campaign_id AS varchar)
			FROM traffic_router_prod_processed_iceberg.engagement AS eng
			WHERE eng.tier_number IN (133, 134)
		)
		OR
		app.ping_tree_id IN (SELECT id FROM test_trees)
		OR
		t1_meta.ping_tree_id IN (SELECT id FROM test_trees)
) q
WHERE
	att_dedup = TRUE
