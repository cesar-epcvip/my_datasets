/* HOH test dataset - v0.1.10 - 2025-06-30
 *  Cesar
 *
 *	- ENG-27032 - added min_price, HOHA flag
 *	- added flags_ping_tree_tiers_static_sort_algorithm_exploration
 *	- added att_tier_campaign_sequence_number and ith_in_tier for sequence analysis
 */
WITH
/* specific list of test trees (for HOHA) */
test_trees AS (
	-- Internal - Regular - Hybrid Loans - WEB - Teapot Media - NR - C1...
	SELECT 4704 AS id UNION
	SELECT 4655 AS id UNION
	SELECT 4500 AS id UNION		-- not reall part of this...
	-- Affiliate - Regular - Hybrid Loans - WEB - FastLoanAdvance - Teapot Media - NR - C1 - fla4ml5...
	SELECT 4705 AS id UNION
	SELECT 4661 AS id UNION
	SELECT 4590 AS id			-- not reall part of this...
),
/* ping tree name shortening from Adam */
ping_tree_meta AS (
		WITH
	name_processing AS (
		-- Step 1: Standardize all dashes with spaces
		SELECT 
			dt.*,
			REGEXP_REPLACE(dt.name, '\\s*-+\\s*', ' - ') as standardized_name
		FROM dois_prod_curated_parquet.dim_ping_tree dt
	),
	name_processing_2 AS (
		-- Step 2: Clean up multiple spaces
		SELECT 
			*,
			REGEXP_REPLACE(standardized_name, '\\s+', ' ') as cleaned_name
		FROM name_processing
	),
	name_processing_3 AS (
		-- Step 3: Remove prefixes with standard pattern
		SELECT 
			*,
			REGEXP_REPLACE(
				cleaned_name,
				'^(?:Affiliate|Internal)'
				|| '(?: - (?:Regular|Special|Default))?'
				|| '(?: - (?:Hybrid Loans|Offer Hub|Marketplace(?! Shortform)|POST|WEB))?'
				|| '(?: - (?:POST|WEB))?'
				|| ' - ',
				''
			) as name_without_prefix
		FROM name_processing_2
	),
	name_processing_final AS (
		-- Step 4: Final cleanup of any remaining leading/trailing spaces or dashes
		SELECT 
			*,
			TRIM(REGEXP_REPLACE(name_without_prefix, '^[\\s-]+|[\\s-]+$', '')) as final_name
		FROM name_processing_3
	)
	
	SELECT
		npf.*,
		-- Use the processed name from our step-by-step CTEs
		COALESCE(
			NULLIF(npf.final_name, ''),
			npf.name
		) AS ping_tree_name_short,
		-- Extract affiliate information from standardized name format
		CASE
			WHEN npf.standardized_name LIKE 'Affiliate%'
				AND REGEXP_COUNT(npf.standardized_name, '-') >= 4
			THEN TRIM(
				SPLIT_PART(
					npf.standardized_name,
					'-',
					5
				)
			)
			ELSE ''
		END AS pt_affiliate,
		-- Flag remarketing trees
		LOWER(npf.name) LIKE '%remarketing%' AS is_remarketing_tree
	FROM name_processing_final npf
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
			data_client_reference_id,
			data_client_reference_id_2,
			data_client_reference_id_3,
			from_base(
				split_part(
					split_part(
						data_client_click_id,
						'~',
						cardinality(split(data_client_click_id, '~')) - 1
					),
					'~',
					1
				),
				16
			) AS router_log_id,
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

			TRY(CAST(CAST(COALESCE(
			    flags_ping_tree_tiers_static_sort_algorithm_exploration,
			    json_extract_scalar(flags_ping_tree_tiers, '$[0].static_sort_algorithm_exploration')
			    ) AS boolean) AS integer)) AS flag_static_sort_algorithm_exploration,
			flags_dupes_last_1d,

			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			/* Hybrid, Offer Hub */
			-- AND vertical_id IN (10, 23)
			AND (
				/* Test only includes cases where the engagement is named HOH */
				data_client_reference_id_3 IN (SELECT CAST(campaign_id AS varchar) FROM traffic_router_prod_processed_iceberg.engagement AS eng WHERE REGEXP_LIKE(eng.name, '(?i)HOH'))
				OR
				/* Specified PTs */
				ping_tree_id IN (SELECT id FROM test_trees) AND created_at > TIMESTAMP '2025-06-25 11:00:00 US/Pacific'
				OR
				/* all OH pts after specified date, later filtered to those with T1 pt in specified list */
				ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE vertical_id = 23) AND created_at > TIMESTAMP '2025-06-25 11:00:00 US/Pacific'
			)
	) q
	WHERE row_number = 1
),
tr_log AS (
	SELECT
		router_log_id,
		engagement_id,
		tier_number,

		affiliate_id,
		aquisition_id,

		TRY(json_extract_scalar(passthru_data, '$.xi_appid')) AS t1_app_id
	FROM
		traffic_router_prod_processed_iceberg.router_log
	WHERE
		(
			(
				creation_ts
					>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
				AND creation_ts
					-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' at time zone 'UTC'		/* this is when HOH began */
					>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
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
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			-- AND request_id IN (SELECT request_id FROM app)
	) q
	WHERE row_number = 1
),
att AS (
	SELECT *
	FROM (
		SELECT
			id,
			application_id,
			created_at,
			partner_id,
			integration_id,
			campaign_id,
			tier_id,
			response_time,
			error,
			timeout,
			duped,
			negotiated,
			approved,
			price,
			tier_campaign_sequence_number,
			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.attempt
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			-- AND application_id IN (SELECT id FROM app)
	) q
	WHERE row_number = 1
),
cnv AS (
	SELECT *
	FROM (
		SELECT
			id,
			campaign_id,
			application_id,
			price + price_adjustment AS rev,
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
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			-- AND application_id IN (SELECT id FROM app)
	) q
	WHERE row_number = 1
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
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('hour', -30, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-06-30 11:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						-- >= TIMESTAMP '2025-02-27 14:00:00.000 US/Pacific' AT TIME ZONE 'UTC'		/* this is when HOH began */
						>= TIMESTAMP '2025-06-01 00:00:00.000 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			-- AND conversion_id IN (SELECT id FROM cnv)
	) q
	WHERE row_number = 1
),
T1_meta AS (
	SELECT
		uuid						AS DOIS_uuid,
		data_client_reference_id	AS SCS_uuid,
		ping_tree_id,

		tr_camp.name				AS EPCVIP_campaign,
		tr_eng.name					AS EPCVIP_engagement,

		CASE
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HoH$')		THEN 'HOH'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOnly$')		THEN 'HOnly'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOHA$')		THEN 'HOHA'
			ELSE 'etc'
			END						AS eng_category
	FROM
		app
		JOIN tr_log	ON tr_log.router_log_id = app.router_log_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp		ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng	ON tr_eng.engagement_id = tr_log.engagement_id
	WHERE
		tr_log.tier_number = 1
)
SELECT
	app.original_application_id,
	app.id,
	app.uuid					AS dois_uuid,
	app.router_log_id,
	COALESCE(app.vertical_id, dim_ping_tree.vertical_id) AS vertical_id,
	app.created_at,
	app.status					AS app_status,
	app.ping_tree_id,
	  dim_ping_tree.name		AS ping_tree_name,
	  dim_ping_tree.ping_tree_name_short,
	  dim_ping_tree.pt_affiliate,
	app.affiliate_id,
	  dim_affiliate.name		AS affiliate,
	  dim_affiliate.private		AS affiliate_private,
	  dim_affiliate.public		AS affiliate_public,
	  dim_affiliate.client_id,
	tr_log.tier_number          AS engagement_tier,
	concat(cast(tr_log.affiliate_id as varchar), '~', to_base(tr_log.router_log_id,16), '~', cast(tr_log.aquisition_id as varchar)) AS te_click_id,
	tr_camp.name				AS EPCVIP_campaign,
	tr_eng.name					AS EPCVIP_engagement,

	-- t1_meta.DOIS_uuid		AS t1_DOIS_uuid,
	COALESCE(t1_meta.SCS_uuid, app.data_client_reference_id) AS t1_SCS_uuid,
	t1_meta.EPCVIP_campaign		AS t1_EPCVIP_campaign,
	t1_meta.EPCVIP_engagement	AS t1_EPCVIP_engagement,
	t1_meta.ping_tree_id		AS t1_ping_tree_id,
	  dim_ping_tree_t1.name		AS t1_ping_tree_name,
	  dim_ping_tree_t1.ping_tree_name_short AS t1_ping_tree_name_short,
	  dim_ping_tree_t1.pt_affiliate AS t1_pt_affiliate,
	app.request_id,
	app.data_client_click_id,
	COALESCE(
		t1_meta.eng_category,
		CASE
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HoH$')		THEN 'HOH'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOnly$')		THEN 'HOnly'
			WHEN REGEXP_LIKE(tr_eng.name, '(?i)HOHA$')		THEN 'HOHA'
			ELSE 'etc'
			END
	) AS eng_category,

	app.min_price,
	app.data_client_reference_id,	/* SCS aplicant uuid */
	app.data_client_reference_id_2,	/* SCS AdChain id */
	app.data_client_reference_id_3,	/* SCS campaign id */
	app.flag_static_sort_algorithm_exploration,
	app.flags_dupes_last_1d,

	res.response_time,


	cnv.campaign_id             AS cnv_campaign_id,
	cnv.rev,
	cnv.redirect_status			AS cnv_redirect_status,
	cnv.evaluate_redirect		AS cnv_evaluate_redirect,
	cnv.redirected_at			AS cnv_redirected_at,
	cnv.funded_at				AS cnv_funded_at,
	disp.funded,
	cnv.boosted					AS cnv_boosted,
	ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.boosted DESC, cnv.created_at DESC) AS boost_idx,

	ROW_NUMBER() OVER (partition BY app.id ORDER BY att.created_at ASC, att.id ASC) AS ith_att,
	ROW_NUMBER() OVER (partition BY app.id ORDER BY att.created_at DESC, att.id DESC) = 1 AS last_att,
	ROW_NUMBER() OVER (partition BY app.id, att.tier_id ORDER BY att.created_at ASC, att.id ASC) AS ith_in_tier,
	att.campaign_id = cnv.campaign_id AS att_is_conversion,

	att.created_at				AS att_created_at,
	  dim_tier.name				AS tier_name,
	  dim_tier.threshold		AS tier_threshold,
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
	att.tier_campaign_sequence_number AS att_tier_campaign_sequence_number
FROM
	app
	LEFT JOIN res		ON res.request_id = app.request_id
	LEFT JOIN tr_log	ON tr_log.router_log_id = app.router_log_id
	LEFT JOIN t1_meta	ON t1_meta.SCS_uuid = tr_log.t1_app_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate						ON dim_affiliate.id = app.affiliate_id

	LEFT JOIN ping_tree_meta dim_ping_tree									ON dim_ping_tree.id = app.ping_tree_id
	LEFT JOIN ping_tree_meta dim_ping_tree_t1								ON dim_ping_tree_t1.id = t1_meta.ping_tree_id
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
	app.data_client_reference_id_3 IN (SELECT CAST(campaign_id AS varchar) FROM traffic_router_prod_processed_iceberg.engagement AS eng WHERE REGEXP_LIKE(eng.name, '(?i)HOH'))
	OR
	t1_meta.ping_tree_id IN (SELECT id FROM test_trees)