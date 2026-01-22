/* marketplace - even - v0.0.12
*	Cesar
*	2025-10-08
*/

WITH
utc_sieve AS (
	SELECT
		dt,
		date_format(dt, '%Y') yr,
		date_format(dt, '%m') mo,
		date_format(dt, '%d') dy,
		date_format(dt, '%H') hr
	FROM UNNEST(
		SEQUENCE(
			/*
			CAST(TIMESTAMP '2025-09-24 00:00:00 US/Pacific' AT TIME ZONE 'UTC' AS TIMESTAMP),
			CAST(TIMESTAMP '2025-09-27 23:59:59 US/Pacific' AT TIME ZONE 'UTC' AS TIMESTAMP),
			*/
			
			IF (NOW() > TIMESTAMP '2025-10-09 12:45:00 US/Pacific',
				CAST(date_add('day',   -14, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP),
				CAST(date_add('day',   -40, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP)
			),
			IF (NOW() > TIMESTAMP '2025-10-09 12:45:00 US/Pacific',
				CAST(date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP),
				CAST(date_add('day',   -12, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC' AS TIMESTAMP)
			),
			
			INTERVAL '1' HOUR
		)
	) AS t(dt)
),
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
bid AS (
	WITH
	bid_ AS (
		SELECT *
		FROM (
			SELECT
				TRY(CAST(data_lead_uuid AS UUID))														AS uuid,
				TRY(CAST(data_won_bid			AS boolean))											AS won_bid,
				TRY(CAST(data_offer_clicked		AS boolean))											AS offer_clicked,
				data_offer_rank																			AS offer_rank,
				TRY(CAST(regexp_extract(data_bid_price_dollars, '\$([0-9.]+)', 1) AS DECIMAL(8,2)))		AS bid_price_dollars,
				file_meta_data_timezone_data															AS data_tz,
				TRY(CAST(
					with_timezone(
						CAST(data_request_date AS timestamp),
						COALESCE(file_meta_data_timezone_data, 'UTC')	-- falling back to UTC where data_tz is unknown
					) AT TIME ZONE 'UTC' AS TIMESTAMP
				))																						AS request_date,
				data_account_name																		AS account_name,
				data_sub_account_uuid																	AS sub_account_uuid,
				data_sub_account_name																	AS sub_account_name,
				file_name,
				partner_id,
				max_date,
				created_at,
				ROW_NUMBER() OVER(PARTITION BY hash ORDER BY max_date DESC) AS row_number
			FROM
				dois_prod_processed_disposition_reports_parquet.even_financial
				JOIN (SELECT yr, mo, dy FROM utc_sieve GROUP BY 1,2,3) s ON (
					year = yr AND month = mo AND day = dy
				)
			WHERE
				strpos(file_name, 'Second_Look_Demand_Reporting_-_5KFunds') > 0
		) q
		WHERE
			row_number = 1
			AND request_date
				-- BETWEEN (SELECT LEAST(with_timezone(date_add('day', 28, min(dt)), 'UTC'), date_add('day',   -3, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC') FROM utc_sieve)
				-- 	AND (SELECT with_timezone(date_add('day', 28, max(dt)), 'UTC') FROM utc_sieve)
				BETWEEN (SELECT min(dt) FROM utc_sieve)
					AND (SELECT max(dt) FROM utc_sieve)
	)
	SELECT *
	FROM (
		SELECT
			uuid,
			won_bid,
			offer_clicked,
			TRY(CAST(offer_rank AS DECIMAL(4,0)))							AS offer_rank,
			bid_price_dollars,
			data_tz,
			request_date,
			account_name,
			sub_account_uuid,
			REGEXP_EXTRACT(file_name, '(5KFunds.*?)_[-0-9]{10}', 1)			AS file_group,
			partner_id,
			max_date,
			created_at,

			ROW_NUMBER() OVER(PARTITION BY uuid, bid_price_dollars ORDER BY max_date DESC, request_date DESC) AS row_number
		FROM
			bid_
	) q
	WHERE row_number = 1
),
dat AS (
	WITH
	app AS (
		SELECT
			q.*,
			dim_ping_tree.vertical_id AS vertical_id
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
				data_client_affiliate_campaign_id,
				data_client_application_id,
				data_client_reference_id,
				data_client_reference_id_3,
				flags_min_price AS min_price,
				flags_keywords AS keywords,
				-- TRY(from_base(element_at(split(data_client_click_id, '~'), 1), 10))	AS private_tracking_code,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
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
				data_phone,
				data_email,

				TRY(date(data_dob))											AS data_dob,
				data_state,
				TRY(CAST(data_net_monthly_income AS DECIMAL(10,2)))			AS data_NMI,
				TRY(CAST(data_requested_loan_amount AS DECIMAL(10,2)))		AS data_RLA,
				TRY(from_base(data_bank_account_type, 10))					AS data_bank_account_type,
				TRY(from_base(data_credit_score, 10))						AS data_credit_score,
				TRY(data_home_owner = 'true')								AS data_home_owner,
				TRY(from_base(data_income_type, 10))						AS data_income_type,
				TRY(from_base(data_loan_reason, 10))						AS data_loan_reason,

				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.application_normalized
				JOIN utc_sieve ON (
					year = yr AND month = mo AND day = dy AND hour = hr
				)
			WHERE
				year IN ('2025', '2026')
				AND (
					(
						affiliate_id IN (SELECT id FROM dois_prod_curated_parquet.dim_affiliate WHERE dim_affiliate.name = 'Even Financial - Marketplace Results')
					) OR (
						ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE dim_ping_tree.vertical_id = 20 AND REGEXP_LIKE(dim_ping_tree.name, '(?i)(( |-)Even)'))
					)
				)
		) q
			LEFT JOIN
			dois_prod_curated_parquet.dim_ping_tree ON dim_ping_tree.id = q.ping_tree_id
		WHERE row_number = 1
	),
	req AS (
		SELECT *
		FROM (
			SELECT
				r.id,
				r.created_at,
				r.client_id,
				-- r.payload,
				TRY(CAST(json_extract_scalar(json_extract_scalar(r.payload, '$.applicant_data'), '$.x_clickid') AS UUID)) AS x_clickid,
				ROW_NUMBER() OVER(PARTITION BY r.id ORDER BY r.updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.request r
				INNER JOIN (
					SELECT DISTINCT date_trunc('hour', created_at) dt FROM app
				) sieve ON (
						r.year =	date_format(sieve.dt, '%Y') AND
						r.month =	date_format(sieve.dt, '%m') AND
						r.day =		date_format(sieve.dt, '%d') AND
						r.hour =	date_format(sieve.dt, '%H')
					)
			WHERE
				year IN ('2025', '2026')
				AND r.route_name IN ('api_v2.0_ping_tree_apply')
				AND r.id IN (SELECT request_id FROM app)
		) q
		WHERE row_number = 1
			AND x_clickid IS NOT NULL
	),
	cnv AS (
		SELECT *
		FROM (
			SELECT
				c.id,
				c.status,
				c.created_at,
				c.application_id,
				c.partner_id,
				c.integration_id,
				c.campaign_id,
				c.boosted,
				c.price + c.price_adjustment AS rev,
				c.payout,
				if(c.evaluate_redirect = true, c.redirect_status_name, 'not evaluated') as redirect_status,
				c.funded_at,
				prule.type_name AS payrule,
				ROW_NUMBER() OVER(PARTITION BY c.id ORDER BY c.updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.conversion c
				JOIN utc_sieve ON (
					year = yr AND month = mo AND day = dy AND hour = hr
				)
				JOIN (SELECT DISTINCT id FROM app) a ON a.id = c.application_id
				LEFT JOIN prule_timeline prule ON (prule.id = c.campaign_payout_rule_id AND prule.dt_start <= c.created_at AND COALESCE(c.created_at < prule.dt_end, TRUE))
			WHERE
				year IN ('2025', '2026')
				AND (
					affiliate_id IN (SELECT id FROM dois_prod_curated_parquet.dim_affiliate WHERE dim_affiliate.name = 'Even Financial - Marketplace Results')
					OR
					ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE dim_ping_tree.vertical_id = 20 AND REGEXP_LIKE(dim_ping_tree.name, '(?i)(( |-)Even)'))
				)
		) q
		WHERE row_number = 1
	)

	SELECT
		app.id							AS id,
		TRY(CAST(app.uuid AS UUID))		AS uuid,
		app.status						AS app_status,
		app.original_application_id		AS original_application_id,
		app.request_id					AS request_id,
		app.created_at					AS app_dt,
		COALESCE(app.vertical_id, dim_ping_tree.vertical_id) AS vertical_id,
		app.affiliate_id				AS affiliate_id,
		app.tracking_code_id			AS tracking_code_id,
		dim_tracking_code.public		AS trk_public,
		dim_tracking_code.private		AS trk_private,
		app.ping_tree_id				AS ping_tree_id,
		dim_ping_tree.name				AS ping_tree,
		app.data_client_affiliate_campaign_id AS client_affiliate_campaign_id,
		TRY(CAST(app.data_client_application_id AS UUID))	AS client_application_id,
		app.data_client_reference_id	AS client_reference_id,
		app.min_price					AS min_price,
		app.keywords					AS keywords,
		app.router_log_id				AS router_log_id,
		app.data_phone					AS data_phone,
		app.data_email					AS data_email,

		app.data_dob					AS data_dob,
		app.data_state					AS data_state,
		app.data_NMI					AS data_NMI,
		app.data_RLA					AS data_RLA,
		app.data_bank_account_type		AS data_bank_account_type,
		app.data_credit_score			AS data_credit_score,
		app.data_home_owner				AS data_home_owner,
		app.data_income_type			AS data_income_type,
		app.data_loan_reason			AS data_loan_reason,

		req.x_clickid					AS x_clickid,
		-- json_extract_scalar(json_extract_scalar(req.payload, '$.applicant_data'), '$.x_clickid') AS x_clickid,

		tr_eng.tier_number				AS tr_engagement_tier,
		tr_eng.name						AS tr_engagement,
		tr_camp.name					AS tr_campaign,

		cnv.status						AS cnv_status,
		cnv.id							AS cnv_id,
		cnv.partner_id,
		dim_partner.name				AS partner,
		cnv.campaign_id,
		dim_campaign.name				AS campaign,
		dim_integration.vertical_id		AS cnv_vertical_id,
		cnv.boosted,
		cnv.rev,
		cnv.payout,
		cnv.redirect_status,
		cnv.payrule,
		cnv.created_at					AS cnv_dt,
		cnv.funded_at,

		ROW_NUMBER() OVER(PARTITION BY app.id ORDER BY cnv.id DESC) AS ith_cnv
	FROM
		app
		LEFT JOIN cnv ON cnv.application_id = app.id
		LEFT JOIN req ON req.id = app.request_id

		LEFT JOIN dois_prod_curated_parquet.dim_integration								ON dim_integration.id = cnv.integration_id
		LEFT JOIN dois_prod_curated_parquet.dim_partner									ON dim_partner.id = cnv.partner_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign								ON dim_campaign.id = cnv.campaign_id
		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree								ON dim_ping_tree.id = app.ping_tree_id
		LEFT JOIN dois_prod_curated_parquet.dim_tracking_code							ON dim_tracking_code.id = app.tracking_code_id

		LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign tr_camp				ON tr_camp.campaign_id = tr_eng.campaign_id
),
mrg AS (
	WITH
	dat_mkt AS (
		SELECT
			mkt.id								mkt_id,
			mkt.uuid							mkt_uuid,
			mkt.app_status						mkt_app_status,
			mkt.request_id						mkt_request_id,
			mkt.app_dt							mkt_app_dt,
			mkt.vertical_id						mkt_vertical_id,
			mkt.affiliate_id					mkt_affiliate_id,
			mkt.tracking_code_id				mkt_tracking_code_id,
			mkt.trk_public						mkt_trk_public,
			mkt.trk_private						mkt_trk_private,
			mkt.ping_tree_id					mkt_ping_tree_id,
			mkt.ping_tree						mkt_ping_tree,
			mkt.client_affiliate_campaign_id	mkt_client_affiliate_campaign_id,
			mkt.client_application_id			mkt_client_application_id,
			mkt.client_reference_id				mkt_client_reference_id,
			mkt.tr_engagement_tier				mkt_tr_engagement_tier,
			mkt.tr_engagement					mkt_tr_engagement,
			mkt.tr_campaign						mkt_tr_campaign,
			mkt.keywords						mkt_keywords,
			-- cnv
			mkt.cnv_status						mkt_cnv_status,
			mkt.cnv_vertical_id					mkt_cnv_vertical_id,
			mkt.partner_id						mkt_partner_id,
			mkt.partner							mkt_partner,
			mkt.campaign_id						mkt_campaign_id,
			mkt.campaign						mkt_campaign,
			mkt.rev								mkt_revenue,
			mkt.payout							mkt_payout,
			mkt.redirect_status					mkt_redirect_status,
			mkt.payrule							mkt_payrule,
			-- demo
			mkt.data_email						mkt_data_email,
			mkt.data_dob						mkt_data_dob,
			mkt.data_state						mkt_data_state,
			mkt.data_NMI						mkt_data_NMI,
			mkt.data_RLA						mkt_data_RLA,
			mkt.data_bank_account_type			mkt_data_bank_account_type,
			mkt.data_credit_score				mkt_data_credit_score,
			mkt.data_home_owner					mkt_data_home_owner,
			mkt.data_income_type				mkt_data_income_type,
			mkt.data_loan_reason				mkt_data_loan_reason
		FROM
			dat mkt
		WHERE
			vertical_id = 20
	),
	dat_hyb AS (
		SELECT
			hyb.id								hyb_id,
			hyb.uuid							hyb_uuid,
			hyb.router_log_id					hyb_router_log_id,
			hyb.app_status						hyb_app_status,
			hyb.request_id						hyb_request_id,
			hyb.app_dt							hyb_app_dt,
			hyb.vertical_id						hyb_vertical_id,
			hyb.affiliate_id					hyb_affiliate_id,
			hyb.tracking_code_id				hyb_tracking_code_id,
			hyb.trk_public						hyb_trk_public,
			hyb.trk_private						hyb_trk_private,
			hyb.ping_tree_id					hyb_ping_tree_id,
			hyb.ping_tree						hyb_ping_tree,
			hyb.client_affiliate_campaign_id	hyb_client_affiliate_campaign_id,
			hyb.client_application_id			hyb_client_application_id,
			hyb.client_reference_id				hyb_client_reference_id,
			hyb.tr_engagement_tier				hyb_tr_engagement_tier,
			hyb.tr_engagement					hyb_tr_engagement,
			hyb.tr_campaign						hyb_tr_campaign,
			hyb.min_price						hyb_min_price,
			-- cnv
			hyb.cnv_id							hyb_cnv_id,
			hyb.cnv_dt							hyb_cnv_dt,
			hyb.ith_cnv							hyb_ith_cnv,
			hyb.funded_at						hyb_funded_at,
			hyb.cnv_vertical_id					hyb_cnv_vertical_id,
			hyb.partner_id						hyb_partner_id,
			hyb.partner							hyb_partner,
			hyb.campaign_id						hyb_campaign_id,
			hyb.campaign						hyb_campaign,
			hyb.rev								hyb_revenue,
			hyb.boosted							hyb_boosted,
			hyb.payout							hyb_payout,
			hyb.redirect_status					hyb_redirect_status,
			hyb.payrule							hyb_payrule,
			-- demo
			hyb.data_email						hyb_data_email,
			hyb.data_dob						hyb_data_dob,
			hyb.data_state						hyb_data_state,
			hyb.data_NMI						hyb_data_NMI,
			hyb.data_RLA						hyb_data_RLA,
			hyb.data_bank_account_type			hyb_data_bank_account_type,
			hyb.data_credit_score				hyb_data_credit_score,
			hyb.data_home_owner					hyb_data_home_owner,
			hyb.data_income_type				hyb_data_income_type,
			hyb.data_loan_reason				hyb_data_loan_reason,

			hyb.x_clickid						hyb_x_clickid
		FROM
			dat hyb
		WHERE
			vertical_id NOT IN (20, 23)
	),
	dat_honly AS (
		WITH
		tr_log AS (
			SELECT
				rl.router_log_id,
				MAX(rl.origin_log_id) AS origin_log_id	-- for t2, should point back to originating t1
				-- rl.tier_number,
				-- rl.affiliate_id
			FROM
				traffic_router_prod_processed_iceberg.router_log rl
			WHERE
				rl.router_log_id IN (SELECT DISTINCT router_log_id FROM dat where vertical_id = 23)
				AND creation_ts BETWEEN (SELECT min(dt) FROM utc_sieve) AND (SELECT max(dt) FROM utc_sieve)
				AND affiliate_id IN (SELECT DISTINCT CAST(private AS integer) FROM dois_prod_curated_parquet.dim_affiliate WHERE dim_affiliate.name = 'Even Financial - Marketplace Results')
				AND rl.origin_log_id IS NOT NULL
			GROUP BY 1
		)
		
		SELECT
			tr_log.origin_log_id					honly_origin_log_id,

			-- dat.id								honly_id,
			-- dat.uuid								honly_uuid,
			-- dat.router_log_id					honly_router_log_id,
			-- -- cnv
			-- dat.cnv_id							honly_cnv_id,
			-- dat.cnv_dt							honly_cnv_dt,
			-- dat.ith_cnv							honly_ith_cnv,
			-- dat.funded_at						honly_funded_at,
			-- dat.cnv_vertical_id					honly_cnv_vertical_id,
			-- dat.partner_id						honly_partner_id,
			-- dat.partner							honly_partner,
			-- dat.campaign_id						honly_campaign_id,
			-- dat.campaign							honly_campaign,
			-- dat.rev								honly_revenue,
			-- dat.boosted							honly_boosted,
			-- dat.payout							honly_payout,
			-- dat.redirect_status					honly_redirect_status,
			-- dat.payrule							honly_payrule

			ARRAY_DISTINCT(ARRAY_AGG(dat.uuid))		honly_uuids,
			SUM(dat.rev)							honly_revenue
		FROM
			dat
			LEFT JOIN tr_log ON tr_log.router_log_id = dat.router_log_id
		WHERE
			vertical_id = 23
		GROUP BY 1
	),
	mrg1 AS (
		SELECT
			*
		FROM
			dat_mkt mkt
			LEFT JOIN dat_hyb hyb1	ON mkt_cnv_status IN (4, 5) -- approved|completed: here means DOIS placed a bid
										AND hyb1.hyb_id > mkt_id
										AND hyb1.hyb_x_clickid = mkt_uuid
	)

	SELECT
		mrg1.mkt_id,
		mrg1.mkt_uuid,
		mrg1.mkt_app_status,
		mrg1.mkt_request_id,
		mrg1.mkt_app_dt,
		mrg1.mkt_vertical_id,
		mrg1.mkt_affiliate_id,
		mrg1.mkt_tracking_code_id,
		mrg1.mkt_trk_public,
		mrg1.mkt_trk_private,
		mrg1.mkt_ping_tree_id,
		mrg1.mkt_ping_tree,
		mrg1.mkt_client_affiliate_campaign_id,
		mrg1.mkt_client_application_id,
		mrg1.mkt_client_reference_id,
		mrg1.mkt_tr_engagement_tier,
		mrg1.mkt_tr_engagement,
		mrg1.mkt_tr_campaign,
		mrg1.mkt_keywords,
		mrg1.mkt_cnv_status,
		mrg1.mkt_cnv_vertical_id,
		mrg1.mkt_partner_id,
		mrg1.mkt_partner,
		mrg1.mkt_campaign_id,
		mrg1.mkt_campaign,
		mrg1.mkt_revenue,
		mrg1.mkt_payout,
		mrg1.mkt_redirect_status,
		mrg1.mkt_payrule,
		mrg1.mkt_data_email,
		mrg1.mkt_data_dob,
		mrg1.mkt_data_state,
		mrg1.mkt_data_NMI,
		mrg1.mkt_data_RLA,
		mrg1.mkt_data_bank_account_type,
		mrg1.mkt_data_credit_score,
		mrg1.mkt_data_home_owner,
		mrg1.mkt_data_income_type,
		mrg1.mkt_data_loan_reason,
		
		COALESCE(mrg1.hyb_id,							hyb2.hyb_id)							AS hyb_id,
		COALESCE(mrg1.hyb_uuid,							hyb2.hyb_uuid)							AS hyb_uuid,
		COALESCE(mrg1.hyb_router_log_id,				hyb2.hyb_router_log_id)					AS hyb_router_log_id,
		COALESCE(mrg1.hyb_app_status,					hyb2.hyb_app_status)					AS hyb_app_status,
		COALESCE(mrg1.hyb_request_id,					hyb2.hyb_request_id)					AS hyb_request_id,
		COALESCE(mrg1.hyb_app_dt,						hyb2.hyb_app_dt)						AS hyb_app_dt,
		COALESCE(mrg1.hyb_vertical_id,					hyb2.hyb_vertical_id)					AS hyb_vertical_id,
		COALESCE(mrg1.hyb_affiliate_id,					hyb2.hyb_affiliate_id)					AS hyb_affiliate_id,
		COALESCE(mrg1.hyb_tracking_code_id,				hyb2.hyb_tracking_code_id)				AS hyb_tracking_code_id,
		COALESCE(mrg1.hyb_trk_public,					hyb2.hyb_trk_public)					AS hyb_trk_public,
		COALESCE(mrg1.hyb_trk_private,					hyb2.hyb_trk_private)					AS hyb_trk_private,
		COALESCE(mrg1.hyb_ping_tree_id,					hyb2.hyb_ping_tree_id)					AS hyb_ping_tree_id,
		COALESCE(mrg1.hyb_ping_tree,					hyb2.hyb_ping_tree)						AS hyb_ping_tree,
		COALESCE(mrg1.hyb_client_affiliate_campaign_id,	hyb2.hyb_client_affiliate_campaign_id)	AS hyb_client_affiliate_campaign_id,
		COALESCE(mrg1.hyb_client_application_id,		hyb2.hyb_client_application_id)			AS hyb_client_application_id,
		COALESCE(mrg1.hyb_client_reference_id,			hyb2.hyb_client_reference_id)			AS hyb_client_reference_id,
		COALESCE(mrg1.hyb_tr_engagement_tier,			hyb2.hyb_tr_engagement_tier)			AS hyb_tr_engagement_tier,
		COALESCE(mrg1.hyb_tr_engagement,				hyb2.hyb_tr_engagement)					AS hyb_tr_engagement,
		COALESCE(mrg1.hyb_tr_campaign,					hyb2.hyb_tr_campaign)					AS hyb_tr_campaign,
		COALESCE(mrg1.hyb_min_price,					hyb2.hyb_min_price)						AS hyb_min_price,
		COALESCE(mrg1.hyb_cnv_id,						hyb2.hyb_cnv_id)						AS hyb_cnv_id,
		COALESCE(mrg1.hyb_cnv_dt,						hyb2.hyb_cnv_dt)						AS hyb_cnv_dt,
		COALESCE(mrg1.hyb_ith_cnv,						hyb2.hyb_ith_cnv)						AS hyb_ith_cnv,
		COALESCE(mrg1.hyb_funded_at,					hyb2.hyb_funded_at)						AS hyb_funded_at,
		COALESCE(mrg1.hyb_cnv_vertical_id,				hyb2.hyb_cnv_vertical_id)				AS hyb_cnv_vertical_id,
		COALESCE(mrg1.hyb_partner_id,					hyb2.hyb_partner_id)					AS hyb_partner_id,
		COALESCE(mrg1.hyb_partner,						hyb2.hyb_partner)						AS hyb_partner,
		COALESCE(mrg1.hyb_campaign_id,					hyb2.hyb_campaign_id)					AS hyb_campaign_id,
		COALESCE(mrg1.hyb_campaign,						hyb2.hyb_campaign)						AS hyb_campaign,
		COALESCE(mrg1.hyb_revenue,						hyb2.hyb_revenue)						AS hyb_revenue,
		COALESCE(mrg1.hyb_boosted,						hyb2.hyb_boosted)						AS hyb_boosted,
		COALESCE(mrg1.hyb_payout,						hyb2.hyb_payout)						AS hyb_payout,
		COALESCE(mrg1.hyb_redirect_status,				hyb2.hyb_redirect_status)				AS hyb_redirect_status,
		COALESCE(mrg1.hyb_payrule,						hyb2.hyb_payrule)						AS hyb_payrule,
		COALESCE(mrg1.hyb_data_email,					hyb2.hyb_data_email)					AS hyb_data_email,
		COALESCE(mrg1.hyb_data_dob,						hyb2.hyb_data_dob)						AS hyb_data_dob,
		COALESCE(mrg1.hyb_data_state,					hyb2.hyb_data_state)					AS hyb_data_state,
		COALESCE(mrg1.hyb_data_NMI,						hyb2.hyb_data_NMI)						AS hyb_data_NMI,
		COALESCE(mrg1.hyb_data_RLA,						hyb2.hyb_data_RLA)						AS hyb_data_RLA,
		COALESCE(mrg1.hyb_data_bank_account_type,		hyb2.hyb_data_bank_account_type)		AS hyb_data_bank_account_type,
		COALESCE(mrg1.hyb_data_credit_score,			hyb2.hyb_data_credit_score)				AS hyb_data_credit_score,
		COALESCE(mrg1.hyb_data_home_owner,				hyb2.hyb_data_home_owner)				AS hyb_data_home_owner,
		COALESCE(mrg1.hyb_data_income_type,				hyb2.hyb_data_income_type)				AS hyb_data_income_type,
		COALESCE(mrg1.hyb_data_loan_reason,				hyb2.hyb_data_loan_reason)				AS hyb_data_loan_reason,
		COALESCE(mrg1.hyb_x_clickid,					hyb2.hyb_x_clickid)						AS hyb_x_clickid,

		ARRAY_JOIN(honly_uuids, ', ') AS honly_uuids,
		honly_revenue
	FROM
		mrg1
		LEFT JOIN dat_hyb hyb2	ON mrg1.hyb_id IS NULL -- only join cases where we didn't already find a match via x_clickid
									AND mkt_cnv_status IN (4, 5) -- approved|completed: here means DOIS placed a bid
									AND hyb2.hyb_id > mkt_id
									AND hyb2.hyb_x_clickid IS NULL
									AND hyb2.hyb_data_email = mkt_data_email
									AND mkt_trk_private = element_at(split(hyb2.hyb_trk_private, ':'), -1)
		LEFT JOIN dat_honly ON honly_origin_log_id = mrg1.hyb_router_log_id
)

SELECT
	COALESCE(mrg.mkt_app_dt, bid.request_date)			last_date,
	COALESCE(mrg.mkt_client_application_id, bid.uuid)	bid_uuid,

	CAST(bid.won_bid AS INTEGER)		bid_won,
	CAST(bid.offer_clicked AS INTEGER)	bid_offer_clicked,
	bid.offer_rank						bid_offer_rank,
	bid.bid_price_dollars				bid_price_dollars,
	bid.account_name					bid_account_name,
	bid.sub_account_uuid				bid_sub_account_uuid,
	bid.file_group						bid_file_group,
	bid.partner_id						bid_partner_id,
	bid.max_date						bid_max_date,
	bid.created_at						bid_record_dt,
	bid.request_date					bid_request_dt,
	bid.data_tz							bid_data_tz,

	mrg.*,
	dim_affiliate_mkt.name				mkt_affiliate,
	dim_affiliate_mkt.client_id			mkt_client_id,
	dim_affiliate_hyb.name				hyb_affiliate,
	dim_affiliate_hyb.client_id			hyb_client_id,

	ROW_NUMBER() OVER(PARTITION BY mrg.mkt_id ORDER BY mrg.hyb_id ASC) AS ith_mkt_dup,
	ROW_NUMBER() OVER(PARTITION BY COALESCE(mrg.mkt_client_application_id, bid.uuid), bid.file_group ORDER BY bid.request_date ASC, bid.offer_clicked DESC, mrg.hyb_id ASC) AS ith_bid_dup,
	ROW_NUMBER() OVER(PARTITION BY mrg.hyb_id ORDER BY mrg.hyb_cnv_id ASC) AS ith_hyb_dup,
	ROW_NUMBER() OVER(PARTITION BY hyb_router_log_id ORDER BY mrg.hyb_id ASC) AS ith_router_log_id,
	
	date_diff('second', mrg.mkt_app_dt, bid.request_date)   t_mkt_to_bid,       -- BETWEEN -30 AND 180
	mrg.mkt_payout - bid.bid_price_dollars                  bid_price_error     -- BETWEEN -0.02 AND 0.02
FROM
	mrg
	LEFT JOIN bid	ON bid.uuid = mrg.mkt_client_application_id
					AND mrg.mkt_cnv_status IN (4, 5)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate		dim_affiliate_mkt		ON dim_affiliate_mkt.id = mkt_affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate		dim_affiliate_hyb		ON dim_affiliate_hyb.id = hyb_affiliate_id
