/* marketplace - even
*	Cesar
*	v0.0.10
*	2025-09-18
*/

/* TODO
need to include a way to group by funded date, ensuring all the data is included for at least the last month of funded data...

*/

WITH
prule_timeline AS (
	WITH
	prule AS (
		SELECT
			id,
			campaign_id,
			created_at,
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
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number + 1)
),
bid_ AS (
	SELECT *
	FROM (
		SELECT
			data_lead_uuid																			AS uuid,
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
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day), '%Y-%m-%d')
						>= date_add('day', -5, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day), '%Y-%m-%d')
						BETWEEN date_add('day', -45+28, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -4, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND REGEXP_LIKE(file_name, 'Second_Look_Demand_Reporting_-_5KFunds')
	) q
	WHERE row_number = 1
),
bid AS (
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
app AS (
	SELECT *
	FROM (
		SELECT
			id,
			uuid,
			status,
			request_id,
			created_at,
			COALESCE(vertical_id, (SELECT pt.vertical_id FROM dois_prod_curated_parquet.dim_ping_tree pt WHERE pt.id = ping_tree_id)) AS vertical_id,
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
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -45, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND (
				(
					ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE dim_ping_tree.vertical_id = 10)
					AND
					affiliate_id IN (SELECT id FROM dois_prod_curated_parquet.dim_affiliate WHERE dim_affiliate.name = 'Even Financial - Marketplace Results')
				) OR (
					ping_tree_id IN (SELECT id FROM dois_prod_curated_parquet.dim_ping_tree WHERE dim_ping_tree.vertical_id = 20 AND REGEXP_LIKE(dim_ping_tree.name, '(?i)(( |-)Even)'))
				)
			)
	) q
	WHERE row_number = 1
),
trev AS (
	SELECT
		router_log_id,
		sum(gross_revenue) FILTER(WHERE tier_number = 1)	AS T1_gross_revenue,
		sum(gross_revenue) FILTER(WHERE tier_number != 1)	AS nonT1_gross_revenue
		-- sum(affiliate_payout)	AS affiliate_payout
	FROM
		traffic_router_prod_curated_iceberg.traffic_event
	WHERE
		(
			(
				NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
				AND creation_ts
					>= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
				AND creation_ts
					BETWEEN date_add('day', -45, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
		AND event IN ('LFUND', 'LSLD', 'DLSLD', 'CPC', 'ULSLD')
		-- AND tier_number != 1
		AND affiliate_id IN (SELECT DISTINCT from_base(private, 10) FROM dois_prod_curated_parquet.dim_affiliate WHERE dim_affiliate.name = 'Even Financial - Marketplace Results')
		AND campaign_id IN (SELECT campaing_id FROM traffic_router_prod_curated_iceberg.campaigns WHERE type BETWEEN 0 AND 3 AND affiliate_id IN (503948))
	GROUP BY 1
),
req AS (
	SELECT *
	FROM (
		SELECT
			r.id,
			r.created_at,
			r.client_id,
			-- r.payload,
			TRY(json_extract_scalar(json_extract_scalar(r.payload, '$.applicant_data'), '$.x_clickid')) AS x_clickid,
			ROW_NUMBER() OVER(PARTITION BY r.id ORDER BY r.updated_at DESC) AS row_number
		FROM
			(SELECT DISTINCT request_id FROM app) a
			JOIN dois_prod_processed_parquet.request r ON r.id = a.request_id
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -45, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND r.route_name IN ('api_v2.0_ping_tree_apply')
			-- AND id IN (SELECT request_id FROM app WHERE vertical_id != 20)
	) q
	WHERE row_number = 1
		AND x_clickid IS NOT NULL
),
res AS (
	SELECT *
	FROM (
		SELECT
			-- r.id,
			r.request_id,
			r.response_time,
			ROW_NUMBER() OVER (partition BY r.id ORDER BY r.updated_at DESC) AS row_number
		FROM
			(SELECT DISTINCT request_id FROM app) a
			JOIN dois_prod_processed_parquet.response r ON r.request_id = a.request_id
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -45, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			-- AND request_id IN (SELECT request_id FROM app WHERE vertical_id != 20)
	) q
	WHERE row_number = 1
),
cnv AS (
	SELECT *
	FROM (
		SELECT
			c.id,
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
			-- JOIN (SELECT DISTINCT id FROM app) a ON a.id = c.application_id
			LEFT JOIN prule_timeline prule ON (prule.id = c.campaign_payout_rule_id AND prule.dt_start <= c.created_at AND COALESCE(c.created_at < prule.dt_end, TRUE))
		WHERE
			(
				(
					NOW() > TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -8, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-09-18 13:35:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')

						BETWEEN date_add('day', -45, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
dat AS (
	SELECT
		app.id							AS id,
		app.uuid						AS uuid,
		app.status						AS app_status,
		app.original_application_id		AS original_application_id,
		app.request_id					AS request_id,
		app.created_at					AS app_dt,
		COALESCE(app.vertical_id, dim_ping_tree.vertical_id) AS vertical_id,
		app.affiliate_id				AS affiliate_id,
		app.tracking_code_id			AS tracking_code_id,
		app.ping_tree_id				AS ping_tree_id,
		  dim_ping_tree.name			AS ping_tree,
		app.data_client_affiliate_campaign_id AS client_affiliate_campaign_id,
		app.data_client_application_id	AS client_application_id,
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

		res.response_time				AS DOIS_response_time,

		tr_eng.tier_number				AS tr_engagement_tier,
		tr_eng.name						AS tr_engagement,
		tr_camp.name					AS tr_campaign,

		cnv.id							AS cnv_id,
		cnv.partner_id,
		  dim_partner.name				AS partner,
		cnv.campaign_id,
		  dim_campaign.name				AS campaign,
		  dim_integration.vertical_id	AS cnv_vertical_id,
		cnv.boosted,
		cnv.rev,
		cnv.payout,
		cnv.redirect_status,
		cnv.payrule,
		cnv.created_at					AS cnv_dt,
		cnv.funded_at
	FROM
		app
		LEFT JOIN req ON req.id = app.request_id
		LEFT JOIN res ON res.request_id = app.request_id
		LEFT JOIN cnv ON cnv.application_id = app.id
		LEFT JOIN dois_prod_curated_parquet.dim_integration								ON dim_integration.id = cnv.integration_id
		LEFT JOIN dois_prod_curated_parquet.dim_partner									ON dim_partner.id = cnv.partner_id
		LEFT JOIN dois_prod_curated_parquet.dim_campaign								ON dim_campaign.id = cnv.campaign_id
		LEFT JOIN dois_prod_curated_parquet.dim_ping_tree								ON dim_ping_tree.id = app.ping_tree_id

		LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign tr_camp				ON tr_camp.campaign_id = tr_eng.campaign_id
),
mrg AS (
	SELECT
		mkt.id								mkt_id,
		mkt.uuid							mkt_uuid,
		mkt.app_status						mkt_app_status,
		mkt.request_id						mkt_request_id,
		mkt.app_dt							mkt_app_dt,
		mkt.vertical_id						mkt_vertical_id,
		mkt.affiliate_id					mkt_affiliate_id,
		mkt.tracking_code_id				mkt_tracking_code_id,
		mkt.ping_tree_id					mkt_ping_tree_id,
		mkt.ping_tree						mkt_ping_tree,
		mkt.client_affiliate_campaign_id	mkt_client_affiliate_campaign_id,
		mkt.client_application_id			mkt_client_application_id,
		mkt.client_reference_id				mkt_client_reference_id,
		mkt.DOIS_response_time				mkt_DOIS_response_time,
		mkt.tr_engagement_tier				mkt_tr_engagement_tier,
		mkt.tr_engagement					mkt_tr_engagement,
		mkt.tr_campaign						mkt_tr_campaign,
		mkt.cnv_vertical_id					mkt_cnv_vertical_id,
		mkt.partner_id						mkt_partner_id,
		mkt.partner							mkt_partner,
		mkt.campaign_id						mkt_campaign_id,
		mkt.campaign						mkt_campaign,
		mkt.rev								mkt_revenue,
		mkt.payout							mkt_payout,
		mkt.redirect_status					mkt_redirect_status,
		mkt.payrule							mkt_payrule,
		mkt.keywords						mkt_keywords,
		-- demo
		mkt.data_dob						mkt_data_dob,
		mkt.data_state						mkt_data_state,
		mkt.data_NMI						mkt_data_NMI,
		mkt.data_RLA						mkt_data_RLA,
		mkt.data_bank_account_type			mkt_data_bank_account_type,
		mkt.data_credit_score				mkt_data_credit_score,
		mkt.data_home_owner					mkt_data_home_owner,
		mkt.data_income_type				mkt_data_income_type,
		mkt.data_loan_reason				mkt_data_loan_reason,

		hyb.id								hyb_id,
		hyb.uuid							hyb_uuid,
		hyb.router_log_id					hyb_router_log_id,
		hyb.app_status						hyb_app_status,
		hyb.request_id						hyb_request_id,
		hyb.app_dt							hyb_app_dt,
		hyb.vertical_id						hyb_vertical_id,
		hyb.affiliate_id					hyb_affiliate_id,
		hyb.tracking_code_id				hyb_tracking_code_id,
		hyb.ping_tree_id					hyb_ping_tree_id,
		hyb.ping_tree						hyb_ping_tree,
		hyb.client_affiliate_campaign_id	hyb_client_affiliate_campaign_id,
		hyb.client_application_id			hyb_client_application_id,
		hyb.client_reference_id				hyb_client_reference_id,
		hyb.DOIS_response_time				hyb_DOIS_response_time,
		hyb.tr_engagement_tier				hyb_tr_engagement_tier,
		hyb.tr_engagement					hyb_tr_engagement,
		hyb.tr_campaign						hyb_tr_campaign,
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
		hyb.min_price						hyb_min_price,
		-- demo
		hyb.data_dob						hyb_data_dob,
		hyb.data_state						hyb_data_state,
		hyb.data_NMI						hyb_data_NMI,
		hyb.data_RLA						hyb_data_RLA,
		hyb.data_bank_account_type			hyb_data_bank_account_type,
		hyb.data_credit_score				hyb_data_credit_score,
		hyb.data_home_owner					hyb_data_home_owner,
		hyb.data_income_type				hyb_data_income_type,
		hyb.data_loan_reason				hyb_data_loan_reason,
		-- cnv
		hyb.cnv_id							hyb_cnv_id,
		hyb.cnv_dt							hyb_cnv_dt,
		hyb.funded_at						hyb_funded_at,
		-- non T1
		trev.T1_gross_revenue				hyb_T1_gross,
		trev.nonT1_gross_revenue			hyb_nonT1_gross
	FROM
		dat mkt
		LEFT JOIN dat hyb		ON hyb.x_clickid = mkt.uuid AND hyb.vertical_id = 10
		LEFT JOIN trev			ON trev.router_log_id = hyb.router_log_id AND hyb.boosted != TRUE
	WHERE
		mkt.ping_tree_id IN (
			SELECT id
			FROM dois_prod_curated_parquet.dim_ping_tree
			WHERE vertical_id = 20 AND REGEXP_LIKE(name, '(?i)(( |-)Even)')
		)
		AND mkt.vertical_id = 20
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

	dim_affiliate_mkt.name				mkt_affiliate,
	dim_affiliate_mkt.client_id			mkt_client_id,
	dim_affiliate_hyb.name				hyb_affiliate,
	dim_affiliate_hyb.client_id			hyb_client_id,

	mrg.*,

	ROW_NUMBER() OVER(PARTITION BY mrg.hyb_id ORDER BY mrg.hyb_cnv_id ASC) AS ith_hyb_dup,
	ROW_NUMBER() OVER(PARTITION BY mrg.mkt_id ORDER BY mrg.hyb_id ASC) AS ith_mkt_dup,
	ROW_NUMBER() OVER(PARTITION BY COALESCE(mrg.mkt_client_application_id, bid.uuid), bid.file_group ORDER BY bid.request_date ASC, bid.offer_clicked DESC, mrg.hyb_id ASC) AS ith_bid_dup
FROM
	mrg
	LEFT JOIN bid	ON bid.uuid = mrg.mkt_client_application_id
						AND mrg.mkt_campaign_id IS NOT NULL
						AND date_diff('second', mrg.mkt_app_dt, bid.request_date) BETWEEN -30 AND 120
						AND mrg.mkt_payout - bid.bid_price_dollars BETWEEN -0.02 AND 0.02
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate dim_affiliate_mkt			ON dim_affiliate_mkt.id = mkt_affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate dim_affiliate_hyb			ON dim_affiliate_hyb.id = hyb_affiliate_id
