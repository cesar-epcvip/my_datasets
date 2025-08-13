/* marketplace - even
 *	Cesar
 *	v0.0.2
 *	2025-08-06
 */
WITH
prule_timeline AS (
	WITH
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
		p1.updated_at AS dt_start,
		p2.updated_at AS dt_end
	FROM
		prule p1
		LEFT JOIN prule p2 ON (p1.id = p2.id AND p1.row_number = p2.row_number + 1)
),
bid_ AS (
	SELECT *
	FROM (
		SELECT
			TRY(json_extract_scalar(data, '$.lead_uuid'))																	AS uuid,
			TRY(CAST(json_extract_scalar(data, '$.won_bid')				AS boolean))										AS won_bid,
			TRY(CAST(json_extract_scalar(data, '$.offer_clicked')		AS boolean))										AS offer_clicked,
			TRY(CAST(json_extract_scalar(data, '$.offer_rank')			AS double))											AS offer_rank,
			TRY(CAST(regexp_extract(json_extract_scalar(data, '$.bid_price_dollars'), '\$([0-9.]+)', 1) AS DECIMAL(8,2)))	AS bid_price_dollars,
			TRY(CAST(json_extract_scalar(data, '$.request_date')		AS timestamp))										AS request_date,
			TRY(json_extract_scalar(file_meta_data, '$.geographical_timezone'))												AS file_tz,
			TRY(json_extract_scalar(data, '$.account_name'))																AS account_name,
			TRY(json_extract_scalar(data, '$.sub_account_uuid'))															AS sub_account_uuid,
			file_name,
			partner_id,
			max_date,
			created_at,
			ROW_NUMBER() OVER(PARTITION BY hash ORDER BY max_date DESC) AS row_number
		FROM
			dois_prod_raw.partner_disposition_reports
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-08-01 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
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
			offer_rank,
			bid_price_dollars,
			TRY(with_timezone(request_date, file_tz) AT TIME ZONE 'UTC')		AS request_date,
			account_name,
			sub_account_uuid,
			REGEXP_EXTRACT(file_name, '(5KFunds.*?)_[-0-9]{10}', 1)			AS file_group,
			partner_id,
			max_date,
			created_at,
			ROW_NUMBER() OVER(PARTITION BY uuid ORDER BY request_date DESC) AS row_number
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
			request_id,
			created_at,
			vertical_id,
			affiliate_id,
			tracking_code_id,
			ping_tree_id,
			data_client_application_id,
			data_client_reference_id,
			data_client_reference_id_3,
			flags_min_price AS min_price,
			TRY(from_base(element_at(split(data_client_click_id, '~'), 2), 16)) AS router_log_id,
			try(from_base(element_at(split(app.data_client_click_id, '~'), 2), 16)) AS router_log_id,
			try(from_base(element_at(split(app.data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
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
			date(data_dob) AS data_dob,
			data_state,
			data_net_monthly_income,
			data_requested_loan_amount,
			data_bank_account_type,
			data_credit_score,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-08-01 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND vertical_id IN (10, 20)
	) q
	WHERE row_number = 1
),
req AS (
	SELECT *
	FROM (
		SELECT
			id,
			created_at,
			payload,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.request
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-08-01 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND id IN (SELECT request_id FROM app)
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
			LEFT JOIN prule_timeline prule ON (prule.id = c.campaign_payout_rule_id AND prule.dt_start <= c.created_at AND COALESCE(c.created_at < prule.dt_end, TRUE))
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				) OR (
					NOW() <= TIMESTAMP '2025-08-01 00:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
							AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
				)
			)
			AND c.application_id IN (SELECT id FROM app)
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
					>= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			) OR (
				NOW() <= TIMESTAMP '2025-08-01 00:00:00 US/Pacific'
				AND creation_ts
					BETWEEN date_add('day', -14, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
						AND date_add('day', -6, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
			)
		)
),
dat AS (
	SELECT
		app.id							AS id,
		app.uuid						AS uuid,
		app.request_id					AS request_id,
		app.created_at					AS app_dt,
		app.vertical_id					AS vertical_id,
		app.affiliate_id				AS affiliate_id,
		app.tracking_code_id			AS tracking_code_id,
		app.ping_tree_id				AS ping_tree_id,
		app.data_client_application_id	AS client_application_id,
		app.data_client_reference_id	AS client_reference_id,
		app.original_application_id		AS original_application_id,
		app.min_price					AS min_price,
		app.router_log_id				AS router_log_id,
		app.data_phone					AS data_phone,
		app.data_email					AS data_email,
		date(app.data_dob)				AS data_dob,
		app.data_state					AS data_state,
		CAST(app.data_net_monthly_income AS integer)	AS data_NMI,
		CAST(app.data_requested_loan_amount AS integer)	AS data_RLA,
		app.data_bank_account_type		AS data_bank_account_type,
		app.data_credit_score			AS data_credit_score,
		json_extract_scalar(json_extract_scalar(req.payload, '$.applicant_data'), '$.x_clickid') AS x_clickid,
		tr_log.engagement_id			AS tr_engagement_id,
		tr_log.affiliate_id				AS tr_affiliate_id,
		tr_log.aquisition_id			AS tr_aquisition_id,
		tr_log.t1_app_id				AS tr_t1_app_id,
		tr_log.tier_number				AS tr_eng_tier,
		tr_eng.name						AS tr_engagement,
		tr_camp.name					AS tr_campaign,
		dim_integration.vertical_id	AS cnv_vertical_id,
		cnv.partner_id,
		cnv.campaign_id,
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
		LEFT JOIN cnv ON cnv.application_id = app.id
		LEFT JOIN tr_log ON tr_log.router_log_id = app.router_log_id
		LEFT JOIN traffic_router_prod_processed_iceberg.campaign AS tr_camp	ON CAST(tr_camp.campaign_id AS varchar) = app.data_client_reference_id_3
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement AS tr_eng	ON tr_eng.engagement_id = tr_log.engagement_id
		LEFT JOIN dois_prod_curated_parquet.dim_integration					ON dim_integration.id = cnv.integration_id
),
mrg AS (
	SELECT
		mkt.id						mkt_id,
		mkt.uuid					mkt_uuid,
		mkt.request_id				mkt_request_id,
		mkt.app_dt					mkt_app_dt,
		mkt.vertical_id				mkt_vertical_id,
		mkt.affiliate_id			mkt_affiliate_id,
		mkt.tracking_code_id		mkt_tracking_code_id,
		mkt.ping_tree_id			mkt_ping_tree_id,
		mkt.client_application_id	mkt_client_application_id,
		mkt.client_reference_id		mkt_client_reference_id,
		mkt.tr_engagement_id		mkt_tr_engagement_id,
		mkt.tr_affiliate_id			mkt_tr_affiliate_id,
		mkt.tr_aquisition_id		mkt_tr_aquisition_id,
		mkt.tr_t1_app_id			mkt_tr_t1_app_id,
		mkt.tr_engagement			mkt_tr_engagement,
		mkt.tr_campaign				mkt_tr_campaign,
		mkt.partner_id				mkt_partner_id,
		mkt.campaign_id				mkt_campaign_id,
		mkt.rev						mkt_revenue,
		mkt.payout					mkt_payout,
		mkt.redirect_status			mkt_redirect_status,
		mkt.payrule					mkt_payrule,
		-- demo
		mkt.data_dob				mkt_data_dob,
		mkt.data_state				mkt_data_state,
		mkt.data_NMI				mkt_data_NMI,
		mkt.data_RLA				mkt_data_RLA,
		mkt.data_bank_account_type	mkt_data_bank_account_type,
		mkt.data_credit_score		mkt_data_credit_score,

		hyb.id						hyb_id,
		hyb.uuid					hyb_uuid,
		hyb.request_id				hyb_request_id,
		hyb.app_dt					hyb_app_dt,
		hyb.vertical_id				hyb_vertical_id,
		hyb.affiliate_id			hyb_affiliate_id,
		hyb.tracking_code_id		hyb_tracking_code_id,
		hyb.ping_tree_id			hyb_ping_tree_id,
		hyb.client_application_id	hyb_client_application_id,
		hyb.client_reference_id		hyb_client_reference_id,
		hyb.tr_engagement_id		hyb_tr_engagement_id,
		hyb.tr_affiliate_id			hyb_tr_affiliate_id,
		hyb.tr_aquisition_id		hyb_tr_aquisition_id,
		hyb.tr_t1_app_id			hyb_tr_t1_app_id,
		hyb.tr_engagement			hyb_tr_engagement,
		hyb.tr_campaign				hyb_tr_campaign,
		hyb.cnv_vertical_id			hyb_cnv_vertical_id,
		hyb.partner_id				hyb_partner_id,
		hyb.campaign_id				hyb_campaign_id,
		hyb.rev						hyb_revenue,
		hyb.boosted					hyb_boosted,
		hyb.payout					hyb_payout,
		hyb.redirect_status			hyb_redirect_status,
		hyb.payrule					hyb_payrule,
		-- demo
		hyb.data_dob				hyb_data_dob,
		hyb.data_state				hyb_data_state,
		hyb.data_NMI				hyb_data_NMI,
		hyb.data_RLA				hyb_data_RLA,
		hyb.data_bank_account_type	hyb_data_bank_account_type,
		hyb.data_credit_score		hyb_data_credit_score,
		-- cnv
		hyb.cnv_dt					hyb_cnv_dt,
		hyb.funded_at				hyb_funded_at
	FROM
		dat mkt
		LEFT JOIN dat hyb		ON hyb.x_clickid = mkt.uuid AND hyb.vertical_id = 10
	WHERE
		mkt.vertical_id = 20
		AND mkt.campaign_id IN (SELECT id FROM dois_prod_curated_parquet.dim_campaign WHERE partner_id = 260 AND REGEXP_LIKE(name, '(?i)^Even'))
)

SELECT
	bid.uuid				bid_uuid,
	bid.won_bid				bid_won,
	bid.offer_clicked		bid_offer_clicked,
	bid.offer_rank			bid_offer_rank,
	bid.bid_price_dollars	bid_price_dollars,
	bid.request_date		bid_request_date,
	bid.account_name		bid_account_name,
	bid.sub_account_uuid	bid_sub_account_uuid,
	bid.file_group			bid_file_group,
	bid.partner_id			bid_partner_id,
	bid.max_date			bid_max_date,
	bid.created_at			bid_dt,

	mrg.*,

	ROW_NUMBER() OVER(PARTITION BY bid.uuid, mrg.mkt_uuid, mrg.hyb_uuid, mrg.hyb_boosted) AS dup_finder
FROM
	mrg
	FULL OUTER JOIN bid	ON bid.uuid = mrg.mkt_client_application_id