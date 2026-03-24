/* SM_lookups_dataset - v0.1.0 - 2024-11-13
* Cesar
*/

WITH
applications AS (
	SELECT *
	FROM (
	SELECT
		DATE_FORMAT(DATE_TRUNC('hour', an.created_at AT TIME ZONE 'US/Pacific'), '%Y-%m-%d %H:%i:%s') AS dt,
		created_at,

		an.id AS application_id,
		an.applicant_id,
		an.affiliate_id,
		an.status,
		an.status_name,
		an.vertical_id,
		an.ping_tree_id,
		an.traffic_source_id,

		json_extract_scalar(an.data_client_application_lookup_context, '$[0]') AS client_application_lookup_context,
		an.data_home_owner,
		an.data_income_type,
		an.data_income_type_name,
		an.data_loan_reason,
		an.data_loan_reason_name,
		an.data_credit_score,
		an.data_credit_score_name,
		an.data_months_at_bank,
		an.data_months_at_employer,
		an.data_net_monthly_income,
		an.data_net_yearly_income,
		an.data_pay_frequency_name,
		an.data_requested_loan_amount,

		CONCAT(an.data_geo_ip_country_iso_code, ':', an.data_state) AS geo,

		TRY_CAST(an.flags_dupes_last_7d AS int) AS flags_dupes_last_7d,
		TRY_CAST(an.flags_dupes_last_15d AS int) AS flags_dupes_last_15d,
		TRY_CAST(an.flags_dupes_last_30d AS int) AS flags_dupes_last_30d,

		an.flags_machine_learning,
		/* this flag can include mulitple keys. here, we ignore mmh-ml-4 and concat any others */
		array_join(
			array_sort(array_remove(MAP_KEYS(CAST(JSON_PARSE(an.flags_machine_learning) AS MAP(VARCHAR, JSON))), 'mmh-ml-4')),
			'|'
		) AS flags_ML_version,

		an.dtype,

		an.data_fraud_detector_context_anura_score				AS anura_score,

		an.flags_ping_tree_lookup_processor_status_name         AS ptlp_status_name,
		an.flags_ping_tree_lookup_processor_error               AS ptlp_error,
		an.flags_ping_tree_lookup_processor_service_id          AS ptlp_service_id,
		an.flags_ping_tree_lookup_processor_processing_time     AS ptlp_processing_time,
		an.flags_ping_tree_lookup_processor_status              AS ptlp_status,
		an.flags_ping_tree_lookup_processor_model_version       AS ptlp_model_version,
		an.flags_ping_tree_lookup_processor_model_weight        AS ptlp_model_weight,
		an.flags_ping_tree_lookup_processor_successful_lookup_service_id AS ptlp_successful_lookup_service_id,

		/* ML or SM model version */
		IF(an.flags_ping_tree_lookup_processor_service_id IS NULL,

			'no lookup',

			IF(split_part(an.flags_ping_tree_lookup_processor_service_id, '.', 4) = 'machine_learning',

				/* for ML, find the ML flag excluding the unrelated mmh-ml-4 */
				array_join(
					array_sort(array_remove(MAP_KEYS(CAST(JSON_PARSE(an.flags_machine_learning) AS MAP(VARCHAR, JSON))), 'mmh-ml-4')),
					'|'
				),

				IF(split_part(an.flags_ping_tree_lookup_processor_service_id, '.', 4) = 'statistical',
					
					/* otherwise, for SM, correct v1 to v1.0.0 */
					IF(
						an.flags_ping_tree_lookup_processor_model_version = 'v1',
						'v1.0.0',
						an.flags_ping_tree_lookup_processor_model_version
					),

					/* if neither ML or SM, then identify the lookup service */
					an.flags_ping_tree_lookup_processor_service_id
				)
			)
		) AS lookup_version,

		ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) as row_number
	FROM
		dois_prod_processed_parquet.application_normalized an
	WHERE
		an.test = FALSE
		AND (
			(
				/* subsequent runs only query the past day */
				NOW() > TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= date_add('hour', -48, NOW())
			) OR (
				/* first run pulls the entire daterange */
				NOW() <= TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
			)
		)
		AND an.flags_ping_tree_lookup_processor_service_id IS NOT NULL
	) q
	WHERE q.row_number = 1
), conversions AS (
	SELECT *
	FROM (
	SELECT
		cv.id                      AS conversion_id,
		cv.status                  AS conversion_status,
		cv.status_name             AS conversion_status_name,
		cv.boosted,
		cv.application_id,
		cv.partner_id,
		cv.campaign_id,
		cv.redirect_status,
		cv.redirect_status_name,
		cv.price,
		cv.price_adjustment,
		cv.payout,
		ROW_NUMBER() OVER(PARTITION BY id order by updated_at desc) as row_number
	FROM
		dois_prod_processed_parquet.conversion cv
	WHERE
		cv.test = FALSE
		AND (
			(
				/* subsequent runs only query the past day */
				NOW() > TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= date_add('hour', -48, NOW())
			) OR (
				/* first run pulls the entire daterange */
				NOW() <= TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
			)
		)
	) q
	WHERE q.row_number = 1
),
lookups_ AS (
	SELECT
		l.application_id,
		COALESCE(SPLIT_PART(l.service_id, '.', 6), '')						AS service_id_part6,
		COALESCE(SPLIT_PART(l.service_id, '.', 7), '')						AS service_id_part7,
		JSON_EXTRACT_SCALAR(l.data, '$.client_application_id')				AS lookups_application_id,
		JSON_EXTRACT_SCALAR(l.data, '$.client_application_lookup_context[0]') AS lookups_context,
		ARRAY_JOIN(
			CAST(
				JSON_EXTRACT(l.data, '$.client_application_lookup_context[1]')
				AS array(varchar)
			), ','
		)																	AS lookups_context_lvl,
		JSON_EXTRACT_SCALAR(l.data, '$.home_owner')							AS lookups_home_owner,
		JSON_EXTRACT_SCALAR(l.data, '$.income_type')						AS lookups_income_type,
		JSON_EXTRACT_SCALAR(l.data, '$.income_type_name')					AS lookups_income_type_name,
		JSON_EXTRACT_SCALAR(l.data, '$.loan_reason')						AS lookups_loan_reason,
		JSON_EXTRACT_SCALAR(l.data, '$.loan_reason_name')					AS lookups_loan_reason_name,
		JSON_EXTRACT_SCALAR(l.data, '$.credit_score')						AS lookups_credit_score,
		JSON_EXTRACT_SCALAR(l.data, '$.credit_score_name')					AS lookups_credit_score_name,
		JSON_EXTRACT_SCALAR(l.data, '$.months_at_bank')						AS lookups_months_at_bank,
		JSON_EXTRACT_SCALAR(l.data, '$.months_at_employer')					AS lookups_months_at_employer,
		JSON_EXTRACT_SCALAR(l.data, '$.net_monthly_income')					AS lookups_net_monthly_income,
		JSON_EXTRACT_SCALAR(l.data, '$.net_yearly_income')					AS lookups_net_yearly_income,
		JSON_EXTRACT_SCALAR(l.data, '$.pay_frequency_name')					AS lookups_pay_frequency_name,
		JSON_EXTRACT_SCALAR(l.data, '$.pay_last_date')						AS lookups_pay_last_date,
		ROW_NUMBER() OVER(PARTITION BY l.uuid order by updated_at desc) as row_number
	FROM
		dois_prod_processed_parquet.ping_tree_lookup_result l
	WHERE
		l.status IN (4, 5)
			/*
			2		in_progress	The lookup was executed, the result isn't processed yet
			4		completed	The lookup succeeded
			5		approved	The lookup succeeded AND was used to update the application data
			6		denied		The lookup failed to find a result
			10		blocked		The lookup result was invalid
			11		error		An error occurred when processing the lookup
			*/

		AND (
			(
				/* subsequent runs only query the past day */
				NOW() > TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= date_add('hour', -48, NOW())
			) OR (
				/* first run pulls the entire daterange */
				NOW() <= TIMESTAMP '2024-11-13 12:00:00 US/Pacific'
				AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
					>= TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
			)
		)
		-- AND date_parse(concat(l.year, '-', lpad(l.month, 2, '0'), '-', lpad(l.day, 2, '0')), '%Y-%m-%d') >= date '2024-05-20'

		AND l.service_id NOT IN (
			'epcvip.ping_tree.lookup.internal.statistical',
			'epcvip.ping_tree.lookup.external.machine_learning.ml-lead-values-auto'
		)
	ORDER BY
		service_id_part6 DESC
),
lookups AS (
	SELECT
		application_id,
		COUNT(service_id_part6) AS lookup_ct,

		ARRAY_JOIN(ARRAY_AGG(COALESCE(service_id_part6, '')), '|')				AS lookups_source,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(service_id_part7, '')), '|')				AS lookups_source_level,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_context, '')), '|')				AS lookups_context,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_context_lvl, '')), '|')			AS lookups_context_lvl,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_home_owner, '')), '|')			AS lookups_home_owner,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_income_type, '')), '|')			AS lookups_income_type,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_income_type_name, '')), '|')		AS lookups_income_type_name,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_loan_reason, '')), '|')			AS lookups_loan_reason,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_loan_reason_name, '')), '|')		AS lookups_loan_reason_name,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_credit_score, '')), '|')			AS lookups_credit_score,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_credit_score_name, '')), '|')		AS lookups_credit_score_name,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_months_at_bank, '')), '|')		AS lookups_months_at_bank,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_months_at_employer, '')), '|')	AS lookups_months_at_employer,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_net_monthly_income, '')), '|')	AS lookups_net_monthly_income,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_net_yearly_income, '')), '|')		AS lookups_net_yearly_income,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_pay_frequency_name, '')), '|')	AS lookups_pay_frequency_name,
		ARRAY_JOIN(ARRAY_AGG(COALESCE(lookups_pay_last_date, '')), '|')			AS lookups_pay_last_date
	FROM
		lookups_
	WHERE
		row_number = 1
	GROUP BY 1
),
ping_tree_test_tags AS (
	SELECT *
	FROM (VALUES
		/* Various */
		(4441, 	'QS - LT SE - Remarketing QS',										'ML + SM',		date '2024-08-29',	NULL),
		(4261, 	'QS - LT SE - Remarketing QS',										'ML + SM',		date '2024-08-29',	NULL),
		(4261,	'QS - LT SE - Remarketing QS',										'ML',			NULL,				date '2024-08-28'),
		(4443, 	'GLA - Teapot SE - Remarketing GLA',								'ML + SM',		date '2024-08-29',	NULL),
		(4286, 	'GLA - Teapot SE - Remarketing GLA',								'ML + SM',		date '2024-08-29',	NULL),
		(4286,	'GLA - Teapot SE - Remarketing GLA',								'ML',			NULL,				date '2024-08-28'),
		(4447, 	'GLA - LT SE - glaRLA5ML5',											'ML + SM',		date '2024-08-30',	NULL),
		(3981, 	'GLA - LT SE - glaRLA5ML5',											'ML + SM',		date '2024-08-30',	NULL),
		(3981,	'GLA - LT SE - glaRLA5ML5',											'ML',			NULL,				date '2024-08-29'),
		(4444, 	'FLD - LT SE - FLD5ML3',											'ML + SM',		date '2024-08-29',	NULL),
		(3969, 	'FLD - LT SE - FLD5ML3',											'ML + SM',		date '2024-08-29',	NULL),
		(3969, 	'FLD - LT SE - FLD5ML3',											'ML',			NULL,				date '2024-08-28'),
		(4293, 	'FLD - Teapot SE - Remarketing FLD',								'ML + SM',		date '2024-08-29',	NULL),
		(4295, 	'FLD - Teapot SE - Remarketing FLD',								'ML + SM',		date '2024-08-29',	NULL),
		(4442, 	'FLD - Teapot SE - Remarketing FLD',								'ML + SM',		date '2024-08-29',	NULL),
		(4293, 	'FLD - Teapot SE - Remarketing FLD',								'ML',			NULL,				date '2024-08-28'),
		(4295, 	'FLD - Teapot SE - Remarketing FLD',								'ML',			NULL,				date '2024-08-28'),
		(4445, 	'SMO - Teapot SE - smofb',											'ML + SM',		date '2024-08-29',	NULL),
		(4236, 	'SMO - Teapot SE - smofb',											'ML + SM',		date '2024-08-29',	NULL),
		(4236,	'SMO - Teapot - smofb',												'ML',			NULL,				date '2024-08-28'),
		(4316,	'FLA - AI SE',														'ML + SM',		NULL,				date '2024-06-10'),
		(4316,	'FLA - AI SE',														'SM',			date '2024-06-11',	NULL),
		(4383,	'FLA - AI SE',														'ML + SM',		NULL,				date '2024-06-10'),
		(4383,	'FLA - AI SE - FLA4MLA - RLAV6',									'SM',			date '2024-06-11',	NULL),
		(4362,	'FLA - AI SE - PWIS',												'ML + SM',		NULL,				date '2024-07-25'),
		(4362,	'FLA - AI SE - PWIS',												'SM',			date '2024-07-26',	NULL),
		(4363,	'FLA - AI SE - PWIS',												'ML + SM',		NULL,				date '2024-07-25'),
		(4363,	'FLA - AI SE - PWIS',												'SM',			date '2024-07-26',	NULL),

		/* ML & SM */
		(4287,	'GLA - Teapot SE - glaRLA5ML5',										'ML + SM',		date '2024-08-29',	NULL),
		(4395,	'GLA - Teapot SE - glaRLA5ML5',										'ML + SM',		date '2024-08-29',	NULL),
		(4448, 	'GLA - LT SE - glaRLA5ML5 - RLAV7',									'ML + SM',		NULL,				NULL),
		(4423, 	'GLA - LT SE - glaRLA5ML5 - RLAV7',									'ML + SM',		NULL,				NULL),
		(4393, 	'AEF - SE - RMTS 27',												'ML + SM',		NULL,				NULL),
		(4297, 	'AEF - SE - RMTS 27',												'ML + SM',		NULL,				NULL),
		(4428, 	'FLA - Teapot SE - Remarketing FLA',								'ML + SM',		NULL,				NULL),
		(4291, 	'FLA - Teapot SE - Remarketing FLA',								'ML + SM',		NULL,				NULL),
		(4427, 	'FLA - Teapot SE - Remarketing FLA',								'ML + SM',		NULL,				NULL),
		(4392,	'FLA - AS SE - BST',												'ML + SM',		NULL,				NULL),
		(4385,	'FLA - AS SE - BST',												'ML + SM',		NULL,				NULL),
		(4394, 	'FLA - Teapot SE - Remarketing FLAFB',								'ML + SM',		NULL,				NULL),
		(4289, 	'FLA - Teapot SE - Remarketing FLAFB',								'ML + SM',		NULL,				NULL),
		(4312,	'Hamlet - NR',														'ML + SM',		NULL,				NULL),
		(4193,	'Hamlet - NR',														'ML + SM',		NULL,				NULL),
		(4369,	'Ingenious - LT SE - PWIS - TLDC',									'ML + SM',		NULL,				NULL),
		(4371,	'Ingenious - LT SE - PWIS - TLDC',									'ML + SM',		NULL,				NULL),
		(4382, 	'MPP - SE - RMTS 27',												'ML + SM',		NULL,				NULL),
		(4296, 	'MPP - SE - RMTS 27',												'ML + SM',		NULL,				NULL),
		(4307, 	'QS - LT SE - qsdefaultnominRLADOWN2',								'ML + SM',		NULL,				NULL),
		(3992, 	'QS - LT SE - qsdefaultnominRLADOWN2',								'ML + SM',		NULL,				NULL),
		(4282,	'QS - Teapot - RLADOWN2',											'ML + SM',		NULL,				NULL),
		(4378,	'QS - Teapot - RLADOWN2',											'ML + SM',		NULL,				NULL),
		(4381, 	'QS - Teapot SE - qsdupsnominRLADOWN1',								'ML + SM',		NULL,				NULL),
		(4279, 	'QS - Teapot SE - qsdupsnominRLADOWN1',								'ML + SM',		NULL,				NULL),
		(4430, 	'QS - Teapot SE - qsdupsnominRLADOWN1',								'ML + SM',		NULL,				NULL),

		/* SM */
		(4301,	'FLA - AI SE - FLA4ML5',											'SM',			NULL,				NULL),
		(4418,	'internal - SE highaccept - RLAv6 - PWIS - NewCred',				'SM',			NULL,				NULL),
		(4419,	'internal - SE highaccept - RLAv6 - PWIS',							'SM',			NULL,				NULL),
		(4417,	'internal - SE highaccept - PWIS',									'SM',			NULL,				NULL),
		(4416,	'internal - SE highaccept',											'SM',			NULL,				NULL),
		(4454,	'Spooky Debt MB - SE highaccept - Even First Look',					'SM',			NULL,				NULL),
		(4449,	'Spooky Debt MB - SE highaccept - 1L test control',					'SM',			NULL,				NULL),
		(4450,	'Spooky Debt MB - SE highaccept - QS First Look',					'SM',			NULL,				NULL),
		(4432,	'Spark - SE highaccept',											'SM',			NULL,				NULL),
		(4433,	'Spark - LT SE',													'SM',			NULL,				NULL),
		(4438,	'QS - SE highaccept',												'SM',			NULL,				NULL),
		(4408,	'IS - Teapot SE',													'SM',			NULL,				NULL),
		(4305,	'GLA - Teapot SE',													'SM',			NULL,				NULL),
		(4390,	'FLD - SE highaccept - FLD5ML-SM - BST',							'SM',			NULL,				NULL),
		(4302,	'FLD - SE highaccept - FLD5ML-SM',									'SM',			NULL,				NULL),
		(4342,	'Avenuelink - NR',													'SM',			NULL,				NULL),
		(4374,	'Avenuelink - NR - PWIS',											'SM',			NULL,				NULL),
		(4343,	'Avenuelink - NR - SuperAgg',										'SM',			NULL,				NULL),
		(4375,	'Avenuelink - Teapot',												'SM',			NULL,				NULL),
		(4373,	'Avenuelink 1+3',													'SM',			NULL,				NULL),
		(4404,	'FLA - LM SE - FLA4MLA - RLAV6',									'SM',			NULL,				NULL),
		(4387,	'FLA - LM SE - PWIS',												'SM',			NULL,				NULL),
		(4384,	'GLA - ITM',														'SM',			NULL,				NULL),
		(4347,	'IS - RS SE - RLA5',												'SM',			NULL,				NULL),
		(4344,	'Lending Pocket - RLAV6 - TEST Super Agg',							'SM',			NULL,				NULL),
		(4306,	'internal - LT SE - No Dot818',										'SM',			NULL,				NULL),
		(4300,	'internal - Teapot SE',												'SM',			NULL,				NULL),
		(4360,	'internal - Teapot SE - PWIS',										'SM',			NULL,				NULL),
		(4367,	'internal - Teapot SE - RLAv6 - PWIS',								'SM',			NULL,				NULL),
		(4379,	'internal - Teapot SE - RLAv6 - PWIS - NewCred',					'SM',			NULL,				NULL),
		(4366,	'internal - Teapot - PWIS TLDC',									'SM',			date '2024-05-07',	NULL),
		(4468,	'internal - Teapot SE - RLAv6 - PWIS - NewCred - No LendRev Test',	'SM',			NULL,				NULL),

		/* ML */
		(4003,	'Alber - AI SE - AIMAUTO1',											'ML',			NULL,				NULL),
		(4011,	'Alber - AI SE - AIMBLST1',											'ML',			NULL,				NULL),
		(4192,	'Alber - LT SE - AIMAUTO1',											'ML',			NULL,				NULL),
		(4012,	'Alber - LT SE - AIMBLST1 - MLSA',									'ML',			NULL,				NULL),
		(4018,	'Anthony - LM SE',													'ML',			NULL,				NULL),
		(4195,	'Anthony - LT SE',													'ML',			NULL,				NULL),
		(3968,	'FLA - AI SE - FLD5ML3',											'ML',			NULL,				NULL),
		(3967,	'FLA - SE highaccept - FLD5ML3',									'ML',			NULL,				NULL),
		(4096,	'GLA - glaRLA5ML5 - MLSA',											'ML',			NULL,				NULL),
		(4047,	'Hamlet - Dot818 - HIMRLAD4',										'ML',			NULL,				NULL),
		(4022,	'Hamlet LM SE - HIMBLST1',											'ML',			NULL,				NULL),
		(4194,	'Hamlet LT SE - HIMBLST1',											'ML',			NULL,				NULL),
		(4370,	'Ingenious - LT SE - TLDC',											'ML',			NULL,				NULL),
		(3657,	'Lead Finance',														'ML',			NULL,				NULL),
		(3715,	'QS - dot818',														'ML',			NULL,				NULL),
		(4257,	'QS - LT SE - catchall',											'ML',			NULL,				NULL),
		(4260,	'QS - LT SE - qsdupsnominRLADOWN1',									'ML',			NULL,				NULL),
		(4278,	'QS - Teapot - catchall',											'ML',			NULL,				NULL),
		(4274,	'QS - Teapot - email',												'ML',			NULL,				NULL),
		(4283,	'QS - Teapot - Remarketing QS',										'ML',			NULL,				NULL)
	) as t(id, test_tag, test_group, dt_start, dt_end)
)
SELECT
	app.*,
	dim_affiliate.name AS affiliate,
	dim_affiliate.client_id AS affiliate_client_id,
	dim_traffic_source.name AS traffic_source,
	dim_ping_tree.name AS ping_tree_name,
	dim_partner.name AS conversion_partner,

	c.conversion_id,
	c.conversion_status,
	c.conversion_status_name,
	c.partner_id,
	c.campaign_id,
	c.redirect_status,
	c.redirect_status_name,
	c.price,
	c.price_adjustment,
	c.payout,

	bst.partner_id AS boosted_partner_id,
	bst.campaign_id AS boosted_campaign_id,
	bst.redirect_status AS boosted_redirect_status,
	bst.price AS boosted_price,
	bst.price_adjustment AS boosted_price_adjustment,
	bst.payout AS boosted_payout,

	l.lookup_ct,
	l.lookups_source,
	l.lookups_source_level,
	l.lookups_context,
	l.lookups_home_owner,
	l.lookups_income_type,
	l.lookups_income_type_name,
	l.lookups_loan_reason,
	l.lookups_loan_reason_name,
	l.lookups_credit_score,
	l.lookups_credit_score_name,
	l.lookups_months_at_bank,
	l.lookups_months_at_employer,
	l.lookups_net_monthly_income,
	l.lookups_net_yearly_income,
	l.lookups_pay_frequency_name,
	l.lookups_pay_last_date,

	pttt.test_group									AS pt_test_group,
	COALESCE(pttt.test_tag, dim_ping_tree.name)		AS pt_test_tag,

	array_join(array_sort(array_distinct(
		array_agg(app.lookup_version) OVER(
			PARTITION BY app.dt, app.ping_tree_id
			ORDER BY app.created_at ASC
			)
	)), '|') AS lookup_versions_in_period
FROM
	applications app
	LEFT JOIN conversions c
		ON (c.application_id = app.application_id AND c.boosted != TRUE)
	LEFT JOIN conversions bst
		ON (bst.application_id = app.application_id AND bst.boosted = TRUE)

	LEFT JOIN lookups l
		ON l.application_id = app.application_id

	LEFT JOIN ping_tree_test_tags pttt
		ON (
			pttt.id = app.ping_tree_id
			AND COALESCE(app.created_at >= pttt.dt_start, TRUE)
			AND COALESCE(app.created_at <= pttt.dt_end, TRUE)
		)

	LEFT JOIN dois_prod_curated_parquet.dim_partner
		ON (dim_partner.id = c.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate
		ON (dim_affiliate.id = app.affiliate_id)
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree
		ON (dim_ping_tree.id = app.ping_tree_id)
	LEFT JOIN dois_prod_curated_parquet.dim_traffic_source
		ON (dim_traffic_source.id = app.traffic_source_id)