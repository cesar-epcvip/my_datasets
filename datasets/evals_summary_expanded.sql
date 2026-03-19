/* evals_summary_expanded - v0.1.0
 *	Cesar
 *	2026-03-19
 */
WITH
options AS (
	SELECT
		(NOW() < TIMESTAMP '2026-03-19 11:00:00 US/Pacific')
		OR
		(date_format(NOW() AT TIME ZONE 'US/Pacific', '%d %H:') = '15 23:' AND minute(NOW()) > 30)
			AS backfill
),
date_params AS (
	SELECT
		IF ((SELECT backfill FROM options),
			date_format(date_add('hour',  -25, date_trunc('hour', NOW())), '%Y-%m-%d %H'),
			date_format(date_add('hour',   -4, date_trunc('hour', NOW())), '%Y-%m-%d %H')
		) AS st,

		IF ((SELECT backfill FROM options),
			date_format(date_add('hour',   -2, date_trunc('hour', NOW())), '%Y-%m-%d %H'),
			date_format(date_add('second', -1, date_trunc('hour', NOW())), '%Y-%m-%d %H')
		) AS ed
),
conversion as (
	select
		*,
		ROW_NUMBER() OVER(PARTITION BY application_id ORDER BY id ASC) AS ith_cnv
	FROM
		(
			select
				id,
				application_id,
				campaign_id,
				boosted,
				row_number() over (partition by id order by updated_at desc) as row_number
			from
				dois_prod_processed_parquet.conversion
			where
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) q
	WHERE
		row_number = 1
),
application as (
	SELECT
		app.id,
		app.data_client_application_lookup_context,
		app.uuid,
		app.request_id,
		-- try(cast(app.data_client_reference_id_3 as integer)) as epcvip_camp_id,
		-- try(cast(app.data_client_reference_id_2 as integer)) as adchain_id
		app.engagement_payout_rule,
		NULL as epcvip_camp_id,
		NULL as adchain_id
	FROM
		(
			select
				id,
				uuid,
				request_id,
				data_client_application_lookup_context,
				-- data_client_reference_id_3,
				-- data_client_reference_id_2,
				TRY(from_base(element_at(split(data_client_click_id, '~'), 3), 10))	AS engagement_payout_rule,
				row_number() over (partition by id order by updated_at desc) as row_number
			from
				dois_prod_processed_parquet.application_normalized
			where
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) app
	WHERE
		app.row_number = 1
),
request AS (
	SELECT
		*
	FROM
		(
			SELECT
				id,
				client_id,
				-- json_extract_scalar(payload, '$.original_timeout') AS original_timeout,
				json_extract_scalar(payload, '$.timeout') AS timeout,
				created_at,
				ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
			FROM
				dois_prod_processed_parquet.request
			WHERE
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
				AND route_name = 'api_v2.0_ping_tree_apply'
		) q
	WHERE
		row_number = 1
),
campaign_evaluation_result as (
	SELECT
		eval.reason,
		date_trunc('hour', eval.created_at) AS eval_dt,
		regexp_extract(eval.reason, 'Field\s?"(.*?)"', 1) as field,
		coalesce(
			regexp_extract(eval.reason, 'condition\s?"(.*?)"\.', 1),
			regexp_extract(eval.reason, 'criteria for:\s?(.*?)\.', 1)
		) as condition,
		coalesce(
			regexp_extract(eval.reason, ': The value\s?"(.*?)"', 1),
			regexp_extract(eval.reason, 'This value should\s?(.*).', 1),
			regexp_extract(eval.reason, 'The value you selected\s?(.*).', 1)
		) as eval_value,
		eval.status_name,
		eval.uuid,
		eval.application_id,
		eval.ping_tree_id,
		eval.affiliate_id,
		eval.campaign_id,
		eval.integration_id,
		eval.partner_id,
		eval.vertical_id,
		eval.step,
		eval.step_name,
		eval.step_level,
		eval.end_time,
		cnv.id IS NOT NULL AS is_accepted,
		
		-- this returns the relevant conversion for this attempt (it will be 1 for evals up to the first conversion)
		MIN(cnv.ith_cnv) OVER(PARTITION BY eval.application_id ORDER BY eval.sequence_number DESC) AS ith_cnv
	FROM
		(
			SELECT
				reason,
				created_at,
				status_name,
				uuid,
				application_id,
				ping_tree_id,
				affiliate_id,
				campaign_id,
				integration_id,		-- for merging w/ prequal
				partner_id,
				vertical_id,
				step,
				step_name,
				step_level,
				end_time,			-- for timing calc
				sequence_number,	-- for sorting
				row_number() over (partition by cer.uuid order by cer.updated_at desc) as row_number
			FROM
				dois_prod_processed_parquet.campaign_evaluation_result as cer
			WHERE
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) eval
		LEFT JOIN conversion cnv on(cnv.application_id = eval.application_id AND cnv.campaign_id = eval.campaign_id)
	WHERE
		eval.row_number = 1
),
att_prequal as (
	select
		application_id,
		integration_id,
		error,
		timeout,
		approved,
		updated_at
	FROM
		(
			SELECT
				application_id,
				integration_id,
				error,
				timeout,
				approved,
				updated_at,
				row_number() over (partition by id order by updated_at desc) as row_number
			from
				dois_prod_processed_parquet.attempt_prequalifier
			where
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) preq
	WHERE row_number = 1
),
attempt as (
	SELECT
		att.*,
		-- this returns the relevant conversion for this attempt (it will be 2 for attempts that come after the first conversion)
		MIN(cnv.ith_cnv) OVER(PARTITION BY att.application_id ORDER BY att.id DESC) AS ith_cnv
	FROM
		(
			select
				id,
				application_id,
				campaign_id,
				response_code,
				TRY(CAST(error AS tinyint))				AS error,
				TRY(CAST(timeout AS tinyint))			AS timeout,
				TRY(CAST(duped AS tinyint))				AS duped,
				TRY(CAST(IF(response_code = 203 AND duped = true, 0, 1) as tinyint)) AS processed,
				TRY(CAST(negotiated AS tinyint))		AS negotiated,
				TRY(CAST(approved AS tinyint))			AS approved,
				TRY(CAST(expedited AS tinyint))			AS expedited,

				TRY(CAST(json_extract_scalar(flags, '$.soft_timeout') = 'true' AS tinyint)) AS is_soft_timeout,
				TRY(CAST(json_extract_scalar(flags, '$.request_terminate') = 'true' AS tinyint)) AS is_request_terminate,	-- true indicates that the attempt completed after we responded to the affiliate

				row_number() OVER (partition by id order by updated_at desc) AS row_number
			from
				dois_prod_processed_parquet.attempt
			where
				concat(year, '-', month, '-', day, ' ', hour)
					BETWEEN (SELECT st FROM date_params)
						AND (SELECT ed FROM date_params)
		) att
		left join conversion cnv on(cnv.application_id = att.application_id AND cnv.campaign_id = att.campaign_id)
	WHERE
		att.row_number = 1
),
dat AS (
	SELECT
		app.data_client_application_lookup_context AS lookup_context,
		app.epcvip_camp_id					AS epcvip_campaign_id,
		app.adchain_id,
		--	req.client_id,

		cer.eval_dt							AS dt,
		cer.affiliate_id,
		cer.ping_tree_id,
		cer.vertical_id,
		cer.partner_id,
		cer.campaign_id,
		cer.is_accepted,

		cer.field,
		--	cer.step,
		cer.step_name,
		cer.step_level,
		COALESCE(
			element_at(split(cer.condition, '\'), -1),
			if(REGEXP_LIKE(reason, '(?i)(is empty|field .+ was not found)|property .+is null'),			'empty field', NULL),
			if(REGEXP_LIKE(reason, '(?i)(value should( |n.t )be|Anura Fraud Detector score should)'),	'value out of range', NULL),
			if(REGEXP_LIKE(reason, '(?i)the .+ service'),												'Microservice', NULL),
			if(REGEXP_LIKE(reason, '(?i)(not (a )?valid|invalid)'),										'invalid field', NULL),
			if(REGEXP_LIKE(reason, '(?i)skip'),															'skipped eval', NULL)
		) AS condition,

		regexp_replace(
			regexp_replace(
				trim(regexp_extract(cer.reason, '(?i)error:(.+)$', 1)),
				'".+?"', '..'
			),
			'((?i)uuid: ?[a-f0-9-]+)|(\(public:.+?, private:.+\))|(Rate: .+?%\.)|(Id: .+?\.)|((?<=Postal code is not valid):.+$)|((?<=Application has an active bid.)+$)', '..'
		) AS reason,

		cer.status_name = 'approved'		AS eval_approved,

		--	cer.eval_value					AS "value",
		cer.ith_cnv,

		preq.approved						AS att_preq_approved,
		preq.error							AS att_preq_error,
		preq.timeout						AS att_preq_timeout,

		-- time budget logic
		-- request timeout  -  elapsed since request  >=  campaign timeout
		(
			COALESCE(TRY(CAST(req.timeout AS DECIMAL(8,2))), 0)								-- requested timeout, already includes a 2-second buffer
			-
			date_diff('second', req.created_at, COALESCE(preq.updated_at, cer.end_time))	-- elapsed since request
		) >= if(
			-- for details, see https://vipepc.atlassian.net/browse/DOIS-2358?focusedCommentId=111451
			dim_campaign.aggregator = true,
			dim_campaign.timeout,			-- if aggregator, assume worst-case wait
			4								-- otherwise (direct lender), assume 4 sec historical average
		) as has_enough_time,

		att.response_code					AS att_response_code,
		att.error							AS att_error,
		att.timeout							AS att_timeout,
		att.duped							AS att_dupes,
		att.approved						AS att_approved,
		att.expedited						AS att_expedited,
		att.negotiated						AS att_negotiated,
		att.processed						AS att_processed,

		att.is_soft_timeout					AS att_is_soft_timeout,
		att.is_request_terminate			AS att_is_request_terminate,

		tr_eng.tier_number					AS engagement_tier,

		count(cer.uuid)						AS ct,
		--	filter(array_agg(distinct app.uuid), el -> el is not null) as list_uuid
		ARBITRARY(app.uuid)					AS uuid_example
	FROM
		campaign_evaluation_result cer
		LEFT JOIN dois_prod_curated_parquet.dim_campaign on(dim_campaign.id = cer.campaign_id)
		LEFT JOIN application app	on(app.id = cer.application_id)
		LEFT JOIN att_prequal preq	on(preq.application_id = cer.application_id AND preq.integration_id = cer.integration_id AND cer.status_name = 'approved')
		LEFT JOIN request req		on(req.id = app.request_id)
		LEFT JOIN attempt att		on(att.application_id = cer.application_id AND att.campaign_id = cer.campaign_id)

		LEFT JOIN traffic_router_prod_processed_iceberg.engagement_payout_rule tr_epr	ON tr_epr.engagement_payout_rule_id = app.engagement_payout_rule
		LEFT JOIN traffic_router_prod_processed_iceberg.engagement tr_eng				ON tr_eng.engagement_id = tr_epr.engagement_id
	GROUP BY
		01, 02, 03, 04, 05, 06, 07, 08, 09, 10,
		11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
		21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
		31, 32
)


SELECT
	dat.*,
	dim_campaign.name				AS campaign,
	dim_campaign.threshold			AS cpg_threshold,
	dim_campaign.tier_threshold		AS cpg_tier_threshold,
	dim_integration.vertical_id		AS cpg_vertical_id,
	dim_integration.aggregator		AS is_aggregator,
	dim_ping_tree.name				AS ping_tree,
	dim_partner.name				AS partner,
	dim_affiliate.name				AS affiliate,
	dim_client.name					AS client
FROM dat
	LEFT JOIN dois_prod_curated_parquet.dim_campaign	ON dim_campaign.id = dat.campaign_id
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree	ON dim_ping_tree.id = dat.ping_tree_id
	LEFT JOIN dois_prod_curated_parquet.dim_partner		ON dim_partner.id = dat.partner_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate	ON dim_affiliate.id = dat.affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_client		ON dim_client.id = dim_affiliate.client_id
	LEFT JOIN dois_prod_curated_parquet.dim_integration	ON dim_integration.id = dim_campaign.integration_id
