/* evals_summary - v0.1.0
 *  Cesar
 *	2025-12-03
 */
WITH
att AS (
	SELECT
		processed,
		error,
		timeout,
		duped,
		negotitated,
		approved,

		COUNT(*)						AS attempts,
		COUNT(DISTINCT application_id)	AS leads
	FROM
		dois_prod_curated_parquet.fact_attempt
	WHERE
		timezone = 'US_Pacific'
		AND date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H')
			BETWEEN TIMESTAMP '2025-12-02 00:00:00'
				AND TIMESTAMP '2025-12-02 00:59:59'
	GROUP BY 1
),
evals AS (
	SELECT
		lookup_context,
		epcvip_campaign_id,
		adchain_id,
		affiliate_id,

		ping_tree_id,
		vertical_id,
		partner_id,
		campaign_id,

		field,
		step_name,
		step_level,

		COALESCE(
			element_at(split(condition, '\'), -1),
			if(REGEXP_LIKE(reason, '(?i)(is empty|field .+ was not found)|property .+is null'),			'empty field', NULL),
			if(REGEXP_LIKE(reason, '(?i)(value should( |n.t )be|Anura Fraud Detector score should)'),	'value out of range', NULL),
			if(REGEXP_LIKE(reason, '(?i)the .+ service'),           									'Microservice', NULL),
			if(REGEXP_LIKE(reason, '(?i)(not (a )?valid|invalid)'), 									'invalid field', NULL),
			if(REGEXP_LIKE(reason, '(?i)skip'),                     									'skipped eval', NULL)
		) AS condition,

		regexp_replace(
			regexp_replace(
				trim(regexp_extract(reason, '(?i)error:(.+)$', 1)),
				'".+?"', '..'
			),
			'(Rate: .+?%\.)|(Id: .+?\.)|((?<=Postal code is not valid):.+$)|((?<=Application has an active bid.)+$)', '..'
		) AS reason,

		status_name = 'approved'    AS is_approved,

		CAST(at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC') AS TIMESTAMP) AS dt,
		-- from_unixtime(7200 * floor(to_unixtime(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')) / 7200)) AS dt,	/* date_trunc 2-hour periods */
		
		element_at(arbitrary(list_uuid), 1)    AS uuid_example,
		sum(num_evaluation_result)  AS ct
	FROM
		dois_prod_curated_parquet.mtx_campaign_evaluation_agg
	WHERE
		(
			(
				-- periodically update just the past 3 hours or so
				NOW() > TIMESTAMP '2025-08-01 12:00:00 US/Pacific'
				AND at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC')
					-- >= date_add('hour', -24, date_trunc('hour', NOW()))
					>= date_add('hour', -3, date_trunc('hour', NOW()))
			) OR (
				-- first run pulls the past day
				NOW() <= TIMESTAMP '2025-08-01 12:00:00 US/Pacific'
				AND at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC')
					-- >= date_add('day', -5, date_trunc('day', NOW()))
					>= date_add('hour', -24, date_trunc('hour', NOW()))
			) OR (
				-- periodically cull to just the past week by running a full refresh on Fridays at 11pm
				date_format(NOW() AT TIME ZONE 'US/Pacific', '%W %H:') = 'Friday 23:'
				AND minute(NOW()) > 30
				AND at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC')
					>= date_add('day', -5, date_trunc('day', NOW()))
			)
		)
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15
)

SELECT
	evals.lookup_context,
	evals.epcvip_campaign_id,
	evals.adchain_id,
	evals.campaign_id,
	evals.affiliate_id,
	evals.ping_tree_id,
	evals.partner_id,
	evals.vertical_id,
	evals.field,
	evals.step_name,
	evals.step_level,
	evals.condition,
	evals.reason,
	evals.is_approved,
	evals.dt,
	evals.uuid_example,
	evals.ct,

	dim_campaign.name   AS campaign,
	dim_ping_tree.name  AS ping_tree,
	dim_partner.name    AS partner,
	dim_affiliate.name  AS affiliate,
	dim_client.name     AS client
FROM evals
	LEFT JOIN dois_prod_curated_parquet.dim_campaign    ON dim_campaign.id = evals.campaign_id
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree   ON dim_ping_tree.id = evals.ping_tree_id
	LEFT JOIN dois_prod_curated_parquet.dim_partner     ON dim_partner.id = evals.partner_id
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate   ON dim_affiliate.id = evals.affiliate_id
	LEFT JOIN dois_prod_curated_parquet.dim_client      ON dim_client.id = dim_affiliate.client_id