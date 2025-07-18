/* evals_summary - v0.0.4 - 2025-07-17
 *  Cesar
 *
 *	- 2025-06-17 - on fridays at 11pm, query pulls a full week, allowing for a periodic dataset cull
 */
WITH
evals AS (
	SELECT
		lookup_context,
		epcvip_campaign_id,
		adchain_id,
		campaign_id,
		affiliate_id,
		ping_tree_id,
		partner_id,
		vertical_id,
		field,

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
			'(Rate: .+?%\.)|(id: .+?\.)|((?<=Postal code is not valid):.+$)', '..'
		) AS reason,

		status_name = 'approved'    AS is_approved,
		to_unixtime(at_timezone(with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific'), 'UTC')) AS dt,
		
		element_at(arbitrary(list_uuid), 1)    AS uuid_example,
		sum(num_evaluation_result)  AS ct
	FROM
		dois_prod_curated_parquet.mtx_campaign_evaluation_agg
	WHERE
		(
			(
				-- periodically update just the past day or so
				with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')
					>= date_add('hour', -26, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific'))
			) OR (
				-- periodically cull to just the past week by running a full refresh on Fridays at 11pm
				date_format(NOW() AT TIME ZONE 'US/Pacific', '%W %H:') = 'Friday 23:'
				AND with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')
					>= date_add('day', -5, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific'))
			) OR (
				-- first run pulls the past week
				NOW() <= TIMESTAMP '2025-07-17 17:00:00 US/Pacific'
				AND with_timezone(date_parse(concat(to_iso8601(date), ' ', hour), '%Y-%m-%d %H'), 'US/Pacific')
					>= date_add('hour', -2, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific'))
					-- >= date_add('day', -7, date_trunc('day', NOW() AT TIME ZONE 'US/Pacific'))
			)
		)
	GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13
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