/* bidloss v2.1.3 - 2025-01-09
*/
WITH
/* here we pull the dois version and client_ref_id (this is probably best done in a curated table) */
app AS (
	SELECT *
	FROM (
		SELECT
			app.created_at,
			app.id,
			app.request_id,
			app.data_client_reference_id_2,
			row_number() over (partition by app.id order by app.updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.application_normalized app
		WHERE
			( /* date partition filter */
				(
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -96, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-01-09 17:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
	) q
	WHERE row_number = 1
),
res AS (
	SELECT *
	FROM (
		SELECT
			res.id AS response_id,
			res.request_id,
			app.id AS application_id,
			
			app.data_client_reference_id_2,

			/* DOIS version */
			regexp_extract(replace(json_extract_scalar(res.response_headers, '$.server[0]'), 'DOIS ', ''), '(v?\d+\.\d+\.\d+)') as version,
			/* instances where a decline response is generated for a state blocklist which we force the redirect to a specific affiliate account */
			res.payload like '%x_clickid=%' AS dl_forced_redirect,
			ROW_NUMBER() OVER(PARTITION BY res.id ORDER BY res.updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.response res
			JOIN app ON app.request_id = res.request_id
		WHERE
			( /* date partition filter */
				(
					date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -96, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-01-09 17:00:00 US/Pacific'
					AND date_parse(concat(year, '-', lpad(month,2,'0'), '-', lpad(day,2,'0'), ' ', lpad(hour,2,'0')), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2024-10-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
	) q
	WHERE row_number = 1
),

/* here we pull the boost settings to determine which apps are elegible for boost */
pf AS (
	SELECT
		id, boost, updated_at,
		ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
	FROM
		dois_prod_processed_parquet.partner_feature
),
partner_boost_timeline AS (
	SELECT
		pf.id AS partner_id,
		pf.updated_at AS dt_start,
		pf2.updated_at AS dt_end,
		pf.boost
	FROM
		pf
		LEFT JOIN pf pf2 ON pf.id = pf2.id AND pf.row_number = pf2.row_number + 1
	WHERE
		pf.boost = TRUE
),

cf AS (
	SELECT
		campaign_id, boost, updated_at,
		ROW_NUMBER() OVER(PARTITION BY campaign_id ORDER BY updated_at DESC) AS row_number
	FROM
		dois_prod_processed_parquet.campaign_feature
),
campaign_boost_timeline AS (
	SELECT
		cf.campaign_id,
		cf.updated_at AS dt_start,
		cf2.updated_at AS dt_end,
		cf.boost
	FROM
		cf
		LEFT JOIN cf cf2 ON cf.campaign_id = cf2.campaign_id AND cf.row_number = cf2.row_number + 1
	WHERE
		cf.boost = TRUE
)

/* all together now */
SELECT
	pbtl.boost AS pbtl_bst,
	cbtl.boost AS cbtl_bst,

	/* boost index tags the first sale regardless whether there was a second sale */
	ROW_NUMBER() OVER(
		PARTITION BY bl.application_id, bl.negotiation_campaign_id, bl.last_bid
		ORDER BY bl.boosted DESC, bl.created_at DESC
		) AS boost_index,
	
	/* for price adjustment impact */
	lead(bl.negotiation_price, 1, 0.0) OVER(
		PARTITION BY bl.application_id, bl.boosted
		ORDER BY bl.total_negotiation_price DESC, bl.negotiation_campaign_id ASC
	    ) AS next_highest_negotiation_price,
	lead(bl.negotiation_price_adjustment, 1, 0.0) OVER(
		PARTITION BY bl.application_id, bl.boosted
		ORDER BY bl.total_negotiation_price DESC, bl.negotiation_campaign_id ASC
	    ) AS next_highest_negotiation_price_adjustment,

	bl.*,
	
	dim_orig_campaign_neg.name AS negotiation_original_campaign_name,
	dim_campaign_neg.threshold AS negotiation_campaign_threshold,
	dim_campaign_cnv.threshold AS conversion_campaign_threshold,

	res.data_client_reference_id_2,
	res.version AS DOIS_version,
	res.dl_forced_redirect AS dl_forced_redirect
FROM
	dois_prod_business_intelligence_parquet.report_campaign_negotiation_breakdown_v2 bl
	LEFT JOIN res							ON (res.application_id = bl.application_id)
	LEFT JOIN partner_boost_timeline pbtl	ON (pbtl.partner_id = bl.negotiation_partner_id AND bl.created_at >= pbtl.dt_start AND COALESCE(bl.created_at < pbtl.dt_end, TRUE))
	LEFT JOIN campaign_boost_timeline cbtl	ON (cbtl.campaign_id = bl.negotiation_original_campaign_id AND bl.created_at >= cbtl.dt_start AND COALESCE(bl.created_at < cbtl.dt_end, TRUE))
	LEFT JOIN dois_prod_curated_parquet.dim_campaign dim_campaign_cnv		ON (dim_campaign_cnv.id = bl.conversion_campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign dim_campaign_neg		ON (dim_campaign_neg.id = bl.negotiation_campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign dim_orig_campaign_neg	ON (dim_orig_campaign_neg.id = bl.negotiation_original_campaign_id)
WHERE
	(
		(
			date between current_date + interval '-3' day
				and current_date + interval '-1' day
		) OR (
			NOW() <= TIMESTAMP '2025-01-09 17:00:00 US/Pacific'
			AND date between date '2024-01-01'
				and current_date + interval '-1' day
		)
	)
	AND timezone = 'US_Pacific'