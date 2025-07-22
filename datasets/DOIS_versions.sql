/* DOIS versions - v0.9.4 - 2025-02-28
	Cesar Sanchez
	See ENG-25140
		ENG-26112
	Data in US/Pacific
*/
WITH
res AS (
	SELECT *
	FROM (
		SELECT
			created_at,
			id,
			request_id,
			response_code,
			response_time,
			regexp_extract(replace(json_extract_scalar(response_headers, '$.server[0]'), 'DOIS ', ''), '(v.*)') as version,
			/* this check allows us to exclude instances which a decline response is generated for a state blocklist which we force the redirect to a specific affiliate account */
			payload LIKE '%x_clickid=%' AS dl_forced_redirect,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.response
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
	) q
	WHERE row_number = 1
),
req AS (
	SELECT *
	FROM (
		SELECT
			id,
			route_name,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.request
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
			AND (route_name = 'api_v2.0_ping_tree_apply' OR route_name IS NULL)
	) q
	WHERE row_number = 1
),
app AS (
	SELECT *
	FROM (
		SELECT
			app.created_at,
			app.id,
			app.uuid,
			app.request_id,
			app.vertical_id,
			app.affiliate_id,
			app.ping_tree_id,
			app.test,
			app.deduplication_hash,
			coalesce(app.flags_dupe, 'false') as dupe,
			app.status_name,
			row_number() over (partition by app.id order by app.updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.application_normalized app
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
	) q
	WHERE row_number = 1
),
cnv AS (
	SELECT *
	FROM (
		SELECT
			cv.created_at,
			cv.id,
			cv.application_id,
			cv.campaign_id,
				dim_campaign.name AS campaign,
				dim_campaign.negotiable,
			cv.price,
			cv.price_adjustment,
			if(cv.evaluate_redirect = true, cv.redirect_status_name, 'completed') as redirect_status_name,		-- °J°
			row_number() over (partition by cv.id order by cv.updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.conversion cv
			LEFT JOIN dois_prod_curated_parquet.dim_campaign on dim_campaign.id = cv.campaign_id
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
	) q
	WHERE row_number = 1
),
tcb AS (
	SELECT
		application_id,
		
		array_min(array_distinct(filter(
			array_agg(original_application_id),
			x -> x IS NOT NULL
		)))															AS original_application_id,
		-- application_id = original_application_id					AS is_first,

		count(uuid)													AS ct,
		sum(cast(status_name = 'approved' as integer))				AS ct_approved,
		sum(cast(status_name = 'pending' as integer))				AS ct_pending,
		sum(cast(status_name = 'denied' as integer))				AS ct_denied,
		sum(cast(status_name = 'pending' as integer)) = count(uuid)	AS all_pending
	FROM (
		SELECT
			created_at,
			uuid,
			application_id,
			original_application_id,
			status_name,
			row_number() over (partition by uuid order by updated_at desc) as row_number
		FROM
			dois_prod_processed_parquet.tier_campaign_buffer tcb
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
		) q
	WHERE
		q.row_number = 1
	GROUP BY 1
),
att AS (
	SELECT
		application_id,
		MIN(created_at)									AS created_at,
		count(id)										AS ct,
		SUM(CAST(approved = TRUE AS INTEGER))			AS approvals,
		SUM(response_time)								AS response_time,
		SUM(if(approved = true, response_time, 0))		AS approval_response_time
	FROM (
		SELECT
			att.created_at,
			att.id,
			att.application_id,
			att.response_time,
			att.approved,
			ROW_NUMBER() OVER(PARTITION BY att.id ORDER BY att.updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.attempt att
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN date_add('hour', -4, NOW())
							AND NOW()
				) OR (
					NOW() <= TIMESTAMP '2025-02-28 17:50:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						BETWEEN TIMESTAMP '2025-02-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
							AND NOW()
				)
			)
			AND att.duped = false
			AND att.response_code <> 203
		) q
	WHERE
		q.row_number = 1
	GROUP BY 1
),
dat AS (
	SELECT
		from_unixtime(3600 * floor(to_unixtime(res.created_at) / 3600))					AS created_dt /* trunc by hour */,
		res.version																		AS DOIS_version,
		regexp_extract(res.version, '(v?\d+\.\d+\.\d+)')								AS DOIS_version_patch,
		res.dl_forced_redirect,
		res.response_code <> 200														AS response_error,
		app.vertical_id,
		app.affiliate_id,
		orig_app.affiliate_id															AS orig_affiliate_id,
		app.ping_tree_id,
		app.dupe																		AS app_is_dupe,
		/*10*/
		req.route_name																	AS req_route,
		cnv.campaign_id																	AS cnv_campaign_id,
		cnv.campaign																	AS cnv_campaign,
		cnv.negotiable																	AS cnv_is_negotiable,
		app.test,
		/*15*/
		app.deduplication_hash = orig_app.deduplication_hash							AS dedup_hash_matches,
		tcb.all_pending,
		CASE
			WHEN price >= 200	THEN 200
			WHEN price >= 130	THEN 130
			WHEN price >= 100	THEN 100
			WHEN price >=  60	THEN  60
			WHEN price >=  30	THEN  30
			WHEN price >=  20	THEN  20
			WHEN price >=   2	THEN   2
			WHEN price >=   0.5	THEN   0.5
			WHEN price >=   0	THEN   0
			ELSE NULL
			END																			AS price_bucket,
		(res.request_id * 101 + 7) % 6													AS rand_bucket,

		COUNT(*)																		AS ct,
		COUNT(app.id)																	AS ct_applications,
		SUM(CAST(app.dupe = 'true' AS INTEGER))											AS ct_dupe,
		SUM(CAST(app.status_name = 'approved' AS INTEGER))								AS ct_approved,
		SUM(att.ct)																		AS ct_attempts,
		SUM(att.approvals)																AS ct_attempts_approved,
		SUM(CAST(app.status_name = 'approved' AS INTEGER))								AS ct_sold,
		SUM(cnv.price) + SUM(cnv.price_adjustment)										AS tot_revenue,
		SUM(tcb.ct)																		AS ct_bids,
		SUM(tcb.ct_approved)															AS ct_bids_approved,
		SUM(tcb.ct_denied)																AS ct_bids_denied,
		SUM(tcb.ct_pending)																AS ct_bids_pending,
		SUM(CAST(cnv.redirect_status_name = 'completed' AS INTEGER))					AS ct_redirected,
		SUM(res.response_time)															AS tot_response_time,
		SUM(IF(app.status_name != 'approved', 0, res.response_time))					AS tot_approval_response_time,
		SUM(att.response_time)															AS tot_attempt_response_time,
		SUM(IF(app.status_name = 'approved', 0, att.approval_response_time))			AS tot_attempt_approval_response_time,
		element_at(array_agg(app.id), 1)												AS sample_application,
		element_at(
			array_agg(concat(
				coalesce(orig_app.uuid, '-'),
				'|',
				coalesce(app.uuid, '-')
			) ORDER BY app.id),
			1
		)																				AS sample_application_uuids,
		element_at(array_agg(res.request_id), 1)										AS sample_request
	FROM
		app
		FULL OUTER JOIN res ON res.request_id = app.request_id
		LEFT JOIN req ON req.id = res.request_id
		LEFT JOIN tcb ON tcb.application_id = app.id
		LEFT JOIN app orig_app ON tcb.original_application_id = orig_app.id
		LEFT JOIN att ON att.application_id = app.id
		LEFT JOIN cnv ON cnv.application_id = app.id
	GROUP BY
		1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19
)
SELECT
	date_parse(date_format(created_dt AT TIME ZONE 'US/Pacific', '%Y-%m-%d %H:%i:%s'), '%Y-%m-%d %H:%i:%s') AS created_dt,
	dat.DOIS_version,
	dat.DOIS_version_patch,
	dat.dl_forced_redirect,
	dat.response_error,
	dat.vertical_id,
	  dim_vertical.name				AS vertical,
	dat.affiliate_id,
	  dim_affiliate.name			AS affiliate,
	  dim_affiliate.private			AS affiliate_private,
	  dim_affiliate.public			AS affiliate_public,
	  dim_affiliate.tier_name		AS affiliate_tier,
	  dim_affiliate.client_id		AS client_id,
	  dim_client.name				AS client,
	dat.orig_affiliate_id,
	  orig_dim_aff.name				AS orig_affiliate,
	  orig_dim_aff.private			AS orig_affiliate_private,
	  orig_dim_aff.public			AS orig_affiliate_public,
	dat.ping_tree_id,
	  dim_ping_tree.name			AS ping_tree,
	dat.app_is_dupe,
	dat.req_route,
	dat.cnv_campaign_id,
	dat.cnv_campaign,
	dat.cnv_is_negotiable,
	dat.test,
	dat.dedup_hash_matches,
	dat.all_pending,
	dat.price_bucket,
	dat.rand_bucket,

	dat.ct,
	dat.ct_applications,
	dat.ct_dupe,
	dat.ct_approved,
	dat.ct_attempts,
	dat.ct_attempts_approved,
	dat.ct_sold,
	dat.tot_revenue,
	dat.ct_bids,
	dat.ct_bids_approved,
	dat.ct_bids_denied,
	dat.ct_bids_pending,
	dat.ct_redirected,
	dat.tot_response_time,
	dat.tot_approval_response_time,
	dat.tot_attempt_response_time,
	dat.tot_attempt_approval_response_time,
	dat.sample_application,
	dat.sample_application_uuids,
	dat.sample_request
FROM
	dat
	LEFT JOIN dois_prod_curated_parquet.dim_vertical	ON (dim_vertical.id = dat.vertical_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate	ON (dim_affiliate.id = dat.affiliate_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate
										orig_dim_aff	ON (orig_dim_aff.id = dat.orig_affiliate_id)
	LEFT JOIN dois_prod_curated_parquet.dim_client		ON (dim_client.id = dim_affiliate.client_id)
	LEFT JOIN dois_prod_curated_parquet.dim_ping_tree	ON (dim_ping_tree.id = dat.ping_tree_id)