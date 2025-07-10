/* dois overhead - v0.0.1
 * Cesar
 *	2025-05-14
 *  for Back End overhead dashboard
 */
WITH
app AS (
	SELECT *
	FROM (
		SELECT
			id,
			request_id,
			created_at,
			vertical_id,
			ROW_NUMBER() OVER (partition BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.application_normalized
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -1, date_trunc('day', NOW()))
				) OR (
					NOW() <= TIMESTAMP '2025-05-14 17:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-01-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			AND status = 5
	) q
	WHERE row_number = 1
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
						>= date_add('day', -1, date_trunc('day', NOW()))
				) OR (
					NOW() <= TIMESTAMP '2025-05-14 17:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-01-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
	) q
	WHERE row_number = 1
),
att AS (
	SELECT
		application_id,
		COUNT(id) as ct,
		SUM(CAST(IF(timeout = true OR (response_time >= request_timeout), request_timeout, response_time) AS DECIMAL(16,4))) AS time
	FROM
		(
	SELECT
		id,
		application_id,
		response_time,
		request_timeout,
		timeout,
		ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
	FROM
		dois_prod_processed_parquet.attempt
	WHERE
		(
			(
				date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
					>= date_add('day', -1, date_trunc('day', NOW()))
			) OR (
				NOW() <= TIMESTAMP '2025-05-14 17:00:00 US/Pacific'
				AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
					>= TIMESTAMP '2025-01-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
			)
		)
		AND response_code <> 203
	) q
	WHERE
		row_number = 1
	GROUP BY 1
),
attpreq AS (
	SELECT
		application_id,
		COUNT(id) as ct,
		SUM(CAST(IF(timeout = true OR (response_time >= request_timeout), request_timeout, response_time) AS DECIMAL(16,4))) AS time
	FROM
		(
		SELECT
			id,
			application_id,
			timeout,
			response_time,
			request_timeout,
			ROW_NUMBER() OVER(PARTITION BY id ORDER BY updated_at DESC) AS row_number
		FROM
			dois_prod_processed_parquet.attempt_prequalifier
		WHERE
			(
				(
					date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= date_add('day', -1, date_trunc('day', NOW()))
				) OR (
					NOW() <= TIMESTAMP '2025-05-14 17:00:00 US/Pacific'
					AND date_parse(concat(year, '-', month, '-', day, ' ', hour), '%Y-%m-%d %H')
						>= TIMESTAMP '2025-01-01 00:00:00 US/Pacific' AT TIME ZONE 'UTC'
				)
			)
			AND response_code <> 203
	) q
	WHERE
		row_number = 1
	GROUP BY 1
)
SELECT
	date_trunc('hour', app.created_at) AS app_dt,
	vertical_id,

	COUNT(app.id)				AS app_ct,
	SUM(res.response_time)		AS response_time,
	SUM(att.ct)				AS attempt_ct,
	SUM(attpreq.ct)			AS preq_attempts_ct,
	SUM(att.time)				AS attempt_time,
	SUM(attpreq.time)			AS preq_attempts_time
FROM
	app
	JOIN res ON res.request_id = app.request_id
	LEFT JOIN att ON att.application_id = app.id
	LEFT JOIN attpreq ON attpreq.application_id = app.id
GROUP BY 1,2