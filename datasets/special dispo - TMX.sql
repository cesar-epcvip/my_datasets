/* Special Dispo - TMX - v0.0.1
 *	Cesar
 *	2026-02-13
 *	see ENG-30164
 */

WITH
date_params AS (
	SELECT
		IF (NOW() > TIMESTAMP '2026-02-13 16:45:00 US/Pacific',
			date_add('day',    -3, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',   -62, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS dt_start,
		
		IF (NOW() > TIMESTAMP '2026-02-13 16:45:00 US/Pacific',
			date_add('second', -1, date_trunc('hour', NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC',
			date_add('day',    -1, date_trunc('day',  NOW() AT TIME ZONE 'US/Pacific')) AT TIME ZONE 'UTC'
		) AS dt_end
)

SELECT
	CAST(leadid AS BIGINT) leadid,
	campaign,
	email,
	firstname,
	lastname,
	leadprovidername,
	TRY(CAST(loanamt AS DECIMAL(12,2)))			loanamt,
	loandate,
	if(loannum = 'NaN', NULL, loannum)			loannum,
	if(loantype = 'NaN', NULL, loantype)		loantype,
	phone,
	state,
	CAST(subid AS BIGINT) subid,
	data_tz,
	file_name,
	partner_id,
	data_date,
	request_date
FROM (
	SELECT
		*,
		ROW_NUMBER() OVER(PARTITION BY leadid ORDER BY data_date DESC) AS rn
	FROM (
		SELECT
			data_leadid						AS leadid,
			data_campaign					AS campaign,
			data_email						AS email,
			data_firstname					AS firstname,
			data_lastname					AS lastname,
			data_leadprovidername			AS leadprovidername,
			data_loanamt					AS loanamt,
			data_loannum					AS loannum,
			data_loantype					AS loantype,
			data_phone						AS phone,
			data_state						AS state,
			data_subid						AS subid,

			file_meta_data_timezone_data	AS data_tz,
			file_name						AS file_name,
			partner_id						AS partner_id,
			created_at						AS data_date,

			TRY(CAST(
				with_timezone(
					CAST(data_loandate AS timestamp),
					COALESCE(file_meta_data_timezone_data, 'UTC')	-- falling back to UTC where data_tz is unknown
				) AT TIME ZONE 'UTC' AS TIMESTAMP
			))								AS loandate,
			TRY(CAST(
				with_timezone(
					CAST(data_leaddate AS timestamp),
					COALESCE(file_meta_data_timezone_data, 'UTC')	-- falling back to UTC where data_tz is unknown
				) AT TIME ZONE 'UTC' AS TIMESTAMP
			))								AS request_date,

			ROW_NUMBER() OVER(PARTITION BY hash ORDER BY max_date DESC) AS row_number
		FROM
			dois_prod_processed_disposition_reports_parquet.tmx_finance
		WHERE
			date_parse(concat(year, '-', month, '-', day), '%Y-%m-%d')
				BETWEEN (SELECT dt_start FROM date_params)
					AND (SELECT dt_end FROM date_params)
	) q
	WHERE
		row_number = 1
) qq
WHERE
	rn = 1
