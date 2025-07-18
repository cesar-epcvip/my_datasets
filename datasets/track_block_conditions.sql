/* Block Condition Tracking - v1.1.0 - 2025-07-18
 *  Cesar
 */
WITH
/* get conditions and deltas from curated 'track' tables */
par_conds AS (
	SELECT
		'partner' AS condition_level,
		field_id,
		partner_id,
		NULL AS campaign_id,
		split_part(split(service_id, '.')[6], '_must_', 1) as condition_target,
		CASE
			WHEN position('_must_not_' IN service_id) > 0 THEN 'block'
			WHEN position('_must_be_' IN service_id) > 0 THEN 'allow'
			ELSE '?'
			END AS condition_type,
		new_status_name AS condition_status,
		new_updated_at AS updated_at,
		date,
		list_add AS added,
		list_remove AS removed,
		new_list AS condition_list
	FROM
		dois_prod_curated_parquet.track_partner_condition
	WHERE
		service_id IN (
			'epcvip.core.business_logic.condition.field.public_affiliate_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.public_tracking_code_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.private_affiliate_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.private_tracking_code_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.public_affiliate_must_be_in_list',
			'epcvip.core.business_logic.condition.field.public_tracking_code_must_be_in_list',
			'epcvip.core.business_logic.condition.field.private_affiliate_must_be_in_list',
			'epcvip.core.business_logic.condition.field.private_tracking_code_must_be_in_list'
		)
),
cpg_conds AS (
	SELECT
		'campaign' AS condition_level,
		field_id,
		dim_campaign.partner_id AS partner_id,
		cc.campaign_id,
		split_part(split(service_id, '.')[6], '_must_', 1) as condition_target,
		CASE
			WHEN position('_must_not_' IN service_id) > 0 THEN 'block'
			WHEN position('_must_be_' IN service_id) > 0 THEN 'allow'
			ELSE '?'
			END AS condition_type,
		new_status_name AS condition_status,
		new_updated_at AS updated_at,
		date,
		list_add AS added,
		list_remove AS removed,
		new_list AS condition_list
	FROM
		dois_prod_curated_parquet.track_campaign_condition cc
		JOIN dois_prod_curated_parquet.dim_campaign ON (dim_campaign.id = cc.campaign_id AND dim_campaign.status_name IN ('active', 'inactive'))
	WHERE
		cc.service_id IN (
			'epcvip.core.business_logic.condition.field.public_affiliate_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.public_tracking_code_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.private_affiliate_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.private_tracking_code_must_not_be_in_list',
			'epcvip.core.business_logic.condition.field.public_affiliate_must_be_in_list',
			'epcvip.core.business_logic.condition.field.public_tracking_code_must_be_in_list',
			'epcvip.core.business_logic.condition.field.private_affiliate_must_be_in_list',
			'epcvip.core.business_logic.condition.field.private_tracking_code_must_be_in_list'
		)
),
/* merge partner and campaign conditions */
conds AS (
	SELECT
		*,
		row_number() OVER(PARTITION BY partner_id, campaign_id, condition_target, condition_type ORDER BY date DESC) AS freshness
	FROM (
		SELECT
			p.*,
			ROW_NUMBER() OVER(PARTITION BY partner_id, campaign_id, condition_target, condition_type, date ORDER BY updated_at DESC) AS row_number
		FROM par_conds p
		
		UNION
		SELECT
			c.*,
			ROW_NUMBER() OVER(PARTITION BY partner_id, campaign_id, condition_target, condition_type, date ORDER BY updated_at DESC) AS row_number
		FROM cpg_conds c
	) q
	WHERE row_number = 1
),
/* explode add, remove, and curr lists to individual rows (quicksight cannot handle lists) */
adds AS (
	SELECT
		partner_id,
		campaign_id,
		condition_level,
		condition_target,
		condition_type,
		condition_status,
		conds.updated_at,
		field_id,
		date,
		freshness,
		adds,
		NULL AS removes,
		NULL AS current
	FROM
		conds
		CROSS JOIN unnest(added) as t(adds)
),
removes AS (
	SELECT
		partner_id,
		campaign_id,
		condition_level,
		condition_target,
		condition_type,
		condition_status,
		conds.updated_at,
		field_id,
		date,
		freshness,
		NULL AS adds,
		removes,
		NULL AS current
	FROM
		conds
		CROSS JOIN unnest(removed) as t(removes)
),
/* get current conditions from dim_*_condition */
curr AS (
	WITH
	curr AS (
		SELECT
			'partner' AS condition_level,
			pc.field_id,
			pc.partner_id,
			NULL AS campaign_id,
			split_part(split(pc.service_id, '.')[6], '_must_', 1) as condition_target,
			CASE
				WHEN position('_must_not_' IN pc.service_id) > 0 THEN 'block'
				WHEN position('_must_be_' IN pc.service_id) > 0 THEN 'allow'
				ELSE '?'
				END AS condition_type,
			pc.status_name AS condition_status,
			pc.updated_at,
			DATE(pc.created_at AT TIME ZONE 'US/Pacific') AS date,
			cast(json_parse(pc.list) AS ARRAY(VARCHAR)) AS condition_list
		FROM
			dois_prod_curated_parquet.dim_partner_condition pc
		WHERE
			service_id IN (
				'epcvip.core.business_logic.condition.field.public_affiliate_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.public_tracking_code_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.private_affiliate_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.private_tracking_code_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.public_affiliate_must_be_in_list',
				'epcvip.core.business_logic.condition.field.public_tracking_code_must_be_in_list',
				'epcvip.core.business_logic.condition.field.private_affiliate_must_be_in_list',
				'epcvip.core.business_logic.condition.field.private_tracking_code_must_be_in_list'
			)
		
		UNION
		SELECT
			'campaign' AS condition_level,
			cc.field_id,
			dim_campaign.partner_id AS partner_id,
			cc.campaign_id,
			split_part(split(cc.service_id, '.')[6], '_must_', 1) as condition_target,
			CASE
				WHEN position('_must_not_' IN cc.service_id) > 0 THEN 'block'
				WHEN position('_must_be_' IN cc.service_id) > 0 THEN 'allow'
				ELSE '?'
				END AS condition_type,
			cc.status_name AS condition_status,
			cc.updated_at,
			DATE(cc.created_at AT TIME ZONE 'US/Pacific') AS date,
			cast(json_parse(cc.list) AS ARRAY(VARCHAR)) AS condition_list
		FROM
			dois_prod_curated_parquet.dim_campaign_condition cc
			JOIN dois_prod_curated_parquet.dim_campaign ON (dim_campaign.id = cc.campaign_id AND dim_campaign.status_name IN ('active', 'inactive'))
		WHERE
			cc.service_id IN (
				'epcvip.core.business_logic.condition.field.public_affiliate_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.public_tracking_code_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.private_affiliate_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.private_tracking_code_must_not_be_in_list',
				'epcvip.core.business_logic.condition.field.public_affiliate_must_be_in_list',
				'epcvip.core.business_logic.condition.field.public_tracking_code_must_be_in_list',
				'epcvip.core.business_logic.condition.field.private_affiliate_must_be_in_list',
				'epcvip.core.business_logic.condition.field.private_tracking_code_must_be_in_list'
			)
	)

	SELECT
		partner_id,
		campaign_id,
		condition_level,
		condition_target,
		condition_type,
		condition_status,
		updated_at,
		field_id,
		date,
		0 AS freshness,
		NULL AS adds,
		NULL AS removes,
		current
	FROM
		curr
		CROSS JOIN unnest(condition_list) as t(current)
)

/* attach metadata */
SELECT
	dim_partner.name AS partner,
	dim_campaign.name AS campaign,
	COALESCE(dim_campaign.status, dim_partner.status) AS campaign_status,
	dat.*,
	COALESCE(aff_prv.name, aff_pub.name) AS affiliate
FROM
	(
		/* all together now*/
				SELECT * FROM curr
		UNION	SELECT * FROM adds
		UNION	SELECT * FROM removes 
	) dat
	LEFT JOIN dois_prod_curated_parquet.dim_partner		ON (dim_partner.id = dat.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign	ON (dim_campaign.id = dat.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate aff_prv ON (dat.condition_target = 'private_affiliate'
																AND COALESCE(dat.current, dat.adds, dat.removes) = aff_prv.private
															)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate aff_pub ON (dat.condition_target = 'public_affiliate'
																AND COALESCE(dat.current, dat.adds, dat.removes) = CAST(aff_pub.public AS varchar)
															)