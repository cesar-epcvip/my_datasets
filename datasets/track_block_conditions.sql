/* Block Condition Tracking - v1.0.0 - 2025-04-30
 *  Cesar
 *	ENG-26977
 */
WITH
/* get conditions and deltas from curated tables */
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
curr AS (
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
		NULL AS removes,
		current
	FROM
		conds
		CROSS JOIN unnest(condition_list) as t(current)
),
/* all together now */
dat AS (
	SELECT * FROM curr WHERE freshness = 1  UNION SELECT * FROM adds  UNION SELECT * FROM removes 
)

/* attach metadata */
SELECT
	dim_partner.name AS partner,
	dim_campaign.name AS campaign,
	COALESCE(dim_campaign.status, dim_partner.status) AS campaign_status,
	dat.*,
	COALESCE(aff_prv.name, aff_pub.name) AS affiliate
FROM
	dat
	LEFT JOIN dois_prod_curated_parquet.dim_partner		ON (dim_partner.id = dat.partner_id)
	LEFT JOIN dois_prod_curated_parquet.dim_campaign	ON (dim_campaign.id = dat.campaign_id)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate aff_prv	ON (dat.condition_target = 'private_affiliate'	AND COALESCE(dat.current, dat.adds, dat.removes) = aff_prv.private)
	LEFT JOIN dois_prod_curated_parquet.dim_affiliate aff_pub	ON (dat.condition_target = 'public_affiliate'	AND COALESCE(dat.current, dat.adds, dat.removes) = CAST(aff_pub.public AS varchar))