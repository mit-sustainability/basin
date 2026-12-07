{{ config(materialized='table', sort='trip_end_date') }}

WITH lab AS (
    SELECT
        expense_type,
        expense_amount,
        cost_object,
        trip_end_date,
        ({{ fiscal_year('trip_end_date') }})::INTEGER AS fiscal_year,
        ROW_NUMBER() OVER (ORDER BY trip_end_date) AS transaction_id,
        EXTRACT(YEAR FROM trip_end_date) AS cal_year
    FROM {{ source('raw', 'travel_spending') }}
),

current_cpi AS (
    SELECT
        year,
        value
    FROM {{ source('raw', 'annual_cpi_index') }} ORDER BY year DESC LIMIT 1
),

attached AS (
    SELECT
        l.*,
        COALESCE(cpi.value, (SELECT value FROM current_cpi)) AS src
    FROM lab AS l
    LEFT JOIN {{ source('raw', 'annual_cpi_index') }} AS cpi
        ON l.cal_year = cpi.year
),

-- Maybe still display the Most current Dollar amount, but use a different column fo Emission Calculation
adjusted AS (
    SELECT
        transaction_id,
        expense_amount * (SELECT value FROM current_cpi) / src AS inflated_exp_amount,
        cal_year,
        fiscal_year,
        expense_amount,
        trip_end_date,
        expense_type,
        CAST(cost_object AS INTEGER) AS cost_object
    FROM attached
),

dlc AS (
    SELECT
        cost_object,
        dlc_name,
        school_area
    FROM {{ref('stg_cost_object_rollup')}}
),

tagged AS (
    SELECT
        adj.*,
        dlc.dlc_name,
        dlc.school_area
    FROM adjusted AS adj
    LEFT JOIN dlc
        ON adj.cost_object = dlc.cost_object
),


em AS (
    SELECT
        t.*,
        COALESCE(e.emission_category, 'misc.') AS transport_mode,
        ROW_NUMBER()
            OVER (PARTITION BY t.transaction_id ORDER BY LENGTH(e.expense_type) DESC)
        AS rn
    FROM tagged AS t
    LEFT JOIN {{ source('raw', 'expense_emission_mapper') }} AS e
        ON LOWER(t.expense_type) LIKE '%' || e.expense_type || '%'
),

-- ponytail: six fixed modes, inline instead of a seed; move to a seed if the list grows
mode_code (transport_mode, code) AS (
    VALUES
        ('housing', '721000'),
        ('meals', '722211'),
        ('air', '481000'),
        ('train', '482000'),
        ('ferry', '483000'),
        ('car', '485000')
),

-- Factor set and its dollar year are picked per fiscal year by the emission factor contract.
-- misc. has no code and keeps factor 0; a coded mode without a factor stays NULL (caught by not_null on mtco2).
factor AS (
    SELECT
        e.*,
        CASE WHEN mc.code IS NULL THEN 0 ELSE ef.factor_value END AS co2_factor,
        ef.dollar_year,
        ef.version AS ef_version
    FROM (SELECT * FROM em WHERE rn = 1) AS e
    LEFT JOIN mode_code AS mc
        ON e.transport_mode = mc.transport_mode
    LEFT JOIN {{ ref('emission_factor_by_fiscal_year') }} AS ef
        ON ef.category = 'business_travel'
        AND ef.fiscal_year = e.fiscal_year
        AND ef.factor_key = mc.code
        AND ef.factor_basis = 'spend'
),

-- Add expense group for visualization from transport mode
cat AS (
    SELECT
        *,
        CASE
            WHEN transport_mode = 'air' THEN 'Air Travel'
            WHEN transport_mode = 'housing' THEN 'Accommodations'
            WHEN transport_mode = 'meals' THEN 'Food'
            WHEN transport_mode IN ('car', 'train', 'ferry') THEN 'Ground Travel'
            ELSE 'Other'
        END AS expense_group
    FROM factor
)

SELECT
    c.expense_amount,
    c.expense_type,
    c.trip_end_date,
    c.cost_object,
    c.fiscal_year,
    c.cal_year,
    c.inflated_exp_amount,
    c.dlc_name,
    c.school_area,
    c.expense_group,
    c.transport_mode,
    c.co2_factor,
    c.dollar_year,
    c.ef_version,
    {{ inflate_to_dollar_year('c.expense_amount', 'c.cal_year', 'c.dollar_year') }} AS spend_in_factor_dollars,
    CASE
        WHEN c.co2_factor = 0 THEN 0
        ELSE c.co2_factor * {{ inflate_to_dollar_year('c.expense_amount', 'c.cal_year', 'c.dollar_year') }} / 1000
    END AS mtco2
FROM cat AS c
