{{ config(materialized='table', sort='fiscal_year') }}

WITH filled AS (
    SELECT
        *,
        ({{ fiscal_year('invoice_date') }})::INTEGER AS fiscal_year,
        EXTRACT(YEAR FROM "invoice_date") AS invoice_year,
        COALESCE("commodity", "po_line_commodity") AS commodity_filled,
        "total"::FLOAT AS spend
    FROM {{ source('raw', 'purchased_goods_invoice') }}
),

attached AS (
    SELECT
        f.*,
        m.level_1,
        m.level_2,
        m.level_3,
        m.code
    FROM filled AS f
    LEFT JOIN {{ source('raw', 'purchased_goods_mapping') }} AS m
        ON f.commodity_filled = m.level_3
),

-- Factor set and its dollar year are picked per fiscal year by the emission factor contract
ef AS (
    SELECT
        a.*,
        e.factor_value AS emission_factor,
        e.dollar_year,
        e.version AS ef_version
    FROM attached AS a
    LEFT JOIN {{ ref('emission_factor_by_fiscal_year') }} AS e
        ON e.category = 'purchased_goods'
        AND e.fiscal_year = a.fiscal_year
        AND e.factor_key = a.code
        AND e.factor_basis = 'spend'
    WHERE
        a.header_status IN ('Approved')
        AND a.po_status IN ('Closed', 'Soft Closed', 'Issued')
),

current_cpi AS (
    SELECT
        year,
        value
    FROM {{ source('raw', 'annual_cpi_index') }} ORDER BY year DESC LIMIT 1
),

tagged_cpi AS (
    SELECT
        ef.*,
        COALESCE(cpi.value, (SELECT value FROM current_cpi)) AS src
    FROM ef
    LEFT JOIN {{ source('raw', 'annual_cpi_index') }} AS cpi
        ON ef.invoice_year = cpi.year
),

adjusted AS (
    SELECT
        sap_invoice_number,
        invoice_number,
        fiscal_year,
        po_number,
        level_1,
        level_2,
        level_3,
        spend AS total,
        description,
        billing,
        supplier,
        supplier_number,
        cost_object::INTEGER AS cost_object,
        code,
        emission_factor,
        dollar_year,
        ef_version,
        {{ inflate_to_dollar_year('spend', 'invoice_year', 'dollar_year') }} AS spend_in_factor_dollars,
        spend * (SELECT value FROM current_cpi) / src AS inflated_spend
    FROM tagged_cpi
),

filtered AS (
    --Filter out the duplicated level_3 category accounted by other scope 3 categories
    SELECT a.* FROM adjusted AS a
    LEFT JOIN {{ source('raw', 'purchased_goods_duplicated_category') }} AS d
        ON a.level_3 = d.duplicated_level3
    WHERE d.duplicated_level3 IS NULL
),


dlc AS (
    SELECT
        cost_object,
        dlc_name,
        school_area
    FROM {{ref('stg_cost_object_rollup')}}
),

cost_tagged AS (
    --Attach DLC information for further analysis
    SELECT
        f.*,
        d.dlc_name
    FROM filtered AS f
    LEFT JOIN dlc AS d
        ON f.cost_object = d.cost_object
)

--Convert emission unit from kgco2 to mtco2
SELECT
    *,
    emission_factor * spend_in_factor_dollars / 1000 AS mtco2,
    CURRENT_TIMESTAMP AS last_update
FROM cost_tagged
