# Pipeline Migration Plan: Emission Factor Contract

Starts after PR #87 (archive + contract) merges. Each category is one backlog item and one PR. Each PR drops the pipeline's legacy factor table and hardcoded CPI year and reads `emission_factor_by_fiscal_year` instead.

## The one pattern

```sql
LEFT JOIN {{ ref('emission_factor_by_fiscal_year') }} AS ef
    ON ef.category     = '<category>'
   AND ef.fiscal_year  = x.fiscal_year
   AND ef.factor_key   = x.<key>
   AND ef.factor_basis = '<spend|activity>'
```

- **Spend:** `{{ inflate_to_dollar_year('spend', '<spend_year>', 'ef.dollar_year') }}` converts spend to the factor's dollar year. The result goes in `spend_in_factor_dollars`, next to `dollar_year` and `ef_version`.
- **Activity:** the quantity is multiplied by `factor_value` directly. There is no CPI step.
- **Display dollars:** `inflated_spend` and `inflated_exp_amount` (spend in latest-CPI dollars) stay unchanged. The final models and Tableau sum them.
- **Acceptance (every PR):** run a per-FY total diff of the old model against the new one before merging. FY≤2024 must equal today's totals unless the item is listed below as restating history. The diff goes in the PR description.
- **Unmatched rows:** add a dbt test counting rows with a non-null key and a null factor. Today these fail silently (travel uses `COALESCE(..., 0)`).

## Per category

| # | Category | Model(s) | Key → contract | Spend year for CPI | FY≤24 / FY25+ | History restated? |
|---|---|---|---|---|---|---|
| 1 | Waste (BL-026) | `stg_waste_emission` | stream → `waste_stream_emission_factor` | n/a (activity) | Hub 2024 / Hub 2025 | **No.** Factors already match exactly. |
| 2 | Purchased goods (BL-022) | `stg_purchased_goods_invoice` | `code` (USEEIO) | `invoice_year` (calendar year of invoice date) | SC v1.2 @2021 / v1.4.0-rc.1 @2023 | **No.** FY25 moves (−7.5% in local shadow run). |
| 3 | Construction + DOF (BL-023) | `stg_construction_expense`, `stg_dof_maintenance_cost`, `final/construction_expense_emission` | `233262` / `230301` | `fiscal_year` (sources are annual) | SC v1.2 @2021 / v1.4.0-rc.1 @2023 | **No.** |
| 4 | Food (BL-027) | `stg_food_order` | `simap_category`; activity first, spend fallback | calendar year of `contract_month` | SIMAP v1 @2021 (all years) | **Decision A** |
| 5 | Commuting (BL-025) | `stg_commuting_survey_{2018,2021,2023}` | survey mode → Hub vehicle type (new seed) | n/a (activity) | Hub 2024 / Hub 2025 | **Decision B** |
| 6 | Business travel (BL-024) | `stg_travel_spending` | transport mode → code `481000`… (new seed) | `cal_year` of `trip_end_date` | SC v1.2 @2021 / v1.4.0-rc.1 @2023 | **Decision C**: yes, all years |

The order goes from safest to riskiest. Waste is a pure refactor and proves the pattern. Purchased goods and construction only move FY25+. The last three need decisions first.

### 1. Waste
- Replace the `ef` and `roll` CTEs and the `CASE` in `attached_ef` with a join on `waste_stream_emission_factor` on `(stream = material, fiscal_year)`. Fiscal year comes from `service_date`.
- The tonnage splits (22% / 90% / 50%) stay where they are. Extend `test_waste_split_adjustment` to give non-null factors, so `co2eq` gets asserted.
- Retire `waste_emission_factors_epa`.

### 2. Purchased goods
- Drop the `current_cpi`, `target_cpi` and `tagged_cpi` CTEs. Keep `inflated_spend` and compute it with the same latest-CPI arithmetic.
- Rename `adjusted_spend_2021` to `spend_in_factor_dollars` and add `dollar_year` and `ef_version`. No final model reads `adjusted_spend_2021`. `mtco2 = factor_value * spend_in_factor_dollars / 1000`.
- The legacy table's factor is "Supply Chain Emission Factors **with Margins**". Check that the archive's `supply_chain_naics` factor_value is the with-margins column. The v1.2 parity check (397/397) says it is; restate that in the PR.
- Known unmatched: blank code, `S00102`, `GSLGO`. These are unmatched today too. Track them separately; they're out of scope.

### 3. Construction + DOF
- `spend_year = fiscal_year`, which is what both models do today.
- Construction units: `expense` is in $M, so `ghg = factor * spend_in_factor_dollars * 1000`. Keep that.
- DOF reads `raw.annual_cpi_index` by literal schema name. Switch it to the macro, which uses `source()`, so lineage is correct.
- Rename `expense_in_million_2021_equivalent` and `expense_2021_equivalent` to `*_in_factor_dollars` plus `dollar_year`. Update `final/construction_expense_emission.sql` (it divides `expense_2021_equivalent` by 1e6). Check Tableau before renaming the **final** column `expense_2021`. If Tableau reads it, keep the final name and change only the staging names.

### 4. Food: Decision A
- Today the spend fallback multiplies nominal spend by a 2021-USD factor with no inflation. The weight-based path is unaffected.
- **Recommend:** apply `inflate_to_dollar_year`. This is a small, correct restatement of the spend-fallback rows only. Report how many rows and how many tCO2e move.

### 5. Commuting: Decision B
- **Bug to fix regardless:** factors are matched by `ROW_NUMBER() OVER (ORDER BY vehicle_type)` (for example drive → `mode_id 11`). Any change in row count shifts every mode silently. Locally the legacy table holds each row twice, so `11` is already Intercity Rail there, not Passenger Car.
- Replace it with a seed `commuting_mode_factor_map(mode, factor_key)`, the same idea as the waste map:

  | mode | Hub vehicle type |
  |---|---|
  | drive, carpooled, vanpooled | Passenger Car |
  | shuttle, bus | Bus |
  | subway | Transit Rail (i.e. Subway, Tram) |
  | commuter_rail | Commuter Rail |
  | intercity | Intercity Rail - Northeast Corridor |

  The 2018 and 2021 models also need their mode_ids checked against this list.
- The survey year sets the fiscal year (survey 2023 → FY2023 → Hub 2024).
- **Decision B:** the legacy table is the **April** 2024 Hub file. The archive registered the **June** 2024 re-issue, where Passenger Car is 0.308 instead of 0.176 kg/mile (+75%) and Light-Duty Truck is 0.408 instead of 0.961. Drive is the dominant mode, so commuting totals for FY18–24 rise substantially.
  - (a) Accept June 2024. It's EPA's corrected file, and history restates once. **Recommended.**
  - (b) Register April 2024 as version `2024-04` and assign it to commuting FY≤24. History is frozen, but on a superseded file.

### 6. Business travel: Decision C
- Today: USEEIO v2.0.1 in **2012 USD**, through `emission_factor_useeio_v2`. Moving to Supply Chain changes the factor set for every year. For example, air is 0.978 kg/2012$ (≈0.83 kg/2021$ after CPI) today, versus 0.976 kg/2021$ in v1.2.
- Earlier decision: no standalone USEEIO family. That means FY≤24 restates. Confirm, or register USEEIO v2.0.1 as a family for FY≤24 (one registry entry plus a parser) to freeze history.
- Add seed rows: `business_travel, supply_chain_naics, v1.2, <first FY>, 2024` and `…, v1.4.0-rc.1, 2025,`.
- Replace the `ef` CASE with a seed `travel_mode_code_map(transport_mode, code)` and join the contract on code.
- `misc.` keeps factor 0 deliberately, and the test from the common pattern excludes it explicitly.
- Retire `emission_factor_useeio_v2`. `emission_factor_naics` takes USEEIO name/category columns from it, so retire both together, last (BL-024 notes).

## Cross-cutting
- **NULL spend year:** the macro falls back to the latest CPI when the spend year has no CPI, for example the current calendar year before BLS publishes. That matches today's behaviour. Keep it, but make it visible: count such rows in each spend model's PR.
- **BL-028:** when the final Supply Chain v1.4.0 (2024 USD) lands, register it and repoint the FY25+ seed rows. No pipeline code changes, because `dollar_year` comes from the contract.
- **Legacy cleanup:** once its last consumer migrates, delete each legacy asset in `emission_factors.py`: waste after #1, commuting after #5, food after #4, naics and useeio_v2 after #6. Keep `annual_cpi_index`, which the macro uses.
