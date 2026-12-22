# CalCAT Bundle

California model results from the CDPH CalCAT modeling site (`calcat`), as
long parquet files for the PopHIVE platform: COVID-19 R-effective, hospital
forecasts for COVID-19 and influenza, and COVID-19 variant proportions.
Values are the ones in the `calcat` standard files. Nothing is filtered,
rescaled or smoothed.

Rebuild with:

```R
dcf::dcf_process("bundle_calcat", "..")
```

## Output Files

All files are long format with a `measure` column (names match the source
`standard/` columns), a `value` column and `source` = `CDPH CalCAT`. Each
file holds one geography level: `_state` is California (`06`), `_county` is
5-digit county FIPS, and `_substate` is CDPH's six public health regions,
which have no FIPS code (`geography` holds a `ca_phr_` code, with
`geography_name` and `state_fips` beside it). The counties in each region are
listed in `resources/ca_public_health_regions.csv.gz`, from CDPH's crosswalk.

Every file has a `model` column. One date has a row for each model, so pick a
model before plotting a series. CDPH suggests the ensembles where a single
model is shown: `CalCAT Ensemble` (COVID-19 forecasts and R-effective),
`CDPH Ensemble` (influenza forecasts) and `Ensemble Mean` (variants).

### calcat_rt_state.parquet, calcat_rt_county.parquet

Daily COVID-19 R-effective by model, from 2020. `projection_flag` is 1 for
days after the `archive_date` of the estimate.

### calcat_hosp_admissions_forecast_{state,county,substate}.parquet

Forecast weekly hospital admissions for COVID-19 and influenza (`virus`).
`time` is the Saturday that ends the week.

### calcat_hosp_census_forecast_{state,county,substate}.parquet

Forecast hospital census and ICU census on a single day, for COVID-19 and
influenza. `value_lcl` and `value_ucl` are the 2.5th and 97.5th percentiles
where the model publishes them.

In the forecast files `forecast_lead` says how many weeks before the date the
forecast was made, from `-1` to `-5`. `0` is the last value published once
the date had passed. It is stored as text. CDPH suggests showing several
forecast dates together, and the forecast made two weeks ahead (`-2`) where a
single lead is shown. `forecast_issued` is the date CDPH captured the forecast.

### calcat_variants_state.parquet

COVID-19 variant proportions (0 to 1) for California by `variant` and model,
with `value_lcl` and `value_ucl`. `Observed` rows are weekly and model rows
are daily. CDPH published BA.2, BA.2.86 and CH.1 with and without an
`Omicron` prefix, and each is given under the shorter name.

## Notes

- Nothing is available from January 2025 to August 2026. See the `calcat`
  `measure_info.json` for the source's coverage.
- County forecasts end in June 2024, when CDPH discontinued them.
- CDPH does not constrain a model's variant proportions for a day to add to 1.
  In 39 `Ensemble Mean` rows from December 2022 to December 2023 the point
  estimate lies outside its bounds, as published.
- These are model estimates and CDPH revises them from week to week.
