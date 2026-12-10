# yale_measles_vmoc

DCF data source ingesting multi-level measles surveillance tables scraped from the **90 Yale School of Public Health Virtual Medical Operations Center (VMoC) Measles Special Reports** (`2025-03-04` – `2026-12-06`), hosted in [`PopHIVE/VMOC_Measles`](https://github.com/PopHIVE/VMOC_Measles). Weekly `time` values are aligned to Saturday epiweek-end dates (`YYYY-mm-dd`).

## Standardized Outputs (`standard/`)

- **`data_state.csv.gz`** — 50 states + DC (`2`-digit FIPS, combining NYS + NYC into `"36"`). There is no national row: the briefs give no national figures, and not every brief lists every state, so a sum of states would not be a national total.
- **`data_county.csv.gz`** — US outbreak counties (`5`-digit county FIPS).
- **`data.csv.gz`** — Combined US state and county panel.
- **`data_substate_americas.csv.gz`** — PAHO/Americas country-level (`iso3` slugs, e.g. `usa`, `can`, `mex`) and first-level subnational (`can_*`, `mex_*`, `bol_*`, `gtm_*`, `per_*`) counts, hospitalizations, deaths, and incidence rates.

## Processing & Validation

From the `PopHIVE/Ingest` root directory:

```r
dcf::dcf_process("yale_measles_vmoc", ".")
dcf::dcf_check("yale_measles_vmoc", ".")
```
