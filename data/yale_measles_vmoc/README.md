# yale_measles_vmoc

DCF data source ingesting multi-level measles surveillance tables scraped from the **90 Yale School of Public Health Virtual Medical Operations Center (VMoC) Measles Special Reports** (`2025-03-04` – `2026-12-06`), hosted in [`PopHIVE/VMOC_Measles`](https://github.com/PopHIVE/VMOC_Measles). Weekly `time` values are aligned to Saturday epiweek-end dates (`YYYY-mm-dd`).

## Standardized Outputs (`standard/`)

- **`data_state.csv.gz`** — 50 states + DC (`2`-digit FIPS, combining NYS + NYC into `"36"`). There is no national row: the briefs give no national figures, and not every brief lists every state, so a sum of states would not be a national total.
- **`data_county.csv.gz`** — US outbreak counties (`5`-digit county FIPS).
- **`data.csv.gz`** — Combined US state and county panel.
- **`data_substate_americas.csv.gz`** — PAHO/Americas country-level (`iso3` slugs, e.g. `usa`, `can`, `mex`) and first-level subnational (`can_*`, `mex_*`, `bol_*`, `gtm_*`, `per_*`) counts, hospitalizations, deaths, and incidence rates.
- **`data_state_combined.csv.gz`** / **`data_county_combined.csv.gz`** — the upstream [`us_state_cases_combined.csv`](https://github.com/PopHIVE/VMOC_Measles/blob/main/data/tables/us_state_cases_combined.csv) and [`us_county_cases_combined.csv`](https://github.com/PopHIVE/VMOC_Measles/blob/main/data/tables/us_county_cases_combined.csv) plus `geography` and `time`. They hold the brief rows (`source = vmoc_brief`) and rows read daily from state health department websites (`source = direct_scraper`), one row per brief or scraper update. New York City is added into New York (`"36"`): the two rows of the same brief are summed, and a NY or NYC scraper row gets the other part's latest count added (see `ingest.R`); county brief rows with no `county_fips` are dropped. `bundle_measles` builds its VMoC case series from these two files and uses a scraper row only when it is newer than the geography's latest brief.

## Processing & Validation

From the `PopHIVE/Ingest` root directory:

```r
dcf::dcf_process("yale_measles_vmoc", ".")
dcf::dcf_check("yale_measles_vmoc", ".")
```
