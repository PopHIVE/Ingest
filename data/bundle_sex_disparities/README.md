# bundle_sex_disparities

Female, male and both-sexes values for every sex-stratified measure in the
standardized PopHIVE sources. Each source gets one tall-format file (`measure`
+ `value`, like the other bundles), `<name>_by_sex.parquet`, with `geography`,
`time`, the source's strata columns, `sex` (Female, Male or Overall), `measure`,
`value`, `suppressed_flag` and `source` (the data source's label, one per
file). Ratios and differences are not stored; compute them from the Female and
Male rows of a stratum.

Each measure's unit and definition are on the `measure` column's levels in
`measure_info.json`; they are the sources' own definitions.

## Outputs (`dist/`)

| `<name>_by_sex` | Source | Contents | Geography |
|----------|--------|----------|-----------|
| `abcs_strep` | `abcs` | Group A strep case rate (the death rate and Group B have no sex split) | national |
| `cms_prevalence` | `cms_mmd` | 45 Medicare FFS chronic conditions | national, state |
| `cms_prevalence_county` | `cms_mmd` | The same 45 conditions, same columns | county |
| `epic_concussion_rate` | `epic_concussions` | Concussion percent of ED encounters | national, state |
| `epic_concussion_count` | `epic_concussions` | Concussion and ED encounter counts | national, state |
| `nccr_incidence` | `nccr` | 15 childhood cancer incidence types | national |
| `neiss_rate` | `neiss` | Injury rates by diagnosis and product | national |
| `neiss_count` | `neiss` | Injury visit counts by diagnosis and product | national |
| `nhtsa_fatalities` | `nhtsa_crash` | Crash deaths and fatal crashes | national, state, county |
| `nis_teen_coverage` | `nis_teen` | Adolescent vaccine coverage | national, state |
| `wisqars_death_rate` | `wisqars` | Injury death rates by cause | state |
| `wisqars_death_count` | `wisqars` | Injury death counts by cause | state |
| `yrbss_behavior` | `yrbss` | 59 high-school risk behaviors | national, state |

Where a file combines several source files (`neiss_*`, `nhtsa_fatalities`), a
`dataset` column says which one a row came from.

The Medicare rows are in two files because the county rows are 98% of them
(about 7.0 million of 7.1 million): `cms_prevalence_by_sex.parquet` holds the
national (`00`) and state rows and `cms_prevalence_county_by_sex.parquet` the
county rows. The columns and values are the same in both.

`sex` is `Overall` on the source's row for both sexes combined (labelled Total,
All or Overall in the source). That row is kept only for strata that also have
a Female and a Male row, so YRBSS single ages and ABCs Group B stay out. The
exception is WISQARS, where age `Total` is reported for all sexes only and is
kept so the files have an all-ages row. NEISS has no both-sexes row.

Strata columns that hold a single value in a file are left out: `age`,
`race_ethnicity` and `onset` in `abcs_strep` (all `Total`), `age` in
`yrbss_behavior` (all `Overall`), and CMS `geography_level` (use the length of
`geography`: 2 = state, 5 = county, `00` = national).

## Reading the values

- `value` is as reported in the source's standardized file, never altered.
  Rows with no value are left out, and a missing sex row is never filled with 0.
- `suppressed_flag = 1` means the source suppressed the value or did not ask or
  collect it. Some sources store such values as 0 (NCCR), so leave flagged
  rows out of any ratio or difference. YRBSS leaves them blank, so its flagged
  rows are not in the file.
- To compare, pivot the Female and Male rows of a stratum (all columns except
  `sex`, `value` and `suppressed_flag`) and divide or subtract. The Overall row
  is the source's own both-sexes value, not a mean of the two.
- **Counts are not population-adjusted.** In `epic_concussion_count`,
  `neiss_count`, `nhtsa_fatalities` and `wisqars_death_count`, a female/male
  ratio of raw counts mostly reflects the size of the two populations and is
  not a disparity in risk. Use the rate files for that.

## Not included

- `cdc_wonder_natality`: `sex` there is the infant's sex, and values are birth counts.
- `brfss`: the sex-stratified survey data is no longer in this repository.
- Confidence bounds (`_lcl`/`_ucl`) and sample sizes.
- `yrbss` `pct_no_pe_classes`, `pct_no_condom_last_sex`,
  `pct_no_birth_control_pills`, `pct_never_tested_hiv` and `pct_not_tested_std`:
  no entry in the source's `measure_info.json`. `yrbss/ingest.R` gives wording
  for each, but the wording for `pct_no_pe_classes` is contradictory and the
  base populations are not confirmed. Add them to the `values` pattern in
  `build.R` once documented. (`pct_no_birth_control_pills` is answered from a
  single-choice question about what "you or your partner" used, so "no pills"
  also includes students who used condoms or no method.)
- Epic concussion rows where the rate is missing: Utah (`49`), age `<1 Years`,
  Female, has a count of 5 for four periods but no rate because both the
  concussion count and the ED encounter count are suppressed in the source.
- `nis_teen` `survey_years` (a single year that duplicates `time`).

## Known issues in the source data

- Some CMS geography codes are not in `resources/all_fips.csv.gz`: 31 codes of
  the form `xx990` in `cms_mmd` (36 in the raw file, labelled only "County").
  Their meaning is not confirmed with CMS, and they are passed through unchanged.
- `nhtsa_crash` `data_crash_type` keeps FARS placeholder county codes (997/998,
  which are not counties); they are dropped here. The source script should
  filter them.
- County-level NHTSA counts include small values (fatal-crash counts are
  public, and no suppression is applied here). CMS applies its own rule of
  hiding groups of fewer than 11 beneficiaries.
