## Where can I learn more about the data and processing
Documentation for our databases can be found on our [Process documentation](https://pophive.github.io/processing-documentation/) page

## Data dictionary and rules for re-use for individual datasets
https://pophive.github.io/Ingest/

## See and search our available datasets
https://pophive.github.io/Ingest/data-table.html

## Check the data status
https://dissc-yale.github.io/dcf/report/?repo=PopHIVE/Ingest

## Using these data

The data shown on PopHIVE.org are found in the Ingest project project in the ./Data/bundle_*/dist/ subfolders. The files are stored in either parquet or compressed csv format. If using R, parquet files can be downloaded using the arrow package in R. For example:

library(arrow)

url1 <- 'https://github.com/PopHIVE/Ingest/raw/refs/heads/main/data/bundle_respiratory/dist/covid_overall_trends.parquet'

ds1 <- read_parquet(url1)

compressed csv can be downloaded with vroom::vroom() in R:

url2 <- 'https://github.com/PopHIVE/Ingest/raw/refs/heads/main/data/nchs_mortality/standard/data_county.csv.gz'

ds2 <- vroom::vroom(url2)

In general, the data closest to the source data are found in the 'value' column. Some datasets also include a 3 week moving average (value_smooth), and a smoothed value, scaled to between 0-100 (value_smooth_scale). The data in 'value' are generally drawn directly from the source data. Exceptions include:

1)  In some datasets where national level data were not provided by the source, a national average is calculated using a population-weighted average.

2)  For Epic Cosmos, if the data are based on fewer than 10 counts, the cell is suppressed. For visualization purposes, this is filled in with a value halfway between 0 and the minimum value reported for that state. These values are indicated with suppressed_flag=1.

Time-stamped archives of the data are available in the Pulled Data folder.

## FAQ

*Can I re-use the data from PopHIVE?*

Yes! Much of the data are drawn from publicly available Federal datasets obtained from CDC or data.gov. Other data, including the results of research performed using Epic Cosmos or the data available through Google Health Trends, can be used with appropriate attribution. A suggested citation relating to this data is 'Results of research performed with Epic Cosmos were obtained from the PopHIVE platform [url for Github corresponding to the specific data source].’

Please cite the use of data from PopHIVE and the original source. the DOI for PopHIVE is [![DOI](https://zenodo.org/badge/1018069747.svg)](https://doi.org/10.5281/zenodo.17345935)


*Who is it for?* PopHIVE is designed for a broad audience: - Members of the public who want to understand what’s happening in their communities. - Clinicians who need to anticipate trends and adjust care. - Public health departments and local governments who need up-to-date data to allocate resources. - Researchers, journalists, and advocates working to tell stories and drive policy change. - Policy makers and decision-makers who need to understand the basics of who, what, and where about health issues occurring in the areas they serve.

*Can you show ZIP code-level data?* Because the data is de-identified, we can’t always go down to ZIP code level, especially for sensitive conditions like STIs or mental health outcomes. For some topics, like asthma or heat-related illness, we can show more granular data. Our data team is constantly working to expand local detail while protecting individual privacy.

*Will you show additional conditions in the future?* Yes. PopHIVE is evolving based on user needs and feedback. As high-quality, de-identified data becomes available, we plan to expand condition-specific dashboards, such as those for diabetes, maternal health, and behavioral health. Please provide us feedback on what you’d like to see here.

*How do I know the data is accurate or reliable?* PopHIVE’s data team continually evaluates the quality and representativeness of the data. In some cases (like diabetes Hemoglobin A1C data), completeness varies, and we are committed to transparency about what the data can and can’t tell us. This is an evolving platform, and we're building new functionality and insights over time.

*How are you using electronic health record data from Epic? Isn’t that a violation of HIPAA?* PopHIVE doesn’t change any rules or regulations around health data sharing. We only use de-identified, aggregate data, following all existing privacy laws. We’re not sharing individual patient records—we’re simply making existing public health trends more timely and accessible for the public good.

*Are you accepting additional data sets?* Yes! We welcome partnerships and are actively working to expand PopHIVE’s data offerings. If you have a reliable, de-identified dataset that could help improve public understanding of health, we’d love to hear from you. Please submit here.

*How can I give feedback on this tool?* We’d love to hear from you. PopHIVE is shaped by the people who use it. Whether you have a technical suggestion, want to request a feature, or share how it helped your community, please submit [here](https://docs.google.com/forms/d/e/1FAIpQLSchAasiq7ovCCNz9ussb7C2ntkZ-8Rjc7-tNSglkf5boS-A0w/viewform?pli=1).


# Major change log
**November 14, 2025**
We have updated several aspects of the obesity and diabetes definitions from Epic Cosmos. The denominator population has been updated to include base patients with an encounter, and a elevated HbA1c measurement or BMI>30 measurement in the 2 years prior to the encounter. This allows for stratification over time and more accurately captures the active users. We also change from a 10 year look back period to a 2 year look back period to be in line with the definitions used by the Medicare CCW. In addition to these changes, we have added two additional ways to measure diabetes and obesity prevalence based on the Epic Cosmos data. This is based on the [CCW definitions](https://www2.ccwdata.org/web/guest/home/), which evaluates the presence of diganostic codes for diabetes or obesity during a 2 year lookback period. The updated file can be found [here](https://github.com/PopHIVE/Ingest/blob/main/data/bundle_chronic_diseases/dist/prevalence_by_geography_and_year_and_source.parquet)

**November 21,2025**
The CDC updated their invsdive pneumococcal disease file to i clude geographic site for 1998-2023. The file with geographic stratification by serotype has been updated accordingly, and the dashboard now shows 2023 instead of 2019

**June 5, 2026**
The county-level MMR school vaccine coverage data obtained from the Washington Post for Tennessee was flagged as inaccurate by the Tennessee Department of Health, and they provided an alternative data source that is collected with a more robust methodology, which has now been included in the schoolvax_washpost data in its place

**August 25, 2026**
Delphi has upgraded to a new platform and changed how they smooth their data. This impacts Delphi Doctors Claims and Hospital Claims. Under the old system, the mathematical approach prevented case counts from ever reaching zero. The new system now provides daily updates smoothed using a rolling seven-day average, and we are pulling the Saturday value from this new feed to represent each week. This update impacts low values of flu cases but has very little impact on COVID-19 data. 

**October 31,2026**
There was a data parsing issue when ingesting the NSSP commercial lab testing data due to the presence of commas in the source numeric data that was causing data to be masked for certain states and inaccurate national aggregates.

**November 2, 2026**
Several bundle files changed shape so that every stratified file carries a row for the combined category and names its data source. The bundle_sex_disparities files now keep the source's both-sexes row as `sex = "Overall"` and carry a `source` column; the youth wellbeing drowning and concussion files gain an `All ages` row; and `flu_hospital_capacity` gains a `source` column. Values are unchanged.

**November 5, 2026**
The NARMS Now human clinical files (resistance by agent and by pattern) were rebuilt from a full re-scrape of the CDC dashboard. The dashboard's responses mark a cell as "same as the previous cell", and the parser treated the first cell of each row as missing instead of carrying that value over, so a share of cells in every year was recorded as `not_tested` when the dashboard actually reported a value; about 157,000 agent cells and 279,000 pattern cells now carry values. Recent years also pick up CDC's revisions, and data now extend through the current year. The scrape moved out of the twice-weekly build into a monthly workflow that only re-pulls the years whose national totals changed.

**November 13, 2026**
Several respiratory sources changed how they are read in, mostly because Delphi is retiring its older API endpoints. No existing column in any bundle file was renamed; `rsv_positive_tests.parquet` gained a `suppressed_flag` column (see below).

**December 15, 2026**
We were alerted the the Wisconsin Kindergarten MMR data that were sourced from the Washington Post were pulled from the wrong source (IIS data instead of Kindergarten data). We now pull the data directly from the Wisconsin Department of Health for Kindergarten rates

*NHSN hospital admissions now come directly from CDC.* The CDC NHSN hospital admissions series (COVID-19, influenza and RSV) in the respiratory and flu bundles had not updated since the week ending September 12, 2026, because Delphi stopped updating the legacy COVIDcast endpoint they were read from. They are now taken from CDC's own NHSN file (the `nhsn_hospital_capacity` source), and the `delphi_nhsn` source has been retired. In the flu bundle the series is now `nhsn_adm_flu` (previously `delphi_nhsn_flu`); its `source` label is still "CDC NHSN". The series start in the same week and cover the same geographies as before, and run through the latest week again. Earlier weeks pick up NHSN's routine revisions (for example, national COVID-19 admissions for the week ending September 12 changed from 4,095 to 4,368).

*FluView (ILINet) is read from Delphi's Epidata v5 API.* It moved ahead of the retirement of the endpoint it was read from, which Delphi deprecated in October 2026. Values are unchanged apart from CDC's routine revisions, with these changes:
- Puerto Rico and the U.S. Virgin Islands are now included.
- Weeks in which reporting providers saw no patients (42 state-weeks) now have a missing ILI percentage instead of 0%.
- New York, which the new API builds from New York City plus the rest of the state, differs slightly from before (by less than 0.005 percentage points of ILI).
- Weeks a state did not report are now rows with missing values instead of absent rows.

Weeks and geographies with no recent data are listed in the READMEs of the FluView and claims sources. The Delphi doctor-visit and hospital-admission claims sources were relabeled as Epidata (not COVIDcast) sources; their documentation now explains why some states and counties have stopped updating.

*NREVSS laboratory data now come from Delphi.* The `NREVSS` source (CDC dataset 3cxc-4k8q, RSV only, by HHS region) was retired and replaced by `delphi_nrevss`. This source reads CDC's NREVSS data from Delphi's Epidata v5 API and covers more:
- weekly tests, positive tests and percent positive for seven respiratory viruses, nationally and for each HHS region, from July 2019;
- CDC's state averages for RSV and COVID-19 from February 2024.

`rsv_positive_tests.parquet` in the respiratory bundle is now built from the HHS-region RSV positives in `delphi_nrevss/standard/data_region.csv.gz`. Its existing columns and geographies are unchanged: the ten HHS regions plus a population-weighted United States value. CDC's old file published a centered 5-week average of positive tests, and Delphi serves weekly counts, so the bundle now computes that average itself, along with `scaled_cases` and the epidemiological year and week. The series now starts in July 2019 instead of April 2020.

Some values changed. The old CDC file was not suppressed, but the data Delphi serves hide weekly counts of 1–4. Those weeks now enter the average as 2.5, the midpoint, and a new `suppressed_flag` column is 1 wherever a value relies on one. For United States rows, the flag is 1 if any region's value does. The flag is set on 879 of 3,830 region-weeks and 173 of 383 national weeks, mostly in low, off-season weeks. Of the 3,773 rows in both files:
- Rows not affected by suppression match the old values up to CDC's one-decimal rounding (16 differ, by at most 0.2 positive tests).
- 747 of the 789 affected region rows changed, by at most 1.3 positive tests.
- 150 national rows changed, by at most 0.54.
- `scaled_cases` changed in 857 rows for the same reason.

*New sources.* Two sources read from Delphi's Epidata v5 API were added: `delphi_nrevss` (above) and Sleep Cycle nighttime coughs (`delphi_sleepcycle`, licensed CC BY-NC 4.0 for non-commercial use only). The respiratory bundle gains two files, `nrevss_lab_testing.parquet` and `sleepcycle_cough.parquet`.

**November 18, 2026**
YRBSS estimates that CDC suppressed, or that come from a question a state did not ask that year, are now left blank (missing) instead of being written as 0. The `_suppressed` and `_not_asked` flags are unchanged and still mark these cells, and no published estimate changed. Downstream:
- `bundle_youth_wellbeing/dist/yrbss_state_age_demographics.parquet` keeps the flagged rows, but their `value`, `value_lcl` and `value_ucl` are now missing (128,299 of 294,952 rows).
- `bundle_sex_disparities/dist/yrbss_behavior_by_sex.parquet` drops rows with no value, as it does for every other source, so the 30,719 flagged rows that held 0 are gone, along with 8 `Overall` rows whose Female or Male row went with them (80,889 rows before, 51,656 after, including the new measure below). Its metadata entry for `pct_close_at_school` was also corrected: it was listed as `pct_not_close_at_school` with the opposite wording, while the values have always been the share who feel close.
- `bundle_sti/dist/sti_youth.parquet` already blanked suppressed values and dropped not-asked rows, so it is unaffected by this change.

The same update adds the YRBSS measure `pct_sad_hopeless` (felt sad or hopeless almost every day for two or more weeks), and adds the National Survey of Children's Health (`nsch`, mirrored from [PopHIVE/nsch](https://github.com/PopHIVE/nsch)) to the youth wellbeing bundle as `nsch_state_age_demographics.parquet`.

**December 4, 2026**
The Epic Cosmos RSV testing data among pneumonia (J12-J18) hospital admissions (`epic_resp_infections/standard/monthly_tests.csv.gz`, shown on the site from `bundle_respiratory/dist/rsv_testing_pct.parquet`) were re-extracted from the Epic Cosmos Admissions data model, and their documentation was corrected. `epic_pct_rsv_pos_tests` is the percent of all J12-J18 admissions with a positive RSV test, not the percent of RSV tests that were positive as previously described, and `epic_n_ed_j12_j18` counts hospital admissions, not ED encounters. The changes:
- The series now runs monthly from January 2018 to October 2026 (previously January 2023 to November 2025), dated on the last day of each month instead of the first.
- Age groups are now `<5`, `5-17`, `18-39`, `40-64` and `65+ Years` plus `Total`. The overlapping `<1`, `1-4`, `18-49` and `50-64 Years` groups were dropped. Puerto Rico and an invalid geography code (`52`) were also dropped.
- Values differ from the old extraction. For the United States, all ages, monthly J12-J18 admissions are now about 105,000 to 205,000 (previously about 270,000 to 920,000), the percent tested for RSV is about 10 percentage points higher, and the percent with a positive RSV test is lower outside the winter peak (October 2025: 0.39%, previously 1.21%).
- Each measure now has its own suppression flag (`epic_n_ed_j12_j18_suppressed_flag`, `epic_pct_j12_j18_tested_rsv_suppressed_flag`, `epic_pct_rsv_pos_tests_suppressed_flag`). Suppressed counts are imputed as 5, and suppressed percents are left missing. The old `suppressed_rsv_test` column, a duplicate of the admissions flag, was removed.

In `rsv_testing_pct.parquet`, `suppressed_flag` is now read from the source's admissions flag instead of a text comparison that never matched, and a new `epic_pct_rsv_pos_tests_suppressed_flag` column marks the 19,732 of 25,886 rows where the percent positive was suppressed.

**December 8, 2026**
In `nchs_mortality`, `pct_pending_invest` in `standard/data.csv.gz` was a copy of `pct_complete` and now holds the percent of records pending investigation (7,314 of 7,314 rows changed). The county file no longer has 150 duplicate county and month rows (independent cities that share a FIPS code with their county), 235,800 rows before and 235,650 after. Monthly dates in `data.csv.gz` and `data_county.csv.gz` are now the last day of the month instead of the first, so `bundle_injury_overdose` will show its December rows on `YYYY-12-31` after its next build.

**December 9, 2026**
In `measles_jhu`, sub-state health district rows (`HHS District 3–7, Iowa`, `Tricounty, Utah`, `Bear River, Utah`, `Southwest Region, Virginia`, `East Tennessee Region, Tennessee`, `Memphis-Shelby County Region, Tennessee`, `Twin Cities Metro Area, Minnesota`, `Coastal Health District, Georgia`, `Metro East, Illinois`) and unallocated `"Unknown County, <State>"` rows with `location_id` < 100 or 0 were previously dropped or padded to invalid `000XX` FIPS codes, under-counting state and national totals; superseded Sept–Nov 2026 `"Unknown County, Maryland"` placeholder rows that JHU later replaced with county-allocated counts are also now excluded. `bundle_measles` (`dist/measles_state.parquet` and `dist/measles_county.parquet`) was rebuilt with these corrections (recovering 90 Iowa 2026 cases, 80 TriCounty Utah county cases, 10 Southwest Virginia cases, and 8 Tennessee cases). Added new DCF source `yale_measles_vmoc` (including 81 upstream jurisdiction public health dashboards in `measure_info.json`), ingesting weekly US state, county, and PAHO/Americas country and subnational measles surveillance metrics scraped from 90 Yale School of Public Health VMoC Special Reports (March 2025 – December 2026, mirrored from [PopHIVE/VMOC_Measles](https://github.com/PopHIVE/VMOC_Measles)), and added weekly newly reported county cases to `bundle_measles/dist/measles_county.parquet` under `source = "yale_vmoc_measles_cases"`.

**December 10, 2026**
In `yale_measles_vmoc/standard/data_county.csv.gz`, `vmoc_cases_confirmed_cum` for 5 Texas counties dropped in 2026 because the 2026 briefs give 2026-only counts. Those rows now add the county's last 2025 count (El Paso 24 → 85, Lubbock 1 → 54). The `yale_measles_vmoc` standard files now hold cumulative case counts only: `vmoc_cases_new` was removed from all four files. The weekly county cases in `bundle_measles` (`source = "yale_vmoc_measles_cases"`) are now computed in `build.R` as the change in each county's cumulative count since its previous listed week, instead of the "(+N)" numbers printed on some slides, which missed cases when briefs skipped a state update. Cases reported before VMoC first listed a county, or during a gap between listings, were previously left out of every week; they are now put in the county's first listed week or the week it reappears (e.g. 231 cases for Mohave County, AZ, in the week ending 2026-01-31), so these weeks can show spikes. Raw tables were refreshed from corrected upstream data in [PopHIVE/VMOC_Measles](https://github.com/PopHIVE/VMOC_Measles) (`as-fix` branch): Lea and Eddy County, NM, rows swapped in two briefs are fixed, 48 header rows read as counties or departments are removed, and Peru department values swapped in the 2026-12-06 brief are fixed. The national (`00`) rows were removed from `data_state.csv.gz` and `data.csv.gz`: they were a sum of only the states listed in each brief, not a national total (for example, national cumulative cases fell from 4,623 to 3,668 on 2026-08-01 when South Carolina was not listed). Miami-Dade County, FL (19 county-weeks) was dropped by the county name match and is now included; county names that still cannot be matched are printed when the ingest runs. `bundle_measles/dist/measles_county.parquet` was rebuilt: `yale_vmoc_measles_cases` weekly county cases now total 2,329 (1,191 before), and no other source changed.

**December 11, 2026**
`bundle_measles/dist/measles_state.parquet` now also has `source = "yale_vmoc_measles_cases"`: weekly state cases computed in `build.R` as the change in each state's cumulative count from `yale_measles_vmoc/standard/data_state.csv.gz`, with backlog cases in a state's first listed week or the week it reappears after a gap (3,366 rows, 50 states, March 2025 – December 2026, no national rows). The rebuild also adds the week ending 2026-12-05 for `cdc_measles_cases_nnds_cum` (51 rows), which was in `nnds/standard/data.csv.gz` but missing from the parquet; no other values changed.

**December 15, 2026**
The Wisconsin county kindergarten MMR coverage in `schoolvax_washpost/standard/data_counties.csv.gz` now comes from the Wisconsin Department of Health Services School Immunization Assessment Data ([P-01892](https://www.dhs.wisconsin.gov/publications/p01892.xlsx), "Kindergarten: % Met Minimum MMR Requirements"), the same data shown on the measles resources page, in place of the Washington Post data, as was done for Tennessee. The Wisconsin rows now cover the 2023–24 and 2024–25 school years for all 72 counties. The DHS file also has 2025–26, which is left out until the other states have that year, so the newest year is not Wisconsin alone. The 2019–20 Washington Post rows were removed because the DHS file reports N/A for every county from 2018–19 to 2022–23, and 71 of the 72 county values for 2024–25 changed, by up to 40 percentage points (the median across Wisconsin counties is now 86%, about 76% before). One value the source reports as ">95" (Eau Claire County, 2023–24) is stored as 95, and a new column in the source file, `wapo_county_vax_rate_label`, holds the reported text (">95%"). `bundle_measles/dist/measles_county.parquet` (`source = "wapo_county_vax_rate"`) and `bundle_childhood_immunizations/dist/wapo_vax_counties.parquet` were rebuilt; their columns are unchanged, and the label column is not carried into either.

In `census`, the Population Estimates Program file (`standard/data_pep.csv.gz`) moves from vintage 2023 to 2025 and the SAIPE file (`standard/data_saipe.csv.gz`) from 2024 to 2025. Vintage 2025 is the first to build its April 2020 base from full 2020 Census age, sex, race and Hispanic-origin detail ([Census Bureau release CB26-105](https://www.census.gov/newsroom/press-releases/2026/vintage-2025-pop-estimates.html)), so some shares change by more than two years of population change would explain. Nationally, 65 and older goes from 17.7% to 18.9%, female from 50.5% to 50.9%, and American Indian/Alaska Native from 1.3% to 2.1% (1.7% to 4.3% in California). The `pep_` values should not be compared with the 2023 values published before. The geographies are the same, and `bundle_census` and `bundle_county_access` pick up the new values at the next scheduled build.

**December 17, 2026**
The Epic Cosmos files in `bundle_youth_wellbeing` now apply one suppression rule to rates and percents. Epic suppresses counts of 10 or fewer and imputes them as 5. When the numerator of a rate or percent was imputed, the value is now dropped if it is more than 4 times the national value for the same measure, time and stratum. Otherwise it is kept with `suppressed = 1`. Imputed counts are always kept with `suppressed = 1`. As before, a stratum is dropped entirely when its denominator is missing, suppressed or under 100. Compared with the previous build:
- `epic_concussions_state_age_sex.parquet`: 22,565 of 155,481 rows removed, all suppressed `epic_pct_concussion` values.
- `epic_chronic_county_age.parquet`: 2,033 of 28,888 rows removed, all suppressed diabetes percents. Quitman County (MS), Taos County (NM) and Thayer County (NE) no longer appear.
- `epic_mental_health_state_age_quarter.parquet`: 114 of 52,429 rows removed, all suppressed `epic_pct_ed_other` values.
- `epic_injury_state_age_year.parquet` and `epic_injury_state_age_month.parquet`: every rate with an imputed count was previously dropped. 747 yearly and 9,954 monthly rates within 4 times the national rate are now included, flagged `suppressed = 1`.
- `epic_chronic_state_age.parquet` is unchanged.

No other values changed, and the columns are the same.

**December 22, 2026**
An audit of several sources and bundles fixed the following.

*ASCVD.* The national (`00`) row was the row with a blank ZIP code, which holds the 3% of patients with no ZIP (284,875 of 8,346,066), not the national total. National values are now computed from all rows: patients are summed and the mean risk is weighted by patients (all ages, races and sexes: 6.82%, previously 6.40%). The age group `70+` is now `70`, because the cohort is ages 40–70 and that group holds age 70 only. ZIP3 `000` and `004`, which are not assigned ZIP prefixes, were removed; their patients count toward the national value only. `bundle_health_outcomes/dist/ascvd.parquet` was rebuilt.

*NNDS.* CDC sometimes publishes one disease under labels that differ only in case or punctuation, and renamed Hansen's disease to "Leprosy (Hansen's disease)" in 2025. Each pair was split into two columns, with 0 in one when the value was in the other. They are now merged, and `hansens_disease`, `coccidioidomycosis_total_2`, `hepatitis_b_acute_2` and `salmonella_paratyphi_infection_2` were removed from `nnds/standard/data.csv.gz`. Weeks that were 0 now hold the reported value (national `coccidioidomycosis_total` for the week ending 2026-01-03: 0 before, 23,932 now). `bundle_enteric_diseases/dist/enteric_diseases.parquet` no longer has the `salmonella_paratyphi_infection_2` measure.

*NHTSA FARS.* `nhtsa_rural` and `nhtsa_urban` for 2000–2014 and `nhtsa_single_vehicle` for 2000–2004 were 0 because FARS has no data for them in those years. They are now missing (627,107 cells in `data_crash_type.csv.gz`), so `bundle_sex_disparities/dist/nhtsa_fatalities_by_sex.parquet` goes from 1,638,160 to 1,373,450 rows. Retired county codes now carry their current code (for example, Dade County `12025` is now Miami-Dade `12086`). The descriptions of `nhtsa_pedestrian_involved` and `nhtsa_cyclist_involved` were corrected: they count the pedestrians and cyclists killed, not everyone killed in those crashes. Their values are unchanged.

*Unknown-county rows.* The CMS Medicare `XX990` "unknown county" rows (37 codes) were removed from the `cms_mmd` county files and from `bundle_sti/dist/sti_county.parquet`, `bundle_chronic_diseases/dist/epic_prevalence_by_geography_county_and_source.parquet` and `bundle_injury_overdose/dist/county_opioid_by_source.parquet`. `county_opioid_by_source.parquet` now holds counties only, so its national and state rows were removed. `overdose_by_geography_and_source_county.parquet` no longer has territory or missing-geography rows, and the District of Columbia county (`11001`) is now in the county file instead of the state file.

*Other value changes.*
- `bundle_injury_overdose`: WISQARS firearm legal-intervention rates were read as missing because of a column-type guess and are now filled (659 cells in `firearms_by_geography_and_source_state_year.parquet`). The state files selected rows by name, so DC's county rows (`11001`, named "District of Columbia") were averaged in with the state's; 6 DC NCHS values in `overdose_by_geography_and_source_state_year.parquet` and `overdose_by_geography_and_source.parquet` changed, and 24 duplicate DC rows were removed from `overdose_by_geography_and_source.parquet` (211 DC rows before, 187 now). `overdose_deaths_county.parquet` and `overdose_by_geography_and_source_county.parquet` gain a `suppressed` column, 1 where NCHS suppressed a county's death count and it was imputed as 5 (8,899 of 18,852 rows in `overdose_deaths_county.parquet`); Medicare FFS rows have no suppression flag and are missing.
- `nchs_mortality`: the District of Columbia is now included in the quarterly state rates in `data_state_21_causes.csv.gz` (11 rows), and those rates are dated on the last day of the quarter (for example `2025-03-31`, previously `2025-01-01`). `bundle_sti/dist/sti_quarterly.parquet` already converted the dates itself, so its dates are unchanged and it gains only the 11 DC rows.
- `bundle_vector_borne`: ArboNET county counts above 1 for Powassan and Jamestown Canyon virus were read as missing because of a column-type guess and dropped. 201 county rows are restored (for example `arbonet_pow_cases`: 67 rows, 158 cases). State rows are unchanged.
- `brfss`: sample sizes written with thousands separators ("1,292") were read as missing; 2,189 cells are now filled.
- `bundle_chronic_diseases`: the Epic files gain a `suppressed_flag` column, and obesity rows now use the obesity sample as `sample_size` and for `pct_captured`. The unused `dist/prevalence_by_geography_and_source.csv` was removed, and so were `epic_chronic/standard/state_no_time.csv.gz` and `county_no_time.csv.gz`.
- `drowning`: counties with a population of 0 (Kalawao County, HI) are now flagged with `missing_denom_flag`.
- `delphi_doctors_claims` and `delphi_hospital_claims`: the pull kept only Delphi's newest report batch, which dropped every geography and week not revised in that batch. It now keeps the latest report of each geography and week. State and national values come only from Delphi's zero-filled series, where a missing value is written as 0. New columns `delphi_hospital_covid_smooth_zero_filled`, `delphi_hospital_flu_smooth_zero_filled` and `delphi_doc_covid_smooth_zero_filled` are 1 where a value is 0 from that series, so it may be missing rather than an observed zero (about 13,200 cells in hospital claims and 260 in doctor claims in the current pull). The restored weeks reach `bundle_flu` and `bundle_respiratory`: Delphi Hospital Claims gains 158 state-weeks in `bundle_flu/dist/flu_overall_trends.parquet` and 199 and 201 in the respiratory COVID and flu trend files, and Delphi Doctor Claims gains 74 in the respiratory COVID file.

The NOAA HeatRisk forecast file `bundle_injury_overdose/dist/heat_risk.parquet` is now written by the bundle's `build.R` instead of the `noaa_heat_risk` ingest. Its values and columns are unchanged.

# Guide to adding data and rebuilding the bundle

## Steps for adding new datasets

###Create the data source folder

Run 
```r{} 
dcf_add_source("DATASETNAME")
```

### Convert raw files to standard format
Edit the ingest.R file. As an example, here we add a file from data.gov using dcf_download_cdc(). The goal is to download a raw file and convert to the [standard format](https://dissc-yale.github.io/dcf/articles/standards.html) 

```r{}

process <- dcf::dcf_process_record()
raw_state <- dcf::dcf_download_cdc(
  "kvib-3txy",
  "raw",
  process$raw_state
)


if (!identical(process$raw_state, raw_state)) {

#read in raw, filter, and do any formatting needed
data1 <- vroom::vroom('raw/kvib-3txy.csv.xz') %>%
    filter(Type=='Unadjusted Rate' & Sex=='Overall' & `Race/Ethnicity`=='Overall') %>%
    rename(virus= 'Surveillance Network',
           age = 'Age group',
           state = Site,
           time= 'Week Ending Date' ) %>%
    mutate( virus = if_else(grepl('COVID', toupper(virus)),'rate_covid',
                        if_else(grepl('RSV', toupper(virus)),'rate_rsv',   
                            if_else(grepl('FLU', toupper(virus)),'rate_flu',           
                                    'rate_any'                          
                                  )))
    ) %>%
    dcast( .,  time + age + state ~ virus, value.var = 'Weekly Rate') %>%
    mutate( rate_flu = if_else(is.na(rate_flu),0, rate_flu), #do not fill in below
            geography = if_else(state=='Overall', 0,
                                cdlTools::fips(state, to='FIPS'))
          
            ) %>%
    filter(age =='Overall') %>%
    dplyr::select(-state)


  #Write standard data
  vroom::vroom_write(
    data1,
    "standard/data.csv.gz",
    ","
  )
  
  # record processed raw state
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
  

```

### Edit the measure_info.json
Each variable should have an entry. for example:

"rate_any": {
    "id": "rate_any",
    "short_name": "Number of laboratory confirmed cases of RSV, influenza or COVID-19 per 100,000 people",
    "long_name": "",
    "category": "",
    "short_description": "",
    "long_description": "",
    "statement": "",
    "measure_type": "Incidence",
    "unit": "Cases per 100,000 people",
    "time_resolution": "Week",
    "restrictions": "",
    "sources": [],
    "citations": []
  }
  
### Create a bundle

Groups of related datasets are combined into a bundle. For example run:
```{r}
dcf::dcf_process("bundle_respiratory", ".")
```
This creates a bundle folder for respiratory in the data folder

### Edit the bundle

Open the build.R file. This is where datasets should be combined and formatted into final 'production' formats. Output files are saved into the dist/ folder in whatever format is needed (e.g., parquet)

### Edit the process.json 

Any standard format files that are used in the bundle should be referenced in process.json. For example:

  "source_files": [
    "epic/standard/weekly.csv.gz",
    "gtrends/standard/data.csv.gz",
    "wastewater/standard/data.csv.gz",
    "abcs/standard/data.csv.gz",
    "abcs/standard/uad.csv.gz",
    "delphi_nrevss/standard/data_region.csv.gz",
    "nssp/standard/data.csv.gz",
    "respnet/standard/data.csv.gz"
  ]
  
### Update and build the data
From the parent directory, run:

```{r}
dcf_build()
```

  
  
  


# Legal Disclaimer

These data and PopHIVE statistical outputs are provided "as is", without warranty of any kind, express or implied, including but not limited to the warranties of merchantability, fitness for a particular purpose, and noninfringement. In no event shall the authors, contributors, or copyright holders be liable for any claim, damages, or other liability, whether in an action of contract, tort, or otherwise, arising from, out of, or in connection with the data or the use or other dealings in the data.

The PopHIVE statistical outputs are research tools intended for use in the fields of public health and medicine. They are not intended for clinical decision making, are not intended to be used in the diagnosis or treatment of patients and may not be useful or appropriate for any clinical purpose. Users of the PopHIVE statistical outputs should be aware of their responsibilities to ensure the ethical and appropriate use of this technology, including adherence to any applicable legal and regulatory requirements.

The content and data provided with the statistical outputs do not replace the expertise of healthcare professionals. Healthcare professionals should use their professional judgment in evaluating the outputs of the PopHIVE statistical outputs.

# Change log

Fixes that change published output data.

- **2026-11-09 — `medicaid_quality`**
  - **`standard/data.csv.gz` and `standard/data_combined.csv.gz` are removed** and replaced by `standard/data_child_core_set.csv.gz` and `standard/data_adult_core_set.csv.gz`. Bundles that read `data.csv.gz` must switch to the new files.
  - The new files are long (one row per state, year and measure) with columns `geography`, `time`, `domain`, `measure`, `measure_type`, `value`, `pct_25`, `pct_75`, `population_match`. Each value comes from the reported population closest to the Core Set's target (Child: all Medicaid + CHIP; Adult: non-dual Medicaid), flagged in `population_match`. See `data/medicaid_quality/README.md`.
  - Annual `time` is `YYYY-12-31` (was `YYYY-01-01`); the always-"Total" `age` / `sex` / `race_ethnicity` columns are dropped.
  - `measure_type` (whether higher or lower rates are better) is new, from CMS's field (FFY 2019 on), inferred from CMS quartile order for measures that ended earlier.
  - `pct_25` / `pct_75` are always the 25th / 75th percentiles of the state rates. From FFY 2016 CMS orders its quartiles by performance, so for lower-is-better measures (PCR, PQIs, AMB, LBW, ...) the two were previously swapped from 2016 on.
  - The National Core Indicators adult survey measures, re-abbreviated by CMS from NCIDDS-AD to NCIIDD-AD in FFY 2024 with identical definitions, are one series (`medicaid_nciidd_ad_*`, 2020–2025).
  - Each measure's `domain` is its most recent CMS label in every year (CMS used some other labels in FFY 2014).
- **2026-11-09 — bundles using `medicaid_quality`** (now read from the Core Set files; one Medicaid value per state, year and measure, chosen by the population hierarchy above)
  - `bundle_cancer_screening/medicaid_cancer_screening.parquet`, `bundle_preventative_services/medicaid_preventative_services.parquet`, `bundle_injury_overdose/medicaid_injury_overdose.parquet` and `bundle_youth_wellbeing/medicaid_state_payer.parquet`: the `payer` column is replaced by `population_match`, and each state-year has one row per measure instead of one per payer group. The youth wellbeing file keeps its name, but there are no longer separate payer rates for a payer selector.
  - `bundle_adolescent_vaccination/adolescent_vax_state.parquet`, `bundle_sti/sti_state.parquet` and `bundle_maternal_health/maternal_state.parquet`: new `population_match` column (blank for non-Medicaid rows). Medicaid values may differ where the closest population is not the combined Medicaid & CHIP rate used before, and now include child measures reported only for CHIP (`chip_only`) and adult measures reported only with dual eligibles (`broader_incl_duals`). Medicaid rows in `maternal_state.parquet` are dated `YYYY-12-31` like the other sources (were `YYYY-01-01`).
  - `bundle_preventative_services`: three Medicaid measures were labeled as screenings but measure care for people already diagnosed. They are renamed: "Depression Screening" → "Antidepressant Medication Management" (AMM-AD), "Cardiovascular Disease Screening" → "Controlling High Blood Pressure" (CBP-AD), "Diabetes Screening" → "HbA1c Testing in Adults with Diabetes" (HA1C-AD). They no longer pair with the Medicare screening rows of the same old names in `combined_preventative_services.parquet`, whose `value_medicaid` is now filled only for Chlamydia Screening and Influenza Vaccine.
  - `bundle_injury_overdose/medicaid_injury_overdose.parquet`: "Opioid Use Disorder" → "Medication Treatment for Opioid Use Disorder" (OUD-AD is the share of adults with OUD who received medication for it, higher is better, not how common OUD is); "Follow-Up After ED Visit for Alcohol and Drug Abuse" → "Follow-Up Within 30 Days After ED Visit for Substance Use" (CMS's current FUA-AD name).
  - `bundle_cancer_screening/medicaid_cancer_screening.parquet`: "Colorectal Cancer Screening" held only CMS's younger Medicaid age band; it is now "Colorectal Cancer Screening, Ages 46-50", and the older band is added as "Colorectal Cancer Screening, Ages 51-65" (FFY 2023: 46-49 and 50-64). Neither band pairs with the Medicare colorectal rows in `combined_cancer_screening.parquet`.
  - `bundle_youth_wellbeing/medicaid_state_payer.parquet`: the "Nutrition" focus area now uses `medicaid_wcc_ch_nutrition_rate` (WCC-CH counseling for nutrition, FFY 2020-2025) instead of `medicaid_wcc_ch_rate`, which is BMI-percentile documentation, not nutrition. Dashboards selecting `medicaid_wcc_ch_rate` must switch to the new measure id.
  - Description fixes (no data change): `bundle_sti` chlamydia screening names give the age groups (16-20, 21-24); `bundle_maternal_health` low-risk cesarean is for mothers under age 20, and postpartum care notes the visit window change in FFY 2020.
- **2026-11-17 — `bundle_youth_wellbeing`**
  - `medicaid_state_payer.parquet`: Medicaid measures in the "Preventative health and wellness" section (Pregnancy, Contraception, Preventative health and Nutrition: PPC, CCP, IMA, WCV, W15, W30, OEV, DEV and WCC nutrition) now start in FFY 2021. Earlier years are dropped. Previously only the WCV measures had this cutoff.
- **2026-12-13 — `bundle_youth_wellbeing`**
  - Every Epic Cosmos file now drops a stratum (all its measures) when its denominator is under 100 or missing. This rule previously applied only to Epic Chronic. The denominator is the stratum's all-cause ED count: `epic_n_ed_encounters` for Concussions, `epic_ed_n_visits` for Mental Health, and for Injury, which has no denominator column, `n / rate × 100,000`. With a denominator that small, a suppressed count imputed as 5 gave rates in the thousands per 100,000.
  - `epic_concussions_state_age_sex.parquet`: 4,248 rows removed (159,729 → 155,481), mostly in the under-1 and 10-13 age bands, and mostly in Utah, Wyoming, Vermont, Alaska and New Hampshire.
  - `epic_injury_state_age_month.parquet`: 1,353 rows removed (58,005 → 56,652): Alaska, DC and Utah months. This includes 9 Alaska months whose rates were missing at the source but which still showed counts of 5.
  - `epic_mental_health_state_age_quarter.parquet`: 8 rows removed (DC, 10-14 years, 2 quarters).
  - `epic_injury_state_age_year.parquet` and the Epic Chronic files are unchanged. Alaska's yearly Epic Injury denominators (about 140–380 ED encounters) are above the floor, so its yearly heat and opioid rates, which reach 1,300–3,600 per 100,000, are still there.
- **2026-12-15 — data integrity fixes**
  - **`narms`, `bundle_antimicrobial_resistance`, `bundle_enteric_diseases`**
    - Resistance by pattern showed zero resistant isolates for New York in every year, and too few for California and Texas. CDC lists New York City, Los Angeles County and Houston apart from their states in these tables, and they are now included. In 2023, the share of nontyphoidal *Salmonella* (AST) resistant to three or more drug classes goes from 0% to 14.6% in New York, 5.4% to 7.9% in California and 7.5% to 8.4% in Texas. National values are unaffected by this fix.
    - The FDA files regain antimicrobials that were read as empty: 13,741 rows in retail meats and 6,212 in food-producing animals. 5,162 streptomycin rows now have an MIC. 210 animal pathogen rows with no state, which had been copied to six territories, are removed.
    - CDC's revisions since December 2 are included.
  - **`vaccine_exemptions_fattah`, `bundle_measles`**
    - In `measles_county.parquet`, `vaccine_exemption_rate` is now the total of medical and non-medical exemptions, as it already was in `measles_state.parquet`. It was the non-medical rate before. 4,222 county values rise.
    - The two parts are new sources, `vaccine_exemption_rate_medical` and `vaccine_exemption_rate_nonmedical`. The earlier county series continues unchanged as `vaccine_exemption_rate_nonmedical`.
    - There is no total where the source has no medical rate (1,661 county rows: Mississippi, Louisiana, Wyoming, most of Vermont and a few other counties).
    - The United States exemption row, an average of five states, is removed. District of Columbia rows are added.
    - `measles_state.parquet` now names the territories. 55 Guam wastewater rows had no geography, and 1,285 NNDSS rows for five territories (all zero) were missing.
  - **`schoolvaxview`, `schoolvax_washpost`, `bundle_childhood_immunizations`**
    - Varicella had up to three rows per state and year. One is kept: the value for being up to date with the state's requirement where CDC reports it, otherwise the dose with an estimate, and 2 doses where both have one. `schoolvaxview_overall.parquet` goes from 5,015 to 4,357 rows.
    - In `schoolvaxview_overall.parquet`, `value` is now a number instead of text, and a new `not_required_flag` marks vaccines a state does not require.
    - School-level rates in `wapo_vax_schools.parquet` are now 0–100 instead of 0–1.
  - **`county_health_rankings`, `bundle_county_access`**: measures that start with missing years were read as empty or as TRUE/FALSE and now hold their values. `bundle_county_access` gains 703 rows and no existing value changes.
  - **`gtrends`**
    - `gtrends_rsv_adjusted` is on 0–100 like the other terms (was 0–1).
    - 155 counties were assigned to the wrong media market, for example Portland, Maine and Portland, Oregon, and 53 had none. Because values are scaled across all counties, every county value for a term shifts by a constant factor (8% for narcan, 2% or less for the others).
  - **`yrbss`**: New York is included again. CDC changed its location code.
  - **`iis_vax`, `nis_flu_rsv`, `vsd_pregnancy_vax`**: RSV data for the 2026–27 season are added.
  - **`mmr_healthmap`**: dates are `2024-12-31` instead of `12-31-2024`.
- **2026-12-16 — Google Trends yearly values**
  - **`gtrends`, `bundle_injury_overdose`**
    - Yearly values are now scaled separately from weekly values, so 100 is the highest yearly value of each term. They were scaled against the weekly maximum before, which kept most terms low. The highest state value was 14 for narcan, 9 for heat exhaustion, 10 for heat stroke, 49 for 9mm and 62 for shotgun. State and county yearly files both change. The pattern across places and years stays the same.
    - Weekly values for overdose rise by 2% in the state file, and weekly county values fall by 3% for narcan and by less than 1% for the other terms. RSV and RSV vaccine do not change.
    - `google_dma.parquet` gains the counties added by the media market fix of 2026-12-15, and the territories in the overdose files now have names.
