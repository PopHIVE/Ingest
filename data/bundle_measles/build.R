# =============================================================================
# Bundle: Measles
# Combines: wastewater_measles, vaccine_exemptions_fattah, measles_jhu, yale_measles_vmoc,
#           mmr_healthmap, measles_cdc, schoolvaxview (WaPo), measles_age_cdc2
# Output: Three consolidated files in long format:
#   1. measles_state.parquet - State-level data with geography = state name
#   2. measles_county.parquet - County-level data with geography = county FIPS
#   3. measles_cases_by_age.parquet - National age-stratified cases
# =============================================================================

library(dplyr)
library(tidyr)
library(arrow)
library(lubridate)
library(MMWRweek)

process <- dcf::dcf_process_record()
standard_files <- paste0("../", names(process$source_files))

# -----------------------------------------------------------------------------
# 1. Load FIPS lookup for state name conversion
# -----------------------------------------------------------------------------
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(fips = geography, state_name = geography_name)

# -----------------------------------------------------------------------------
# 2. Load standardized source files
# -----------------------------------------------------------------------------
wastewater_measles <- vroom::vroom('../wastewater_measles/standard/data.csv.gz', show_col_types = FALSE)
wastewater_measles_county <- vroom::vroom('../wastewater_measles/standard/data_county.csv.gz', show_col_types = FALSE)
vaccine_exemptions <- vroom::vroom('../vaccine_exemptions_fattah/standard/data.csv.gz', show_col_types = FALSE)
vaccine_exemptions_county <- vroom::vroom('../vaccine_exemptions_fattah/standard/data_county.csv.gz', show_col_types = FALSE)
measles_jhu_state <- vroom::vroom('../measles_jhu/standard/data_state.csv.gz', show_col_types = FALSE)
measles_jhu_county <- vroom::vroom('../measles_jhu/standard/data_county.csv.gz', show_col_types = FALSE)
yale_vmoc_state <- vroom::vroom('../yale_measles_vmoc/standard/data_state.csv.gz', show_col_types = FALSE)
yale_vmoc_county <- vroom::vroom('../yale_measles_vmoc/standard/data_county.csv.gz', show_col_types = FALSE)
mmr_healthmap_state <- vroom::vroom('../mmr_healthmap/standard/data_state.csv.gz', show_col_types = FALSE)
mmr_healthmap_county <- vroom::vroom('../mmr_healthmap/standard/data_county.csv.gz', show_col_types = FALSE)
wapo_counties <- vroom::vroom('../schoolvax_washpost/standard/data_counties.csv.gz', show_col_types = FALSE)
wapo_schools <- vroom::vroom('../schoolvax_washpost/standard/data_schools.csv.gz', show_col_types = FALSE)

measles_cdc <- vroom::vroom('../measles_cdc/standard/data.csv.gz', show_col_types = FALSE)
measles_age_cdc2 <- vroom::vroom('../measles_age_cdc2/standard/data.csv.gz', show_col_types = FALSE)


measles_state_nnds <- vroom::vroom('../nnds/standard/data.csv.gz', show_col_types = FALSE) %>%
    mutate(value = measles_imported + measles_indigenous,
    value = if_else(value==0, NA_real_, value)
     ) %>%
       rename(year = mmwr_year,
          week = mmwr_week) %>%
     arrange(geography, time, year) %>%
     group_by(geography, year) %>%
     tidyr::fill(value, .direction = "down") %>%
     ungroup() %>%
        dplyr::select(geography, time, year, week, value ) %>%
        filter(!is.na(geography)) %>%
         mutate(
   # time = if_else(week == 53,  as.Date(paste0(year, "-12-31")), time),
    date = as.Date(time, format = "%m-%d-%Y"),
    source = "cdc_measles_cases_nnds_cum",
    value = if_else(is.na(value), 0, value)
         )%>%
  arrange(geography, date) %>%
  group_by(geography) %>%
  tidyr::fill(value, .direction = "down") %>%
  ungroup() %>%
  group_by(geography, year) %>%
  mutate(new_value = value - lag(value, default = 0)) %>%
  ungroup() %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(geography = if_else(geography == "00", "United States", state_name)) %>%
  select(-state_name) %>%
  filter(geography != "United States") %>%
  dplyr::select(geography, date, year, week, value , source, new_value) 


mmr_county_summary <- wapo_schools %>% 
filter(wapo_school_type== "PUBLIC" & wapo_school_state=='CA') %>%
group_by(wapo_school_county, wapo_school_state, time) %>%
reframe(min_mmr_district = min(wapo_school_mmr_rate, na.rm=TRUE),
          max_mmr_district = max(wapo_school_mmr_rate, na.rm=TRUE),
          avg_mmr_district = mean(wapo_school_mmr_rate, na.rm=TRUE),
          var_mmr_district = var(wapo_school_mmr_rate, na.rm=TRUE),
          n_schools = n()
          ) %>%
  ungroup() %>%
  select(wapo_school_state,wapo_school_county, time,
         min_mmr_district,
         max_mmr_district,
         avg_mmr_district,
         var_mmr_district,
         n_schools) 
# -----------------------------------------------------------------------------
# 3. Prepare state-level FIPS codes for filtering
# -----------------------------------------------------------------------------
valid_state_fips <- state_fips_lookup$fips

# =============================================================================
# STATE-LEVEL FILE
# =============================================================================

# -----------------------------------------------------------------------------
# 4a. Wastewater measles detection (state-level, weekly)
# -----------------------------------------------------------------------------
wastewater_state <- wastewater_measles %>%
  filter(geography %in% valid_state_fips) %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = isoweek(date)
  ) %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(
    geography = if_else(geography == "00", "United States", state_name)
  ) %>%
  select(geography, date, year, week, value = ww_detection_rate) %>%
  filter(!is.na(value)) %>%
  mutate(source = "wastewater_detection_rate")

# -----------------------------------------------------------------------------
# 4b. Vaccine exemptions (state-level, annual)
# -----------------------------------------------------------------------------
# vaccine_exemption_rate is the total (medical plus non-medical) and is only given
# where the source reports both parts. The two parts are also kept as their own
# sources, so places that report only one of them keep that series.
exemption_sources <- function(df) {
  df %>%
    mutate(
      vaccine_exemption_rate = exemption_rate_mmr_med + exemption_rate_mmr_nonmed
    ) %>%
    rename(
      vaccine_exemption_rate_medical = exemption_rate_mmr_med,
      vaccine_exemption_rate_nonmedical = exemption_rate_mmr_nonmed
    ) %>%
    pivot_longer(
      c(vaccine_exemption_rate, vaccine_exemption_rate_medical, vaccine_exemption_rate_nonmedical),
      names_to = "source",
      values_to = "value"
    ) %>%
    filter(!is.na(value))
}

exemptions_state <- vaccine_exemptions %>%
  filter(geography %in% valid_state_fips) %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = NA_integer_
  ) %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(
    geography = if_else(geography == "00", "United States", state_name)
  ) %>%
  exemption_sources() %>%
  select(geography, date, year, week, source, value)

# -----------------------------------------------------------------------------
# 4c. JHU measles cases (state-level, weekly)
# -----------------------------------------------------------------------------
jhu_state <- measles_jhu_state %>%
  filter(geography %in% valid_state_fips) %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = isoweek(date)
  ) %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(
    geography = if_else(geography == "00", "United States", state_name)
  ) %>%
  select(geography, date, year, week, value) %>%
  filter(!is.na(value)) %>%
  mutate(source = "jhu_measles_cases")

# -----------------------------------------------------------------------------
# 4d. MMR coverage estimates (state-level, annual/point-in-time)
# -----------------------------------------------------------------------------
mmr_state <- mmr_healthmap_state %>%
  filter(geography %in% valid_state_fips) %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = NA_integer_
  ) %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(
    geography = if_else(geography == "00", "United States", state_name)
  ) %>%
  select(geography, date, year, week, value) %>%
  filter(!is.na(value)) %>%
  mutate(source = "mmr_coverage_healthmap")

# -----------------------------------------------------------------------------
# 4e. CDC national weekly cases (national only)
# -----------------------------------------------------------------------------
cdc_national <- measles_cdc %>%
  filter(geography == "00") %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = MMWRweek::MMWRweek(date)$MMWRyear,
    week = MMWRweek::MMWRweek(date)$MMWRweek,
      geography = "United States"
  ) %>%
  select(geography, date, year, week, value) %>%
  filter(!is.na(value)) %>%
  mutate(source = "cdc_measles_cases")

# -----------------------------------------------------------------------------
# 4f. Yale VMoC newly reported measles cases (state-level, weekly)
# -----------------------------------------------------------------------------
# Same rule as the county series (6f): weekly new cases = change in a state's
# cumulative count since its previous listed week (decreases set to 0); a state's
# first listed week holds all cases reported before VMoC started listing it, and
# after a gap the whole increase goes into the week the state reappears.
vmoc_state <- yale_vmoc_state %>%
  filter(geography %in% valid_state_fips, !is.na(vmoc_cases_confirmed_cum)) %>%
  mutate(date = as.Date(time)) %>%
  arrange(geography, date) %>%
  group_by(geography) %>%
  mutate(
    prev_cum = lag(vmoc_cases_confirmed_cum),
    value = if_else(
      is.na(prev_cum),
      pmax(0, vmoc_cases_confirmed_cum),
      pmax(0, vmoc_cases_confirmed_cum - prev_cum)
    )
  ) %>%
  ungroup() %>%
  mutate(
    year = year(date),
    week = isoweek(date)
  ) %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(geography = state_name) %>%
  select(geography, date, year, week, value) %>%
  mutate(source = "yale_vmoc_measles_cases")

# -----------------------------------------------------------------------------
# 5. Combine all state-level data into long format
# -----------------------------------------------------------------------------
measles_state_long <- bind_rows(
  wastewater_state,
  exemptions_state,
  jhu_state,
  vmoc_state,
  mmr_state,
  measles_state_nnds,
  cdc_national
) %>%
  arrange(geography, source, date) %>%
  select(geography, date, year, week, source, value)

# Write state-level parquet
arrow::write_parquet(
  measles_state_long,
  "dist/measles_state.parquet",
  compression = "snappy"
)

# =============================================================================
# COUNTY-LEVEL FILE
# =============================================================================

# -----------------------------------------------------------------------------
# 6a. JHU measles cases (county-level, weekly)
# -----------------------------------------------------------------------------
jhu_county <- measles_jhu_county %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = isoweek(date)
  ) %>%
  select(geography, date, year, week, value) %>%
  filter(!is.na(value)) %>%
  mutate(source = "jhu_measles_cases")

# -----------------------------------------------------------------------------
# 6b. MMR coverage estimates (county-level, point-in-time)
# -----------------------------------------------------------------------------
mmr_county <- mmr_healthmap_county %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = NA_integer_
  ) %>%
  select(geography, date, year, week, value) %>%
  filter(!is.na(value)) %>%
  mutate(source = "mmr_coverage_healthmap")

# -----------------------------------------------------------------------------
# 6c. Vaccine exemptions (county-level, annual)
# -----------------------------------------------------------------------------
exemptions_county <- vaccine_exemptions_county %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = NA_integer_
  ) %>%
  exemption_sources() %>%
  select(geography, is_state_estimate, date, year, week, source, value)

# -----------------------------------------------------------------------------
# 6d. Washington Post county vaccination rates (annual)
# -----------------------------------------------------------------------------
wapo_county <- wapo_counties %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = NA_integer_
  ) %>%
  select(geography, date, year, week, value = wapo_county_vax_rate) %>%
  filter(!is.na(value)) %>%
  mutate(source = "wapo_county_vax_rate")

# -----------------------------------------------------------------------------
# 6e. Wastewater measles detection (county-level, weekly)
# -----------------------------------------------------------------------------
wastewater_county <- wastewater_measles_county %>%
  mutate(
    date = as.Date(time, format = "%m-%d-%Y"),
    year = year(date),
    week = isoweek(date)
  ) %>%
  select(geography, date, year, week, value = ww_detection_rate) %>%
  #filter(!is.na(value)) %>%
  mutate(source = "wastewater_detection_rate")

# -----------------------------------------------------------------------------
# 6f. Yale VMoC newly reported measles cases (county-level, weekly)
# -----------------------------------------------------------------------------
# The source file has cumulative counts only. Weekly new cases = change in a county's
# cumulative count since its previous listed week (decreases from reclassification are
# set to 0). Backlog: a county's first listed week holds all cases reported before VMoC
# started listing it, and after a gap between listings the whole increase goes into the
# week the county reappears, so those weeks can show spikes that did not happen that week.
vmoc_county <- yale_vmoc_county %>%
  filter(!is.na(vmoc_cases_confirmed_cum)) %>%
  mutate(date = as.Date(time)) %>%
  arrange(geography, date) %>%
  group_by(geography) %>%
  mutate(
    prev_cum = lag(vmoc_cases_confirmed_cum),
    value = if_else(
      is.na(prev_cum),
      pmax(0, vmoc_cases_confirmed_cum),
      pmax(0, vmoc_cases_confirmed_cum - prev_cum)
    )
  ) %>%
  ungroup() %>%
  mutate(
    year = year(date),
    week = isoweek(date)
  ) %>%
  select(geography, date, year, week, value) %>%
  mutate(source = "yale_vmoc_measles_cases")

# -----------------------------------------------------------------------------
# 7. Combine all county-level data into long format
# -----------------------------------------------------------------------------
measles_county_long <- bind_rows(
  jhu_county,
  vmoc_county,
  mmr_county,
  exemptions_county,
  wapo_county,
  wastewater_county
) %>%
  arrange(geography, source, date) %>%
  select(geography, is_state_estimate,date, year, week, source, value) %>%
  mutate(
    is_state_estimate = if_else(is.na(is_state_estimate), 0, is_state_estimate),
    year = as.integer(year),
    week = as.integer(week)
  )

# Write county-level parquet
arrow::write_parquet(
  measles_county_long,
  "dist/measles_county.parquet",
  compression = "snappy"
)

# =============================================================================
# AGE-STRATIFIED NATIONAL FILE
# =============================================================================

# -----------------------------------------------------------------------------
# 8. CDC age-stratified measles cases (national-level, weekly)
# -----------------------------------------------------------------------------
measles_age_long <- measles_age_cdc2 %>%
  mutate(
    date = as.Date(time),
    geography = "United States"
  ) %>%
  pivot_longer(
    cols = c(cdc_cum_cases, cdc_new_cases,cdc_new_hosp,cdc_cum_hosp),
    names_to = "type",
    values_to = "value"
  ) %>%
  mutate(
    type = case_when(
      type == "cdc_cum_cases" ~ "cumulative cases",
      type == "cdc_new_cases" ~ "new cases",
      type == "cdc_new_hosp" ~ "new hospitalizations",
      type == "cdc_cum_hosp" ~ "cumulative hospitalizations",
    ),
    age = age_group
  ) %>%
  filter(!is.na(value)) %>%
  mutate(source = "cdc_measles_cases_age") %>%
  select(geography, date, year, week, type, age, vax_group, value, source) %>%
  arrange( type, age, vax_group,date) %>%
  mutate( source = if_else(vax_group != 'Total', 'cdc_measles_cases_vax', source)
  )
 

# Write age-stratified parquet
arrow::write_parquet(
  measles_age_long,
  "dist/measles_cases_by_age.parquet",
  compression = "snappy"
)


