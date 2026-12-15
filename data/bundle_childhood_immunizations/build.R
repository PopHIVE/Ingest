library(tidyverse)
library(arrow)
# read data from data source projects
# and write to this project's `dist` directory

all_fips <-vroom::vroom('../../resources/all_fips.csv.gz')

vroom::vroom('../schoolvaxview/standard/data.csv.gz')%>%
  arrow::write_parquet( "dist/schoolvaxview_overall.parquet")

vroom::vroom('../schoolvaxview/standard/data_exemptions.csv.gz') %>%
  arrow::write_parquet( "dist/schoolvaxview_exemptions.parquet")

vroom::vroom('../nis/standard/data.csv.gz') %>%
    rename( pct_uptake = vax_uptake_overall,
            pct_uptake_lcl = vax_uptake_overall_lcl,
            pct_uptake_ucl = vax_uptake_overall_ucl,
            sample_size = sample_size_overall
            ) %>%
    arrow::write_parquet( "dist/nis_overall.parquet")

vroom::vroom('../nis/standard/data_urban.csv.gz') %>%
  rename( pct_uptake = vax_uptake_urban,
          pct_uptake_lcl = vax_uptake_urban_lcl,
          pct_uptake_ucl = vax_uptake_urban_ucl,
          sample_size = sample_size_urban
  ) %>%
    arrow::write_parquet( "dist/nis_urban.parquet")

nis_insurance <- vroom::vroom('../nis/standard/data_insurance.csv.gz') %>%
  rename( pct_uptake = vax_uptake_insurance,
          pct_uptake_lcl = vax_uptake_insurance_lcl,
          pct_uptake_ucl = vax_uptake_insurance_ucl,
          sample_size = sample_size_insurance
  ) %>%
    arrow::write_parquet( "dist/nis_insurance.parquet")


############################################################
vaxview <- vroom::vroom('../schoolvaxview/standard/data.csv.gz') %>%
  filter(vax == 'mmr' & time == '2023-09-01') %>%
  rename(value_vaxview = value,
         vaxview_survey_type = survey_type) %>%
  dplyr::select(value_vaxview, geography,vaxview_survey_type) %>%
  mutate(value_vaxview = as.numeric(value_vaxview))

nis <- vroom::vroom('../nis/standard/data.csv.gz'
        ) %>%
  filter(
    vaccine == '≥1 Dose MMR' & age == "35 Months" & birth_year == 2021
  ) %>%
  rename(value_nis = vax_uptake_overall,
         value_nis_lcl=vax_uptake_overall_lcl,
         value_nis_ucl=vax_uptake_overall_ucl) %>%
  dplyr::select(value_nis,value_nis_lcl,value_nis_ucl, geography)


vax_compare <- nis %>%
  full_join(vaxview, by = 'geography') %>%
  dplyr::select(geography, value_nis, value_nis_ucl,value_nis_lcl,value_vaxview, 
  vaxview_survey_type) %>%
  filter(geography!='NA' & !is.na(value_nis))
arrow::write_parquet(vax_compare, "dist/state_compare.parquet")

#compare nis and vaxview by year
vaxview2 <- vroom::vroom('../schoolvaxview/standard/data.csv.gz') %>%
  filter(value!='NReq') %>%
  mutate(age = '5 years',
         vaccine = if_else(vax== 'polio', 'Polio',
                           if_else(vax== 'dtap', 'DTaP',
                                   if_else(vax== 'varicella', 'Varicella',
                                           if_else(vax== 'hep_b', 'Hep B', 
                                                   if_else(vax== 'mmr', 'MMR', 
                                                    if_else(vax=='full_exempt', 'Full Exemption',
                                                            if_else(vax=='personal_exempt', 'Personal Exemption',
                                                                    if_else(vax=='medical_exempt', 'Medical Exemption',
                                                           NA_character_)))))))),
         #  time = paste(substr(year,1,4),'09','01', sep='-') #set date to start of academic year (Sept 1,YYYY)
         year = substr(time,1,4),
         value = as.numeric(value)
  ) %>%
  rename(sample_size = N) %>%
  dplyr::select(year, geography, age, vaccine, value, sample_size, percent_surveyed, survey_type) %>%
  mutate(source = 'CDC SchoolVaxView',
  sample_size = as.numeric(sample_size)) %>%
  filter(year>=2016 & !is.na(vaccine) & !grepl('Exempt',vaccine) )%>%
  distinct() 


nis2 <- vroom::vroom('../nis/standard/data.csv.gz') %>%
   mutate( age_months = if_else(grepl('Month', age), as.numeric(gsub("\\D", "", age)),
                               if_else(grepl('Day',age),0, 
                                       NA_real_)),
          age_days = age_months * (365/12) +2, 
          time= as.Date(paste(birth_year,'01','01', sep='-')) + age_days,
          year= as.character(year(time))
  ) %>%
  rename(value =vax_uptake_overall,
         value_lcl = vax_uptake_overall_lcl,
         value_ucl = vax_uptake_overall_ucl,
         sample_size = sample_size_overall) %>%
  dplyr::select(year, geography,vaccine, age,value, value_lcl, value_ucl, sample_size )%>%
  mutate(source = 'CDC NIS')


combo_school_NIS <- bind_rows(nis2, vaxview2) %>%
  left_join(all_fips, by='geography') %>%
  rename(fips=geography,
         geography = geography_name) %>%
  dplyr::select(-fips, -state ) %>%
  relocate(year, geography, vaccine)


write_parquet(combo_school_NIS, "./dist/overall_rates_by_source.parquet")

############################################################
# Washington Post school vaccination data - county level
# wapo_county_vax_rate_label (the text of censored values such as ">95%") stays
# in the source file only, so this dist file keeps its published columns.
wapo_counties <- vroom::vroom('../schoolvax_washpost/standard/data_counties.csv.gz',
                              col_select = -any_of("wapo_county_vax_rate_label"))
arrow::write_parquet(wapo_counties, "dist/wapo_vax_counties.parquet")

# Washington Post school vaccination data - school level
wapo_schools <- vroom::vroom('../schoolvax_washpost/standard/data_schools.csv.gz')
arrow::write_parquet(wapo_schools, "dist/wapo_vax_schools.parquet")

############################################################
# Epic Cosmos birth vaccines (Vitamin K, RSV immunization, HepB) - state, annual
# Two population bases, kept as separate files:
#   data.csv.gz           - all patients with birthing parent information
#   data_cpt_birth.csv.gz - subset with a billed birth encounter CPT code (fewer
#                           patients; its percentages are not always lower)
vroom::vroom('../epic_birth_vaccines/standard/data.csv.gz',
             col_types = vroom::cols(geography = 'c')) %>%
  arrow::write_parquet("dist/epic_birth_vaccines.parquet")

vroom::vroom('../epic_birth_vaccines/standard/data_cpt_birth.csv.gz',
             col_types = vroom::cols(geography = 'c')) %>%
  arrow::write_parquet("dist/epic_birth_vaccines_cpt_birth.parquet")

# Long version of both files for the MCP server: one row per
# geography / time / measure, with the measure's own suppression flag.
# Measures from data_cpt_birth.csv.gz get a `_cpt_birth` suffix.
epic_birth_long <- function(file, suffix) {
  d <- vroom::vroom(file, col_types = vroom::cols(geography = 'c'),
                    show_col_types = FALSE)
  measures <- setdiff(grep('_suppressed_flag$', names(d), value = TRUE,
                           invert = TRUE), c('geography', 'time'))
  missing_flag <- setdiff(paste0(measures, '_suppressed_flag'), names(d))
  if (length(missing_flag)) stop('no suppression flag for: ', paste(missing_flag, collapse = ', '))
  bind_rows(lapply(measures, function(m) {
    tibble(geography = d$geography, time = d$time,
           measure = paste0(m, suffix),
           value = d[[m]],
           suppressed_flag = d[[paste0(m, '_suppressed_flag')]])
  }))
}

epic_birth <- bind_rows(
  epic_birth_long('../epic_birth_vaccines/standard/data.csv.gz', ''),
  epic_birth_long('../epic_birth_vaccines/standard/data_cpt_birth.csv.gz', '_cpt_birth')
) %>%
  # RSV did not exist before 2023 (nirsevimab not yet approved): drop those rows.
  filter(!(grepl('^epic_pct_rsv', measure) & as.integer(substr(time, 1, 4)) < 2023))

# Any other missing value is unexpected (suppressed cells are imputed upstream).
epic_birth_missing <- epic_birth %>% filter(is.na(value))
if (nrow(epic_birth_missing)) {
  print(epic_birth_missing)
  stop('unexpected missing values in epic_birth_vaccines (see above)')
}

epic_birth %>%
  mutate(source = 'Epic Cosmos') %>%
  dplyr::select(geography, time, source, measure, value, suppressed_flag) %>%
  arrange(measure, geography, time) %>%
  arrow::write_parquet("dist/epic_birth_vaccines_long.parquet")
