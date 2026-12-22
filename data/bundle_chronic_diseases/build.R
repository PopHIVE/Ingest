# read data from data source projects
# and write to this project's `dist` directory
library(tidyverse)
library(arrow)

pop <- dcf::dcf_load_census(year=2021, out_dir='./resources',overwrite=F) %>%
  mutate(`<18 Years` = `<10 Years` +   `10-18 Years`) %>%
  dplyr::select(-`<10 Years`, -`10-18 Years`)

firstup <- function(x) {
  substr(x, 1, 1) <- toupper(substr(x, 1, 1))
  return(x)
}

all_fips = vroom::vroom('../../resources/all_fips.csv.gz')

#read_parquet('https://github.com/ysph-dsde/PopHIVE_DataHub/raw/refs/heads/main/Data/Webslim/chronic_diseases/brfss_cosmos_prevalence_compared.parquet')


#read_parquet('https://github.com/ysph-dsde/PopHIVE_DataHub/raw/refs/heads/main/Data/Webslim/chronic_diseases/brfss_prevalence_by_geography.parquet')
brfss <- vroom::vroom('../brfss/standard/data.csv.gz') %>% #CDC's pre-tabulated BRFSS prevalence table
  # data.csv.gz names columns pct_<topic>_<metric>; rename just the two
  # topics used here into the prev_<outcome>_<metric> shape the pivot below
  # expects (matches the naming this pipeline already used previously)
  rename(
    prev_diabetes_survey = pct_diabetes_value,
    prev_diabetes_survey_lcl = pct_diabetes_value_lcl,
    prev_diabetes_survey_ucl = pct_diabetes_value_ucl,
    prev_diabetes_survey_sample_size = pct_diabetes_sample_size,
    prev_obesity_survey = pct_obesity_value,
    prev_obesity_survey_lcl = pct_obesity_value_lcl,
    prev_obesity_survey_ucl = pct_obesity_value_ucl,
    prev_obesity_survey_sample_size = pct_obesity_sample_size
  )


brfss_long <- brfss %>%
  rename(fips=geography) %>%
  mutate( geography = cdlTools::fips(fips, to = 'Name' ),
          geography = if_else(fips=='00','United States', geography)) %>%
  pivot_longer(
    cols = starts_with("prev_"),
    names_to = c("outcome_name", "metric"),
    names_pattern = "prev_([^_]+)_(.*)",
    values_to = "val"
  ) %>%
  pivot_wider(
    names_from = metric,
    values_from = val
  ) %>%
  mutate(outcome_name = firstup(outcome_name),
         year= lubridate::year(time),
         source='CDC BRFSS'
         ) %>%
  rename(value = survey,
         value_lcl = survey_lcl,
         value_ucl = survey_ucl,
         sample_size = survey_sample_size) %>%
  dplyr::select(geography, year,age, source, outcome_name, value, value_lcl, value_ucl ,sample_size)%>%
  filter( outcome_name %in% c("Diabetes", "Obesity")
  ) %>%
  filter(year <= 2024 & #there is some 2025 data, but only for a few months
           !(year==2024 & geography=='Tennessee') &
           !(year==2023 & geography %in% c('Kentucky', 'Pennsylvania')) 
         ) 

write_parquet(brfss_long,'./dist/brfss_prevalence_by_geography.parquet' )

#read_parquet('https://github.com/ysph-dsde/PopHIVE_DataHub/raw/refs/heads/main/Data/Webslim/chronic_diseases/prevalence_by_geography.parquet')

#format population size file
pop_long_state <- pop %>%
  reshape2::melt(., id.vars=c('GEOID', 'region_name')) %>%
  rename(age = variable,
         pop_2021=value
         )

pop_tot_national_age <- pop_long_state %>%
  filter(region_name %in% c(state.name,'District of Columbia')) %>%
  group_by(age) %>%
  summarize(pop_2021 = sum(pop_2021) 
  ) %>%
  ungroup() %>%
  mutate(region_name = 'United States',
         GEOID = '00')

pop_combined <- pop_long_state %>%
  filter(region_name %in% c(state.name,'District of Columbia')) %>%
  bind_rows(  pop_tot_national_age) %>%
  rename(geography=region_name)


epic_state <- vroom::vroom('../epic_chronic/standard/state_year.csv.gz') %>%
  rename(pct_diabetes_a1c_6_5 = diabetes_a1c_6_5,
         pct_diabetes_dx_ccw = diabetes_dx_ccw,
         pct_obesity_dx_ccw = obesity_dx_ccw,
         pct_obesity_bmi =obesity_bmi
         ) %>%
  rename(
         fips=geography
         ) %>%
  left_join(all_fips, by=c('fips'='geography')) %>%
  rename(geography =geography_name) %>%
  dplyr::select(-starts_with('suppressed_n_patients')) %>%
  rename_with(~ sub('^suppressed_', 'flag_', .x), starts_with('suppressed_')) %>%
  pivot_longer(
            cols = c(starts_with("pct_"), starts_with("flag_")),
            names_to = c(".value", "outcome_name"),
            names_pattern = "^(pct|flag)_(.*)$"
          ) %>%
  rename(value = pct, suppressed_flag = flag) %>%
  # obesity percentages use the obesity sample as denominator, diabetes the chronic sample
  mutate(n_patients = if_else(grepl('obesity', outcome_name), n_patients_ob, n_patients_chronic)) %>%
 left_join(pop_combined, by=c('age'='age','geography'='geography')) %>%
  mutate(pct_captured = if_else(pop_2021 > 0, pmin(n_patients/pop_2021 * 100, 100), NA_real_),
         source=if_else(outcome_name=='diabetes_a1c_6_5','Epic Cosmos: HbA1c',
                                        if_else(outcome_name=='diabetes_dx_ccw','Epic Cosmos: ICD10',  
                                                if_else(outcome_name %in% c('obesity_dx_ccw','obesity_dx_ccw'),'Epic Cosmos: ICD10',  
                                                        if_else(outcome_name=='obesity_bmi','Epic Cosmos: BMI', 
                                                outcome_name                     
         )))),
         year = lubridate::year(time),
         outcome_name = if_else(grepl('diabetes', outcome_name),'Diabetes',
                                if_else(grepl('obesity', outcome_name),'Obesity',       
                                NA_character_
         ))
         )%>%
  dplyr::select(geography, fips,age,year, outcome_name, source,value
                ,pct_captured,n_patients,suppressed_flag
                ) %>%
  filter(!is.na(age)) %>% #small number of records missing age; filter those out here
  rename(sample_size=n_patients) %>%
  filter( fips!='52')

write_parquet(epic_state,'./dist/epic_prevalence_by_geography_year.parquet' )


## CMS state
cms_state <- vroom::vroom('../cms_mmd/standard/data_state_county_age.csv.gz') %>%
  filter(geography_level %in% c('n','s')) %>%
  dplyr::select(geography, time, age, cms_obesity, cms_diabetes) %>%
  mutate(source='Medicare FFS') %>%
  rename(
    fips=geography
  ) %>%
  mutate( geography = cdlTools::fips(fips, to = 'Name' ),
          geography = if_else(fips=='00','United States', geography),
          age = if_else(age=='≥65 Years','65+ Years', age)) %>%
  pivot_longer(
    cols = c(starts_with("cms_")),
    names_to = c("outcome_name"),
    names_prefix  = "cms_",
    values_to = "value"
  )  %>%
  mutate(age = if_else( age=='65_plus', "65+ Years",
                  if_else(age=='85_plus', "85+ Years",
                if_else( age=="All_Ages", 'Total', age))),
         year = lubridate::year(time)
         ) %>%
  dplyr::select(-time) %>%
  mutate(outcome_name = tools::toTitleCase(outcome_name))


## Combined file
# 
# cms_state_most_recent <- cms_state %>%
#   filter(time == max(time, na.rm=T)) %>% #only take most recent year
#   dplyr::select(-time)
# 
# brfss_most_recent <- brfss_long %>%
#   filter(year == max(year, na.rm=T)) %>%
#   dplyr::select(-year)

epic_brfss_cms_combined <- bind_rows(epic_state,brfss_long,cms_state)%>% 
  mutate( age = gsub('_to_','-', age),
          age = gsub('Under_','<', age)) %>%
  dplyr::select(-fips) %>%
  filter(geography %in% c('United States','District of Columbia',state.name)) 
  


write_parquet(epic_brfss_cms_combined,'./dist/prevalence_by_geography_and_year_and_source.parquet' )



#Combine CMS and BRFSS but maintain time
# 
# brfss_cms_combined_year <- cms_state %>%
#   mutate(year = lubridate::year(time)) %>%
#   dplyr::select(-time) %>%
#   bind_rows(brfss_most_recent) %>%
#   filter(age %in% c('Total',"65+ Years" )) #age groups where the datasets overlap
# 
# write_parquet(brfss_cms_combined_year,'./dist/prevalence_by_geography_year_and_source.parquet' )





# County
epic_county <- vroom::vroom('../epic_chronic/standard/county_year.csv.gz') %>%
  filter(time=='2025-01-01') %>%
  rename(#pct_Obesity = diabetes_a1c_6_5,
         pct_Diabetes = diabetes_a1c_6_5,
         pct_Obesity = obesity_bmi,
         flag_Diabetes = suppressed_diabetes_a1c_6_5,
         flag_Obesity = suppressed_obesity_bmi) %>%
  dplyr::select(geography, age,
                pct_Obesity,
                pct_Diabetes, flag_Obesity, flag_Diabetes,
                n_patients_chronic, n_patients_ob_county,
                time
                ) %>%
  filter(!is.na(pct_Diabetes) ) %>%
  mutate(  age = if_else(age=='≥65 Years','65+ Years', age),
           year = lubridate::year(time)
           ) %>%
  pivot_longer(
    cols = c(starts_with("pct_"), starts_with("flag_")),
    names_to = c(".value", "outcome_name"),
    names_pattern = "^(pct|flag)_(.*)$"
  ) %>%
  rename(value = pct, suppressed_flag = flag) %>%
  # BMI percentages use the obesity sample as denominator, A1c the chronic sample
  mutate(n_patients = if_else(outcome_name == 'Obesity', n_patients_ob_county, n_patients_chronic)) %>%
  left_join(pop_long_state, by=c('age'='age','geography'='GEOID')) %>%
  mutate(pct_captured = if_else(pop_2021 > 0, pmin(n_patients/pop_2021 * 100, 100), NA_real_),
         source='Epic Cosmos'
  ) %>%
  dplyr::select(geography, age,year, outcome_name, source,value
                ,pct_captured,n_patients,suppressed_flag
  ) %>%
  filter(!is.na(age)) %>% #small number of records missing age; filter those out here
  rename(sample_size=n_patients) %>%
  mutate( source = if_else(outcome_name == 'Diabetes',  "Epic Cosmos: HbA1c",
                           if_else(outcome_name == 'Obesity',  "Epic Cosmos: BMI", NA_character_
                           ))
  )

#write_parquet(epic_county,'./dist/epic_prevalence_by_geography_county.parquet' )

## CMS county
cms_county <- vroom::vroom('../cms_mmd/standard/data_state_county_age.csv.gz') %>%
  filter(geography_level %in% c('c')) %>%
  dplyr::select(geography, time, age, cms_obesity, cms_diabetes) %>%
  mutate(source='Medicare FFS') %>%
  mutate( age = if_else(age=='≥65 Years','65+ Years', age)) %>%
  pivot_longer(
    cols = c(starts_with("cms_")),
    names_to = c("outcome_name"),
    names_prefix  = "cms_",
    values_to = "value"
  )  %>%
  mutate(age = if_else( age=='65_plus', "65+ Years",
                        if_else(age=='85_plus', "85+ Years",
                                if_else( age=="All_Ages", 'Total', age)))
  ) %>%
  filter(time == max(time, na.rm=T)) %>% #only take most recent year
  mutate(year = lubridate::year(time)) %>%
  dplyr::select(-time)%>%
  mutate(outcome_name = tools::toTitleCase(outcome_name))

epic_cms_county_combine <- bind_rows(cms_county,epic_county) %>%
  mutate( age = gsub('_to_','-', age),
          age = gsub('Under_','<', age)) 

write_parquet(epic_cms_county_combine,'./dist/epic_prevalence_by_geography_county_and_source.parquet' )



