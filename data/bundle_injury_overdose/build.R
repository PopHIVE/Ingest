#Medicare FFS uses the CCW algorithms https://www2.ccwdata.org/documents/10280/19139421/chr-chronic-condition-algorithms.pdfcms
library(tidyverse)
library(lubridate)
library(arrow)

### FIPS codes
all_fips <- vroom::vroom('../../resources/all_fips.csv.gz') 

state_fips <- all_fips %>%
  filter(geography_name %in% c('District of Columbia',state.name) & geography != '11001') %>%
  pull(geography)

state_cw <- all_fips %>%
  filter(geography %in% c(state_fips, '00' ))

pop_region <- vroom::vroom('../../resources/census_population_2021.csv.xz') %>%
  dplyr::select(GEOID, Total) %>%
  rename(geography=GEOID,
         pop=Total)

pop_us <- pop_region %>%
  filter(geography %in% state_fips) %>%
  summarize(pop = sum(pop)) %>%
  mutate(geography = '00')

pop <- bind_rows(pop_us, pop_region)

#Google--yearly search volume
google <- vroom::vroom('../../data/gtrends/standard/data_year.csv.gz') %>%
  rename(gtrends_drug_overdose ="gtrends_drug+overdose",
         gtrends_heat_exhaustion="gtrends_heat+exhaustion",
         gtrends_heat_stroke="gtrends_heat+stroke",
  ) %>%
  dplyr::select(geography, time, gtrends_9mm, gtrends_naloxone,gtrends_drug_overdose,
                gtrends_heat_exhaustion,gtrends_heat_stroke,gtrends_narcan,gtrends_overdose,gtrends_shotgun)

#### WISQARS data
# explicit types: columns whose first rows are all blank are otherwise guessed
# as logical and their values dropped
wisqars <- vroom::vroom('../../data/wisqars/standard/data.csv.gz',
                        col_types = vroom::cols(geography = 'c', time = 'D', age = 'c', sex = 'c',
                                                race = 'c', ethnicity = 'c', .default = 'd')) %>%
  mutate( year= lubridate::year(time),
          time = as.Date(paste(year, '07','01', sep='-')),
          age = if_else(age == "0-14 Years" , "<15 Years", age)
  ) #define based on end of period


wisqars_aggregated <- wisqars %>%
  filter(sex == "All", race == "All", ethnicity == "All")

wisqars_long_rate <- wisqars_aggregated %>%
  dplyr::select(geography, age, year, starts_with('wisqars_rate')) %>%
  pivot_longer(starts_with('wisqars_rate')) %>%
  mutate( name = gsub('wisqars_rate_', '',name))

wisqars_long <- wisqars_aggregated %>%
  dplyr::select(geography, year, age, starts_with('wisqars_death')) %>%
  pivot_longer(starts_with('wisqars_death'), values_to='N') %>%
  mutate( name = gsub('wisqars_deaths_', '',name)) %>%
  full_join(wisqars_long_rate, by=c('geography', 'year','age', 'name')) %>%
  left_join(all_fips, by='geography') %>%
  dplyr::select(-geography, state) %>%
  rename(geography = geography_name,
         cause_of_death = name) %>%
  filter(cause_of_death %in% c('natural_environmental',
                              'drowning_includes_water_transport_',
                               'fall',
                               'fire_flame',
                              'suffocation',
                               'motor_vehicle_traffic',
                               'firearm_accident',
                               'firearm_intentional',
                               'firearm_homicide',
                               'firearm_suicide',
                               'firearm_legal_intervention',
                               'drug_poisoning',
                              'pedal_cyclist_mv_traffic',
                              "pedestrian_mv_traffic",
                               'non_drug_poisoning'
                               )) %>%
  mutate(cause_of_death = gsub('natural_environmental', 'Natural/environmental', cause_of_death),
    cause_of_death = gsub('drowning_includes_water_transport_', 'Drowning, including water transport', cause_of_death),
          cause_of_death = gsub( 'fall', 'Fall', cause_of_death),
          cause_of_death = gsub('fire_flame' , 'Exposure to smoke, fire, flame' , cause_of_death),
          cause_of_death = gsub('motor_vehicle_traffic' , 'Motor vehicle, traffic', cause_of_death),
          cause_of_death = gsub( 'non_drug_poisoning', 'Non-drug poisoning' , cause_of_death),
          cause_of_death = gsub( 'drug_poisoning', 'Drug poisoning' , cause_of_death),
    cause_of_death = gsub( 'suffocation', 'Suffocation' , cause_of_death),
    cause_of_death = gsub( 'pedal_cyclist_mv_traffic', 'Pedal cyclist (motor vehicle)' , cause_of_death),
    cause_of_death = gsub( 'pedestrian_mv_traffic', 'Pedestrian (motor vehicle traffic)' , cause_of_death),

          cause_of_death = gsub('firearm_accident' ,'Firearm (unintentional)' , cause_of_death),
          cause_of_death = gsub('firearm_legal_intervention' ,'Firearm (legal intervention)' , cause_of_death),
          cause_of_death = gsub('firearm_intentional' ,'Firearm (intentional)' , cause_of_death),
          cause_of_death = gsub('firearm_homicide' ,'Firearm (homicide)' , cause_of_death),
          cause_of_death = gsub('firearm_suicide' ,'Firearm (suicide)' , cause_of_death)
          ) %>%
  dplyr::select(year, age, geography, cause_of_death, value, N)

write_parquet(wisqars_long,'./dist/deaths_cause_age.parquet')

# Demographic-stratified version
wisqars_long_rate_demo <- wisqars %>%
  dplyr::select(geography, age, sex, race, ethnicity, year, starts_with('wisqars_rate')) %>%
  pivot_longer(starts_with('wisqars_rate')) %>%
  mutate( name = gsub('wisqars_rate_', '',name))

wisqars_long_demo <- wisqars %>%
  dplyr::select(geography, year, age, sex, race, ethnicity, starts_with('wisqars_death')) %>%
  pivot_longer(starts_with('wisqars_death'), values_to='N') %>%
  mutate( name = gsub('wisqars_deaths_', '',name)) %>%
  full_join(wisqars_long_rate_demo, by=c('geography', 'year', 'age', 'sex', 'race', 'ethnicity', 'name')) %>%
  left_join(all_fips, by='geography') %>%
  dplyr::select(-geography, state) %>%
  rename(geography = geography_name,
         cause_of_death = name) %>%
  dplyr::select(year, age, sex, race, ethnicity, geography, cause_of_death, value, N)

write_parquet(wisqars_long_demo,'./dist/deaths_cause_age_demographics.parquet')

#CMS data is annual, not by month
cms <- vroom::vroom('../../data/cms_mmd/standard/data_state_county_age.csv.gz') %>%
  dplyr::select(geography, time, age,cms_alcohol_use_disorder, cms_drug_use_disorder,
                cms_opioid_use_disorder_dx_px_based, cms_opioid_use_disorder_overarching,
                cms_tobacco_use_disorder ) %>%
  # as.integer: lubridate::year() returns double in some versions, which would
  # change the published integer `year` column depending on who builds.
  mutate(year = as.integer(year(time)),
         time = as.Date(paste(year, '07','01', sep='-'))
  )

#export to parquet; add in Epic county here later
# counties only (no national, state or XX990 unknown-county rows)
cms %>%
  filter(age =='65+ Years', nchar(geography) == 5, !grepl('990$', geography)) %>%
  mutate(year = as.integer(year(time))) %>%
  rename(opioid_rate = cms_opioid_use_disorder_overarching) %>%
  dplyr::select(year, geography,opioid_rate) %>%
  mutate(source='Medicare FFS') %>%
  write_parquet('./dist/county_opioid_by_source.parquet')

cms %>%
  filter(age =='65+ Years') %>%
  rename(opioid_rate = cms_opioid_use_disorder_overarching) %>%
  mutate(source='Medicare FFS') %>%
  left_join(all_fips, by='geography') %>%
  filter(state %in% c(state.abb,'US','DC') & geography_name %in% c(state.name, 'District of Columbia','United States')) %>%
  dplyr::select(year, geography_name,opioid_rate) %>%
  rename(geography=geography_name) %>%
  unique() %>%
  write_parquet('./dist/state_opioid_by_source.parquet')

cms_65plus_year <- cms %>%
  filter(age =='65+ Years')

wisqars_od <- wisqars_aggregated %>%
  dplyr::select(geography, age, time, wisqars_rate_drug_poisoning)

# Demographic version
wisqars_od_demo <- wisqars %>%
  left_join(all_fips, by = 'geography') %>%
  dplyr::select(geography_name, age, sex, race, ethnicity, time, wisqars_rate_drug_poisoning) %>%
  rename(geography = geography_name)

write_parquet(wisqars_od_demo, './dist/overdose_by_demographics.parquet')

nchs_od_state <- vroom::vroom('../nchs_mortality/standard/data.csv.gz') %>%
  left_join(all_fips, by='geography') %>%
  left_join(pop, by='geography') %>%
  rename(nchs_pct_complete = pct_complete,
         nchs_pct_pending_invest = pct_pending_invest) %>%
  relocate(geography_name, state, geography) %>%
  mutate(rate_deaths_overdose = n_deaths_overdose / pop *100000)  %>%
  dplyr::select(geography, geography_name,time,n_deaths_overdose,rate_deaths_overdose)

nchs_od_state %>%
  dplyr::select(-geography) %>%
  rename(geography = geography_name) %>%
  mutate(max_date = max(time),
         max_month = month(max_date),
         month = month(time)) %>%
  filter(month==12) %>%
  dplyr::select(geography, time,n_deaths_overdose,rate_deaths_overdose) %>%
  write_parquet(.,'./dist/overdose_deaths_state.parquet')

nchs_od_county <- vroom::vroom('../nchs_mortality/standard/data_county.csv.gz') %>%
  full_join(all_fips, by='geography') %>%
  rename(nchs_pct_pending_invest = pct_pending_invest) %>%
  relocate(geography_name, state, geography) %>%
  left_join(pop, by='geography') %>%
  mutate(month=month(time),
         year= year(time),
         rate_deaths_overdose =n_deaths_overdose / pop *100000  ) %>%
  dplyr::select(geography, time, n_deaths_overdose, rate_deaths_overdose, suppressed) %>%
  unique() %>%
  filter(!is.na(time))

nchs_od_county %>%
mutate(max_date = max(time),
       max_month = month(max_date),
       month = month(time)) %>%
  filter(month==12) %>%
  dplyr::select(geography, time,n_deaths_overdose,rate_deaths_overdose, suppressed) %>%
write_parquet(. ,'./dist/overdose_deaths_county.parquet')

nchs <- bind_rows(nchs_od_state, nchs_od_county)

#epic
epic <- vroom::vroom('../../data/epic_injury/standard/monthly_injury.csv.gz') %>%
  mutate( age = if_else(age == "15-25 Years", '15-24 Years', 
                        if_else(age ==  "25-45 Years", '25-44 Years', age)),
          epic_rate_ed_firearm = if_else(geography=='02',NA_real_,epic_rate_ed_firearm),
          epic_rate_ed_opioid = if_else(geography=='02',NA_real_,epic_rate_ed_opioid),
          epic_rate_ed_heat = if_else(geography=='02',NA_real_,epic_rate_ed_heat)
  )

epic_year <- vroom::vroom('../../data/epic_injury/standard/yearly_injury.csv.gz') %>%
  mutate( age = if_else(age == "15-25 Years", '15-24 Years', 
                        if_else(age ==  "25-45 Years", '25-44 Years', age)),
          epic_rate_ed_firearm = if_else(geography=='02',NA_real_,epic_rate_ed_firearm),
          epic_rate_ed_opioid = if_else(geography=='02',NA_real_,epic_rate_ed_opioid),
          epic_rate_ed_heat = if_else(geography=='02',NA_real_,epic_rate_ed_heat)
  )

#### CDC DOSE-DIS: nonfatal overdose ED visits and hospitalizations
# 34 states and Washington, DC share discharge data with DOSE-DIS (31 states and
# DC share both ED and inpatient data, 3 states inpatient only), and not every
# one reports every year. Geography "00" in DOSE-DIS is CDC's total for the
# jurisdictions that reported that year, not the whole country, so it is left
# out of the multi-source comparison files rather than shown as a United States
# figure next to the NCHS and WISQARS national rates. The DOSE-only files below
# keep it, named "DOSE participating jurisdictions". Suppressed values are NA in
# the source.
dose_read <- function(file) {
  vroom::vroom(file.path('../dose_dis/standard', file),
               col_types = vroom::cols(geography = 'c', time = 'c', age = 'c', sex = 'c',
                                       race_ethnicity = 'c', .default = 'd'),
               show_col_types = FALSE)
}
dose_annual_all <- dose_read('data_annual.csv.gz')
dose_monthly    <- dose_read('data_monthly.csv.gz')
dose_race       <- dose_read('data_race_ethnicity.csv.gz')
dose_county     <- dose_read('data_county.csv.gz')

dose_annual <- dose_annual_all %>%
  filter(age == 'Overall', sex == 'Overall', geography != '00')

# Wide dose_<setting>_<count|rate>_<drug>[_suppressed] columns to one row per
# key and rate measure, with the matching count in `n` and suppressed = 1 when
# CDC suppressed the rate (1-19 visits) or the count (1-9 visits). Suppressed
# rows are kept with an NA value; not-available rows (drug code not yet in use,
# setting not submitted) are dropped.
dose_long <- function(d, id_cols) {
  d %>%
    dplyr::select(all_of(id_cols), starts_with('dose_')) %>%
    pivot_longer(-all_of(id_cols), names_to = 'col', values_to = 'v') %>%
    mutate(field = if_else(grepl('_suppressed$', col), 'flag', 'value'),
           col = sub('_suppressed$', '', col)) %>%
    tidyr::extract(col, c('setting', 'stat', 'drug'), '^dose_(ed|hosp)_(rate|count)_([a-z0-9_]+)$') %>%
    pivot_wider(names_from = c(stat, field), values_from = v) %>%
    transmute(across(all_of(id_cols)),
              measure = paste0('dose_', setting, '_rate_', drug),
              setting = recode(setting, ed = 'ED visits', hosp = 'Hospitalizations'),
              source = 'CDC/DOSE',
              value = rate_value,
              n = count_value,
              suppressed = as.integer(rate_flag == 1 | count_flag == 1)) %>%
    filter(!is.na(value) | suppressed == 1)
}

# State names, with the DOSE total named for what it is.
dose_geo <- state_cw %>%
  dplyr::select(fips = geography, geography = geography_name) %>%
  mutate(geography = if_else(fips == '00', 'DOSE participating jurisdictions', geography))

# All-drug rates go into the multi-source comparison, matching the all-drug
# NCHS/WISQARS death rates; county data exist only for ED all-drug visits.
dose_od <- bind_rows(
  dose_annual %>%
    transmute(geography, time, value = dose_ed_rate_alldrug,
              suppressed = dose_ed_rate_alldrug_suppressed, source = 'CDC/DOSE ED visits'),
  dose_annual %>%
    transmute(geography, time, value = dose_hosp_rate_alldrug,
              suppressed = dose_hosp_rate_alldrug_suppressed, source = 'CDC/DOSE hospitalizations'),
  dose_county %>%
    transmute(geography, time, value = dose_ed_rate_alldrug,
              suppressed = dose_ed_rate_alldrug_suppressed, source = 'CDC/DOSE ED visits')
) %>%
  filter(!is.na(value)) %>%
  mutate(age = 'Total',
         time = as.Date(paste(substr(time, 1, 4), '07', '01', sep = '-')))

# State detail by drug group and setting (states only): one row per state, year
# and dose_<setting>_rate_<drug> measure.
dose_annual %>%
  dose_long(c('geography', 'time')) %>%
  transmute(fips = geography, year = as.integer(substr(time, 1, 4)),
            measure, setting, source, value, n, suppressed) %>%
  left_join(state_cw %>% dplyr::select(geography, geography_name), by = c('fips' = 'geography')) %>%
  rename(geography = geography_name) %>%
  relocate(geography, fips) %>%
  arrange(geography, year, setting, measure) %>%
  write_parquet('./dist/overdose_ed_hosp_by_drug_state_year.parquet')

# Everything annual: states and the DOSE total, by drug group and setting; the
# total also by age x sex and by race/ethnicity. Each stratifier has an
# 'Overall' row. Race/ethnicity rows cover only the jurisdictions with usable
# race/ethnicity data, a smaller set than the 'Overall' total.
bind_rows(
  dose_annual_all %>% mutate(race_ethnicity = 'Overall'),
  dose_race %>% mutate(age = 'Overall', sex = 'Overall')
) %>%
  dose_long(c('geography', 'time', 'age', 'sex', 'race_ethnicity')) %>%
  transmute(fips = geography, year = as.integer(substr(time, 1, 4)), age, sex, race_ethnicity,
            setting, measure, source, value, n, suppressed) %>%
  inner_join(dose_geo, by = 'fips') %>%
  relocate(geography, fips) %>%
  arrange(geography, year, age, sex, race_ethnicity, setting, measure) %>%
  write_parquet('./dist/dose_overdose_annual.parquet')

# Everything monthly: states and the DOSE total (also by age x sex), dated the
# last day of the month.
dose_monthly %>%
  dose_long(c('geography', 'time', 'age', 'sex')) %>%
  transmute(fips = geography, time = as.Date(time), age, sex,
            setting, measure, source, value, n, suppressed) %>%
  inner_join(dose_geo, by = 'fips') %>%
  relocate(geography, fips) %>%
  arrange(geography, time, age, sex, setting, measure) %>%
  write_parquet('./dist/dose_overdose_monthly.parquet')

# County ED all-drug visits: 1-year (dose_ed_rate_alldrug) and latest 5-year
# period (dose_ed_rate_alldrug_5yr, year = last year of the period).
dose_county %>%
  dose_long(c('geography', 'time')) %>%
  transmute(fips = geography, year = as.integer(substr(time, 1, 4)),
            setting, measure, source, value, n, suppressed) %>%
  inner_join(all_fips %>%
               filter(nchar(geography) == 5) %>%
               transmute(fips = geography, geography = paste0(geography_name, ', ', state)),
             by = 'fips') %>%
  relocate(geography, fips) %>%
  arrange(fips, year, measure) %>%
  write_parquet('./dist/dose_overdose_county.parquet')

## trends in overdoses
combine_long <- function() {
  drugs_month_age <- wisqars_od %>%
    left_join(cms, by = c('age', 'geography', 'time'))
  
  ### NCHS deaths in previous 12 month
  nchs_od <- nchs %>%
    rename(value = rate_deaths_overdose, nchs_n_deaths_overdose = n_deaths_overdose) %>%
    dplyr::select(geography, time, value, nchs_n_deaths_overdose, suppressed) %>%
    mutate(source = 'CDC/NCHS', age = 'Total',
           month=lubridate::month(time)) %>%
    filter(!is.na(time) & month==12) %>%
    mutate(year = lubridate::year(time),
           time = as.Date(paste(year,'07','01', sep='-'))
    )
  
  #yearly search 
  google_od <- google %>%
    arrange(time) %>%
    rename(value = gtrends_narcan) %>%
    dplyr::select(geography, time, value) %>%
    mutate(source = "Google Health Trends", age = 'Total')
  
  #yearly cms
  cms_od <- cms %>%
    rename(value = cms_opioid_use_disorder_overarching) %>%
    dplyr::select(geography, time, age, value) %>%
    mutate(source = 'Medicare FFS')
  
  #yearly death
  wisqars_od2 <- wisqars_od %>%
    rename(value = wisqars_rate_drug_poisoning) %>%
    mutate(source = 'CDC/WISQARS')
  
  #yearly epic
  epic_od <- epic_year %>%
    rename(value = epic_rate_ed_opioid) %>%
    dplyr::select(time, geography, age, value, suppressed_opioid) %>%
    mutate(source = 'Epic Cosmos')
  
  drugs_month_source <- bind_rows(nchs_od, google_od, wisqars_od2, epic_od, cms_od, dose_od) %>%
    left_join(all_fips, by = 'geography') %>%
    ungroup() %>%
    rename(fips = geography) %>%
    dplyr::select(-state) %>%
    group_by(source, age, fips) %>%
    mutate(value_scale = value/max(value, na.rm=T))
  
  # split states and counties by FIPS code, not name: DC's county (11001) has
  # the state's name
  drugs_month_source %>%
    ungroup() %>%
    rename(date = time) %>%
    filter(fips %in% c('00', state_fips)) %>%
    rename(geography = geography_name) %>%
    filter(!is.na(value)) %>%
    mutate(suppressed = if_else(is.na(suppressed),suppressed_opioid, suppressed)) %>%
    dplyr::select(geography, date,age,source, value, value_scale,suppressed ) %>%
    write_parquet(., './dist/overdose_by_geography_and_source.parquet')
  
  drugs_month_source %>%
    ungroup() %>%
    filter(nchar(fips) == 5, !grepl('990$', fips)) %>%
    rename(date = time) %>%
    mutate(suppressed = if_else(is.na(suppressed), suppressed_opioid, suppressed)) %>%
    dplyr::select(geography_name, fips, date, age, source, value, suppressed) %>%
    rename(geography = geography_name, geography_fips = fips) %>%
    #filter(!is.na(value)) %>%
    write_parquet(.,
                  './dist/overdose_by_geography_and_source_county.parquet')
}

combine_long()

od_county <- read_parquet('./dist/overdose_by_geography_and_source_county.parquet')

od_state <- read_parquet('./dist/overdose_by_geography_and_source.parquet')

# p1 <- od_state %>%
#   filter(geography=='Ohio' & age=='Total') %>%
#   ggplot()+
#   geom_line(aes(x=date, y=value_scale, group=source, color=source)) +
#   theme_classic()
# p1

# plotly::ggplotly(p1)

od_state_year <- od_state %>%
  mutate(year = as.integer(year(date))) %>%
  group_by(geography, age, year, source) %>%
  summarize(value_year = mean(value, na.rm=T)) %>%
  ungroup() %>%
  group_by(geography, age, source) %>%
  mutate(value_year_scale = value_year / max(value_year, na.rm=T))

od_state_year %>%
  rename(value=value_year) %>%
  dplyr::select(-value_year_scale) %>%
  write_parquet(.,
                './dist/overdose_by_geography_and_source_state_year.parquet')

# od_state_year %>%
#   filter(age=='Total' & geography=='United States') %>%
#   ggplot() +
#   geom_line(aes(x=year, y=value_year, group=source, color=source)) +
#   theme_classic() +
#   ylim(0,NA) +
#   facet_wrap(~source, scales='free_y', ncol=1)

## Map of OD by month; county,--just take every 12th observation,
##NCHS deaths, CMS opioid use disorder
# library(usmap)

# nchs_od_state %>%
#   filter(time=="2020-04-01") %>%
#   rename(state= geography_name) %>%
#   plot_usmap(data=., regions='state', values = "rate_deaths_overdose", color = NA) + 
#   scale_fill_continuous(name = "Deaths/100,000 that are overdose", label = scales::comma) + 
#   theme(legend.position = "right")

# cms %>%
#   filter(time==max(time, na.rm=T) & age=='<65 Years') %>%
#   rename(fips=geography) %>%
#   plot_usmap(data=., regions='county', values = "cms_opioid_use_disorder_overarching", color = NA) + 
#   scale_fill_continuous(name = "Opioid use disorder prevalence, <65 years CMS", label = scales::comma) + 
#   theme(legend.position = "right")

# #County maps
# cms %>%
#   filter(time==max(time) & age=='65+ Years') %>%
#   rename(fips=geography) %>%
#   plot_usmap(data=., regions='county', values = "cms_opioid_use_disorder_overarching", color = NA) + 
#   scale_fill_continuous(name = "Prevalence", label = scales::comma) + 
#   theme(legend.position = "right")+
#   ggtitle('Opioid use disorder prevalence, 65+ years Medicare FFS')

# nchs_od_county %>%
#   filter(time=='2020-12-01') %>%
#   rename(fips = geography) %>%
#   plot_usmap(data=., regions='counties', values = "rate_deaths_overdose", color = NA) + 
#   scale_fill_continuous(name = "Deaths/100,000 that are overdose", label = scales::comma) + 
#   theme(legend.position = "right")+
#   ggtitle('Overdose deaths/100000 (NCHS)')

# wisqars %>%
#   filter(geography=='00') %>%
#   ggplot() +
#   geom_line(aes(x=time, y=wisqars_rate_firearm_intentional, group=age, color=age))+
#   theme_classic()

##################
##Firearm by source
########################
wisqars_firearm <- wisqars_aggregated %>%
  dplyr::select(geography, time, age, wisqars_rate_firearm_intentional, wisqars_rate_firearm_accident,
                wisqars_rate_firearm_homicide, wisqars_rate_firearm_suicide,
                wisqars_rate_firearm_legal_intervention) %>%
  pivot_longer(cols = c(wisqars_rate_firearm_intentional, wisqars_rate_firearm_accident,
                        wisqars_rate_firearm_homicide, wisqars_rate_firearm_suicide,
                        wisqars_rate_firearm_legal_intervention)) %>%
  rename(source = name)

# Demographic version
wisqars_firearm_demo <- wisqars %>%
  left_join(all_fips, by = 'geography') %>%
  dplyr::select(geography_name, time, age, sex, race, ethnicity,
                wisqars_rate_firearm_intentional, wisqars_rate_firearm_accident,
                wisqars_rate_firearm_homicide, wisqars_rate_firearm_suicide,
                wisqars_rate_firearm_legal_intervention) %>%
  rename(geography = geography_name) %>%
  pivot_longer(cols = c(wisqars_rate_firearm_intentional, wisqars_rate_firearm_accident,
                        wisqars_rate_firearm_homicide, wisqars_rate_firearm_suicide,
                        wisqars_rate_firearm_legal_intervention)) %>%
  rename(source = name)

write_parquet(wisqars_firearm_demo, './dist/firearms_by_demographics.parquet')

google_firearm <- google %>%
  dplyr::select(geography, time, gtrends_shotgun, gtrends_9mm) %>%
  pivot_longer(cols=c(gtrends_shotgun, gtrends_9mm)) %>%
  rename(source = name) %>%
  mutate(age= 'Total')

epic_firearms <- epic %>%
  dplyr::select(geography, time, age, epic_n_ed_firearm, epic_rate_ed_firearm, suppressed_firearm) %>%
  mutate(source='Epic Cosmos') %>%
  rename(value = epic_rate_ed_firearm) %>%
  filter(!is.na(time))

epic_firearms_year <- epic_year %>%
  dplyr::select(geography, time, age, epic_n_ed_firearm, epic_rate_ed_firearm, suppressed_firearm) %>%
  mutate(source='Epic Cosmos') %>%
  rename(value = epic_rate_ed_firearm) %>%
  filter(!is.na(time)) %>%
  mutate(year= lubridate::year(time)) %>%
  left_join(state_cw, by=c('geography')) %>%
  dplyr::select(-time, -geography, -state)  %>%
  rename(geography = geography_name) 

firearms_by_source <- bind_rows(google_firearm, epic_firearms, wisqars_firearm) %>% 
  ungroup() %>%
  rename(fips = geography) %>%
  left_join(state_cw, by=c('fips'='geography')) %>%
  rename(geography = geography_name) %>%
  dplyr::select(-fips)

write_parquet(firearms_by_source,'./dist/firearms_geography_source.parquet')

firearms_by_source_year <- firearms_by_source %>%
  filter(!grepl('Epic', source)) %>%
  ungroup() %>%
  mutate(year= lubridate::year(time)) %>%
  group_by(age, geography, source, year) %>%
  summarize(value = mean(value)) %>%
  ungroup() %>%
  bind_rows(epic_firearms_year)  %>%
  mutate( source = case_when(
    source == 'wisqars_rate_firearm_intentional' ~ 'CDC/WISQARS: Firearm (intentional)',
    source == 'wisqars_rate_firearm_accident' ~ 'CDC/WISQARS: Firearm (unintentional)',
    source == 'wisqars_rate_firearm_homicide' ~ 'CDC/WISQARS: Firearm (homicide)',
    source == 'wisqars_rate_firearm_suicide' ~ 'CDC/WISQARS: Firearm (suicide)',
    source == 'wisqars_rate_firearm_legal_intervention' ~ 'CDC/WISQARS: Firearm (legal intervention)',
    TRUE ~ source
  ))

## Medicaid injury and overdose
# Adult Core Set file: long, one value per state-year-measure taken from the
# reported population closest to non-dual Medicaid (population_match flags how
# close). Geography is a FIPS code; state names are joined on for this bundle.
vroom::vroom('../medicaid_quality/standard/data_adult_core_set.csv.gz',
             col_types = vroom::cols(geography = "c", time = "c"),
             show_col_types = FALSE) %>%
  filter(measure %in% c("medicaid_oud_ad", "medicaid_iet_ad_init_total",
                        "medicaid_iet_ad_engage_total", "medicaid_fua_ad_30d",
                        "medicaid_cob_ad")) %>%
  left_join(vroom::vroom('../../resources/all_fips.csv.gz', show_col_types = FALSE) %>%
              filter(nchar(geography) == 2) %>%
              dplyr::select(geography, state_name = geography_name),
            by = "geography") %>%
  mutate(
    geography    = state_name,
    outcome_name = case_when(
      # OUD-AD is the share of adults with OUD who received medication for
      # it (higher is better), not how common OUD is
      measure == "medicaid_oud_ad"              ~ "Medication Treatment for Opioid Use Disorder",
      measure == "medicaid_iet_ad_init_total"   ~ "Initiation of Substance Use Treatment",
      measure == "medicaid_iet_ad_engage_total" ~ "Engagement of Substance Use Treatment",
      measure == "medicaid_fua_ad_30d"          ~ "Follow-Up Within 30 Days After ED Visit for Substance Use",
      measure == "medicaid_cob_ad"              ~ "Concurrent Use of Opioids and Benzodiazepines"
    ),
    year   = lubridate::year(time),
    age = "Total", sex = "Total", race_ethnicity = "Total",
    source = 'Medicaid'
  ) %>%
  filter(!is.na(value),
         geography %in% c(state.name, "District of Columbia")) %>%
  dplyr::select(geography, year, age, sex, race_ethnicity, population_match, outcome_name, source, value) %>%
  arrow::write_parquet('./dist/medicaid_injury_overdose.parquet')

firearms_by_source_year %>%
  write_parquet(.,
                './dist/firearms_by_geography_and_source_state_year.parquet')

## Heat related
google_heat <- google %>%
  dplyr::select(geography, time, gtrends_heat_stroke, gtrends_heat_exhaustion) %>%
  mutate(source= 'Google Health Trends') %>%
  rename(fips = geography) %>%
  ungroup() %>%
  left_join(all_fips, by = c('fips' = 'geography')) %>%
  dplyr::select(geography_name, time, starts_with('gtrends')) %>%
  pivot_longer(cols=c(starts_with('gtrends'))) %>%
  mutate( source = if_else(name=='gtrends_heat_stroke', 'Google Health Trends: Heat Stroke',
                           if_else(name=='gtrends_heat_exhaustion', 'Google Health Trends: Heat Exhaustion',
                                   NA_character_))
  ) %>%
  rename(geography = geography_name) %>%
  dplyr::select(geography, time, source, value) %>%
  mutate(age = 'Total')

epic_heat_year <- epic_year %>%
  rename(value = epic_rate_ed_heat) %>%
  mutate(source = 'Epic Cosmos') %>%
  rename(fips = geography) %>%
  left_join(state_cw, by=c('fips'='geography')) %>%
  mutate(year= lubridate::year(time)) %>%
  dplyr::select(source, year, geography_name, age, value, suppressed_heat) %>%
  rename(geography = geography_name) 

google_heat_year <- google_heat %>%
  mutate(year= lubridate::year(time)) %>%
  group_by(year, source, geography, age) %>%
  summarize(value = mean(value, na.rm=T))

heat_by_source_year <- bind_rows(google_heat_year, epic_heat_year)

#write_parquet(heat_by_source,'./dist/heat_related_geography_source.parquet')

# heat_by_source_year %>%
#   filter(age=='Total' & geography=='United States') %>%
#   ggplot() +
#   geom_line(aes(x=year, y=value, group=source, color=source)) +
#   theme_classic() +
#   ylim(0,NA)+
#   facet_wrap(~source, scales='free_y', ncol=1)

heat_by_source_year %>%
  write_parquet(.,
                './dist/heat_by_geography_and_source_state_year.parquet')

##Google DMA 
d3 <- vroom::vroom('../gtrends/standard/data_dma_year.csv.gz') %>%
  rename(gtrends_heat_exhaustion = 'gtrends_heat+exhaustion') %>%
  dplyr::select(geography, time, gtrends_narcan, gtrends_9mm, gtrends_shotgun, gtrends_heat_exhaustion) %>%
  rename(date = time) %>%
  rename(fips = geography) %>%
  mutate(fips = as.numeric(fips))

arrow::write_parquet(d3, "dist/google_dma.parquet")

## Heat risk forecast (NOAA HeatRisk, county, forecast days 1-7)
vroom::vroom('../noaa_heat_risk/standard/data_county.csv.gz', show_col_types = FALSE,
             col_types = vroom::cols(geography = 'c')) %>%
  filter(forecast_day >= 1) %>%
  dplyr::select(geography, time, value, forecast_day) %>%
  arrow::write_parquet("dist/heat_risk.parquet")