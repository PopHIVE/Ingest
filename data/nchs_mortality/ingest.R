library(dcf)
library(tidyverse)
library(arrow)
library(reshape2)

# CDC's CSV export renders values >= 1000 with thousands separators ("4,133"),
# which makes the whole column parse as character and breaks any arithmetic on
# it (sum(), weighted means, pivots). Strip the separators and coerce back.
as_num <- function(x) {
  if (is.character(x)) as.numeric(gsub(",", "", x, fixed = TRUE)) else x
}

# This source ingests three separate CDC datasets, so each needs its own key in
# the process record. They previously all read and wrote `process$raw_state`,
# which meant each block clobbered the others: whichever ran last owned the
# field, so the quarterly block was skipped on every subsequent run while the
# other two re-ran needlessly. One shared record object, three distinct keys.
# Monthly dates are stored as the last day of the month (CLAUDE.md Time Standards).
month_end <- function(d) lubridate::ceiling_date(d, unit = "month") - 1

process <- dcf::dcf_process_record()

#State level, including type of drug
raw_state1 <- dcf::dcf_download_cdc(
  "xkb8-kh2a",
  "raw",
  process$raw_state,
  parquet=T
)

#County-level
raw_state2 <- dcf::dcf_download_cdc(
  "gb4e-yj24",
  "raw",
  process$raw_state_county,
  parquet=T
)

#Quarterly provisional estimates, 21 causes
raw_state3 <- dcf::dcf_download_cdc(
  "489q-934x",
  "raw",
  process$raw_state_quarterly,
  parquet=T
)


if (!identical(process$raw_state, raw_state1)) {

  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, state)

  #type of overdose counts by state (12 month backward total)
  data_type <- open_dataset('./raw/xkb8-kh2a.parquet') %>%
    collect() %>%
    as.data.frame() %>%
    mutate( across(any_of(c('Data Value', 'Predicted Value')), as_num),
            time = month_end(as.Date(paste(Year, Month, '01', sep='-'), '%Y-%B-%d')),
            State = if_else(State=='YC','NY', State), #combines NYC and NY state
    ) %>%
    group_by(time,State, Indicator)

  # NY and NYC are summed; a month where only one of them is suppressed would
  # come out as NA and be filled with 5 below, so stop instead
  ny_partial <- data_type %>% filter(any(is.na(`Data Value`)) & !all(is.na(`Data Value`)))
  if (nrow(ny_partial) > 0) stop("nchs_mortality: NY or NYC suppressed in a month where the other is not")

  data_type <- data_type %>%
    summarize( N_deaths = sum(`Data Value`)) %>%
    reshape2::dcast( time+State ~ Indicator , value.var='N_deaths') %>%
    left_join(state_fips_lookup, by = c("State" = "state")) %>%
    mutate(geography = if_else(State == 'US', "00", geography)) %>%
    rename( n_deaths_cocaine = "Cocaine (T40.5)" ,
            n_deaths_heroin = "Heroin (T40.1)" ,
            n_deaths_methadone = "Methadone (T40.3)",
            n_deaths_any_opioid = "Natural, semi-synthetic, & synthetic opioids, incl. methadone (T40.2-T40.4)",
            n_deaths_all_cause = "Number of Deaths" ,
            n_deaths_overdose = "Number of Drug Overdose Deaths" #,
           # pct_drug_specified = "Percent with drugs specified",
                ) %>%
    dplyr::select(geography, time, starts_with('n_deaths_'))
  
  
  
  data_pct_specified <- open_dataset('./raw/xkb8-kh2a.parquet') %>%
    collect() %>%
    as.data.frame() %>%
    mutate( across(any_of(c('Data Value', 'Predicted Value')), as_num),
            time = month_end(as.Date(paste(Year, Month, '01', sep='-'), '%Y-%B-%d')),
            State = if_else(State=='YC','NY', State), #combines NYC and NY state
    ) %>%
    filter(Indicator=="Percent with drugs specified") %>%
    group_by(time,State, Indicator) %>%
    #population-weighted average
    mutate(wgt = if_else(`State Name`=='New York', (19.87-8.258)/19.87,
                         if_else(`State Name`=='New York City', 8.258/19.87,
                                 1
                         )),
           wgt_part = wgt*`Data Value`
    ) %>%
    summarize( pct_drug_specified = sum(wgt_part)) %>%
    reshape2::dcast( time+State ~ Indicator , value.var='pct_drug_specified') %>%
    left_join(state_fips_lookup, by = c("State" = "state")) %>%
    mutate(geography = if_else(State == 'US', "00", geography)) %>%
    rename( # pct_drug_specified = "Percent with drugs specified",
    ) %>%
    dplyr::select(geography, time, starts_with('pct_'))
  
  
  ##Completeness of data

  data_completeness <- open_dataset('./raw/xkb8-kh2a.parquet') %>%
    collect() %>%
    as.data.frame() %>%
    #population-weighted average for New York
    mutate(across(any_of(c('Percent Complete', 'Percent Pending Investigation')), as_num),
           State = if_else(State=='YC','NY', State)) %>% #combines NYC and NY state
    left_join(state_fips_lookup, by = c("State" = "state")) %>%
    mutate( geography = if_else(State == 'US', "00", geography),
              wgt = if_else(`State Name`=='New York', (19.87-8.258)/19.87,
                         if_else(`State Name`=='New York City', 8.258/19.87,
                                 1
                         )),
           wgt_part_pct_complete = wgt*`Percent Complete`,
           wgt_part_pct_pending_invest = wgt*`Percent Pending Investigation`,
           time = month_end(as.Date(paste(Year, Month, '01', sep='-'), '%Y-%B-%d')),

    ) %>%
  group_by( geography, time, Indicator ) %>%
        summarize( pct_complete = sum(wgt_part_pct_complete),
                   pct_pending_invest = sum(wgt_part_pct_pending_invest)) %>%
    dplyr::select(-Indicator) %>%
    distinct()
  
 data <- data_type %>%
   full_join(data_completeness, by=c('geography', 'time')) %>%
   full_join(data_pct_specified, by=c('geography', 'time')) %>%
   mutate(suppressed_heroin = if_else(is.na(n_deaths_heroin), 1, 0L), 
          n_deaths_heroin = if_else(suppressed_heroin == 1, 5, n_deaths_heroin),
          
          suppressed_methadone = if_else(is.na(n_deaths_methadone), 1, 0L), 
          n_deaths_methadone = if_else(suppressed_methadone == 1, 5, n_deaths_methadone),
          
          suppressed_cocaine = if_else(is.na(n_deaths_cocaine), 1, 0L), 
          n_deaths_cocaine = if_else(suppressed_cocaine == 1, 5, n_deaths_cocaine),

          suppressed_any_opioid = if_else(is.na(n_deaths_any_opioid), 1, 0L), 
          n_deaths_any_opioid = if_else(suppressed_any_opioid ==  1, 5, n_deaths_any_opioid),

          suppressed_all_cause = if_else(is.na(n_deaths_all_cause), 1, 0L), 
          n_deaths_all_cause = if_else(suppressed_all_cause == 1  , 5, n_deaths_all_cause), 
          
          suppressed_overdose = if_else(is.na(n_deaths_overdose), 1, 0L), 
          n_deaths_overdose = if_else(suppressed_overdose == 1, 5, n_deaths_overdose)
          )
 
  vroom::vroom_write(
    data,
    "standard/data.csv.gz",
    ","
  )

  # record processed raw state
  process$raw_state <- raw_state1
  dcf::dcf_process_record(updated = process)

}

##############################
#2nd county-level dataset
##############################

if (!identical(process$raw_state_county, raw_state2)) {

  #type of overdose counts by state (12 month backward total)
  data2 <- open_dataset('./raw/gb4e-yj24.parquet') %>%
    collect() %>%
    as.data.frame() %>%
    mutate( across(any_of(c('Provisional Drug Overdose Deaths',
                            'Percentage Of Records Pending Investigation')), as_num),
            time = month_end(as.Date(MonthEndingDate, '%m/%d/%Y')),
            STATEFIPS = sprintf("%02d", STATEFIPS),
            COUNTYFIPS = sprintf("%03d", COUNTYFIPS),
            geography=paste0(STATEFIPS, COUNTYFIPS)
    ) %>%
    rename(n_deaths_overdose='Provisional Drug Overdose Deaths',
           pct_pending_invest = 'Percentage Of Records Pending Investigation',
           ) %>%
    mutate(suppressed = if_else(is.na(n_deaths_overdose), 1, 0L), 
           n_deaths_overdose = if_else(suppressed == 1, 5, n_deaths_overdose) ) %>%
    dplyr::select(geography, time, n_deaths_overdose, suppressed, pct_pending_invest) %>%
    # The source lists some independent cities and their surrounding county under
    # one FIPS code (e.g. Bedford city and Bedford County, both 51019) and repeats
    # the same combined row for each. Keep one copy, and stop if the copies differ.
    distinct()

  dup_keys <- data2 %>% count(geography, time) %>% filter(n > 1)
  if (nrow(dup_keys) > 0) {
    stop(nrow(dup_keys), " county/month keys still have conflicting values after removing exact duplicates")
  }

  vroom::vroom_write(
    data2,
    "standard/data_county.csv.gz",
    ","
  )
  
  # record processed raw state
  process$raw_state_county <- raw_state2
  dcf::dcf_process_record(updated = process)

}

if (!identical(process$raw_state_quarterly, raw_state3)) {
  
  data_type <- open_dataset('./raw/489q-934x.parquet') %>%
    collect() %>%
    as.data.frame() %>%
    rename(time_period = 'Time Period',
           type_rate = 'Rate Type',
           cause_of_death = 'Cause of Death',
           year_q = "Year and Quarter",
           Rate_overall = 'Overall Rate'
           ) %>%
    filter(time_period == "3-month period" & type_rate == 'Age-adjusted'  ) %>%
    mutate(across(starts_with('Rate'), as_num)) %>%
    pivot_longer( cols= starts_with('Rate')) %>%
    mutate(state = map_lgl(name, ~ any(str_detect(.x, c('Rate_overall','District of Columbia',state.name))))
           )%>%
    filter(state ==T ) %>%
    mutate(geography_name =  gsub('Rate ', '', name)) %>%
    mutate( geography_name = if_else(geography_name=='Rate_overall', 'United States', geography_name),
            qtr = str_extract(year_q, "(?<=\\s).*"),
            # date each quarter by its last day
            month_day = if_else(qtr=='Q1', '03-31',
                            if_else(qtr=='Q2', '06-30',
                                    if_else(qtr=='Q3', '09-30',
                                            if_else(qtr=='Q4', '12-31', NA_character_
                                            )))),
            time = as.Date(
              paste(substr(year_q,1,4), month_day, sep='-')
            )
            ) %>%
    dplyr::select(geography_name,time, cause_of_death, value ) %>%
    pivot_wider(id_cols = c(geography_name,time),names_from = cause_of_death, values_from = value, names_prefix='rate_') %>%
    rename_with(
      ~ str_to_lower(.) %>%
        str_replace_all("[\\s,-]+", "_") %>%
        str_replace_all("[^a-z0-9_]", ""),
      .cols = starts_with("rate_")
    )
    
  # states only: DC's county (11001) has the same name as the state
  fips_map <- vroom::vroom('../../resources/all_fips.csv.gz', altrep = FALSE) %>%
    filter(nchar(geography) == 2)
  
  data_type <- data_type %>% 
    left_join(fips_map ,by='geography_name') %>%
    dplyr::select(-state, -geography_name) %>%
    relocate(geography, time)
  
  vroom::vroom_write(
    data_type,
    "standard/data_state_21_causes.csv.gz",
    ","
  )
    
  # record processed raw state
  process$raw_state_quarterly <- raw_state3
  dcf::dcf_process_record(updated = process)

}