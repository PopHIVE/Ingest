library(tidyverse)
library(cdlTools)
library(dcf)
library(MMWRweek)
library(janitor)

all_fips = vroom::vroom('../../resources/all_fips.csv.gz') %>%
  filter(geography_name  %in% c(state.name, 'United States','District of Columbia') & geography != '11001'
                              ) %>%
  mutate(geography_name = toupper(geography_name))

# Territories are state-level rows in all_fips.csv.gz but have no geography_name
# (only a postal abbreviation), so they can't join on name like states can --
# map them in by hand using their postal code
territory_fips <- vroom::vroom('../../resources/all_fips.csv.gz') %>%
  filter(nchar(geography) == 2 & state %in% c('AS', 'GU', 'MP', 'PR', 'VI')) %>%
  mutate(geography_name = recode(state,
    AS = 'AMERICAN SAMOA',
    GU = 'GUAM',
    MP = 'NORTHERN MARIANA ISLANDS',
    PR = 'PUERTO RICO',
    VI = 'U.S. VIRGIN ISLANDS'
  ))

all_fips <- bind_rows(all_fips, territory_fips)
#
# Download and add files to the raw directory
#

process <- dcf::dcf_process_record()
raw_state <- dcf::dcf_download_cdc(
  "x9gk-5huc",
  "raw",
  process$raw_state

)

if (!identical(process$raw_state, raw_state)) {
  data <- vroom::vroom("./raw/x9gk-5huc.csv.xz", delim = ",", show_col_types = FALSE) %>%
    mutate(time = MMWRweek2Date(`Current MMWR Year`, `MMWR WEEK`, MMWRday = NULL)+6 #week ending date
      ) %>%
      rename(mmwr_year = `Current MMWR Year`,
      mmwr_week = `MMWR WEEK`
      ) %>%
    # CDC renamed Hansen's disease in 2025; use the current label for all years
    mutate(Label = if_else(Label == "Hansen's disease", "Leprosy (Hansen's disease)", Label)) %>%
    # CDC relabels some diseases between years with only case or punctuation
    # changes (e.g. "Coccidioidomycosis, total" / "Coccidioidomycosis, Total"),
    # which would split one disease into two columns; use one label per disease
    group_by(label_key = tolower(gsub('[^A-Za-z0-9]', '', Label))) %>%
    mutate(Label = first(Label)) %>%
    ungroup() %>%
    # where both labels were published for the same week, keep the reported value
    arrange(is.na(`Cumulative YTD Current MMWR Year`)) %>%
    distinct(time, `Reporting Area`, Label, .keep_all = TRUE) %>%
    dplyr::select(-label_key)


  total_grp <- data %>%
    filter(!is.na(LOCATION1)) %>%
    group_by(Label ) %>%
    summarize(total = sum(`Cumulative YTD Current MMWR Year`, na.rm=T)
              )

  data_wide <- data %>%
    left_join(total_grp, by='Label') %>%
    filter(total>0)%>%
     mutate(`Cumulative YTD Current MMWR Year` = if_else(is.na(`Cumulative YTD Current MMWR Year`),0,`Cumulative YTD Current MMWR Year`),
    `Reporting Area` = toupper(`Reporting Area`)
     ) %>%
    filter(!is.na(LOCATION1)|`Reporting Area`%in% c('TOTAL') )%>%
    pivot_wider(id_cols = c(time,mmwr_year,mmwr_week, `Reporting Area` ), values_from= `Cumulative YTD Current MMWR Year`, names_from=Label) %>%
    clean_names() %>%
    mutate(
          reporting_area = case_when(
            reporting_area == 'TOTAL' ~ 'UNITED STATES',
            reporting_area == 'COMMONWEALTH OF NORTHERN MARIANA ISLANDS' ~ 'NORTHERN MARIANA ISLANDS',
            # NNDSS reports New York City separately from the rest of New York
            # State; fold it back into the state total so NY isn't undercounted
            reporting_area == 'NEW YORK CITY' ~ 'NEW YORK',
            TRUE ~ reporting_area
          )) %>%
    group_by(time, mmwr_year, mmwr_week, reporting_area) %>%
    summarize(across(where(is.numeric), ~sum(.x, na.rm = TRUE)), .groups = 'drop') %>%
    left_join(all_fips, by=c('reporting_area'='geography_name')) %>%
    dplyr::relocate(time,mmwr_year,mmwr_week, geography) %>%
    dplyr::select( -reporting_area, -state)
  
  vroom::vroom_write(
    data_wide,
    "standard/data.csv.gz",
    ","
  )
  
  # record processed raw state
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
    
 
  
}

