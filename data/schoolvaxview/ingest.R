library(dplyr)


#
# Download
#

process <- dcf::dcf_process_record()
raw_state <- dcf::dcf_download_cdc(
  "ijqb-a7ye",
  "raw",
  process$raw_state
)

if (!identical(process$raw_state, raw_state)) {

  # Load FIPS crosswalk (preferred over cdlTools::fips())
  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, geography_name)

  # Counts can arrive with thousands separators
  to_number <- function(x) suppressWarnings(as.numeric(gsub(",", "", x)))

  data <- vroom::vroom(
    "./raw/ijqb-a7ye.csv.xz",
    col_types = vroom::cols(.default = "c"),
    show_col_types = FALSE
  ) %>%
    rename(vaccine = "Vaccine/Exemption") %>%
    mutate(
      vaccine = tolower(vaccine),
      vax = if_else(is.na(Dose), vaccine,
        if_else(
        Dose == 'Any Exemption',
        'full_exempt',
        if_else(
          Dose == 'Medical Exemption',
          'medical_exempt',
          if_else(
            Dose == 'Non-Medical Exemption',
            'personal_exempt',
            vaccine
          )
        )
      )
      ),
      vax = if_else(
        vaccine == "dtp, dtap, or dt",
        'dtap',
        if_else(vaccine == "hepatitis b", 'hep_b', vax)
      ),
      grade = 'Kindergarten'
    ) %>%
    rename(
      year = 'School Year',
      N = "Population Size",
      value = "Estimate (%)",
      percent_surveyed =  "Percent Surveyed",
      survey_type = 'Survey Type',
      statename = Geography
    ) %>%
    filter(statename %in% c(state.name, 'District of Columbia', 'United States')) %>%
    # Use FIPS lookup instead of cdlTools::fips()
    left_join(state_fips_lookup, by = c("statename" = "geography_name")) %>%
    mutate(geography = if_else(statename == 'United States', "00", geography),
           time = paste(substr(year,1,4),'09','01', sep='-'), #set date to start of academic year (Sept 1,YYYY)
           # "NReq" marks a vaccine the state does not require for school entry
           not_required_flag = as.integer(!is.na(value) & toupper(value) == "NREQ"),
           value = to_number(value),
           N = to_number(N),
           percent_surveyed = to_number(percent_surveyed),
           survey_type = na_if(survey_type, "NaN")
           ) %>%
    filter(vax != '') %>%
    # Varicella is reported for 1 dose, 2 doses and, from 2020-21, up to date (UTD) with
    # the state's requirement. One row is kept per place and year: UTD where it has an
    # estimate, otherwise the dose that has one (2 doses when both do).
    mutate(
      dose_rank = case_when(
        vax != "varicella" ~ 1L,
        grepl("^UTD", Dose) ~ 1L,
        grepl("^2", Dose) ~ 2L,
        TRUE ~ 3L
      )
    ) %>%
    group_by(time, geography, vax) %>%
    arrange(is.na(value), dose_rank, .by_group = TRUE) %>%
    filter(vax != "varicella" | row_number() == 1) %>%
    ungroup() %>%
    dplyr::select(time, geography, grade, N, vax, value, not_required_flag, percent_surveyed, survey_type) %>%
    distinct()

  if (anyDuplicated(data[, c("time", "geography", "vax")])) {
    stop("More than one row per time, geography and vaccine")
  }
    
  
  
  exemptions <- data %>%
    filter(grepl('exempt', tolower(vax))) %>%
    dplyr::select(-not_required_flag)
  
  vroom::vroom_write(
    exemptions,
    "standard/data_exemptions.csv.gz",
    ","
  )
  
  
  vax2 <- data %>%
    filter(!grepl('exempt', tolower(vax))) %>%
    filter(!grepl('pac', vax))
  

    vroom::vroom_write(
      vax2,
      "standard/data.csv.gz",
      ","
    )
  
  # record processed raw state
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}