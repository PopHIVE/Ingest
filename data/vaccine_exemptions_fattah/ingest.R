# =============================================================================
# Vaccine Exemptions Data Ingestion (Kiang et al.)
# Source: https://github.com/mkiang/vaccine_exemptions
# Paper: https://jamanetwork.com/journals/jama/fullarticle/2843870
# =============================================================================

library(dplyr)

process <- dcf::dcf_process_record()

# -----------------------------------------------------------------------------
# 1. Download raw data
# -----------------------------------------------------------------------------
url <- "https://raw.githubusercontent.com/mkiang/vaccine_exemptions/refs/heads/main/data/analytic_data_rounded.csv"
raw_path <- "raw/exemptions.csv"
download.file(url, raw_path)
unlink(paste0(raw_path, ".xz"))
system2("xz", c("-f", raw_path))

# -----------------------------------------------------------------------------
# 2. Check raw state
# -----------------------------------------------------------------------------
raw_state <- as.list(tools::md5sum(list.files(
  "raw",
  "csv",
  recursive = TRUE,
  full.names = TRUE
)))

# Only process if data has changed
if (!identical(process$raw_state, raw_state)) {

  # ---------------------------------------------------------------------------
  # 3. Read and transform data
  # ---------------------------------------------------------------------------
  data_raw <- vroom::vroom("raw/exemptions.csv.xz", delim = ",", show_col_types = FALSE)

  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, geography_name)

  # ---------------------------------------------------------------------------
  # 3a. Create state-level data
  # ---------------------------------------------------------------------------
  data_state <- data_raw %>%
    filter(geography == "state") %>%
    select(-geography) %>%
    # Matched on the state name because the District of Columbia rows have no abbreviation
    left_join(state_fips_lookup, by = c("state" = "geography_name")) %>%
    # Format time - use September 1 of each year for school-entry data
    mutate(
      time = paste0("09-01-", year),
      time = format(as.Date(time, format = "%m-%d-%Y"), "%Y-%m-%d")
    ) %>%
    # Pivot exemption types to wide format
    select(geography, time, exemption_type, pct) %>%
    tidyr::pivot_wider(
      names_from = exemption_type,
      values_from = pct,
      names_prefix = "exemption_rate_mmr_"
    )

  if (anyNA(data_state$geography)) {
    stop("State-level rows without a FIPS match in resources/all_fips.csv.gz")
  }

  # ---------------------------------------------------------------------------
  # 3b. Create county-level data
  # ---------------------------------------------------------------------------

  # Load county populations for weighted averaging of IHME-merged counties
  county_pop <- vroom::vroom(
    "../../resources/census_population_2021.csv.xz",
    show_col_types = FALSE
  ) %>%
    filter(nchar(GEOID) == 5) %>%
    select(fips_orig = GEOID, population = Total)

  # Only rows with a county code are kept. Kansas reports by school district and
  # Nebraska by health district, so neither state is in the county file.
  data_county <- data_raw %>%
    filter(nchar(fips_orig) == 5) %>%
    # Use the IHME FIPS codes (more complete)
    mutate(
      geography = stringr::str_pad(as.character(fips_ihme), width = 5, pad = "0"),
      fips_orig = stringr::str_pad(as.character(fips_orig), width = 5, pad = "0")
    ) %>%
    # Format time - use September 1 of each year for school-entry data
    mutate(
      time = paste0("09-01-", year),
      time = format(as.Date(time, format = "%m-%d-%Y"), "%Y-%m-%d")
    ) %>%
    # Join county populations for weighted averaging of IHME-merged counties
    left_join(county_pop, by = "fips_orig") %>%
    # Pivot exemption types to wide format
    select(geography, time, exemption_type, pct, population) %>%
    # Population-weighted average for counties merged under same IHME FIPS
    group_by(geography, time, exemption_type) %>%
    summarize(
      pct = weighted.mean(pct, population, na.rm = TRUE),
      .groups = "drop"
    ) %>%
    tidyr::pivot_wider(
      names_from = exemption_type,
      values_from = pct,
      names_prefix = "exemption_rate_mmr_"
    ) %>%
    # Remove rows with missing geography
    filter(!is.na(geography))

  # ---------------------------------------------------------------------------
  # 3c. Expand state-only data to counties
  # ---------------------------------------------------------------------------
  # AK, DE, DC, IN, RI have no county-level data; assign state value to each county
  state_only_fips <- c("02", "10", "11", "18", "44")

  state_only_counties <- all_fips %>%
    filter(
      nchar(geography) == 5,
      substr(geography, 1, 2) %in% state_only_fips
    ) %>%
    mutate(state_fips = substr(geography, 1, 2)) %>%
    select(geography, state_fips)

  county_from_state <- state_only_counties %>%
    inner_join(
      data_state %>% rename(state_fips = geography),
      by = "state_fips",relationship = "many-to-many"
    ) %>%
    select(-state_fips)

  data_county <- bind_rows(
    data_county %>% mutate(is_state_estimate = 0),
    county_from_state %>% mutate(is_state_estimate = 1)
  )

  # ---------------------------------------------------------------------------
  # 4. Write standardized outputs
  # ---------------------------------------------------------------------------
  # State-level data
  vroom::vroom_write(
    data_state,
    "standard/data_state.csv.gz",
    delim = ","
  )

  # County-level data
  vroom::vroom_write(
    data_county,
    "standard/data_county.csv.gz",
    delim = ","
  )

  # Also write state as main data file (for backwards compatibility)
  vroom::vroom_write(
    data_state,
    "standard/data.csv.gz",
    delim = ","
  )

  # ---------------------------------------------------------------------------
  # 5. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
