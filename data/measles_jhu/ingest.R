# =============================================================================
# JHU Measles Tracking Team Data Ingestion
# Source: https://github.com/CSSEGISandData/measles_data
# =============================================================================

library(dplyr)
library(lubridate)

process <- dcf::dcf_process_record()

# Cross-platform xz helper (uses system `xz` when available, falls back to base R xzfile)
compress_xz <- function(path) {
  xz_path <- paste0(path, ".xz")
  unlink(xz_path)
  if (nzchar(Sys.which("xz"))) {
    system2("xz", c("-f", path))
  } else {
    raw_bytes <- readBin(path, what = "raw", n = file.info(path)$size)
    con <- xzfile(xz_path, open = "wb")
    writeBin(raw_bytes, con)
    close(con)
    unlink(path)
  }
}

# Load FIPS lookups for state abbreviation, state name, and valid 5-digit county validation
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

fips_lookup_states <- all_fips %>%
  filter(nchar(geography) == 2, geography != "00", geography_name != "NA")

fips_lookup <- fips_lookup_states %>%
  select(geography, state)

state_name_to_fips <- setNames(
  fips_lookup_states$geography,
  fips_lookup_states$geography_name
)

valid_county_fips <- all_fips %>%
  filter(nchar(geography) == 5) %>%
  pull(geography)

# -----------------------------------------------------------------------------
# 1. Download raw data from GitHub
# -----------------------------------------------------------------------------
base_url <- "https://raw.githubusercontent.com/CSSEGISandData/measles_data/main/"

files <- c(
  "Top_states_time_series.csv",
  "measles_county_all_updates_detailed.csv",
  "data_sources_by_state.csv"
)

dir.create("raw", showWarnings = FALSE, recursive = TRUE)
dir.create("standard", showWarnings = FALSE, recursive = TRUE)

for (file in files) {
  url <- paste0(base_url, file)
  dest <- file.path("raw", file)
  download.file(url, dest, mode = "wb", quiet = TRUE)
  compress_xz(dest)
}

# Calculate hash for change detection
raw_state <- as.list(tools::md5sum(list.files(
  "raw",
  "\\.csv\\.xz$",
  recursive = TRUE,
  full.names = TRUE
)))

# Check if data has changed
if (!identical(process$raw_state, raw_state)) {

  # ---------------------------------------------------------------------------
  # 2. Read and transform Top States Time Series data
  # ---------------------------------------------------------------------------
  top_states <- vroom::vroom("raw/Top_states_time_series.csv.xz", show_col_types = FALSE)

  top_states_standard <- top_states %>%
    tidyr::pivot_longer(
      cols = ends_with("_cases"),
      names_to = "state",
      values_to = "value"
    ) %>%
    mutate(
      state_abbr = stringr::str_extract(state, "^[A-Z]+")
    ) %>%
    left_join(fips_lookup, by = c("state_abbr" = "state")) %>%
    mutate(
      week_end_date = as.Date(week_end, "%m/%d/%y"),
      time = format(week_end_date)
    ) %>%
    filter(week_end_date <= Sys.Date()) %>%
    mutate(value = as.numeric(value)) %>%
    select(geography, time, value) %>%
    filter(!is.na(value), !is.na(geography))

  # ---------------------------------------------------------------------------
  # 3. Read and transform County-level data
  # ---------------------------------------------------------------------------
  county_data <- vroom::vroom("raw/measles_county_all_updates_detailed.csv.xz", show_col_types = FALSE) %>%
    filter(outcome_type == "case_lab-confirmed") %>%
    # Exclude superseded Sept-Nov 2026 "Unknown County, Maryland" placeholder rows
    # that upstream JHU replaced on 2026-11-30 with county-allocated counts without removing
    filter(!(location_name == "Unknown County, Maryland" &
             as.Date(date) >= as.Date("2026-09-01") &
             as.Date(date) <= as.Date("2026-11-30")))

  # Manual FIPS mapping for multi-county health districts / sub-state regions
  # where upstream JHU supplies location_id = 0, NA, or a 1-2 digit state FIPS.
  # Each multi-county region is mapped to its primary/largest county FIPS.
  manual_fips_map <- c(
    "Upstate, South Carolina"                     = "45045",  # Greenville County, SC
    "Southwest Health District, Utah"             = "49053",  # Washington County, UT
    "Tricounty, Utah"                             = "49047",  # Uintah County, UT
    "Bear River, Utah"                            = "49005",  # Cache County, UT
    "Central, Utah"                               = "49041",  # Sevier County, UT
    "Southeast Health District, Utah"             = "49007",  # Carbon County, UT
    "East Tennessee Region, Tennessee"            = "47009",  # Blount County, TN
    "Memphis-Shelby County Region, Tennessee"     = "47157",  # Shelby County, TN
    "Mid-Cumberland Region, Tennessee"            = "47037",  # Davidson County, TN
    "Nashville-Davidson County Region, Tennessee" = "47037",  # Davidson County, TN
    "Upper Cumberland Region, Tennessee"          = "47141",  # Putnam County, TN
    "Central Region, Virginia"                    = "51087",  # Henrico County, VA
    "Eastern Region, Virginia"                    = "51810",  # Virginia Beach city, VA
    "Northern Region, Virginia"                   = "51059",  # Fairfax County, VA
    "Northwest Region, Virginia"                  = "51171",  # Shenandoah County, VA
    "Southwest Region, Virginia"                  = "51770",  # Roanoke city, VA
    "Region 9, Louisiana"                         = "22071"   # Orleans Parish, LA
  )

  regional_fips_map <- c(
    "Central, Iowa"                     = "19153",  # Polk County, IA
    "Eastern, Iowa"                     = "19113",  # Linn County, IA
    "Western, Iowa"                     = "19193",  # Woodbury County, IA
    "HHS District 3, Iowa"              = "19033",  # Cerro Gordo County, IA
    "HHS District 4, Iowa"              = "19155",  # Pottawattamie County, IA
    "HHS District 5, Iowa"              = "19153",  # Polk County, IA
    "HHS District 6, Iowa"              = "19179",  # Wapello County, IA
    "HHS District 7, Iowa"              = "19113",  # Linn County, IA
    "Kansas City, Missouri"             = "29095",  # Jackson County, MO
    "North, Alabama"                    = "01089",  # Madison County, AL
    "Twin Cities Metro Area, Minnesota" = "27053",  # Hennepin County, MN
    "Coastal Health District, Georgia"  = "13051",  # Chatham County, GA
    "Metro East , Illinois"             = "17163",  # St. Clair County, IL
    "Unknown County, Kentucky"          = "21067",  # Fayette County, KY
    "Unknown County, Nebraska"          = "31141"   # Platte County, NE
  )

  county_standard <- county_data %>%
    mutate(
      loc_id_num = suppressWarnings(as.integer(location_id)),
      unknown_state_name = if_else(
        grepl("^Unknown County,\\s*", location_name),
        trimws(sub("^Unknown County,\\s*", "", location_name)),
        NA_character_
      ),
      geography = case_when(
        # Date-specific mapping for New Jersey unknown county
        location_name == "Unknown County, New Jersey" & as.character(date) == "2025-08-29" ~
          "34003",  # Bergen County, NJ
        # Explicit multi-county health districts and regional names
        location_name %in% names(manual_fips_map) ~
          manual_fips_map[location_name],
        location_name %in% names(regional_fips_map) ~
          regional_fips_map[location_name],
        # Generic fallback for all "Unknown County, <State>" -> 2-digit state FIPS
        # (prevents str_pad(..., 5, "0") from producing "000XX" and dropping state cases)
        !is.na(unknown_state_name) & unknown_state_name %in% names(state_name_to_fips) ~
          state_name_to_fips[unknown_state_name],
        # Generic fallback for any 1-2 digit state FIPS location_id (< 100)
        !is.na(loc_id_num) & loc_id_num > 0L & loc_id_num < 100L ~
          stringr::str_pad(as.character(loc_id_num), width = 2, pad = "0"),
        # Standard 5-digit county FIPS
        !is.na(loc_id_num) & loc_id_num >= 1000L ~
          stringr::str_pad(as.character(loc_id_num), width = 5, pad = "0"),
        TRUE ~ NA_character_
      )
    ) %>%
    mutate(
      date_obj = as.Date(date),
      time = format(date_obj, "%Y-%m-%d")
    ) %>%
    filter(date_obj <= Sys.Date()) %>%
    mutate(value = as.numeric(value)) %>%
    select(geography, time, value) %>%
    filter(!is.na(value), !is.na(geography))

  # Aggregate county + unknown-county state rows to weekly level (Saturday epiweek end)
  county_and_unknown_weekly <- county_standard %>%
    mutate(
      date_obj = as.Date(time, format = "%Y-%m-%d"),
      week_end = ceiling_date(date_obj, "week", week_start = 7) - days(1)
    ) %>%
    group_by(geography, week_end) %>%
    summarize(
      value = as.numeric(sum(value, na.rm = TRUE)),
      .groups = "drop"
    ) %>%
    mutate(
      time = format(week_end, "%Y-%m-%d")
    ) %>%
    select(geography, time, value)

  # Pure 5-digit county panel (excludes 2-digit state-level unknown-county rows)
  county_weekly <- county_and_unknown_weekly %>%
    filter(nchar(geography) == 5, geography %in% valid_county_fips) %>%
    tidyr::complete(geography, time, fill = list(value = 0)) %>%
    arrange(geography, time)

  # Aggregate ALL county + 2-digit unknown-county entries to 2-digit state level
  state_from_county <- county_and_unknown_weekly %>%
    mutate(
      state_fips = substr(geography, 1, 2)
    ) %>%
    filter(state_fips != "00", state_fips %in% fips_lookup$geography) %>%
    group_by(state_fips, time) %>%
    summarize(
      value = as.numeric(sum(value, na.rm = TRUE)),
      .groups = "drop"
    ) %>%
    rename(geography = state_fips)

  # ---------------------------------------------------------------------------
  # 4. Combine all data sources
  # ---------------------------------------------------------------------------
  all_states_weekly <- bind_rows(
    top_states_standard %>% mutate(source = "top_states"),
    state_from_county %>% mutate(source = "county_agg")
  ) %>%
    arrange(geography, time, desc(source)) %>%
    distinct(geography, time, .keep_all = TRUE) %>%
    select(geography, time, value)

  national_weekly <- all_states_weekly %>%
    group_by(time) %>%
    summarize(
      value = as.numeric(sum(value, na.rm = TRUE)),
      .groups = "drop"
    ) %>%
    mutate(geography = "00")

  state_final <- bind_rows(all_states_weekly, national_weekly) %>%
    tidyr::complete(geography, time, fill = list(value = 0)) %>%
    arrange(geography, time)

  # ---------------------------------------------------------------------------
  # 5. Write standardized outputs
  # ---------------------------------------------------------------------------
  vroom::vroom_write(
    state_final,
    "standard/data_state.csv.gz",
    delim = ","
  )

  vroom::vroom_write(
    county_weekly,
    "standard/data_county.csv.gz",
    delim = ","
  )

  combined_final <- bind_rows(
    state_final,
    county_weekly
  ) %>%
    tidyr::complete(geography, time, fill = list(value = 0)) %>%
    arrange(geography, time)

  vroom::vroom_write(
    combined_final,
    "standard/data.csv.gz",
    delim = ","
  )

  # ---------------------------------------------------------------------------
  # 6. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
