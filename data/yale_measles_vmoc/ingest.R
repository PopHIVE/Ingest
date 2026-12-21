# =============================================================================
# Yale School of Public Health VMoC Measles Special Reports Data Ingestion
# Upstream Repository: https://github.com/PopHIVE/VMOC_Measles
# Standardized Outputs (weekly Saturday epiweek end YYYY-mm-dd):
#   - standard/data_state.csv.gz             (2-digit US state FIPS; no national row)
#   - standard/data_county.csv.gz            (5-digit US county FIPS)
#   - standard/data.csv.gz                   (Combined US state + county)
#   - standard/data_substate_americas.csv.gz (PAHO countries + Canada/Mexico/LatAm admin1)
#   - standard/data_state_combined.csv.gz    (upstream us_state_cases_combined.csv:
#                                             VMoC briefs + direct state-website scrapers)
#   - standard/data_county_combined.csv.gz   (upstream us_county_cases_combined.csv)
# =============================================================================

library(dplyr)
library(stringr)

process <- dcf::dcf_process_record()

# Cross-platform xz helper (uses system `xz` CLI when present, else base R xzfile)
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

# Map VMoC report_date to Saturday epiweek end (YYYY-mm-dd):
# - Sunday briefs compile data through Saturday evening -> preceding Saturday (d - 1)
# - Mon-Sat mid-week briefs -> Saturday ending that Sunday-Saturday epiweek
to_epiweek_saturday <- function(d) {
  d <- as.Date(d)
  u <- as.integer(format(d, "%u")) # 1 = Mon ... 6 = Sat, 7 = Sun
  as.Date(ifelse(u == 7L, d - 1L, d + (6L - u)), origin = "1970-01-01")
}

# Saturday ending the Sunday-Saturday epiweek that contains date d
epiweek_end <- function(d) {
  d <- as.Date(d)
  d + (6L - as.integer(format(d, "%w"))) # %w: 0 = Sun ... 6 = Sat
}

# -----------------------------------------------------------------------------
# 1. Load FIPS reference table for US states and counties
# -----------------------------------------------------------------------------
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

state_fips <- all_fips %>%
  filter(nchar(geography) == 2, geography != "00", geography_name != "NA") %>%
  select(fips = geography, state_name = geography_name, state_abbr = state)

county_fips <- all_fips %>%
  filter(nchar(geography) == 5) %>%
  mutate(
    county_clean = geography_name %>%
      str_remove(regex("\\s+(County|Parish|Borough|Census Area|Municipality|city)$", ignore_case = TRUE)) %>%
      str_to_upper() %>%
      str_replace_all("DO\u00d1A ANA", "DONA ANA") %>%
      str_replace_all("ST\\.", "ST") %>%
      str_replace_all("[^A-Z ]", "") %>% # same cleaning as the raw names (e.g. MIAMI-DADE -> MIAMIDADE)
      str_squish()
  ) %>%
  select(county_fips = geography, state_abbr = state, county_clean) %>%
  distinct(state_abbr, county_clean, .keep_all = TRUE)

# -----------------------------------------------------------------------------
# 2. Download upstream CSV tables from PopHIVE/VMOC_Measles
# -----------------------------------------------------------------------------
# VMOC_REF: an upstream commit SHA to read the tables at. Set by
# .github/workflows/update_measles.yaml from the commit VMOC_Measles just pushed,
# since raw.githubusercontent.com can serve main's previous copy for a few minutes.
# Unset (local runs, the scheduled build), main is used.
vmoc_ref <- Sys.getenv("VMOC_REF", unset = "")
if (!grepl("^[0-9a-f]{40}$", vmoc_ref)) vmoc_ref <- "main"
base_url <- paste0("https://raw.githubusercontent.com/PopHIVE/VMOC_Measles/", vmoc_ref, "/data/tables/")

raw_files <- c(
  "us_state_cases_by_report.csv",
  "subnational_county_department_cases_by_report.csv",
  "americas_country_morbidity_by_report.csv",
  "canada_province_cases_by_report.csv",
  "mexico_state_cases_by_report.csv",
  "us_state_cases_combined.csv",
  "us_county_cases_combined.csv"
)

dir.create("raw", showWarnings = FALSE, recursive = TRUE)
dir.create("standard", showWarnings = FALSE, recursive = TRUE)

gh_token <- Sys.getenv("GITHUB_PAT", unset = Sys.getenv("GITHUB_TOKEN", unset = ""))
# Optional: read the tables from a local PopHIVE/VMOC_Measles checkout instead of
# GitHub (e.g. to test an upstream fix before it is merged). Set VMOC_LOCAL_DIR to
# its data/tables folder. Unset (the default, and always in CI), GitHub main is used.
local_vmoc_dir <- Sys.getenv("VMOC_LOCAL_DIR", unset = "")
if (nzchar(local_vmoc_dir)) {
  if (!dir.exists(local_vmoc_dir)) stop("VMOC_LOCAL_DIR does not exist: ", local_vmoc_dir)
  message("Reading VMoC tables from local folder ", local_vmoc_dir, " instead of GitHub")
}

fetch_vmoc_table <- function(f) {
  dest <- file.path("raw", f)

  if (nzchar(local_vmoc_dir)) {
    local_f <- file.path(local_vmoc_dir, f)
    if (!file.exists(local_f)) stop("Not found in VMOC_LOCAL_DIR: ", local_f)
    file.copy(local_f, dest, overwrite = TRUE)
    return(compress_xz(dest))
  }

  # GitHub raw URL (GITHUB_PAT / GITHUB_TOKEN is sent if set)
  url <- paste0(base_url, f)
  res <- tryCatch({
    h <- curl::new_handle(followlocation = TRUE)
    if (nzchar(gh_token)) {
      curl::handle_setheaders(h, Authorization = paste("Bearer", gh_token))
    }
    curl::curl_fetch_memory(url, handle = h)
  }, error = function(e) NULL)

  if (!is.null(res) && res$status_code == 200L && length(res$content) > 0L) {
    writeBin(res$content, dest)
    compress_xz(dest)
  } else if (file.exists(paste0(dest, ".xz"))) {
    warning("Could not fetch ", f, " from ", url, "; using the existing raw/", f, ".xz")
  } else {
    stop("Could not fetch ", f, " from ", url, " (set GITHUB_PAT if PopHIVE/VMOC_Measles is private).")
  }
}

for (f in raw_files) {
  fetch_vmoc_table(f)
}

# Write publisher-timestamp sidecar (`rowsUpdatedAt`) for PopHIVE freshness tracking:
# latest as_of_date in the combined tables (VMoC briefs and direct scrapers)
tryCatch({
  latest_dt <- c(
    "raw/us_state_cases_combined.csv.xz",
    "raw/us_county_cases_combined.csv.xz"
  ) %>%
    lapply(function(f) {
      vroom::vroom(f, col_select = "as_of_date", col_types = "c", show_col_types = FALSE)$as_of_date
    }) %>%
    unlist() %>%
    as.Date() %>%
    max(na.rm = TRUE)
  writeLines(
    jsonlite::toJSON(list(rowsUpdatedAt = format(latest_dt, "%Y-%m-%d")), auto_unbox = TRUE),
    "raw/latest_update.json"
  )
}, error = function(e) message("Warning: could not write latest_update.json: ", e$message))

raw_state <- as.list(tools::md5sum(sort(list.files(
  "raw",
  "\\.csv\\.xz$",
  full.names = TRUE
))))

if (!identical(process$raw_state, raw_state)) {

  sum_or_na <- function(x) {
    if (all(is.na(x))) NA_real_ else as.numeric(sum(x, na.rm = TRUE))
  }

  last_non_na <- function(x) {
    vals <- x[!is.na(x)]
    if (length(vals) == 0L) NA_real_ else as.numeric(vals[[length(vals)]])
  }

  # ---------------------------------------------------------------------------
  # 3. US State Standardized Table (`standard/data_state.csv.gz`)
  # ---------------------------------------------------------------------------
  us_raw <- vroom::vroom(
    "raw/us_state_cases_by_report.csv.xz",
    col_types = vroom::cols(.default = "c"),
    show_col_types = FALSE
  )

  # Step 3a: Combine New York State ("36") and New York City ("3651000") per report_date
  us_states_by_report <- us_raw %>%
    mutate(
      geography = if_else(fips == "3651000", "36", str_pad(as.character(fips), 2, pad = "0")),
      report_dt = as.Date(report_date),
      prob_total = ifelse(
        is.na(cases_2025_probable) & is.na(cases_2026_probable),
        NA_real_,
        coalesce(as.numeric(cases_2025_probable), 0) + coalesce(as.numeric(cases_2026_probable), 0)
      )
    ) %>%
    filter(geography %in% state_fips$fips) %>%
    group_by(geography, report_dt) %>%
    summarize(
      vmoc_cases_confirmed_cum  = sum_or_na(as.numeric(cases_cumulative)),
      vmoc_cases_2025_confirmed = sum_or_na(as.numeric(cases_2025_confirmed)),
      vmoc_cases_2026_confirmed = sum_or_na(as.numeric(cases_2026_confirmed)),
      vmoc_cases_probable_cum   = sum_or_na(prob_total),
      vmoc_hospitalizations_cum = sum_or_na(as.numeric(hospitalizations)),
      vmoc_deaths_cum           = sum_or_na(as.numeric(deaths_cumulative)),
      vmoc_mmr_kindergarten_pct = last_non_na(as.numeric(mmr_kindergarten_coverage_pct)),
      .groups = "drop"
    )

  # Step 3b: Align to Saturday epiweek end; for twice-weekly spring-2025 weeks,
  # take the latest report's cumulative/stock metrics.
  us_states_std <- us_states_by_report %>%
    mutate(time = format(to_epiweek_saturday(report_dt), "%Y-%m-%d")) %>%
    arrange(geography, time, report_dt) %>%
    group_by(geography, time) %>%
    summarize(
      vmoc_cases_confirmed_cum  = last_non_na(vmoc_cases_confirmed_cum),
      vmoc_cases_2025_confirmed = last_non_na(vmoc_cases_2025_confirmed),
      vmoc_cases_2026_confirmed = last_non_na(vmoc_cases_2026_confirmed),
      vmoc_cases_probable_cum   = last_non_na(vmoc_cases_probable_cum),
      vmoc_hospitalizations_cum = last_non_na(vmoc_hospitalizations_cum),
      vmoc_deaths_cum           = last_non_na(vmoc_deaths_cum),
      vmoc_mmr_kindergarten_pct = last_non_na(vmoc_mmr_kindergarten_pct),
      .groups = "drop"
    )

  # No national ("00") row: the raw table has no national figures, and a sum of states
  # would only cover the states each brief listed, not the whole country.
  data_state_final <- us_states_std %>%
    arrange(geography, time)

  vroom::vroom_write(data_state_final, "standard/data_state.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 4. US County Standardized Table (`standard/data_county.csv.gz`)
  # ---------------------------------------------------------------------------
  sub_raw <- vroom::vroom(
    "raw/subnational_county_department_cases_by_report.csv.xz",
    col_types = vroom::cols(.default = "c"),
    show_col_types = FALSE
  )

  county_by_report <- sub_raw %>%
    filter(iso3 == "USA", !is.na(cases_cumulative)) %>%
    left_join(state_fips, by = c("admin1" = "state_name")) %>%
    mutate(
      county_clean = admin2 %>%
        iconv(from = "UTF-8", to = "ASCII//TRANSLIT") %>%
        str_to_upper() %>%
        str_replace_all("ST\\.", "ST") %>%
        str_replace_all("[^A-Z ]", "") %>%
        str_squish()
    ) %>%
    left_join(county_fips, by = c("state_abbr", "county_clean")) %>%
    (function(d) {
      unmatched <- d %>% filter(is.na(county_fips)) %>% count(admin1, admin2)
      if (nrow(unmatched) > 0) {
        message("County names with no FIPS match (dropped): ",
                paste0(unmatched$admin2, ", ", unmatched$admin1, " (", unmatched$n, ")", collapse = "; "))
      }
      d
    })() %>%
    filter(!is.na(county_fips)) %>%
    mutate(
      geography = county_fips,
      report_dt = as.Date(report_date)
    ) %>%
    group_by(geography, report_dt) %>%
    summarize(
      vmoc_cases_confirmed_cum  = sum_or_na(as.numeric(cases_cumulative)),
      vmoc_cases_2025_confirmed = sum_or_na(as.numeric(cases_2025)),
      vmoc_cases_2026_confirmed = sum_or_na(as.numeric(cases_2026)),
      vmoc_deaths_cum           = sum_or_na(as.numeric(deaths)),
      vmoc_mmr_kindergarten_pct = last_non_na(as.numeric(mmr_kindergarten_coverage_pct)),
      .groups = "drop"
    )

  # The 2026 Texas county tables give 2026-only counts: upstream `cases_cumulative`
  # equals `cases_2026` with `cases_2025` blank. For counties listed in a 2025 brief,
  # add the county's last reported 2025 count so the column stays cumulative since 2025.
  county_by_report <- county_by_report %>%
    arrange(geography, report_dt) %>%
    group_by(geography) %>%
    mutate(last_2025 = vmoc_cases_2025_confirmed) %>%
    tidyr::fill(last_2025, .direction = "down") %>%
    ungroup() %>%
    mutate(
      vmoc_cases_confirmed_cum = if_else(
        is.na(vmoc_cases_2025_confirmed) & !is.na(vmoc_cases_2026_confirmed) & !is.na(last_2025),
        vmoc_cases_2026_confirmed + last_2025,
        vmoc_cases_confirmed_cum
      )
    ) %>%
    select(-last_2025)

  data_county_epiweek <- county_by_report %>%
    mutate(time = format(to_epiweek_saturday(report_dt), "%Y-%m-%d")) %>%
    arrange(geography, time, report_dt) %>%
    group_by(geography, time) %>%
    summarize(
      vmoc_cases_confirmed_cum  = last_non_na(vmoc_cases_confirmed_cum),
      vmoc_cases_2025_confirmed = last_non_na(vmoc_cases_2025_confirmed),
      vmoc_cases_2026_confirmed = last_non_na(vmoc_cases_2026_confirmed),
      vmoc_deaths_cum           = last_non_na(vmoc_deaths_cum),
      vmoc_mmr_kindergarten_pct = last_non_na(vmoc_mmr_kindergarten_pct),
      .groups = "drop"
    )

  # Case counts are cumulative only. Weekly new cases are derived from the cumulative
  # count in bundle_measles/build.R.
  data_county_final <- data_county_epiweek %>%
    select(
      geography,
      time,
      vmoc_cases_confirmed_cum,
      vmoc_cases_2025_confirmed,
      vmoc_cases_2026_confirmed,
      vmoc_deaths_cum,
      vmoc_mmr_kindergarten_pct
    ) %>%
    arrange(geography, time)

  vroom::vroom_write(data_county_final, "standard/data_county.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 5. Combined US State + County (`standard/data.csv.gz`)
  # ---------------------------------------------------------------------------
  data_combined_us <- bind_rows(data_state_final, data_county_final) %>%
    arrange(geography, time)

  vroom::vroom_write(data_combined_us, "standard/data.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 6. PAHO / Americas Country + Subnational (`standard/data_substate_americas.csv.gz`)
  # ---------------------------------------------------------------------------
  am_raw <- vroom::vroom("raw/americas_country_morbidity_by_report.csv.xz", col_types = vroom::cols(.default = "c"), show_col_types = FALSE)
  ca_raw <- vroom::vroom("raw/canada_province_cases_by_report.csv.xz", col_types = vroom::cols(.default = "c"), show_col_types = FALSE)
  mx_raw <- vroom::vroom("raw/mexico_state_cases_by_report.csv.xz", col_types = vroom::cols(.default = "c"), show_col_types = FALSE)

  # Lowercase underscore slug codes (`^[a-z0-9_]+$`) conforming to PopHIVE substate geography rules
  slug_code <- function(x) {
    x %>%
      iconv(from = "UTF-8", to = "ASCII//TRANSLIT") %>%
      str_to_lower() %>%
      str_replace_all("[^a-z0-9]+", "_") %>%
      str_remove("^_|_$")
  }

  am_countries_std <- am_raw %>%
    transmute(
      geography                 = slug_code(iso3),
      report_dt                 = as.Date(report_date),
      admin_level               = "country",
      vmoc_cases_confirmed_cum  = as.numeric(cases_cumulative),
      vmoc_cases_2025_confirmed = as.numeric(cases_2025),
      vmoc_cases_2026_confirmed = as.numeric(cases_2026),
      vmoc_cases_probable_cum   = NA_real_,
      vmoc_hospitalizations_cum = as.numeric(hospitalizations_cumulative),
      vmoc_deaths_cum           = as.numeric(deaths_cumulative),
      vmoc_incidence_per_100k   = NA_real_
    )

  ca_prov_std <- ca_raw %>%
    transmute(
      geography                 = paste0("can_", slug_code(province_code)),
      report_dt                 = as.Date(report_date),
      admin_level               = "admin1",
      vmoc_cases_confirmed_cum  = as.numeric(cases_cumulative),
      vmoc_cases_2025_confirmed = as.numeric(cases_2025_total),
      vmoc_cases_2026_confirmed = as.numeric(cases_2026_total),
      vmoc_cases_probable_cum   = as.numeric(cases_2025_probable),
      vmoc_hospitalizations_cum = NA_real_,
      vmoc_deaths_cum           = NA_real_,
      vmoc_incidence_per_100k   = NA_real_
    )

  mx_state_std <- mx_raw %>%
    transmute(
      geography                 = paste0("mex_", slug_code(state)),
      report_dt                 = as.Date(report_date),
      admin_level               = "admin1",
      vmoc_cases_confirmed_cum  = as.numeric(cases_cumulative_confirmed),
      vmoc_cases_2025_confirmed = as.numeric(cases_2025_confirmed),
      vmoc_cases_2026_confirmed = as.numeric(cases_2026_confirmed),
      vmoc_cases_probable_cum   = ifelse(
        is.na(cases_2025_probable) & is.na(cases_2026_probable),
        NA_real_,
        coalesce(as.numeric(cases_2025_probable), 0) + coalesce(as.numeric(cases_2026_probable), 0)
      ),
      vmoc_hospitalizations_cum = NA_real_,
      vmoc_deaths_cum           = as.numeric(deaths_cumulative),
      vmoc_incidence_per_100k   = NA_real_
    )

  latam_dept_std <- sub_raw %>%
    filter(iso3 != "USA") %>%
    transmute(
      geography                 = paste0(slug_code(iso3), "_", slug_code(admin1)),
      report_dt                 = as.Date(report_date),
      admin_level               = "admin1",
      vmoc_cases_confirmed_cum  = as.numeric(cases_cumulative),
      vmoc_cases_2025_confirmed = as.numeric(cases_2025),
      vmoc_cases_2026_confirmed = as.numeric(cases_2026),
      vmoc_cases_probable_cum   = NA_real_,
      vmoc_hospitalizations_cum = NA_real_,
      vmoc_deaths_cum           = as.numeric(deaths),
      vmoc_incidence_per_100k   = as.numeric(incidence_per_100k)
    )

  data_americas_final <- bind_rows(
    am_countries_std,
    ca_prov_std,
    mx_state_std,
    latam_dept_std
  ) %>%
    filter(!is.na(geography), nzchar(geography), !is.na(report_dt)) %>%
    mutate(time = format(to_epiweek_saturday(report_dt), "%Y-%m-%d")) %>%
    arrange(admin_level, geography, time, report_dt) %>%
    group_by(geography, time, admin_level) %>%
    summarize(
      vmoc_cases_confirmed_cum  = last_non_na(vmoc_cases_confirmed_cum),
      vmoc_cases_2025_confirmed = last_non_na(vmoc_cases_2025_confirmed),
      vmoc_cases_2026_confirmed = last_non_na(vmoc_cases_2026_confirmed),
      vmoc_cases_probable_cum   = last_non_na(vmoc_cases_probable_cum),
      vmoc_hospitalizations_cum = last_non_na(vmoc_hospitalizations_cum),
      vmoc_deaths_cum           = last_non_na(vmoc_deaths_cum),
      vmoc_incidence_per_100k   = last_non_na(vmoc_incidence_per_100k),
      .groups = "drop"
    ) %>%
    arrange(admin_level, geography, time)

  vroom::vroom_write(data_americas_final, "standard/data_substate_americas.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 7. Combined VMoC brief + direct scraper tables
  #    (`standard/data_state_combined.csv.gz`, `standard/data_county_combined.csv.gz`)
  # ---------------------------------------------------------------------------
  # The upstream tables plus `geography` and `time` (NYC added into New York, below). Rows with
  # source = "vmoc_brief" are the rows of the by-report tables used above; rows with
  # source = "direct_scraper" come from state health department websites and give only
  # the yearly confirmed counts (Idaho and Utah county rows: cases_cumulative since 2025).
  # One row per geography per brief or scraper update, so a week can have several rows;
  # bundle_measles/build.R picks the row to use.
  # time: brief rows -> to_epiweek_saturday(report_date), as in the tables above;
  #       scraper rows -> Saturday ending the epiweek of as_of_date.
  combined_time <- function(d) {
    format(
      if_else(
        d$source == "vmoc_brief",
        to_epiweek_saturday(d$report_date),
        epiweek_end(d$as_of_date)
      ),
      "%Y-%m-%d"
    )
  }

  # State: geography = upstream fips, with New York City ("3651000") added into
  # New York ("36"). The briefs list NYC separately up to 2025-03-26 and again from
  # 2026-04-12 (New York then excludes NYC); in between there is no NYC row and the
  # New York row includes NYC.
  # - brief rows: the New York and NYC rows of the same brief are added (count
  #   columns; other columns are taken from the New York row when there is one).
  # - scraper rows: the row's yearly confirmed counts plus the other part's counts
  #   from its latest row on or before the scraper's as_of_date, if the other part
  #   is listed in or after the latest New York brief up to that date (blank
  #   otherwise, and blank when either part's count is blank).
  state_combined <- vroom::vroom(
    "raw/us_state_cases_combined.csv.xz",
    col_types = vroom::cols(.default = "c"),
    show_col_types = FALSE
  )

  ny_codes <- c("36", "3651000")
  ny_count_cols <- c(
    "cases_2025_confirmed", "cases_2025_probable", "deaths_2025",
    "cases_2026_confirmed", "cases_2026_probable", "deaths_2026",
    "cases_cumulative", "hospitalizations", "deaths_cumulative",
    "new_cases_since_prior", "outbreak_associated_cases", "non_outbreak_cases"
  )
  num_chr <- function(x) ifelse(is.na(x), NA_character_, format(x, scientific = FALSE, trim = TRUE))

  ny_rows <- state_combined %>%
    filter(fips %in% ny_codes) %>%
    mutate(as_of = as.Date(as_of_date), report_dt = as.Date(report_date))

  ny_brief <- ny_rows %>%
    filter(source == "vmoc_brief") %>%
    arrange(report_id, fips) %>% # "36" before "3651000"
    group_by(report_id) %>%
    summarize(
      across(all_of(ny_count_cols), ~ num_chr(sum_or_na(as.numeric(.x)))),
      across(!all_of(ny_count_cols), first),
      .groups = "drop"
    )

  latest_ny_brief <- ny_rows %>%
    filter(source == "vmoc_brief") %>%
    distinct(brief_as_of = as_of)

  ny_scraper <- ny_rows %>%
    filter(source == "direct_scraper") %>%
    mutate(row = row_number(), other = if_else(fips == "36", "3651000", "36"))

  ny_other <- ny_scraper %>%
    select(row, other, as_of) %>%
    left_join(
      latest_ny_brief %>% cross_join(ny_scraper %>% select(row, as_of)) %>%
        filter(brief_as_of <= as_of) %>%
        group_by(row) %>%
        summarize(last_brief = max(brief_as_of), .groups = "drop"),
      by = "row"
    ) %>%
    inner_join(
      ny_rows %>% select(other = fips, o_as_of = as_of, o_report_dt = report_dt,
                         o_2025 = cases_2025_confirmed, o_2026 = cases_2026_confirmed),
      by = "other", relationship = "many-to-many"
    ) %>%
    filter(o_as_of <= as_of, is.na(last_brief) | o_as_of >= last_brief) %>%
    arrange(row, o_as_of, o_report_dt) %>%
    group_by(row) %>%
    slice_tail(n = 1) %>%
    ungroup() %>%
    select(row, o_2025, o_2026)

  ny_scraper <- ny_scraper %>%
    left_join(ny_other, by = "row") %>%
    mutate(
      cases_2025_confirmed = num_chr(as.numeric(cases_2025_confirmed) + as.numeric(o_2025)),
      cases_2026_confirmed = num_chr(as.numeric(cases_2026_confirmed) + as.numeric(o_2026))
    ) %>%
    select(-row, -other, -o_2025, -o_2026)

  state_combined <- state_combined %>%
    filter(!fips %in% ny_codes) %>%
    bind_rows(
      bind_rows(ny_brief, ny_scraper) %>%
        select(-as_of, -report_dt) %>%
        mutate(fips = "36", state = "New York", state_abbr = "NY")
    )
  state_combined <- state_combined %>%
    mutate(geography = fips, time = combined_time(state_combined)) %>%
    select(geography, time, everything(), -fips) %>%
    arrange(geography, time, as_of_date)

  vroom::vroom_write(state_combined, "standard/data_state_combined.csv.gz", delim = ",")

  # County: geography = upstream county_fips. Brief rows with no county FIPS
  # (e.g. "Unknown", "Not specified", "Tulsa and Cherokee Nation") are dropped.
  county_combined <- vroom::vroom(
    "raw/us_county_cases_combined.csv.xz",
    col_types = vroom::cols(.default = "c"),
    show_col_types = FALSE
  )
  no_fips <- county_combined %>% filter(is.na(county_fips)) %>% count(admin1, admin2)
  if (nrow(no_fips) > 0) {
    message("Combined county rows with no county_fips (dropped): ",
            paste0(no_fips$admin2, ", ", no_fips$admin1, " (", no_fips$n, ")", collapse = "; "))
  }
  # incidence_per_100k is dropped: it is filled only for Latin American departments,
  # which are not in this US county table.
  county_combined <- county_combined %>%
    filter(!is.na(county_fips)) %>%
    select(-incidence_per_100k)
  county_combined <- county_combined %>%
    mutate(geography = county_fips, time = combined_time(county_combined)) %>%
    select(geography, time, everything(), -county_fips) %>%
    arrange(geography, time, as_of_date)

  vroom::vroom_write(county_combined, "standard/data_county_combined.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 8. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
