# =============================================================================
# Yale School of Public Health VMoC Measles Special Reports Data Ingestion
# Upstream Repository: https://github.com/PopHIVE/VMOC_Measles
# Standardized Outputs (weekly Saturday epiweek end YYYY-mm-dd):
#   - standard/data_state.csv.gz             (US national "00" + 2-digit state FIPS)
#   - standard/data_county.csv.gz            (5-digit US county FIPS)
#   - standard/data.csv.gz                   (Combined US national + state + county)
#   - standard/data_substate_americas.csv.gz (PAHO countries + Canada/Mexico/LatAm admin1)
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
      str_squish()
  ) %>%
  select(county_fips = geography, state_abbr = state, county_clean) %>%
  distinct(state_abbr, county_clean, .keep_all = TRUE)

# -----------------------------------------------------------------------------
# 2. Download upstream CSV tables from PopHIVE/VMOC_Measles
# -----------------------------------------------------------------------------
base_url <- "https://raw.githubusercontent.com/PopHIVE/VMOC_Measles/main/data/tables/"

raw_files <- c(
  "us_state_cases_by_report.csv",
  "subnational_county_department_cases_by_report.csv",
  "americas_country_morbidity_by_report.csv",
  "canada_province_cases_by_report.csv",
  "mexico_state_cases_by_report.csv"
)

dir.create("raw", showWarnings = FALSE, recursive = TRUE)
dir.create("standard", showWarnings = FALSE, recursive = TRUE)

gh_token <- Sys.getenv("GITHUB_PAT", unset = Sys.getenv("GITHUB_TOKEN", unset = ""))
local_vmoc_dir <- normalizePath("../../../VMOC_measles/data/tables", winslash = "/", mustWork = FALSE)

fetch_vmoc_table <- function(f) {
  dest <- file.path("raw", f)
  url <- paste0(base_url, f)
  fetched <- FALSE

  # 1. Try GitHub raw URL (supports both public repo and private repo via GITHUB_PAT / GITHUB_TOKEN)
  tryCatch({
    h <- curl::new_handle(followlocation = TRUE)
    if (nzchar(gh_token)) {
      curl::handle_setheaders(h, Authorization = paste("Bearer", gh_token))
    }
    res <- curl::curl_fetch_memory(url, handle = h)
    if (res$status_code == 200L && length(res$content) > 0L) {
      writeBin(res$content, dest)
      fetched <- TRUE
    }
  }, error = function(e) NULL)

  # 2. Fallback to local sibling PopHIVE/VMOC_Measles checkout if repo is private & no PAT in R env,
  #    or if GitHub raw CDN is still within its 5-minute TTL right after an upstream push.
  local_f <- file.path(local_vmoc_dir, f)
  if (dir.exists(local_vmoc_dir) && file.exists(local_f)) {
    if (!fetched || file.info(local_f)$size > file.info(dest)$size) {
      file.copy(local_f, dest, overwrite = TRUE)
      fetched <- TRUE
    }
  }

  if (fetched) {
    compress_xz(dest)
  } else if (!file.exists(paste0(dest, ".xz"))) {
    stop("Could not fetch ", f, " from ", url, " (set GITHUB_PAT if PopHIVE/VMOC_Measles is private).")
  }
}

for (f in raw_files) {
  fetch_vmoc_table(f)
}

# Write publisher-timestamp sidecar (`rowsUpdatedAt`) for PopHIVE freshness tracking
tryCatch({
  latest_dt <- vroom::vroom(
    "raw/us_state_cases_by_report.csv.xz",
    col_select = "report_date",
    show_col_types = FALSE
  ) %>%
    pull(report_date) %>%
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
  # 3. US State + National ("00") Standardized Table (`standard/data_state.csv.gz`)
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
      vmoc_cases_new            = sum_or_na(as.numeric(new_cases_since_prior)),
      vmoc_hospitalizations_cum = sum_or_na(as.numeric(hospitalizations)),
      vmoc_deaths_cum           = sum_or_na(as.numeric(deaths_cumulative)),
      vmoc_mmr_kindergarten_pct = last_non_na(as.numeric(mmr_kindergarten_coverage_pct)),
      .groups = "drop"
    )

  # Step 3b: Align to Saturday epiweek end; for twice-weekly spring-2025 weeks,
  # take the latest report's cumulative/stock metrics and sum newly reported cases.
  us_states_std <- us_states_by_report %>%
    mutate(time = format(to_epiweek_saturday(report_dt), "%Y-%m-%d")) %>%
    arrange(geography, time, report_dt) %>%
    group_by(geography, time) %>%
    summarize(
      vmoc_cases_confirmed_cum  = last_non_na(vmoc_cases_confirmed_cum),
      vmoc_cases_2025_confirmed = last_non_na(vmoc_cases_2025_confirmed),
      vmoc_cases_2026_confirmed = last_non_na(vmoc_cases_2026_confirmed),
      vmoc_cases_probable_cum   = last_non_na(vmoc_cases_probable_cum),
      vmoc_cases_new            = sum_or_na(vmoc_cases_new),
      vmoc_hospitalizations_cum = last_non_na(vmoc_hospitalizations_cum),
      vmoc_deaths_cum           = last_non_na(vmoc_deaths_cum),
      vmoc_mmr_kindergarten_pct = last_non_na(vmoc_mmr_kindergarten_pct),
      .groups = "drop"
    )

  us_national_std <- us_states_std %>%
    group_by(time) %>%
    summarize(
      geography                 = "00",
      vmoc_cases_confirmed_cum  = sum_or_na(vmoc_cases_confirmed_cum),
      vmoc_cases_2025_confirmed = sum_or_na(vmoc_cases_2025_confirmed),
      vmoc_cases_2026_confirmed = sum_or_na(vmoc_cases_2026_confirmed),
      vmoc_cases_probable_cum   = sum_or_na(vmoc_cases_probable_cum),
      vmoc_cases_new            = sum_or_na(vmoc_cases_new),
      vmoc_hospitalizations_cum = sum_or_na(vmoc_hospitalizations_cum),
      vmoc_deaths_cum           = sum_or_na(vmoc_deaths_cum),
      vmoc_mmr_kindergarten_pct = NA_real_,
      .groups = "drop"
    ) %>%
    select(geography, time, everything())

  data_state_final <- bind_rows(us_national_std, us_states_std) %>%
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
    ) %>%
    mutate(
      date_obj = as.Date(time),
      state_fips = substr(geography, 1, 2)
    )

  # Weekly new county cases = change in the cumulative count since the county's previous
  # epiweek. The "(+N)" numbers printed on some slides are not used: they count from the
  # state's previous update, not the previous brief, so they miss cases when briefs skip
  # an update.
  # Backlog: on a county's first listed week, all its cases so far are put in that week,
  # and after a gap of more than 21 days the whole increase is put in the week the county
  # reappears, so weekly values add up to the cumulative count. Those weeks are flagged
  # with vmoc_cases_new_backlog = 1 because they include cases from earlier weeks. A first
  # week is not flagged when the state's county table was in the previous brief (the county
  # is new to an ongoing table, so its cases are new that week).
  county_state_table_dates <- data_county_epiweek %>%
    distinct(state_fips, date_obj) %>%
    arrange(state_fips, date_obj) %>%
    group_by(state_fips) %>%
    mutate(prev_state_dt = lag(date_obj)) %>%
    ungroup() %>%
    mutate(state_table_active = !is.na(prev_state_dt) & as.numeric(date_obj - prev_state_dt) <= 21)

  data_county_final <- data_county_epiweek %>%
    left_join(
      county_state_table_dates %>% select(state_fips, date_obj, state_table_active),
      by = c("state_fips", "date_obj")
    ) %>%
    arrange(geography, date_obj) %>%
    group_by(geography) %>%
    mutate(
      prev_dt  = lag(date_obj),
      prev_cum = lag(vmoc_cases_confirmed_cum),
      vmoc_cases_new = if_else(
        is.na(prev_cum),
        pmax(0, vmoc_cases_confirmed_cum),
        pmax(0, vmoc_cases_confirmed_cum - prev_cum)
      ),
      vmoc_cases_new_backlog = case_when(
        is.na(vmoc_cases_new) ~ NA_real_,
        vmoc_cases_new > 0 & is.na(prev_cum) & !state_table_active ~ 1,
        vmoc_cases_new > 0 & !is.na(prev_cum) & as.numeric(date_obj - prev_dt) > 21 ~ 1,
        TRUE ~ 0
      )
    ) %>%
    ungroup() %>%
    select(
      geography,
      time,
      vmoc_cases_confirmed_cum,
      vmoc_cases_2025_confirmed,
      vmoc_cases_2026_confirmed,
      vmoc_cases_new,
      vmoc_cases_new_backlog,
      vmoc_deaths_cum,
      vmoc_mmr_kindergarten_pct
    ) %>%
    arrange(geography, time)

  vroom::vroom_write(data_county_final, "standard/data_county.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 5. Combined US National + State + County (`standard/data.csv.gz`)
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
      vmoc_cases_new            = as.numeric(new_cases_reported),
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
      vmoc_cases_new            = as.numeric(new_cases_reported),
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
      vmoc_cases_new            = as.numeric(new_cases_reported),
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
      vmoc_cases_new            = as.numeric(new_cases_reported),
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
      vmoc_cases_new            = sum_or_na(vmoc_cases_new),
      vmoc_hospitalizations_cum = last_non_na(vmoc_hospitalizations_cum),
      vmoc_deaths_cum           = last_non_na(vmoc_deaths_cum),
      vmoc_incidence_per_100k   = last_non_na(vmoc_incidence_per_100k),
      .groups = "drop"
    ) %>%
    arrange(admin_level, geography, time)

  vroom::vroom_write(data_americas_final, "standard/data_substate_americas.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 7. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
