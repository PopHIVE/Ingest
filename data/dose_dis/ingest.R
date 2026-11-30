# =============================================================================
# DOSE-DIS Data Ingestion
# Source: CDC Drug Overdose Surveillance and Epidemiology (DOSE) Discharge data
#   https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dashboard-nonfatal-discharge-data.html
#   Workbook linked from the accessible dashboard page:
#   https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dis-accessible.html
#
# Nonfatal drug overdose emergency department (ED) visits and inpatient
# hospitalizations (HOSP) from billing/discharge data, 2018 onward, for
# participating jurisdictions. Per CDC, 34 states and Washington, DC share
# discharge data with DOSE-DIS: 31 states and DC share both ED and inpatient
# hospitalization discharge data, no states share only ED discharge data, and
# 3 states share only inpatient hospitalization discharge data.
#
# Workbook sheets used:
#   "Jurisdiction Counts & Rates" - state + "US" by month and year, 8 drug groups
#   "Overall by Sex & Age"        - "US" only, by sex x age, month and year
#   "Overall by Race & Ethnicity" - "US" only, by race/ethnicity, year only
#   "County Counts & Rates"       - county ED all-drug, 1-year and 5-year
# Only these four sheets are kept in raw/, each as a gzipped csv (RAW_SHEETS);
# the workbook itself is not saved.
#
# Notes behind the parsing choices:
# - The dashboard page links more than one workbook (older releases stay
#   linked), so every DOSE_dx_Dashboard_*.xlsx link is collected and the one
#   with the latest date stamp in its file name is used.
# - "Total" in the sex and age columns is the both-sexes / all-ages total and
#   is written as "Overall".
# - "US" in the workbook is the total of the jurisdictions that submitted data
#   that period, not the whole country. It is written as geography "00" and the
#   measure_info descriptions say so. The set of jurisdictions changes by year
#   and differs between ED and HOSP.
# - Counts of 1-9 and rates based on 1-19 visits are "suppressed" by CDC. They
#   are written as NA with a matching <column>_suppressed flag of 1. No values
#   are imputed.
# - "NA" in the source means not available: fentanyl before Oct 2020 and
#   methamphetamine before Oct 2022 (no ICD-10-CM code yet), or the
#   jurisdiction did not submit that setting. These stay NA with flag 0.
# =============================================================================

library(dplyr)
library(tidyr)

process <- dcf::dcf_process_record()

# -----------------------------------------------------------------------------
# 1. Download raw data
# -----------------------------------------------------------------------------
# The workbook file name carries a date stamp that changes with each release,
# so find the current link on the accessible dashboard page first. Fall back to
# the last known URL if the page cannot be read.
PAGE_URL <- "https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dis-accessible.html"
FALLBACK_URL <- "https://www.cdc.gov/overdose-prevention/data-dashboards/dose-discharge-dashboard/data/DOSE_dx_Dashboard_11_12_2026.xlsx"
# Workbook sheet -> raw file it is saved to
RAW_SHEETS <- c(
  "Jurisdiction Counts & Rates" = "raw/jurisdiction.csv.gz",
  "Overall by Sex & Age"        = "raw/overall_sex_age.csv.gz",
  "Overall by Race & Ethnicity" = "raw/overall_race_ethnicity.csv.gz",
  "County Counts & Rates"       = "raw/county.csv.gz"
)

# Release date from the file name stamp. Two styles have been used:
# "_011325" (MMDDYY) and "_11_12_2026" (M_D_YYYY). NA if neither matches.
# Each format is applied only to a stamp of exactly that shape: as.Date's %Y
# accepts 1-2 digit years, so "11_10_27" would otherwise parse as year 0027.
link_date <- function(link) {
  stamp <- sub("^.*DOSE_dx_Dashboard_?(.*)\\.xlsx$", "\\1", link)
  d <- as.Date(rep(NA_character_, length(stamp)))
  long  <- grepl("^\\d{1,2}_\\d{1,2}_\\d{4}$", stamp)
  short <- grepl("^\\d{6}$", stamp)
  d[long]  <- as.Date(stamp[long], "%m_%d_%Y")
  d[short] <- as.Date(stamp[short], "%m%d%y")
  d
}

used_fallback <- FALSE
xlsx_url <- tryCatch({
  page <- paste(readLines(PAGE_URL, warn = FALSE), collapse = "\n")
  links <- unique(regmatches(page, gregexpr("(https://www\\.cdc\\.gov)?/[^\"' ]*DOSE_dx_Dashboard[^\"' ]*\\.xlsx", page))[[1]])
  links <- unique(ifelse(startsWith(links, "/"), paste0("https://www.cdc.gov", links), links))
  if (!length(links)) stop("workbook link not found on the page")
  dates <- link_date(links)
  if (anyNA(dates)) stop("unrecognized date stamp in workbook link(s): ", paste(links[is.na(dates)], collapse = ", "))
  links[which.max(dates)]
}, error = function(e) {
  # A stale fallback URL may still serve an older release, so make it visible.
  warning("dose_dis: could not read the workbook link from ", PAGE_URL, " (",
          conditionMessage(e), "); using ", FALLBACK_URL, call. = FALSE)
  used_fallback <<- TRUE
  FALLBACK_URL
})

tmp_file <- tempfile(fileext = ".xlsx")
download.file(xlsx_url, tmp_file, mode = "wb", quiet = TRUE)
if (!readxl::format_from_signature(tmp_file) %in% "xlsx") {
  stop("dose_dis: download from ", xlsx_url, " is not an xlsx workbook.")
}

# Keep only the sheets used below, as gzipped csv (the full workbook is ~2 MB).
# Cells are read as text so values are stored exactly as in the workbook. Blank
# cells are written as empty fields, keeping them apart from the literal "NA"
# CDC uses for not available.
missing_sheets <- setdiff(names(RAW_SHEETS), readxl::excel_sheets(tmp_file))
if (length(missing_sheets)) {
  stop("dose_dis: sheet(s) missing from ", xlsx_url, ": ", paste(missing_sheets, collapse = ", "))
}
for (sheet in names(RAW_SHEETS)) {
  vroom::vroom_write(
    readxl::read_excel(tmp_file, sheet = sheet, col_types = "text"),
    RAW_SHEETS[[sheet]], delim = ",", na = ""
  )
}
unlink(tmp_file)

# Change detection on the extracted sheets, not the workbook, so a re-export
# with unchanged data does not trigger a rebuild.
raw_state <- list(url = xlsx_url, hash = unname(tools::md5sum(unname(RAW_SHEETS))))

# If the page could not be read and the fallback is the workbook already
# processed, a newer CDC release would be missed without notice. Fail the run
# so the problem shows in the build status instead of as a buried warning.
if (used_fallback && identical(process$raw_state$hash, raw_state$hash)) {
  stop("dose_dis: could not find the current workbook on ", PAGE_URL,
       ", and the fallback (", FALLBACK_URL, ") is the release already processed. ",
       "Check the page and update PAGE_URL or FALLBACK_URL.")
}

# -----------------------------------------------------------------------------
# 2. Process if changed
# -----------------------------------------------------------------------------
if (!identical(process$raw_state, raw_state)) {

  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2, geography != "00") %>%
    select(geography, state)

  DRUGS <- c("alldrug", "opioid", "fentanyl", "heroin", "stimulant",
             "cocaine", "methamphetamine", "benzodiazepine")
  SUPPRESSED_MARKER <- "suppressed"
  NOT_AVAILABLE_MARKERS <- c("NA", ".", "not available")

  read_sheet <- function(sheet) {
    vroom::vroom(RAW_SHEETS[[sheet]], delim = ",", col_types = vroom::cols(.default = "c"),
                 na = "", show_col_types = FALSE, altrep = FALSE)
  }

  # Stop if a value cell holds anything other than a number, the suppression
  # marker, or a not-available marker, so a new CDC code is never silently NA.
  check_values <- function(x, label) {
    bad <- unique(x[!is.na(x) & !(x %in% c(SUPPRESSED_MARKER, NOT_AVAILABLE_MARKERS)) &
                      is.na(suppressWarnings(as.numeric(x)))])
    if (length(bad)) {
      stop("dose_dis: unrecognized value(s) in ", label, ": ",
           paste(head(bad, 10), collapse = ", "), call. = FALSE)
    }
  }
  to_num <- function(x) suppressWarnings(as.numeric(ifelse(x %in% NOT_AVAILABLE_MARKERS, NA, x)))

  # Long table of (index columns, dataset, measure, value, suppressed) from a
  # sheet with count_<drug> / rate_<drug> columns.
  lengthen <- function(d, id_cols, label) {
    value_cols <- grep("^(count|rate)_", names(d), value = TRUE)
    unknown <- setdiff(value_cols, c(paste0("count_", DRUGS), paste0("rate_", DRUGS)))
    if (length(unknown)) {
      stop("dose_dis: new value column(s) in ", label, ": ", paste(unknown, collapse = ", "),
           ". Add them to DRUGS and measure_info.json.", call. = FALSE)
    }
    for (v in value_cols) check_values(d[[v]], paste(label, v))
    d %>%
      select(all_of(c(id_cols, "dataset", value_cols))) %>%
      pivot_longer(all_of(value_cols), names_to = "measure", values_to = "raw") %>%
      mutate(
        suppressed = as.integer(raw %in% SUPPRESSED_MARKER),
        value = to_num(ifelse(suppressed == 1, NA, raw)),
        setting = recode(dataset, ED = "ed", HOSP = "hosp"),
        name = paste0("dose_", setting, "_", measure)
      )
  }

  # Wide format: one value column and one <column>_suppressed flag per measure.
  widen <- function(long, id_cols) {
    if (any(!long$setting %in% c("ed", "hosp"))) {
      stop("dose_dis: unexpected dataset value(s): ",
           paste(unique(long$dataset[!long$setting %in% c("ed", "hosp")]), collapse = ", "))
    }
    dups <- long %>% count(across(all_of(c(id_cols, "name")))) %>% filter(n > 1)
    if (nrow(dups)) stop("dose_dis: duplicate rows for ", nrow(dups), " key(s).")

    values <- long %>%
      select(all_of(id_cols), name, value) %>%
      pivot_wider(names_from = name, values_from = value)
    flags <- long %>%
      mutate(name = paste0(name, "_suppressed")) %>%
      select(all_of(id_cols), name, suppressed) %>%
      pivot_wider(names_from = name, values_from = suppressed, values_fill = 0L)

    value_cols <- sort(setdiff(names(values), id_cols))
    out <- values %>% left_join(flags, by = id_cols)
    # Flag columns for settings a key never had (e.g. HOSP-only state rows) are
    # filled with 0 so every flag column is 0/1.
    flag_cols <- paste0(value_cols, "_suppressed")
    out[setdiff(flag_cols, names(out))] <- 0L
    out %>%
      mutate(across(all_of(flag_cols), ~ coalesce(as.integer(.x), 0L))) %>%
      select(all_of(id_cols), all_of(as.vector(rbind(value_cols, flag_cols))))
  }

  # Time: annual -> YYYY-12-31, monthly -> last day of month.
  # Computed as the day before the first of the following month (or year).
  make_time <- function(year, month) {
    if (!all(month %in% c("all", as.character(1:12)))) {
      stop("dose_dis: unexpected month value(s): ",
           paste(setdiff(unique(month), c("all", 1:12)), collapse = ", "))
    }
    y <- as.integer(year)
    m <- suppressWarnings(as.integer(month))
    roll <- month == "all" | m == 12
    next_y <- ifelse(roll, y + 1L, y)
    next_m <- ifelse(roll, 1L, m + 1L)
    format(as.Date(sprintf("%d-%02d-01", next_y, next_m)) - 1, "%Y-%m-%d")
  }

  # ---------------------------------------------------------------------------
  # 3. Jurisdiction (state + participating-jurisdiction total)
  # ---------------------------------------------------------------------------
  jur <- read_sheet("Jurisdiction Counts & Rates")

  unknown_jur <- setdiff(unique(jur$jurisdiction), c("US", state_fips_lookup$state))
  if (length(unknown_jur)) stop("dose_dis: unknown jurisdiction(s): ", paste(unknown_jur, collapse = ", "))
  if (!all(jur$time_frame %in% c("annual", "monthly")) ||
      any((jur$time_frame == "annual") != (jur$month == "all"))) {
    stop("dose_dis: time_frame and month disagree in Jurisdiction Counts & Rates.")
  }

  jur <- jur %>%
    left_join(state_fips_lookup, by = c("jurisdiction" = "state")) %>%
    mutate(
      geography = if_else(jurisdiction == "US", "00", geography),
      time = make_time(year, month),
      age = "Overall",
      sex = "Overall"
    )

  # ---------------------------------------------------------------------------
  # 4. Participating-jurisdiction total by sex x age
  # ---------------------------------------------------------------------------
  agesex <- read_sheet("Overall by Sex & Age")
  if (!all(agesex$jurisdiction == "US")) stop("dose_dis: non-US rows in Overall by Sex & Age.")
  unknown_sex <- setdiff(unique(agesex$sex), c("F", "M", "Total", "Missing"))
  if (length(unknown_sex)) stop("dose_dis: unknown sex value(s): ", paste(unknown_sex, collapse = ", "))
  unknown_age <- setdiff(unique(agesex$age), c("0-14", "15-24", "25-34", "35-54", "55+", "Total", "Missing"))
  if (length(unknown_age)) stop("dose_dis: unknown age value(s): ", paste(unknown_age, collapse = ", "))
  # The all-ages, both-sexes total is the "US" row of the jurisdiction sheet;
  # a Total x Total row here would duplicate it.
  if (any(agesex$sex == "Total" & agesex$age == "Total")) {
    stop("dose_dis: Total x Total rows in Overall by Sex & Age would duplicate the US jurisdiction rows.")
  }

  agesex <- agesex %>%
    mutate(
      geography = "00",
      time = make_time(year, month),
      sex = recode(sex, F = "Female", M = "Male", Total = "Overall"),
      age = recode(age, Total = "Overall")
    )

  id_cols <- c("geography", "time", "age", "sex")
  combined <- bind_rows(
    lengthen(jur, c(id_cols, "time_frame"), "Jurisdiction Counts & Rates"),
    lengthen(agesex, c(id_cols, "time_frame"), "Overall by Sex & Age")
  )

  for (tf in c("annual", "monthly")) {
    out <- combined %>%
      filter(time_frame == tf) %>%
      widen(id_cols) %>%
      arrange(geography, time, age, sex)
    vroom::vroom_write(out, sprintf("standard/data_%s.csv.gz", tf), delim = ",")
  }

  # ---------------------------------------------------------------------------
  # 4b. Participating-jurisdiction total by race/ethnicity (annual only)
  # ---------------------------------------------------------------------------
  # Covers only the jurisdictions whose race/ethnicity data met CDC's quality
  # bar (jurisdiction_count_figure), a smaller set than the "US" total above.
  RACE_MAP <- c(
    "Hispanic, Any Race"                                       = "Hispanic",
    "Non-Hispanic, White"                                      = "White",
    "Non-Hispanic, Black or African American"                  = "Black",
    "Non-Hispanic, Asian"                                      = "Asian",
    "Non-Hispanic, American Indian or Alaska Native"           = "American Indian/Alaska Native",
    "Non-Hispanic, Native Hawaiian or Other Pacific Islander"  = "Native Hawaiian/Pacific Islander",
    "Non-Hispanic, Other or Multiple Race"                     = "Other or Multiple"
  )
  race <- read_sheet("Overall by Race & Ethnicity")
  if (!all(race$jurisdiction == "US")) stop("dose_dis: non-US rows in Overall by Race & Ethnicity.")
  if (!all(race$time_frame == "annual" & race$month == "all")) {
    stop("dose_dis: non-annual rows in Overall by Race & Ethnicity.")
  }
  unknown_race <- setdiff(unique(race$race_ethnicity_category), names(RACE_MAP))
  if (length(unknown_race)) stop("dose_dis: unknown race/ethnicity value(s): ", paste(unknown_race, collapse = ", "))

  race_id <- c("geography", "time", "race_ethnicity")
  race_out <- race %>%
    mutate(
      geography = "00",
      time = make_time(year, month),
      race_ethnicity = unname(RACE_MAP[race_ethnicity_category])
    ) %>%
    lengthen(race_id, "Overall by Race & Ethnicity") %>%
    widen(race_id) %>%
    arrange(time, race_ethnicity)
  vroom::vroom_write(race_out, "standard/data_race_ethnicity.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 5. County (ED all-drug only)
  # ---------------------------------------------------------------------------
  county <- read_sheet("County Counts & Rates")
  check_values(county$count_alldrug, "County count_alldrug")
  check_values(county$rate_alldrug, "County rate_alldrug")
  if (!all(county$dataset == "ED")) stop("dose_dis: non-ED rows in County Counts & Rates.")
  if (!all(county$type %in% c("1 year", "5 year"))) stop("dose_dis: unexpected county rate type.")
  if (any(!grepl("^[0-9]{5}$", county$fips))) stop("dose_dis: malformed county FIPS code(s).")

  county_long <- county %>%
    mutate(
      geography = fips,
      # 5-year rows ("2020-2024") are dated at the end of the period
      time = sprintf("%s-12-31", sub("^.*-", "", year)),
      suffix = if_else(type == "5 year", "_5yr", "")
    ) %>%
    select(geography, time, suffix, count_alldrug, rate_alldrug) %>%
    pivot_longer(c(count_alldrug, rate_alldrug), names_to = "measure", values_to = "raw") %>%
    mutate(
      suppressed = as.integer(raw %in% SUPPRESSED_MARKER),
      value = to_num(ifelse(suppressed == 1, NA, raw)),
      setting = "ed",
      name = paste0("dose_ed_", measure, suffix)
    )

  county_out <- widen(county_long, c("geography", "time")) %>%
    arrange(geography, time)
  vroom::vroom_write(county_out, "standard/data_county.csv.gz", delim = ",")

  # ---------------------------------------------------------------------------
  # 6. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
