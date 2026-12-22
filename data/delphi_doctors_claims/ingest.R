# =============================================================================
# Delphi Doctor Visits (outpatient claims) Data Ingestion
# Source: CMU Delphi cast API (v5), claims_outpatient
#   https://delphi.cmu.edu/epidata/v5/
# =============================================================================

library(epidatr) # requires >= 1.3.0 for the cast (v5) endpoints
library(tidyverse)

process <- dcf::dcf_process_record()

# claims_outpatient daily values are already moving averages: the national series
# has no weekday profile (means are ~0.20-0.205 across all seven days) and a
# lag-1 autocorrelation of 0.998, so the week-ending Saturday value is already
# a smoothed weekly figure and is taken as-is rather than re-averaged.
select_signals <- c(
  delphi_doc_covid_smooth = "claims_outpatient_ov_pct_claims_covid"
)

end.date <- lubridate::floor_date(Sys.Date(), 'week') - 1 #most recent saturday

# Stops the pull when the API asks for a long wait before a retry. epidatr
# retries a rate-limited or unavailable request and waits as long as the
# server's Retry-After header says. On 2026-12-18 this source ran for exactly
# two hours before failing, which matches two one-hour waits, and the scheduled
# build came close to GitHub's six-hour job limit. httr2 signals each wait
# before it starts, so the wait is refused there.
# The signal (condition class "httr2_retry") is not part of httr2's documented
# interface; it was checked on httr2 1.2.1. If a later version drops it, this
# guard does nothing, so test it again when httr2 is upgraded.
max_retry_wait <- 120 # seconds
stop_on_long_wait <- function(expr) {
  withCallingHandlers(
    expr,
    httr2_retry = function(cnd) {
      if (isTRUE(cnd$delay > max_retry_wait)) {
        stop(
          "the Delphi API asked to wait ", round(cnd$delay), " seconds before a retry; ",
          "stopping instead of waiting more than ", max_retry_wait, " seconds",
          call. = FALSE
        )
      }
    }
  )
}
# The metadata is a small response, so an API that is not answering fails here
# in two minutes instead of epidatr's default of fifteen
meta_fetch_args <- epidatr::fetch_args_list(timeout_seconds = 120)

# Recorded for provenance only. This is NOT a usable change signal: on
# 2026-08-19 the metadata reported a latest report_time of 2026-08-14 while the
# snapshot served 26,729 rows stamped as late as 2026-08-17, so gating on it
# silently skips backfills. The pull itself is the only reliable signal.
# epidatr >= 1.4.0 returns the metadata without a source-name wrapper; older
# versions nested it under the source name, so accept both
delphi_meta <- stop_on_long_wait(
  epidatr::epidata_meta(source = "claims_outpatient", fetch_args = meta_fetch_args)
)
delphi_maxdate <- delphi_meta$report_time_range$latest
if (is.null(delphi_maxdate)) {
  delphi_maxdate <- delphi_meta$claims_outpatient$report_time_range$latest
}
if (is.null(delphi_maxdate)) {
  warning("could not read the latest report_time from the claims_outpatient metadata")
}

# epidatr joins multiple signals into one comma-separated parameter, which the
# cast API matches to nothing, so each signal/geography is requested on its own
all <- tidyr::expand_grid(
  signal = unname(select_signals),
  geo_type = c("nation", "state", "county")
) %>%
  purrr::pmap(function(signal, geo_type) {
    stop_on_long_wait(epidatr::epidata_snapshot(
      source = "claims_outpatient",
      signals = signal,
      geo_type = geo_type
    ))
  }) %>%
  bind_rows() %>%
  # the API returns counties in a different order on every call, which changes
  # the compressed bytes and makes the file look modified when it is not;
  # fill_method and report_time break ties between the variants of one value
  arrange(signal, geo_type, geo_value, reference_time, fill_method, report_time)

# snapshot() returns the latest report_time of each geography/date, so rows
# are not filtered on report_time: keeping only the newest batch dropped every
# geography/week not revised in that batch. Only week-ending Saturdays are
# used downstream, so only they are kept to limit the raw file size.
all %>%
  filter(lubridate::wday(reference_time, week_start = 7) == 7) %>%
  group_by(signal, geo_type, geo_value, reference_time, fill_method) %>%
  slice_max(report_time, n = 1, with_ties = FALSE) %>%
  ungroup() %>%
  arrange(signal, geo_type, geo_value, reference_time, fill_method, report_time) %>%
  vroom::vroom_write(., "raw/data.csv.xz", ",")


# check raw state
raw_state <- as.list(tools::md5sum(list.files(
  "raw",
  "^data\\.csv\\.xz$",
  recursive = TRUE,
  full.names = TRUE
)))

#process raw if state has changed
if (!identical(process$raw_state, raw_state)) {

all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

# covers 'us' -> "00" as well as the 50 states + DC
state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(geography, state)

  # raw/data.csv.xz is the current snapshot (latest value of every
  # geography/Saturday). The archived per-year pulls (raw/data_YYYY.csv.xz,
  # through 2026-10-07) also hold the old unlabeled series; where they overlap
  # the snapshot, the newest report_time wins (slice_max below).
  # Saturdays are kept at read time to keep the combined table small.
  raw_files <- list.files("raw", "^data(_[0-9]{4})?\\.csv\\.xz$", full.names = TRUE)
  data <- lapply(raw_files, function(f) {
      vroom::vroom(
        f,
        col_types = vroom::cols(geo_value = "c", fill_method = "c"),
        show_col_types = FALSE
      ) %>%
        filter(lubridate::wday(reference_time, week_start = 7) == 7)
    }) %>%
    bind_rows() %>%
    mutate(state = toupper(geo_value)) %>%
    left_join(state_fips_lookup, by = "state") %>%
    mutate(
      geography = if_else(geo_type == "county", geo_value, geography),
      time = reference_time
    ) %>%
    # claims_outpatient county rows occasionally carry the literal string "NA"
    # as their geo_value (read as a missing geo_value/geography here), which
    # is not a real FIPS code and must be dropped rather than kept as a row
    filter(!is.na(geography)) %>%
    # the already-smoothed value reported on each week-ending Saturday
    filter(lubridate::wday(time, week_start = 7) == 7, time <= end.date) %>%
    # keep the Saturday report of each variant: the pull now returns the old
    # unlabeled series (fill_method NA, published through 2026-09-30) alongside
    # labeled variants ("source" = no imputation, "zero" = nulls filled with
    # zero). Keeping them apart, and only the latest report_time within each,
    # leaves one value per geography/week/variant.
    select(geography, time, signal, fill_method, report_time, value) %>%
    mutate(
      fill_method = coalesce(as.character(fill_method), "unlabeled"),
      signal = names(select_signals)[match(signal, select_signals)]
    ) %>%
    group_by(geography, time, signal, fill_method) %>%
    slice_max(report_time, n = 1, with_ties = FALSE) %>%
    ungroup()

  labeled <- data %>% filter(fill_method != "unlabeled")
  unlabeled <- data %>% filter(fill_method == "unlabeled")

  # a geography/week with more than one labeled variant would need an explicit
  # rule for which to show; fail loudly instead of guessing or dropping one
  ambiguous <- labeled %>% count(geography, time, signal) %>% filter(n > 1)
  if (nrow(ambiguous) > 0) {
    stop(
      nrow(ambiguous), " geography/week/signal rows have more than one labeled ",
      "fill_method variant (", paste(unique(labeled$fill_method), collapse = ", "),
      "); decide which variant to publish before processing"
    )
  }

  # value = the labeled variant when there is one, else the unlabeled value, so
  # no week loses its value
  combined <- full_join(
    labeled %>% select(geography, time, signal, fill_method, value_labeled = value),
    unlabeled %>% select(geography, time, signal, value_unlabeled = value),
    by = c("geography", "time", "signal")
  ) %>%
    mutate(
      value = coalesce(value_labeled, value_unlabeled),
      fill_method = coalesce(fill_method, "unlabeled")
    )

  stopifnot(!anyDuplicated(combined[c("geography", "time", "signal")]))

  # The "zero" variant fills missing values with 0, and state and national rows
  # come only from it, so a 0 there may be a missing value rather than an
  # observed zero. <signal>_zero_filled = 1 marks those cells.
  data_main <- combined %>%
    mutate(zero_filled = if_else(is.na(value), NA_integer_,
                                 as.integer(fill_method == "zero" & value == 0))) %>%
    pivot_wider(
      names_from = signal,
      values_from = c(value, zero_filled),
      names_glue = "{signal}_{.value}",
      id_cols = c(geography, time)
    ) %>%
    rename_with(~ sub("_value$", "", .x), ends_with("_value")) %>%
    arrange(time, geography)

  if (any(vapply(data_main, is.list, logical(1)))) {
    stop("list column in standard output: duplicate rows reached pivot_wider")
  }

  # a published column with no values at all means the pull changed shape again
  # (this is how the 2026-10-02 blank output went unnoticed); fail the build
  empty_cols <- names(select_signals)[
    vapply(data_main[names(select_signals)], function(x) all(is.na(x)), logical(1))
  ]
  if (length(empty_cols) > 0) {
    stop("no values in standard output for: ", paste(empty_cols, collapse = ", "))
  }

  vroom::vroom_write(data_main, "standard/data.csv.gz", ",")

  # record processed raw state
  process$raw_state <- raw_state
  process$delphi_maxdate <- delphi_maxdate
  dcf::dcf_process_record(updated = process)


}

#to edit API key:
#library("usethis")
#edit_r_environ()
##add
#DELPHI_EPIDATA_KEY="XXXXXXXXXX"
