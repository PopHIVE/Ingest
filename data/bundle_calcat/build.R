# =============================================================================
# Bundle: CalCAT
#
# California model results from CDPH CalCAT as long parquet files keyed by
# geography + time + model + measure. Values are the ones in the calcat
# standard files. Nothing is filtered, rescaled or smoothed.
#
# Source: calcat/standard/
#   data_rt.csv.gz                 COVID-19 R-effective by model (daily)
#   data_forecast.csv.gz           hospital forecasts by model and lead,
#                                  California and counties
#   data_forecast_substate.csv.gz  the same for the six public health regions
#   data_variants.csv.gz           COVID-19 variant proportions by model
#
# Outputs, one file per geography level:
#   dist/calcat_rt_{state,county}.parquet
#   dist/calcat_hosp_admissions_forecast_{state,county,substate}.parquet
#       weekly totals, weeks ending Saturday
#   dist/calcat_hosp_census_forecast_{state,county,substate}.parquet
#       hospital and ICU census on a single day
#   dist/calcat_variants_state.parquet
#
# Admissions and census are in separate files because one is a weekly total
# and the other a level on one day.
# =============================================================================

library(dplyr)
library(tidyr)

SOURCE <- "CDPH CalCAT"
DATE_COLS <- c("time", "archive_date", "forecast_issued")

# vroom reads a column that is empty in its first rows as logical and turns the
# values further down into NA, so every type is set from the column name.
# forecast_lead stays text: it identifies a row, it is not a value.
read_std <- function(path) {
  cols <- names(vroom::vroom(path, n_max = 0, show_col_types = FALSE))
  type <- case_when(
    grepl("^calcat_", cols) ~ "d",
    cols %in% DATE_COLS ~ "D",
    cols == "projection_flag" ~ "i",
    TRUE ~ "c"
  )
  vroom::vroom(
    path,
    col_types = paste(type, collapse = ""),
    altrep = FALSE,
    show_col_types = FALSE
  )
}

# One row per measure. Each calcat_ column becomes a measure, and its _lcl and
# _ucl columns become value_lcl and value_ucl on the same row.
to_long <- function(d) {
  cols <- grep("^calcat_", names(d), value = TRUE)
  is_bound <- grepl("_(lcl|ucl)$", cols)
  part <- ifelse(is_bound, sub("^.*_(lcl|ucl)$", "value_\\1", cols), "value")
  names(d)[match(cols, names(d))] <- paste0(sub("_(lcl|ucl)$", "", cols), "__", part)
  long <- pivot_longer(
    d,
    contains("__"),
    names_to = c("measure", ".value"),
    names_sep = "__"
  )
  if (any(is_bound)) {
    lone <- is.na(long$value) & (!is.na(long$value_lcl) | !is.na(long$value_ucl))
    if (any(lone)) stop(sum(lone), " rows have a bound and no point estimate")
  }
  long %>%
    filter(!is.na(value)) %>%
    mutate(source = SOURCE)
}

all_fips <- vroom::vroom(
  "../../resources/all_fips.csv.gz",
  col_types = vroom::cols(.default = vroom::col_character()),
  show_col_types = FALSE
)

# CDPH's public health regions have no FIPS code. calcat/ingest.R gives them
# codes that start with ca_phr_.
geo_level <- function(g) {
  case_when(
    g %in% all_fips$geography & nchar(g) == 2 ~ "state",
    g %in% all_fips$geography & nchar(g) == 5 ~ "county",
    grepl("^ca_phr_", g) ~ "substate"
  )
}

# vroom attaches `spec`/`problems` attributes that get serialised into the
# parquet, which makes two builds of identical data differ byte for byte
write_dist <- function(d, file, keys) {
  if (nrow(d) == 0) stop(file, ": no rows")
  if (anyDuplicated(d[keys])) {
    stop(file, ": duplicate rows on ", paste(keys, collapse = ", "))
  }
  d <- as.data.frame(arrange(d, across(all_of(keys))))
  attr(d, "spec") <- NULL
  attr(d, "problems") <- NULL
  arrow::write_parquet(d, file.path("dist", file))
  message(sprintf(
    "  %-52s %7d rows, %s to %s",
    file, nrow(d), min(d$time), max(d$time)
  ))
}

# Writes <stem>_<level>.parquet for each geography level. A geography of any
# other level stops the build, so rows cannot be left out without notice.
write_levels <- function(d, stem, levels, keys, cols) {
  level <- geo_level(d$geography)
  other <- is.na(level) | !level %in% levels
  if (any(other)) {
    stop(
      stem, ": unexpected geography ",
      paste(utils::head(unique(d$geography[other]), 10), collapse = ", ")
    )
  }
  for (l in levels) {
    d[level == l, ] %>%
      select(all_of(cols)) %>%
      write_dist(paste0(stem, "_", l, ".parquet"), keys)
  }
}

message("bundle_calcat:")

# -----------------------------------------------------------------------------
# 1. R-effective
# -----------------------------------------------------------------------------
rt <- to_long(read_std("../calcat/standard/data_rt.csv.gz"))

write_levels(
  rt, "calcat_rt", c("state", "county"),
  keys = c("geography", "time", "virus", "model", "measure"),
  cols = c(
    "geography", "time", "source", "virus", "model", "measure", "value",
    "projection_flag", "archive_date"
  )
)

# -----------------------------------------------------------------------------
# 2. Hospital forecasts
# -----------------------------------------------------------------------------
forecast <- bind_rows(
  to_long(read_std("../calcat/standard/data_forecast.csv.gz")),
  to_long(read_std("../calcat/standard/data_forecast_substate.csv.gz"))
)

is_admissions <- grepl("admissions", forecast$measure)
is_census <- grepl("census", forecast$measure)
if (any(!is_admissions & !is_census)) {
  stop(
    "forecast: measures that are neither admissions nor census: ",
    paste(unique(forecast$measure[!is_admissions & !is_census]), collapse = ", ")
  )
}

forecast_keys <- c("geography", "time", "virus", "model", "forecast_lead", "measure")
forecast_cols <- c(
  "geography", "time", "source", "virus", "model", "forecast_lead",
  "forecast_issued", "measure", "value", "value_lcl", "value_ucl"
)
region_cols <- append(forecast_cols, c("geography_name", "state_fips"), after = 1)

write_forecast <- function(d, stem) {
  region <- geo_level(d$geography) %in% "substate"
  write_levels(d[!region, ], stem, c("state", "county"), forecast_keys, forecast_cols)
  write_levels(d[region, ], stem, "substate", forecast_keys, region_cols)
}

write_forecast(forecast[is_admissions, ], "calcat_hosp_admissions_forecast")
write_forecast(forecast[is_census, ], "calcat_hosp_census_forecast")

# -----------------------------------------------------------------------------
# 3. Variant proportions
# -----------------------------------------------------------------------------
variants <- to_long(read_std("../calcat/standard/data_variants.csv.gz"))

write_levels(
  variants, "calcat_variants", "state",
  keys = c("geography", "time", "model", "variant", "measure"),
  cols = c(
    "geography", "time", "source", "model", "variant", "measure", "value",
    "value_lcl", "value_ucl", "archive_date"
  )
)
