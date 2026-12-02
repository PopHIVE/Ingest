# =============================================================================
# CDPH CalCAT Nowcasts and Forecasts Data Ingestion
# Source: https://data.chhs.ca.gov/dataset/calcat
#         "CDPH-CalCAT Modeling Nowcasts and Forecasts for COVID-19 and
#          Influenza" (California Department of Public Health)
#
# Three tables with the same nine columns, updated every Friday:
#   - COVID-19 R-effective nowcasts (state and counties, daily)
#   - COVID-19 and influenza hospital forecasts (state, public health regions
#     and Santa Cruz County, about three weeks ahead)
#   - COVID-19 variant proportions (state, observed and nowcast)
#
# CDPH serves only the latest week, so each week has to be captured before the
# next one replaces it. Every run saves the rows it has not seen before to
# raw/, one file per release date, and the standard files are rebuilt from all
# of them.
#
# CDPH also publishes two archives, for 2020-2023 and for 2024. They are read
# once into the _archive standard files (section 4), which are not rebuilt by
# the weekly run.
#
# Dates are kept as published. Hospital census, ICU census, R-effective and
# variant values are for a single day. Only hospital admissions are weekly
# totals, dated on the Saturday that ends the week.
# =============================================================================

library(dplyr)
library(tidyr)

process <- dcf::dcf_process_record()

portal <- "https://data.chhs.ca.gov"
resources <- c(
  forecast = "00ec4df7-e963-4f37-af54-ecb1a4992c9e",
  nowcast  = "c9baa54f-6ad1-4e7e-a3ae-2a6154d87672",
  variants = "7a2aed45-2f48-46a6-bb0b-75bab0d74ab7"
)
raw_cols <- c(
  "disease", "location_level", "location", "target_date", "target",
  "model", "value", "quantile", "archivedt"
)
# raw files are named by release date, e.g. raw/2026-11-27.csv.xz
raw_pattern <- "^[0-9]{4}-[0-9]{2}-[0-9]{2}\\.csv\\.xz$"

# Set to a folder holding forecast.csv, nowcast.csv and variants.csv to read
# local copies instead of the portal.
source_dir <- Sys.getenv("CALCAT_SOURCE_DIR")

failures <- character(0)
fail <- function(...) failures <<- c(failures, paste0(...))

read_chr <- function(path) {
  vroom::vroom(
    path,
    delim = ",",
    col_types = vroom::cols(.default = vroom::col_character()),
    na = character(),
    altrep = FALSE,
    show_col_types = FALSE,
    progress = FALSE
  )
}

# The portal writes dates as 2026-12-12, 2026-12-12T00:00:00 or 12/14/2026
# depending on the table and the endpoint.
parse_date <- function(x) {
  x <- trimws(x)
  out <- as.Date(substr(x, 1, 10), format = "%Y-%m-%d")
  slash <- is.na(out) & grepl("^[0-9]{1,2}/[0-9]{1,2}/[0-9]{4}", x)
  out[slash] <- as.Date(sub(" .*$", "", x[slash]), format = "%m/%d/%Y")
  out
}

# Put a downloaded table in one form so the same row always compares equal:
# ISO dates and values without float noise (0.98999999999999999 -> 0.99).
# Anything that does not parse is kept as published.
read_table <- function(path) {
  d <- tryCatch(suppressWarnings(read_chr(path)), error = function(e) NULL)
  # an error page or a status page has none of these columns
  if (is.null(d) || !all(raw_cols %in% names(d))) return(NULL)
  d <- as.data.frame(d[raw_cols], stringsAsFactors = FALSE)
  d[] <- lapply(d, function(x) {
    x <- trimws(x)
    x[is.na(x)] <- ""
    x
  })
  for (col in c("target_date", "archivedt")) {
    iso <- parse_date(d[[col]])
    d[[col]] <- ifelse(is.na(iso), d[[col]], format(iso, "%Y-%m-%d"))
  }
  num <- suppressWarnings(as.numeric(d$value))
  d$value <- ifelse(is.na(num), d$value, as.character(round(num, 6)))
  distinct(tibble::as_tibble(d))
}

read_store <- function() {
  files <- sort(list.files("raw", raw_pattern, full.names = TRUE))
  if (!length(files)) return(NULL)
  bind_rows(lapply(files, read_chr))
}

# R-effective and hospital rows are recognised by their target. Variant rows
# carry the variant name as the target, so they are recognised by their model.
target_key <- function(x) tolower(gsub("[_ ]+", " ", trimws(x)))
hospital_targets <- c(
  "hospital admits"     = "hosp_admissions",
  "hospital admissions" = "hosp_admissions",
  "hospital census"     = "hosp_census",
  "icu"                 = "icu_census",
  "icu census"          = "icu_census"
)
variant_models <- c(
  "Observed", "Terra - Multinomial Spline", "Terra - Logistic Proportion",
  "Ensemble Mean"
)
route_rows <- function(d) {
  key <- target_key(d$target)
  case_when(
    key == "r-effective" ~ "rt",
    key %in% names(hospital_targets) ~ "forecast",
    d$model %in% variant_models ~ "variants",
    TRUE ~ NA_character_
  )
}

# --- 1. Download this week's tables -----------------------------------------
# Each table has a file link and a datastore copy. Both are read when they
# answer, so one failing or lagging does not cost the week. A redirect to an
# error or status page is skipped by read_table().
fetch_table <- function(name, id) {
  if (nzchar(source_dir)) {
    f <- file.path(source_dir, paste0(name, ".csv"))
    m <- file.path(source_dir, paste0(name, "_resource_show.json"))
    meta <- if (file.exists(m)) {
      tryCatch(jsonlite::fromJSON(m)$result, error = function(e) NULL)
    }
    return(list(
      data = if (file.exists(f)) read_table(f),
      modified = meta$last_modified
    ))
  }
  meta <- tryCatch(
    jsonlite::fromJSON(
      paste0(portal, "/api/3/action/resource_show?id=", id)
    )$result,
    error = function(e) NULL
  )
  urls <- c(meta$url, paste0(portal, "/datastore/dump/", id, "?bom=True"))
  parts <- lapply(urls, function(u) {
    for (attempt in 1:3) {
      tmp <- tempfile(fileext = ".csv")
      ok <- tryCatch(
        suppressWarnings(
          utils::download.file(u, tmp, mode = "wb", quiet = TRUE) == 0
        ),
        error = function(e) FALSE
      )
      d <- if (ok) read_table(tmp)
      unlink(tmp)
      if (!is.null(d)) return(d)
      Sys.sleep(5)
    }
    NULL
  })
  parts <- parts[!vapply(parts, is.null, logical(1))]
  list(
    data = if (length(parts)) distinct(bind_rows(parts)),
    modified = meta$last_modified
  )
}

fetched <- lapply(names(resources), function(n) fetch_table(n, resources[[n]]))
names(fetched) <- names(resources)

for (n in names(fetched)) {
  if (is.null(fetched[[n]]$data)) {
    fail("could not download the ", n, " table")
  } else if (nrow(fetched[[n]]$data) == 0) {
    fail("the ", n, " table came back empty")
  }
}

download <- bind_rows(lapply(names(fetched), function(n) {
  d <- fetched[[n]]$data
  if (!is.null(d) && nrow(d) > 0) mutate(d, resource = n)
}))

# CDPH has loaded the wrong table into a resource before. The rows are kept
# either way, but a week with one kind of row missing is reported.
if (nrow(download) > 0) {
  seen <- unique(route_rows(download))
  for (tab in setdiff(c("rt", "forecast", "variants"), seen)) {
    fail("this week's download has no ", tab, " rows")
  }
}

# --- 2. Save rows not seen before --------------------------------------------
modified <- unlist(lapply(fetched, function(x) x$modified))
modified <- substr(modified, 1, 10)
modified <- modified[grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", modified)]

if (nrow(download) > 0) {
  store <- read_store()
  new_rows <- distinct(download, across(all_of(raw_cols)), .keep_all = TRUE)
  if (!is.null(store)) new_rows <- anti_join(new_rows, store, by = raw_cols)

  # A table that turns cumulative again adds tens of thousands of rows. Far
  # more than that in one run is more likely a mistake.
  if (nrow(new_rows) > 2e6 && Sys.getenv("CALCAT_ALLOW_BULK") != "1") {
    stop(
      "calcat: ", nrow(new_rows), " new rows in one run. Check the download, ",
      "then set CALCAT_ALLOW_BULK=1 to accept them."
    )
  }

  if (nrow(new_rows) > 0) {
    release <- if (length(modified)) max(modified) else format(Sys.Date(), "%Y-%m-%d")
    raw_file <- file.path("raw", paste0(release, ".csv.xz"))
    new_rows <- new_rows %>%
      mutate(captured = format(Sys.time(), "%Y-%m-%dT%H:%M:%SZ", tz = "UTC")) %>%
      select(resource, all_of(raw_cols), captured)
    # rows that arrive later for the same release join that release's file
    out <- if (file.exists(raw_file)) bind_rows(read_chr(raw_file), new_rows) else new_rows
    out <- arrange(
      out, resource, archivedt, disease, target, model, location, target_date,
      quantile, captured
    )

    # written outside raw/ first so a failed write leaves nothing behind
    tmp <- tempfile(fileext = ".csv.xz")
    vroom::vroom_write(out, tmp, delim = ",")
    if (nrow(read_chr(tmp)) != nrow(out)) {
      stop("calcat: the new raw file did not read back with the same rows")
    }
    if (!file.copy(tmp, raw_file, overwrite = TRUE)) {
      stop("calcat: could not write ", raw_file)
    }
    unlink(tmp)
    message("calcat: saved ", nrow(new_rows), " new rows to ", raw_file)
  }
}

# CDPH's own update date, read by scripts/build_data_table.R for the
# "Latest Issue" column. Written on every run that reaches the portal.
if (length(modified)) {
  writeLines(
    jsonlite::toJSON(list(rowsUpdatedAt = max(modified)), auto_unbox = TRUE),
    "raw/latest_update.json"
  )
}

raw_state <- as.list(tools::md5sum(
  sort(list.files("raw", raw_pattern, full.names = TRUE))
))

# --- 3. Standard files -------------------------------------------------------
check_unique <- function(d, keys, label) {
  n_dup <- sum(duplicated(d[keys]))
  if (n_dup > 0) {
    stop(label, ": ", n_dup, " duplicate rows on ", paste(keys, collapse = ", "))
  }
  d
}

# Refuses an empty file, duplicate keys, or a file that has lost rows it had
# before (set CALCAT_ALLOW_SHRINK=1 after checking why).
write_standard <- function(d, file, keys) {
  if (nrow(d) == 0) stop(file, ": no rows")
  check_unique(d, keys, file)
  path <- file.path("standard", file)
  if (file.exists(path) && Sys.getenv("CALCAT_ALLOW_SHRINK") != "1") {
    old <- vroom::vroom(
      path,
      delim = ",",
      col_types = vroom::cols(.default = vroom::col_character()),
      altrep = FALSE,
      show_col_types = FALSE,
      progress = FALSE
    )
    new_keys <- d[keys] %>% mutate(across(everything(), as.character))
    lost <- nrow(anti_join(old[keys], new_keys, by = keys))
    if (lost > 0) stop(file, ": ", lost, " rows in the current file would be dropped")
  }
  vroom::vroom_write(d, path, delim = ",")
}

all_fips <- vroom::vroom(
  "../../resources/all_fips.csv.gz",
  col_types = vroom::cols(.default = vroom::col_character()),
  altrep = FALSE,
  show_col_types = FALSE
)
county_fips <- all_fips %>%
  filter(nchar(geography) == 5, state == "CA") %>%
  mutate(location = sub(" County$", "", geography_name))
county_fips <- setNames(county_fips$geography, county_fips$location)

# CDPH's six public health regions have no FIPS code. They get a code of their
# own and go in the _substate files.
phr <- c(
  "Bay Area"                  = "ca_phr_bay_area",
  "Central California"        = "ca_phr_central_california",
  "Greater Sierra-Sacramento" = "ca_phr_greater_sierra_sacramento",
  "Los Angeles"               = "ca_phr_los_angeles",
  "Rural North"               = "ca_phr_rural_north",
  "Southern California"       = "ca_phr_southern_california"
)
level_class <- c(
  "state"                          = "state",
  "county"                         = "county",
  "public health region"           = "phr",
  "region_public_health"           = "phr",
  # Other region systems CDPH has used. Their rows are left out of the
  # standard files, as are region rows in the R-effective and variant tables.
  "location health officer region" = "other_region",
  "local health officer region"    = "other_region",
  "influenza surveillance region"  = "other_region",
  "region"                         = "other_region"
)

# "Los Angeles" is both a county and a region, so the level decides. Region
# names have also been published under the "state" level with values that
# differ from the public health region rows, so those are not treated as
# public health regions. The state itself has been written as "CA".
add_geography <- function(d, label, regions = FALSE) {
  cls <- unname(level_class[tolower(d$location_level)])
  d$location[cls %in% "state" & d$location == "CA"] <- "California"
  cls[cls %in% "state" & d$location != "California"] <- "other_region"
  is_phr <- cls %in% "phr" & d$location %in% names(phr)
  if (!regions) cls[is_phr] <- "other_region"
  d$geography <- case_when(
    d$location == "California" ~ "06",
    is_phr & regions ~ unname(phr[d$location]),
    cls == "county" & d$location %in% names(county_fips) ~ unname(county_fips[d$location]),
    TRUE ~ NA_character_
  )
  other <- is.na(d$geography) & !is.na(cls) & cls == "other_region"
  if (any(other)) {
    message(
      label, ": left out ", sum(other), " region rows that have no place in ",
      "the standard files (",
      paste(sort(unique(d$location[other])), collapse = "; "), ")"
    )
  }
  unknown <- is.na(d$geography) & !other
  if (any(unknown)) {
    stop(
      label, ": no geography for ",
      paste(sort(unique(paste0(d$location_level[unknown], " / ", d$location[unknown]))), collapse = "; ")
    )
  }
  d[!other, ]
}

virus_of <- function(disease, label) {
  out <- c("COVID-19" = "covid", "Influenza" = "influenza")[disease]
  if (anyNA(out)) {
    stop(label, ": unknown disease ", paste(unique(disease[is.na(out)]), collapse = ", "))
  }
  unname(out)
}

quantile_of <- function(q, label) {
  out <- c(
    "pointEstimate" = "point", "0.025" = "lcl", "0.975" = "ucl"
  )[ifelse(q == "", "pointEstimate", q)]
  if (anyNA(out)) {
    stop(label, ": unknown quantile ", paste(unique(q[is.na(out)]), collapse = ", "))
  }
  unname(out)
}

# Typed copy of one table's rows. Where the same row was captured more than
# once with different values, the most recent capture is kept.
prepare <- function(d, label) {
  d <- d %>%
    mutate(
      time    = parse_date(target_date),
      archive = parse_date(archivedt),
      value   = suppressWarnings(as.numeric(value)),
      model   = if_else(model == "", "unspecified", model)
    )
  bad <- is.na(d$time) | is.na(d$archive) | is.na(d$value)
  if (any(bad)) stop(label, ": ", sum(bad), " rows with an unreadable date or value")
  if (n_distinct(d$captured) == 1) return(d)
  row_key <- raw_cols[raw_cols != "value"]
  latest <- d %>%
    arrange(desc(captured)) %>%
    distinct(across(all_of(row_key)), .keep_all = TRUE) %>%
    select(all_of(c(row_key, "captured")))
  semi_join(d, latest, by = c(row_key, "captured"))
}

# CDPH has published the same estimate twice in one release, sometimes with
# two different values. Exact repeats are dropped. Two values for one estimate
# stop the table, since there is no way to tell which is right.
one_value_per_cell <- function(long, keys, issued, label) {
  long <- distinct(long, across(all_of(c(keys, "name", "value"))), .keep_all = TRUE)
  dup <- duplicated(long[c(keys, "name")])
  if (any(dup)) {
    stop(
      label, ": ", sum(dup), " estimates were published with two different ",
      "values (archive dates ",
      paste(utils::head(sort(unique(format(long[[issued]][dup]))), 20), collapse = ", "),
      "; models ",
      paste(utils::head(sort(unique(long$model[dup])), 20), collapse = ", "), ")"
    )
  }
  long
}

# R-effective: the most recent estimate for each day.
build_rt <- function(d, file, label = "rt") {
  d <- prepare(d, label)
  if (any(quantile_of(d$quantile, label) != "point")) {
    stop(label, ": quantiles other than the point estimate are now published")
  }
  d <- add_geography(d, label)
  d$virus <- virus_of(d$disease, label)
  if (any(d$value < 0 | d$value > 20)) stop(label, ": values outside 0 to 20")
  keys <- c("geography", "time", "virus", "model")
  d %>%
    transmute(
      geography, time, virus, model, archive_date = archive,
      name = "calcat_rt", value
    ) %>%
    one_value_per_cell(c(keys, "archive_date"), "archive_date", label) %>%
    arrange(desc(archive_date)) %>%
    distinct(across(all_of(keys)), .keep_all = TRUE) %>%
    transmute(
      geography, time, virus, model,
      calcat_rt = value,
      # dated after the estimate was made, so a model projection
      projection_flag = as.integer(time > archive_date),
      archive_date
    ) %>%
    arrange(geography, model, time) %>%
    write_standard(file, keys)
}

# Hospital forecasts: one row for each date and each forecast of it. State and
# county rows go to `file`, public health regions to `file_substate`.
build_forecast <- function(d, file, file_substate, saturday = TRUE, label = "forecast") {
  d <- prepare(d, label)
  d$q <- quantile_of(d$quantile, label)
  d$measure <- unname(hospital_targets[target_key(d$target)])
  if (anyNA(d$measure)) {
    stop(label, ": unknown target ", paste(unique(d$target[is.na(d$measure)]), collapse = ", "))
  }
  d <- add_geography(d, label, regions = TRUE)
  d$virus <- virus_of(d$disease, label)
  if (any(d$value < 0)) stop(label, ": negative values")

  # admissions are weekly totals for weeks ending on Saturday
  off_week <- d$measure == "hosp_admissions" & format(d$time, "%u") != "6"
  if (saturday && any(off_week)) {
    stop(label, ": ", sum(off_week), " admissions rows are not dated on a Saturday")
  }

  keys <- c("geography", "time", "virus", "model", "forecast_issued")
  long <- d %>%
    transmute(
      geography, time, virus, model, forecast_issued = archive,
      name = paste0(
        "calcat_", measure, c(point = "", lcl = "_lcl", ucl = "_ucl")[q]
      ),
      value
    )
  long <- one_value_per_cell(long, keys, "forecast_issued", label)
  measures <- unique(unname(hospital_targets))
  value_cols <- paste0(
    "calcat_",
    rep(measures, each = 3),
    rep(c("", "_lcl", "_ucl"), times = length(measures))
  )
  wide <- pivot_wider(long, names_from = name, values_from = value)
  wide[setdiff(value_cols, names(wide))] <- NA_real_
  wide <- wide %>%
    select(all_of(c(keys, value_cols))) %>%
    arrange(geography, virus, model, forecast_issued, time)

  is_region <- wide$geography %in% phr
  write_standard(wide[!is_region, ], file, keys)
  if (any(is_region)) {
    wide[is_region, ] %>%
      mutate(
        geography_name = names(phr)[match(geography, phr)],
        state_fips = "06",
        .after = geography
      ) %>%
      write_standard(file_substate, keys)
  }
}

# Variant proportions: the most recent set of estimates for each day.
build_variants <- function(d, file, label = "variants") {
  d <- prepare(d, label)
  d$q <- quantile_of(d$quantile, label)
  d <- add_geography(d, label)
  if (any(unique(d$disease) != "COVID-19")) stop(label, ": diseases other than COVID-19")
  if (any(d$value < -1e-9 | d$value > 1 + 1e-9)) stop(label, ": proportions outside 0 to 1")

  # The list of variants changes from week to week, so the whole set from the
  # latest archive date is taken for a day, not variant by variant.
  keys <- c("geography", "time", "variant", "model")
  long <- d %>%
    group_by(geography, time, model) %>%
    filter(archive == max(archive)) %>%
    ungroup() %>%
    transmute(
      geography, time, variant = target, model, archive_date = archive,
      name = paste0(
        "calcat_variant_proportion", c(point = "", lcl = "_lcl", ucl = "_ucl")[q]
      ),
      value
    )
  long <- one_value_per_cell(long, keys, "archive_date", label)
  value_cols <- paste0("calcat_variant_proportion", c("", "_lcl", "_ucl"))
  wide <- pivot_wider(long, names_from = name, values_from = value)
  wide[setdiff(value_cols, names(wide))] <- NA_real_
  wide %>%
    select(all_of(c(keys, value_cols)), archive_date) %>%
    arrange(geography, model, variant, time) %>%
    write_standard(file, keys)
}

# Rebuild the live files from everything in raw/ when raw/ has changed.
if (length(raw_state) > 0 && !identical(process$raw_state, raw_state)) {
  store <- read_store()
  store$table <- route_rows(store)
  if (anyNA(store$table)) {
    lost <- store[is.na(store$table), ]
    fail(
      sum(is.na(store$table)), " rows in raw/ are not R-effective, hospital or ",
      "variant rows (targets: ",
      paste(utils::head(unique(lost$target), 10), collapse = "; "), "; models: ",
      paste(utils::head(unique(lost$model), 10), collapse = "; "), ")"
    )
  }

  # Each table is built on its own so a problem in one does not hold back the
  # other two.
  for (tab in c("rt", "forecast", "variants")) {
    rows <- store[store$table %in% tab, ]
    if (!nrow(rows)) next
    tryCatch(
      switch(
        tab,
        rt = build_rt(rows, "data_rt.csv.gz"),
        forecast = build_forecast(
          rows, "data_forecast.csv.gz", "data_forecast_substate.csv.gz"
        ),
        variants = build_variants(rows, "data_variants.csv.gz")
      ),
      error = function(e) fail(conditionMessage(e))
    )
  }

  # Recorded only when everything built, so a failed table is retried on the
  # next run.
  if (!length(failures)) {
    process$raw_state <- raw_state
    dcf::dcf_process_record(updated = process)
  }
}

# --- 4. Archives for 2020-2023 and 2024 (run once, by hand) -------------------
# Runs only with CALCAT_SEED_ARCHIVE=1. The two zip files on the dataset page
# are taken from CALCAT_ARCHIVE_DIR if they are there, otherwise downloaded.
# The _archive files have the same columns as the live files:
#   - R-effective and variants: the most recent estimate for each day.
#   - Forecasts 2024: every forecast, as in the live file.
#   - Forecasts 2020-2023: only the last forecast archived for each date. With
#     all of them the file would be about 29 million rows.
if (Sys.getenv("CALCAT_SEED_ARCHIVE") == "1") {
  tryCatch({
    if (!requireNamespace("arrow", quietly = TRUE)) stop("the arrow package is needed")
    archive_dir <- Sys.getenv("CALCAT_ARCHIVE_DIR")
    archives <- list(
      a2020_2023 = list(id = "5839e97e-b9ae-44bf-9714-ca93c20faba5", pattern = "2020[-_]2023"),
      a2024      = list(id = "dc99c2b1-9e53-4b7a-8933-a8a262553a08", pattern = "archive[-_]2024")
    )

    # Returns the zip and the three files inside it. The 2020-2023 zip is
    # served with a .parquet extension, so files are matched by name only.
    open_archive <- function(a) {
      zip <- if (nzchar(archive_dir)) {
        list.files(archive_dir, a$pattern, full.names = TRUE)
      }
      zip <- zip[!dir.exists(zip)]
      if (!length(zip)) {
        url <- jsonlite::fromJSON(
          paste0(portal, "/api/3/action/resource_show?id=", a$id)
        )$result$url
        zip <- tempfile(fileext = ".zip")
        old <- options(timeout = 3600)
        on.exit(options(old), add = TRUE)
        utils::download.file(url, zip, mode = "wb", quiet = TRUE)
      }
      zip <- zip[1]
      out <- tempfile("calcat_archive_")
      files <- utils::unzip(zip, exdir = out)
      part <- function(p) {
        f <- files[grepl(p, basename(files))]
        if (length(f) != 1) stop("expected one ", p, " file in ", basename(zip))
        f
      }
      list(
        zip = zip,
        forecast = part("^forecasts"),
        nowcast = part("^nowcasts"),
        variants = part("^variant")
      )
    }

    # the nine raw columns as text, in the form read_table() gives
    as_raw <- function(d) {
      d %>%
        transmute(
          disease, location_level, location,
          target_date = format(as.Date(target_date), "%Y-%m-%d"),
          target, model,
          value = as.character(round(value, 6)),
          quantile,
          archivedt = format(as.Date(archivedt), "%Y-%m-%d")
        ) %>%
        mutate(across(everything(), function(x) if_else(is.na(x), "", x)))
    }

    # Rows from the last archive date of each estimate, picked inside arrow so
    # the full table is never loaded.
    latest_rows <- function(path, by) {
      ds <- arrow::open_dataset(path)
      last <- ds %>%
        group_by(across(all_of(by))) %>%
        summarise(archivedt = max(archivedt))
      ds %>%
        inner_join(last, by = c(by, "archivedt")) %>%
        collect() %>%
        as_raw()
    }

    old <- open_archive(archives$a2020_2023)
    y2024 <- open_archive(archives$a2024)
    place <- c("disease", "location_level", "location", "target_date")
    tag <- function(d) mutate(d, captured = "archive")

    # R-effective, 2020 to 2024
    bind_rows(
      latest_rows(old$nowcast, c(place, "target", "model", "quantile")),
      read_table(y2024$nowcast)
    ) %>%
      tag() %>%
      build_rt("data_rt_archive.csv.gz", label = "rt archive")

    # Forecasts 2020-2023: the whole set (point and bounds) from the last
    # archive date of each date, model and measure. Flu admissions forecast in
    # September and October 2022 are dated on Fridays and kept that way.
    latest_rows(old$forecast, c(place, "target", "model")) %>%
      tag() %>%
      build_forecast(
        "data_forecast_archive_2020_2023.csv.gz",
        "data_forecast_archive_2020_2023_substate.csv.gz",
        saturday = FALSE,
        label = "forecast archive 2020-2023"
      )

    # Forecasts 2024. Two models without a name gave different values for the
    # same dates and cannot be told apart, so rows without a model are dropped.
    fc <- read_table(y2024$forecast)
    unnamed <- fc$model == ""
    if (any(unnamed)) {
      message("forecast archive 2024: left out ", sum(unnamed), " rows without a model name")
    }
    fc[!unnamed, ] %>%
      tag() %>%
      build_forecast(
        "data_forecast_archive_2024.csv.gz",
        "data_forecast_archive_2024_substate.csv.gz",
        label = "forecast archive 2024"
      )

    # Variants, 2022 to 2024. One model reports growth, not a share of
    # variants (values above 1), so it is left out.
    not_share <- "Terra - Variant Simple Growth"
    va <- bind_rows(
      as_raw(arrow::read_parquet(old$variants)),
      read_table(y2024$variants)
    )
    if (any(va$model %in% not_share)) {
      message("variants archive: left out ", sum(va$model %in% not_share), " rows of ", not_share)
    }
    va[!va$model %in% not_share, ] %>%
      tag() %>%
      build_variants("data_variants_archive.csv.gz", label = "variants archive")

    written <- list.files("standard", "_archive.*\\.csv\\.gz$", full.names = TRUE)
    too_big <- written[file.size(written) > 20e6]
    if (length(too_big)) {
      stop("over 20 MB: ", paste(basename(too_big), collapse = ", "))
    }

    process$archive_state <- list(
      source = as.list(setNames(
        unname(tools::md5sum(c(old$zip, y2024$zip))),
        c("historical_archive_2020_2023", "historical_archive_2024")
      )),
      files = as.list(tools::md5sum(written))
    )
    dcf::dcf_process_record(updated = process)
  }, error = function(e) fail("archive: ", conditionMessage(e)))
}

if (length(failures)) {
  stop("calcat: ", paste(unique(failures), collapse = " | "))
}
