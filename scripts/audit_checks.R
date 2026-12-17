# =============================================================================
# Repo-wide integrity scan
# Reads every data/*/standard/*.csv.gz and data/bundle_*/dist/*.parquet and
# counts problems that do not depend on what the file measures. Read-only.
#
#   Rscript scripts/audit_checks.R            # print files with any count > 0
#   Rscript scripts/audit_checks.R out.csv    # also write the full table
#
# Save the table before a change and compare it afterwards. The counts are
# screening numbers: geo_other includes legitimate non-FIPS geographies (HHS
# regions, DMAs, ZIP3), and dup_rows uses a generic key (see key_cols below).
# ct_mixed is the number of years with rows on both Connecticut code sets, the
# old counties (09001-09015) and the planning regions (09110-09190).
# =============================================================================

suppressMessages({
  library(vroom)
  library(arrow)
})

if (!dir.exists("data")) stop("run from the repository root")
out_path <- commandArgs(trailingOnly = TRUE)[1]

geo_names <- c("geography", "fips")
time_names <- c("time", "date", "week_end", "year", "season")
pct_pattern <- "(^|_)(pct|percent)(_|$)"
bound_pattern <- "(_lcl|_ucl|_lower|_upper|_ci)"

num <- function(x) suppressWarnings(as.numeric(x))

# Generic row key: geography and time columns plus every column that is not
# numeric. Wide standard files and long dist files both reduce to their
# identifier columns under this rule, except where a value column holds text.
key_cols <- function(d, is_num) {
  keep <- names(d) %in% c(geo_names, time_names) | !is_num
  names(d)[keep & !grepl("^value", names(d))]
}

count_dups <- function(d, cols) {
  if (!length(cols) || !nrow(d)) return(0L)
  sum(duplicated(d[cols]) | duplicated(d[cols], fromLast = TRUE))
}

geo_counts <- function(g) {
  g <- as.character(g)
  c(geo_na = sum(is.na(g) | g %in% c("", "NA")),
    geo_other = sum(!is.na(g) & !g %in% c("", "NA") & !grepl("^([0-9]{2}|[0-9]{5})$", g)))
}

ct_mixed_years <- function(d, geo) {
  time <- intersect(time_names, names(d))
  if (!length(geo) || !length(time)) return(NA)
  g <- as.character(d[[geo[1]]])
  year <- substr(as.character(d[[time[1]]]), 1, 4)
  length(intersect(year[grepl("^090[01][0-9]$", g)], year[grepl("^091[1-9]0$", g)]))
}

scan_standard <- function(f) {
  txt <- vroom(f, col_types = cols(.default = "c"), show_col_types = FALSE,
               altrep = FALSE, progress = FALSE)
  guessed <- suppressWarnings(vroom(f, show_col_types = FALSE, altrep = FALSE,
                                    progress = FALSE))
  lost <- vapply(names(txt), function(cn) sum(!is.na(txt[[cn]])) - sum(!is.na(guessed[[cn]])), 0)
  to_logical <- vapply(names(txt), function(cn) {
    is.logical(guessed[[cn]]) && any(!is.na(txt[[cn]]))
  }, TRUE)

  vals <- lapply(txt, num)
  is_num <- vapply(names(txt), function(cn) {
    filled <- !is.na(txt[[cn]])
    any(filled) && all(!is.na(vals[[cn]][filled]) | txt[[cn]][filled] %in% c("NaN", "Inf", "-Inf"))
  }, TRUE)
  measures <- names(txt)[is_num & !names(txt) %in% c(geo_names, time_names)]
  pct <- measures[grepl(pct_pattern, measures) & !grepl(bound_pattern, measures)]

  geo <- intersect(geo_names, names(txt))
  g <- if (length(geo)) geo_counts(txt[[geo[1]]]) else c(geo_na = NA, geo_other = NA)
  time_bad <- if ("time" %in% names(txt)) {
    sum(!is.na(txt$time) & !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", txt$time))
  } else NA

  data.frame(
    file = f, rows = nrow(txt),
    geo_na = g[["geo_na"]], geo_other = g[["geo_other"]], geo_numeric = NA,
    time_bad = time_bad,
    nan_inf = sum(vapply(txt[measures], function(x) sum(x %in% c("NaN", "Inf", "-Inf")), 0)),
    negative = sum(vapply(vals[measures], function(x) sum(x < 0, na.rm = TRUE), 0)),
    pct_over_100 = sum(vapply(vals[pct], function(x) sum(is.finite(x) & x > 100.5), 0)),
    dup_rows = count_dups(txt, key_cols(txt, is_num)),
    guess_cells_lost = sum(lost[lost > 0]),
    guess_cols_logical = sum(to_logical),
    ct_mixed = ct_mixed_years(txt, geo)
  )
}

scan_dist <- function(f) {
  d <- as.data.frame(read_parquet(f))
  is_num <- vapply(d, is.numeric, TRUE)
  measures <- names(d)[is_num & !names(d) %in% c(geo_names, time_names)]
  pct <- measures[grepl(pct_pattern, measures) & !grepl(bound_pattern, measures)]

  geo <- intersect(geo_names, names(d))
  g <- if (length(geo)) geo_counts(d[[geo[1]]]) else c(geo_na = NA, geo_other = NA)
  time_bad <- if ("time" %in% names(d) && is.character(d$time)) {
    sum(!is.na(d$time) & !grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", d$time))
  } else NA

  data.frame(
    file = f, rows = nrow(d),
    geo_na = g[["geo_na"]], geo_other = g[["geo_other"]],
    geo_numeric = if (length(geo)) as.integer(is.numeric(d[[geo[1]]])) else NA,
    time_bad = time_bad,
    nan_inf = sum(vapply(d[measures], function(x) sum(is.nan(x) | is.infinite(x)), 0)),
    negative = sum(vapply(d[measures], function(x) sum(x < 0, na.rm = TRUE), 0)),
    pct_over_100 = sum(vapply(d[pct], function(x) sum(is.finite(x) & x > 100.5), 0)),
    dup_rows = count_dups(d, key_cols(d, is_num)),
    guess_cells_lost = NA, guess_cols_logical = NA,
    ct_mixed = ct_mixed_years(d, geo)
  )
}

scan <- function(files, fun) {
  do.call(rbind, lapply(files, function(f) {
    tryCatch(fun(f), error = function(e) {
      message("could not scan ", f, ": ", conditionMessage(e))
      NULL
    })
  }))
}

res <- rbind(
  scan(sort(Sys.glob("data/*/standard/*.csv.gz")), scan_standard),
  scan(sort(Sys.glob("data/bundle_*/dist/*.parquet")), scan_dist)
)

if (!is.na(out_path)) vroom_write(res, out_path, delim = ",")

checks <- setdiff(names(res), c("file", "rows", "geo_other"))
flagged <- res[rowSums(res[checks] > 0, na.rm = TRUE) > 0, ]
cat(nrow(res), "files scanned,", nrow(flagged), "with at least one count above zero\n")
print(flagged[c("file", checks)], row.names = FALSE, right = FALSE)
