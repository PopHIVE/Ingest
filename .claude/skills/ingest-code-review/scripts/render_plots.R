#!/usr/bin/env Rscript
# =============================================================================
# Render scripts/validate_dataset.Rmd for standard files, outside the repository
#
# Usage (from anywhere inside the repository):
#   Rscript render_plots.R data/<source>/standard/<file>.csv.gz [more files]
#                          [--base <ref>|none] [--head <ref>] [--maps]
#   Rscript render_plots.R data/bundle_<name>/dist/<file>.parquet [...]
#
#   Parquet dist files are reshaped to the wide layout the Rmd reads first: a
#   long file gets one column per measure x source (suppressed_flag carried as
#   <column>_suppressed), the time column is renamed to time (a bare year
#   becomes YYYY-12-31) and numeric FIPS or state names become FIPS strings.
#   The REPORT line then ends with a note on the conversion.
#
#   --base   version to compare with (default: merge-base of origin/main and
#            the reviewed version)
#   --head   read the reviewed files from this ref instead of the working tree
#   --maps   also draw the choropleths (needs internet for the map shapes)
#
# The reports go to a folder under the system temp directory. One line is
# printed per file:
#   REPORT <file> | <path to html> | base=<ref> maps=<yes|no>
#   SKIP <file> | <reason>
#
# The comparison file is extracted here and passed as old_data_file because the
# git comparison inside validate_dataset.Rmd does not run from a script.
# =============================================================================

Sys.setenv(LANGUAGE = "en")
for (loc in c("en_US.UTF-8", "C.UTF-8", "English_United States.utf8")) {
  if (nzchar(suppressWarnings(Sys.setlocale("LC_CTYPE", loc)))) break
}

argv <- commandArgs(trailingOnly = TRUE)
opt <- list(base = NULL, head = NULL, maps = FALSE)
files <- character()
i <- 1
while (i <= length(argv)) {
  a <- argv[i]
  if (a == "--maps") {
    opt$maps <- TRUE
  } else if (a %in% c("--base", "--head")) {
    i <- i + 1
    opt[[sub("^--", "", a)]] <- argv[i]
  } else if (grepl("^--(base|head)=", a)) {
    opt[[sub("^--", "", sub("=.*$", "", a))]] <- sub("^[^=]*=", "", a)
  } else {
    files <- c(files, a)
  }
  i <- i + 1
}
if (!length(files)) {
  cat("SKIP all | give at least one standard file\n")
  quit(save = "no", status = 2)
}
for (p in c("rmarkdown", "sys")) {
  if (!requireNamespace(p, quietly = TRUE)) {
    cat("SKIP all | the", p, "package is not installed\n")
    quit(save = "no", status = 2)
  }
}

top <- tryCatch(sys::exec_internal("git", c("rev-parse", "--show-toplevel"), error = FALSE), error = function(e) NULL)
if (is.null(top) || top$status != 0) {
  cat("SKIP all | not inside a git repository\n")
  quit(save = "no", status = 2)
}
ROOT <- normalizePath(trimws(rawToChar(top$stdout)), winslash = "/")
git_line <- function(args) {
  r <- tryCatch(sys::exec_internal("git", c("-C", ROOT, args), error = FALSE), error = function(e) NULL)
  if (is.null(r) || r$status != 0) return(NULL)
  trimws(rawToChar(r$stdout))
}
git_file <- function(ref, rel, dest) {
  con <- file(dest, "wb")
  st <- tryCatch(sys::exec_wait("git", c("-C", ROOT, "show", paste0(ref, ":", rel)), std_out = con, std_err = FALSE),
                 error = function(e) 1L)
  close(con)
  identical(as.integer(st), 0L) && file.size(dest) > 0
}

# pandoc: RStudio and Quarto ship one, plain Rscript does not see it
if (!rmarkdown::pandoc_available()) {
  cand <- c(Sys.getenv("RSTUDIO_PANDOC"),
            "/Applications/RStudio.app/Contents/Resources/app/quarto/bin/tools/aarch64",
            "/Applications/RStudio.app/Contents/Resources/app/quarto/bin/tools/x86_64",
            "/Applications/RStudio.app/Contents/Resources/app/quarto/bin/tools",
            "/Applications/quarto/bin/tools",
            "C:/Program Files/RStudio/resources/app/bin/quarto/bin/tools",
            "C:/Program Files/Quarto/bin/tools",
            "/usr/lib/rstudio/resources/app/bin/quarto/bin/tools")
  for (d in cand[nzchar(cand)]) {
    if (dir.exists(d) && length(list.files(d, pattern = "^pandoc"))) {
      Sys.setenv(RSTUDIO_PANDOC = d)
      rmarkdown::find_pandoc(cache = FALSE)
      if (rmarkdown::pandoc_available()) break
    }
  }
  if (!rmarkdown::pandoc_available() && requireNamespace("pandoc", quietly = TRUE)) {
    try(pandoc::pandoc_activate("latest", quiet = TRUE), silent = TRUE)
  }
}
if (!rmarkdown::pandoc_available()) {
  cat("SKIP all | pandoc not found, see the Pandoc requirement section of CLAUDE.md\n")
  quit(save = "no", status = 2)
}

# -----------------------------------------------------------------------------
# Bundle parquet -> the wide layout validate_dataset.Rmd reads
# -----------------------------------------------------------------------------
# Long dist files hold one value per row with measure/source identifier
# columns. The Rmd wants geography + time + stratifiers + one column per
# measure, so the identifiers are pivoted into column names
# (<measure>__<source>) and suppressed_flag becomes <column>_suppressed.
# Derived numeric columns (value_smooth, value_scale, bounds, n) are dropped:
# the plots are of value itself. Returns a note on what was done, or stops.
ID_NAMES <- c("measure", "outcome_name", "condition", "source")
DERIVED_RE <- "^(value_smooth|value_scale|value_smooth_scale|value_lcl|value_ucl|lcl|ucl|sample_size|n|is_state_estimate)$"
FIPS_LOOKUP <- NULL
fips_lookup <- function() {
  if (is.null(FIPS_LOOKUP)) {
    p <- file.path(ROOT, "resources", "all_fips.csv.gz")
    # all_fips.csv.gz is tab-delimited
    FIPS_LOOKUP <<- if (file.exists(p)) utils::read.delim(gzfile(p), colClasses = "character") else data.frame()
  }
  FIPS_LOOKUP
}
slug <- function(x) {
  s <- gsub("_+", "_", gsub("[^a-z0-9]+", "_", tolower(x)))
  gsub("^_|_$", "", s)
}
to_fips <- function(g) {
  g <- as.character(g)
  num <- grepl("^[0-9]+(\\.0+)?$", g)
  out <- g
  gi <- suppressWarnings(as.integer(sub("\\.0+$", "", g[num])))
  out[num] <- ifelse(gi == 0, "00", ifelse(gi < 100, sprintf("%02d", gi), sprintf("%05d", gi)))
  nm <- !num & !is.na(g)
  if (any(nm)) {
    f <- fips_lookup()
    st <- f[nchar(f$geography) == 2, , drop = FALSE]
    key <- tolower(trimws(g[nm]))
    hit <- st$geography[match(key, tolower(st$geography_name))]
    hit2 <- st$geography[match(key, tolower(st$state))]
    hit <- ifelse(is.na(hit), hit2, hit)
    hit[key %in% c("united states", "us", "usa", "national", "total", "00000")] <- "00"
    out[nm] <- ifelse(is.na(hit), g[nm], hit)
  }
  out
}
parquet_to_wide <- function(src, dest) {
  for (p in c("arrow", "dplyr", "tidyr")) {
    if (!requireNamespace(p, quietly = TRUE)) stop("the ", p, " package is needed to plot parquet files")
  }
  d <- as.data.frame(arrow::read_parquet(src))
  n <- names(d)
  tcol <- intersect(c("time", "date", "week_end", "year"), n)[1]
  gcol <- intersect(c("geography", "fips", "geography_fips"), n)[1]
  if (is.na(tcol)) stop("no time, date, week_end or year column")
  if (is.na(gcol)) stop("no geography, fips or geography_fips column")
  tv <- d[[tcol]]
  tc <- as.character(tv)
  d[[tcol]] <- if (inherits(tv, c("Date", "POSIXt"))) format(tv, "%Y-%m-%d")
               else ifelse(grepl("^[0-9]{4}$", tc), paste0(tc, "-12-31"),
                           format(as.Date(tc, optional = TRUE, tryFormats = c("%Y-%m-%d", "%Y/%m/%d")), "%Y-%m-%d"))
  note <- character()
  bad_t <- is.na(d[[tcol]]) & !is.na(tv)
  if (any(bad_t)) note <- c(note, sprintf("%d rows dropped with a time that is not a date (e.g. %s)", sum(bad_t), tc[bad_t][1]))
  d <- d[!is.na(d[[tcol]]), , drop = FALSE]
  if (!nrow(d)) stop("no rows with a usable date")
  d[[gcol]] <- to_fips(d[[gcol]])
  d <- dplyr::rename(d, time = !!tcol, geography = !!gcol)
  n <- names(d)
  is_num <- vapply(d, is.numeric, NA)
  ids <- intersect(ID_NAMES, n[!is_num])
  if ("value" %in% n && is.numeric(d$value) && length(ids)) {
    strata <- setdiff(n[!is_num], c("geography", "time", ids))
    d$col <- slug(do.call(paste, c(lapply(ids, function(k) ifelse(is.na(d[[k]]), "na", d[[k]])), sep = "__")))
    keys <- c("geography", "time", strata, "col")
    dup <- sum(duplicated(d[keys]))
    if (dup) note <- c(note, sprintf("%d duplicate rows, first value kept", dup))
    d <- d[!duplicated(d[keys]), , drop = FALSE]
    has_flag <- "suppressed_flag" %in% n
    d <- d[c(keys, "value", if (has_flag) "suppressed_flag")]
    w <- tidyr::pivot_wider(d, id_cols = tidyr::all_of(c("geography", "time", strata)), names_from = "col",
                            values_from = c("value", if (has_flag) "suppressed_flag"), names_glue = "{col}___{.value}")
    names(w) <- sub("___value$", "", names(w))
    names(w) <- sub("___suppressed_flag$", "_suppressed", names(w))
    note <- c(note, sprintf("long file pivoted by %s into %d columns", paste(ids, collapse = "+"),
                            length(unique(d$col))))
  } else {
    keep <- n[!grepl(DERIVED_RE, n)]
    w <- d[keep]
    note <- c(note, "wide file plotted as is")
  }
  bad <- sum(!grepl("^[0-9]{2}$|^[0-9]{5}$", w$geography))
  if (bad) note <- c(note, sprintf("%d rows with geography that is not a FIPS code", bad))
  con <- gzfile(dest, "w")
  utils::write.csv(w, con, row.names = FALSE, na = "")
  close(con)
  paste(note, collapse = "; ")
}

base <- opt$base
if (is.null(base)) {
  base <- git_line(c("merge-base", "origin/main", if (is.null(opt$head)) "HEAD" else opt$head))
} else if (identical(base, "none")) {
  base <- NULL
}

out_dir <- file.path(dirname(tempdir()), paste0("ingest-review-", format(Sys.time(), "%Y%m%d-%H%M%S"), "-", Sys.getpid()))
if (startsWith(normalizePath(dirname(out_dir), winslash = "/"), paste0(ROOT, "/"))) {
  cat("SKIP all | the temp directory is inside the repository\n")
  quit(save = "no", status = 2)
}
dir.create(out_dir, recursive = TRUE, showWarnings = FALSE)
rmd <- file.path(out_dir, "validate_dataset.Rmd")
if (is.null(opt$head) || !git_file(opt$head, "scripts/validate_dataset.Rmd", rmd)) {
  invisible(file.copy(file.path(ROOT, "scripts", "validate_dataset.Rmd"), rmd, overwrite = TRUE))
}

for (f in files) {
  rel <- gsub("\\\\", "/", f)
  if (startsWith(rel, ROOT)) rel <- sub("^/", "", substring(rel, nchar(ROOT) + 1))
  is_pq <- grepl("\\.parquet$", rel)
  if (!is_pq && !grepl("\\.csv(\\.gz)?$", rel)) {
    cat("SKIP ", rel, " | only csv standard files and parquet dist files are plotted\n", sep = "")
    next
  }
  tag <- gsub("[^A-Za-z0-9]+", "_", sub("^data/", "", rel))
  if (is.null(opt$head)) {
    cur <- file.path(ROOT, rel)
    if (!file.exists(cur)) {
      cat("SKIP ", rel, " | file not found\n", sep = "")
      next
    }
  } else {
    # keep the folder layout, the Rmd looks for measure_info.json, process.json
    # and the script two levels above the data file
    cur <- file.path(out_dir, "head", rel)
    dir.create(dirname(cur), recursive = TRUE, showWarnings = FALSE)
    if (!git_file(opt$head, rel, cur)) {
      cat("SKIP ", rel, " | not found at ", opt$head, "\n", sep = "")
      next
    }
    for (side in c("measure_info.json", "process.json", "ingest.R")) {
      sp <- file.path(dirname(dirname(rel)), side)
      if (!git_file(opt$head, sp, file.path(out_dir, "head", sp))) unlink(file.path(out_dir, "head", sp))
    }
  }
  old <- ""
  if (!is.null(base)) {
    old <- file.path(out_dir, paste0("base_", tag, if (is_pq) ".parquet" else ".csv.gz"))
    if (!git_file(base, rel, old)) {
      unlink(old)
      old <- ""
    }
  }
  note <- ""
  if (is_pq) {
    # Converted copies sit in their own folder, with no measure_info.json two
    # levels up: bundle entries are path-prefixed, so the Rmd falls back to
    # column names for labels.
    wdir <- file.path(out_dir, "wide", tag, "dist")
    dir.create(wdir, recursive = TRUE, showWarnings = FALSE)
    wcur <- file.path(wdir, "head.csv.gz")
    note <- tryCatch(parquet_to_wide(cur, wcur), error = function(e) e)
    if (inherits(note, "error")) {
      cat("SKIP ", rel, " | could not convert the parquet file: ", conditionMessage(note), "\n", sep = "")
      next
    }
    cur <- wcur
    if (nzchar(old)) {
      wold <- file.path(wdir, "base.csv.gz")
      old <- if (inherits(tryCatch(parquet_to_wide(old, wold), error = function(e) e), "error")) "" else wold
    }
  }
  render_once <- function(maps) {
    suppressWarnings(suppressMessages(rmarkdown::render(
      rmd,
      output_file = paste0("validate_", tag, ".html"),
      output_dir = out_dir,
      intermediates_dir = out_dir,
      knit_root_dir = out_dir,
      params = list(data_file = cur, old_data_file = old, git_compare = FALSE, project_root = ROOT, make_maps = maps),
      envir = new.env(),
      quiet = TRUE
    )))
  }
  maps <- opt$maps
  html <- tryCatch(render_once(maps), error = function(e) e)
  if (inherits(html, "error") && maps) {
    maps <- FALSE
    html <- tryCatch(render_once(FALSE), error = function(e) e)
  }
  if (inherits(html, "error")) {
    cat("SKIP ", rel, " | render failed: ", gsub("[\r\n]+", " ", conditionMessage(html)), "\n", sep = "")
  } else {
    cat("REPORT ", rel, " | ", normalizePath(html, winslash = "/"), " | base=",
        if (nzchar(old)) substr(base, 1, 10) else "none", " maps=", if (maps) "yes" else "no",
        if (nzchar(note)) paste0(" | ", note), "\n", sep = "")
  }
}
quit(save = "no", status = 0)
