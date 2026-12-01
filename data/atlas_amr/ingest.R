# =============================================================================
# ATLAS Antimicrobial Resistance Data Ingestion
# Source: https://github.com/PopHIVE/atlas-amr (PRIVATE repository)
#
# Pfizer ATLAS (Antimicrobial Testing Leadership and Surveillance) isolate-level
# data, obtained through the Vivli AMR Register (https://amr.vivli.org). The
# restricted isolate-level extract is aggregated in the private atlas-amr repo;
# only its published standard files (and measure_info.json) are brought over
# here, unchanged. Nothing is written to raw/.
#
#   standard/data_antibiotics.csv.gz - per antibiotic: tested/resistant/
#                                      susceptible/intermediate counts and MIC
#                                      low/moderate/high counts
#   standard/data_genes.csv.gz       - per resistance gene x resistance_pattern:
#                                      isolate counts
# Both are stratified by geography (state FIPS / "00"), time (YYYY-12-31), age,
# species and family, and small cells are suppressed upstream (suppressed_flag).
# See measure_info.json for the column definitions.
#
# Access: the upstream repo is private, so the download needs a GitHub token
# with read access to it, in the environment variable ATLAS_READ_TOKEN (a
# repository secret in CI; put it in .Renviron to run locally). Alternatively,
# set ATLAS_LOCAL_REPO to the path of a local clone of atlas-amr.
# With neither set, the script leaves the existing files untouched and exits
# cleanly, so dcf_build() still works for people without access.
# =============================================================================

library(dplyr)

process <- dcf::dcf_process_record()

# Upstream path -> local path. measure_info.json is copied as-is; it already
# carries the _sources and _catalog blocks.
upstream_files <- c(
  "standard/data_antibiotics.csv.gz" = "standard/data_antibiotics.csv.gz",
  "standard/data_genes.csv.gz"       = "standard/data_genes.csv.gz",
  "measure_info.json"                = "measure_info.json"
)

token <- Sys.getenv("ATLAS_READ_TOKEN")
local_repo <- Sys.getenv("ATLAS_LOCAL_REPO")

# -----------------------------------------------------------------------------
# 1. Fetch every upstream file to a temp dir first, so a partial failure never
#    leaves a mix of old and new files in standard/
# -----------------------------------------------------------------------------
tmp_dir <- tempfile("atlas_amr_")
dir.create(tmp_dir)
# Removed explicitly at the end: on.exit() at the top level of a sourced script
# fires after each top-level expression, which would delete the dir immediately.
tmp_paths <- file.path(tmp_dir, basename(names(upstream_files)))
names(tmp_paths) <- names(upstream_files)

fetch_one <- function(upstream_path, dest) {
  if (nzchar(token)) {
    download.file(
      paste0(
        "https://api.github.com/repos/PopHIVE/atlas-amr/contents/",
        upstream_path, "?ref=main"
      ),
      dest,
      mode = "wb", quiet = TRUE, method = "libcurl",
      headers = c(
        Authorization = paste("Bearer", token),
        Accept = "application/vnd.github.raw"
      )
    )
  } else {
    src <- file.path(local_repo, upstream_path)
    if (!file.copy(src, dest, overwrite = TRUE)) {
      stop("ATLAS_LOCAL_REPO is set but ", src, " could not be read")
    }
  }
}

fetched <- if (nzchar(token) || nzchar(local_repo)) {
  tryCatch({
    for (f in names(upstream_files)) fetch_one(f, tmp_paths[[f]])
    TRUE
  }, error = function(e) {
    # Fail loudly (rather than skip) so an expired or revoked token shows up
    # as a failed source in the build instead of silently stale data.
    stop("Failed to fetch atlas-amr files ",
         "(token expired, revoked, or missing repo access?): ",
         conditionMessage(e))
  })
} else {
  message(
    "ATLAS_READ_TOKEN / ATLAS_LOCAL_REPO not set; skipping atlas_amr ",
    "download and keeping the existing standard files."
  )
  FALSE
}

# -----------------------------------------------------------------------------
# Small-cell disclosure check on an upstream file, independent of how upstream
# suppressed it. The files publish totals along two margins (age "Overall" and
# geography "00"), and totals are exact sums of their parts. For each total:
#   - if it is published, total minus the published parts is the combined size
#     of the suppressed parts. It must be >= SUPPRESSION_THRESHOLD and larger
#     than the number of suppressed parts (absent rows are zeros, so every
#     suppressed row holds >= 1 isolate; k parts summing to k are each 1).
#   - if it is suppressed, at least one part must be suppressed too, otherwise
#     it is the sum of the published parts.
# This line-by-line check is complete only because no row is both state- and
# age-specific (so no cell sits on two linked margins); that is checked too.
# -----------------------------------------------------------------------------
SUPPRESSION_THRESHOLD <- 10

check_suppression <- function(path, size_col, strata) {
  d <- vroom::vroom(path, show_col_types = FALSE, altrep = FALSE)
  value_cols <- setdiff(names(d), c("geography", "age", strata, "suppressed_flag"))
  sup <- d$suppressed_flag == 1
  problems <- character(0)
  if (any(sup & rowSums(!is.na(d[value_cols])) > 0)) {
    problems <- c(problems, "suppressed rows with published values")
  }
  if (any(!sup & d[[size_col]] < SUPPRESSION_THRESHOLD, na.rm = TRUE)) {
    problems <- c(problems, paste("published rows with", size_col, "<", SUPPRESSION_THRESHOLD))
  }
  if (any(d$geography != "00" & d$age != "Overall")) {
    problems <- c(problems, "state-by-age rows present; this check does not cover two linked margins")
  }
  for (dim in list(c(col = "age", total = "Overall"), c(col = "geography", total = "00"))) {
    lines <- d %>%
      mutate(.is_total = .data[[dim[["col"]]]] == dim[["total"]]) %>%
      group_by(across(all_of(c(setdiff(c("geography", "age"), dim[["col"]]), strata)))) %>%
      filter(any(.is_total), any(!.is_total)) %>%
      summarise(
        total_sup = any(.is_total & suppressed_flag == 1),
        k = sum(!.is_total & suppressed_flag == 1),
        resid = sum(.data[[size_col]][.is_total]) -
          sum(.data[[size_col]][!.is_total & suppressed_flag == 0]),
        .groups = "drop"
      )
    n_bad <- sum(with(lines,
      (!total_sup & k > 0 & (resid < SUPPRESSION_THRESHOLD | resid <= k)) |
        (total_sup & k == 0)
    ))
    if (n_bad) {
      problems <- c(problems, sprintf(
        "%d %s totals from which suppressed cells can be worked out", n_bad, dim[["col"]]
      ))
    }
  }
  if (length(problems)) {
    stop("Upstream ", basename(path), " fails the disclosure check: ",
         paste(problems, collapse = "; "), ". Not publishing it.")
  }
  invisible(TRUE)
}

# -----------------------------------------------------------------------------
# 2. Copy into place only if anything changed upstream
# -----------------------------------------------------------------------------
if (isTRUE(fetched)) {
  raw_state <- as.list(unname(tools::md5sum(tmp_paths)))
  names(raw_state) <- names(upstream_files)

  if (!identical(process$raw_state, raw_state)) {
    # Light schema check so an upstream restructure fails here rather than
    # downstream in a bundle.
    for (f in c("standard/data_antibiotics.csv.gz", "standard/data_genes.csv.gz")) {
      cols <- names(vroom::vroom(tmp_paths[[f]], n_max = 0, show_col_types = FALSE))
      missing <- setdiff(c("geography", "time", "age", "species", "family", "suppressed_flag"), cols)
      if (length(missing)) {
        stop("Upstream ", f, " is missing expected columns: ",
             paste(missing, collapse = ", "))
      }
    }

    # Disclosure check: refuse to publish if a suppressed cell can be worked
    # out from the totals (see check_suppression above).
    check_suppression(
      tmp_paths[["standard/data_antibiotics.csv.gz"]], "n_tested",
      c("time", "antibiotic", "species", "family")
    )
    check_suppression(
      tmp_paths[["standard/data_genes.csv.gz"]], "count",
      c("time", "species", "family", "gene", "resistance_pattern")
    )

    dir.create("standard", showWarnings = FALSE)
    for (f in names(upstream_files)) {
      if (!file.copy(tmp_paths[[f]], upstream_files[[f]], overwrite = TRUE)) {
        stop("Could not write ", upstream_files[[f]])
      }
    }

    process$raw_state <- raw_state
    dcf::dcf_process_record(updated = process)
  }
}

unlink(tmp_dir, recursive = TRUE)
