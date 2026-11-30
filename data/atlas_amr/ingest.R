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
