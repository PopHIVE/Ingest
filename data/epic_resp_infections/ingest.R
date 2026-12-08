# =============================================================================
# Cosmos Respiratory Infections Data Ingestion
# Source: https://github.com/PopHIVE/epic_preprocessing
#         tree/main/data/cosmos_resp_infections
#         tree/main/data/cosmos_gas
# Pulls pre-processed standard files from the epic_preprocessing repository.
# Includes: Weekly ED visits for COVID, influenza, RSV (state and national,
# by age), monthly RSV test positivity among pneumonia admissions, and
# quarterly Group A Streptococcus (GAS) ED encounters.
# =============================================================================

library(dplyr)
library(jsonlite)

process <- dcf::dcf_process_record()

# GitHub raw base URLs
base_url     <- "https://raw.githubusercontent.com/PopHIVE/epic_preprocessing/main/data/cosmos_resp_infections"
gas_base_url <- "https://raw.githubusercontent.com/PopHIVE/epic_preprocessing/main/data/cosmos_gas"

# Standard files to download from cosmos_resp_infections
standard_files <- c(
  "weekly.csv.gz",
  "monthly_tests.csv.gz"
)

# Download each standard file and track hashes for change detection
current_hashes <- list()

for (f in standard_files) {
  url <- paste0(base_url, "/standard/", f)
  dest <- file.path("standard", f)

  tryCatch({
    download.file(url, dest, mode = "wb", quiet = TRUE)
    # suppressed_rsv_test duplicates epic_n_ed_j12_j18_suppressed_flag
    if (f == "monthly_tests.csv.gz") {
      mt <- vroom::vroom(dest, col_types = vroom::cols(.default = "c"),
                         altrep = FALSE, show_col_types = FALSE)
      if ("suppressed_rsv_test" %in% names(mt)) {
        mt <- dplyr::select(mt, -suppressed_rsv_test)
        vroom::vroom_write(mt, dest, delim = ",")
      }
    }
    current_hashes[[f]] <- tools::md5sum(dest)
  }, error = function(e) {
    message("Warning: failed to download ", f, ": ", e$message)
  })
}

# Download quarterly GAS (Group A Streptococcus) standard file from cosmos_gas
tryCatch({
  download.file(
    paste0(gas_base_url, "/standard/data.csv.gz"),
    file.path("standard", "quarterly_gas.csv.gz"),
    mode = "wb", quiet = TRUE
  )
  current_hashes[["quarterly_gas.csv.gz"]] <- tools::md5sum(
    file.path("standard", "quarterly_gas.csv.gz")
  )
}, error = function(e) {
  message("Warning: failed to download quarterly_gas.csv.gz: ", e$message)
})

# Preserve the local `_catalog` block (drives the website data-sources index)
# across re-downloads: neither upstream measure_info.json carries it, so
# overwriting the file outright would erase it on every ingest run.
local_catalog <- NULL
if (file.exists("measure_info.json")) {
  local_catalog <- tryCatch({
    jsonlite::fromJSON("measure_info.json", simplifyVector = FALSE)[["_catalog"]]
  }, error = function(e) NULL)
}

# Download and merge measure_info.json from both sources
tryCatch({
  tmp_resp <- tempfile(fileext = ".json")
  tmp_gas  <- tempfile(fileext = ".json")
  download.file(paste0(base_url,     "/measure_info.json"), tmp_resp, mode = "wb", quiet = TRUE)
  download.file(paste0(gas_base_url, "/measure_info.json"), tmp_gas,  mode = "wb", quiet = TRUE)

  mi_resp <- jsonlite::read_json(tmp_resp)
  mi_gas  <- jsonlite::read_json(tmp_gas)

  # Add entries from cosmos_gas that are not already present (skip _sources)
  new_keys <- setdiff(names(mi_gas), c(names(mi_resp), "_sources"))
  for (k in new_keys) {
    mi_resp[[k]] <- mi_gas[[k]]
  }

  mi_resp[["suppressed_rsv_test"]] <- NULL

  # Entries inherited from upstream that describe no column in standard/:
  # superseded names (n_patients, n_rsv_tests, rsv_tests, positive_rsv_tests_(%),
  # epic_positive_rsv_tests_percent) and the all_encounters variant of the
  # epic_n_/epic_pct_ templates (epic_n_all_encounters_weekly has its own entry
  # and there is no epic_pct_all column).
  for (k in c("n_patients", "n_rsv_tests", "rsv_tests", "positive_rsv_tests_(%)",
              "epic_positive_rsv_tests_percent")) {
    mi_resp[[k]] <- NULL
  }
  for (k in c("epic_n_{variant}", "epic_pct_{variant}")) {
    mi_resp[[k]][["variants"]][["all_encounters"]] <- NULL
  }

  if (!is.null(local_catalog)) {
    mi_resp[["_catalog"]] <- local_catalog
  }

  jsonlite::write_json(mi_resp, "measure_info.json", auto_unbox = TRUE, pretty = TRUE)
  unlink(c(tmp_resp, tmp_gas))
}, error = function(e) {
  message("Warning: failed to merge measure_info.json: ", e$message)
})

# Update process record only if files have changed
if (!identical(process$raw_state, current_hashes)) {
  process$raw_state <- current_hashes
  dcf::dcf_process_record(updated = process)
}
