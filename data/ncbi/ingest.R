# =============================================================================
# NCBI Pathogen Detection: US antibiotic susceptibility testing (AST) data
# Source: https://www.ncbi.nlm.nih.gov/pathogens/
#
# NCBI Pathogen Detection has no REST API for isolate metadata; the supported
# programmatic route is the per-organism-group metadata TSV on the FTP site:
#   https://ftp.ncbi.nlm.nih.gov/pathogen/Results/<group>/latest_snps/Metadata/
# Each row is one isolate.
#
# Scope:
#   * US isolates only (geo_loc_name starting with "USA")
#   * isolates with AST results only (non-empty AST_phenotypes)
#   * priority organisms: Candidozyma auris, Acinetobacter baumannii,
#     Escherichia coli, Klebsiella, Enterobacter, Neisseria gonorrhoeae
#
# Raw: the full-country files are huge (E. coli ~560 MB), so raw/ stores every
# column of every row that is in scope (US + AST), unmodified, one TSV per
# NCBI organism group. Nothing is aggregated before it is saved to raw/.
#
# Standard: one row per geography x year collected x organism x antibiotic with
# counts of isolates tested and of each phenotype (tested = s + i + r + nd +
# other). Years with no isolates are 0.
#   data_ast_human_annual.csv.gz  human isolates
#   data_ast_other_annual.csv.gz  non-human isolates (+ type)
# Time is the collection year (collection_date), not when the isolate reached
# NCBI: uploads often come years after collection and in large batches.
#
# Set NCBI_PATHOGENS_GROUPS="Candidozyma_auris,Neisseria_gonorrhoeae" to test
# on a subset of organism groups.
#
# Set NCBI_MODE=skip to leave the standard files as they are (no download).
# The Tue/Fri data build does this: a new NCBI release means ~950 MB of
# downloads, so ncbi runs on its own schedule (.github/workflows/update_ncbi.yaml).
# =============================================================================

library(dplyr)
library(tidyr)

base_url <- "https://ftp.ncbi.nlm.nih.gov/pathogen/Results/"
fips_url <- "../../resources/all_fips.csv.gz"
options(timeout = max(3600, getOption("timeout")))

# NCBI organism group (FTP folder) -> organism. `species` is an optional regex
# on scientific_name to keep only the species of interest.
organisms <- tibble::tribble(
  ~organism,                 ~pattern,                      ~species,
  "Candidozyma auris",       "^Candidozyma_auris$",         NA,
  "Acinetobacter baumannii", "^Acinetobacter$",             "^Acinetobacter baumannii",
  "Escherichia coli",        "^Escherichia_coli_Shigella$", "^Escherichia coli",
  "Klebsiella",              "^Klebsiella",                 NA,
  "Enterobacter",            "^Enterobacter_",              NA,
  "Neisseria gonorrhoeae",   "^Neisseria_gonorrhoeae$",     NA
)

outputs <- c(
  human = "standard/data_ast_human_annual.csv.gz",
  other = "standard/data_ast_other_annual.csv.gz"
)

# Parse hrefs out of an Apache-style FTP directory listing
list_dir <- function(url) {
  html <- paste(readLines(url, warn = FALSE), collapse = "\n")
  href <- regmatches(html, gregexpr('href="[^"?/][^"]*"', html))[[1]]
  sub('href="([^"]*)"', "\\1", href)
}

# Process record
process <- dcf::dcf_process_record()
skip <- identical(Sys.getenv("NCBI_MODE"), "skip")

# --- 1. Discover organism groups and their current metadata file ---
# (skipped in NCBI_MODE=skip so the data build makes no NCBI requests)
if (!skip) {
all_groups <- sub("/$", "", grep("/$", list_dir(base_url), value = TRUE))
all_groups <- all_groups[!grepl("^(\\.|http)", all_groups)]
group_map <- bind_rows(lapply(seq_len(nrow(organisms)), function(i) {
  g <- grep(organisms$pattern[[i]], all_groups, value = TRUE)
  if (length(g)) {
    tibble(group = g, organism = organisms$organism[[i]], species = organisms$species[[i]])
  }
}))
subset_groups <- Sys.getenv("NCBI_PATHOGENS_GROUPS")
if (nzchar(subset_groups)) group_map <- filter(group_map, group %in% strsplit(subset_groups, ",")[[1]])

# A failed listing must stop the run: dropping the group would silently remove
# that organism from the standard files.
metadata_files <- vapply(group_map$group, function(g) {
  f <- grep("\\.metadata\\.tsv$", list_dir(paste0(base_url, g, "/latest_snps/Metadata/")), value = TRUE)
  if (!length(f)) stop("no metadata TSV listed for organism group ", g)
  f[[1]]
}, "")

# The file name carries the release (e.g. PDG000000067.736), so it changes
# whenever NCBI publishes a new release for that group.
raw_state <- as.list(metadata_files)
} else {
  raw_state <- process$raw_state
}

# --- 2. Check for changes (or outputs not yet written) ---
if (skip) message("NCBI_MODE=skip: not downloading or re-standardizing NCBI data")
if (!skip && (!identical(process$raw_state, raw_state) || !all(file.exists(outputs)))) {

  # --- 3. Download (only groups whose release changed) and save US + AST raw ---
  dir.create("raw", showWarnings = FALSE)
  dir.create("standard", showWarnings = FALSE)
  for (g in names(metadata_files)) {
    dest <- file.path("raw", paste0(g, ".US_AST.metadata.tsv"))
    if (file.exists(dest) && identical(process$raw_state[[g]], metadata_files[[g]])) next
    full <- tempfile(fileext = ".tsv")
    download.file(paste0(base_url, g, "/latest_snps/Metadata/", metadata_files[[g]]),
                  full, mode = "wb", quiet = TRUE)
    d <- vroom::vroom(
      full, delim = "\t", col_types = vroom::cols(.default = "c"),
      na = character(), show_col_types = FALSE, progress = FALSE
    )
    sp <- group_map$species[group_map$group == g]
    keep <- startsWith(d$geo_loc_name, "USA") &
      !d$AST_phenotypes %in% c("NULL", "", "NA")
    if (!is.na(sp)) keep <- keep & grepl(sp, d$scientific_name)
    vroom::vroom_write(d[keep, ], dest, "\t", na = "NULL", quote = "none")
    rm(d)
    unlink(full)
  }

  # --- 4. Transform ---
  # State and territory FIPS codes, names and 2-letter codes from PopHIVE's
  # reference file (county rows and the US total "00" dropped)
  states <- vroom::vroom(fips_url, col_types = vroom::cols(.default = "c"), show_col_types = FALSE) |>
    filter(nchar(geography) == 2, geography != "00")
  # The reference has no names for territories; NCBI submitters may spell them out
  territory_names <- c(AS = "American Samoa", GU = "Guam", MP = "Northern Mariana Islands",
                       PR = "Puerto Rico", VI = "U.S. Virgin Islands")
  states <- mutate(states, geography_name = coalesce(geography_name, unname(territory_names[state])))
  # A typo and cities that appear in geo_loc_name without a state, mapped to
  # the 2-letter code of their state
  aliases <- c(conneticut = "CT", boston = "MA", houston = "TX", cincinnati = "OH")

  # Full names, 2-letter codes, then the aliases above
  named <- filter(states, !is.na(geography_name))
  lookup <- c(
    setNames(named$geography, tolower(named$geography_name)),
    setNames(states$geography, tolower(states$state)),
    setNames(states$geography[match(aliases, states$state)], names(aliases))
  )
  if (anyNA(lookup)) stop("alias state code not found in ", fips_url)

  # geo_loc_name is free text ("USA:GA", "USA: Rochester, NY", "USA:Washington, DC",
  # "USA: Maryland, Bethesda"). Parts are tried from last to first so a trailing
  # state code wins over a city or a state-named city ("Washington, DC").
  # Unmatched locations count only toward the national total.
  to_fips <- function(geo) {
    u <- unique(geo)
    loc <- sub("^USA:?", "", u)
    fips <- vapply(strsplit(loc, ","), function(parts) {
      parts <- rev(tolower(trimws(parts)))
      hit <- lookup[parts[parts %in% names(lookup)]]
      if (length(hit)) unname(hit[[1]]) else NA_character_
    }, "")
    unmatched <- u[is.na(fips) & !tolower(trimws(loc)) %in% c("", "unknown")]
    if (length(unmatched)) {
      message("geo_loc_name not matched to a state (national total only): ",
              paste(unmatched, collapse = "; "))
    }
    unname(fips[match(geo, u)])
  }

  # Antibiotic names: lowercase, one spelling per drug
  antibiotic_synonyms <- c(cefalexin = "cephalexin")

  # When an isolate lists the same antibiotic more than once, keep the most
  # resistant result. NCBI phenotypes: R resistant, NS nonsusceptible,
  # I intermediate, DD susceptible-dose dependent, S susceptible,
  # ND not defined (the names NCBI lists on its Pathogen Detection help page).
  # Susceptible-dose dependent is also written SDD, or SSD in NCBI's help pages.
  phenotype_synonyms <- c(SDD = "DD", SSD = "DD")
  phenotype_rank <- c(R = 1, NS = 2, I = 3, DD = 4, S = 5, ND = 6)

  # Non-human isolates: host when it names an animal, then source_type, then
  # retail meat named in isolation_source (NARMS retail samples have neither).
  # Isolates with a blank host and nothing else to place them (some are wound,
  # blood or respiratory specimens) are "unknown host".
  food_words <- "beef|pork|chicken|turkey|meat|poultry"
  isolate_type <- function(host, source_type, isolation_source) {
    animal_host <- !is.na(host) & !host %in% c("Homo sapiens", "Food", "not provided")
    case_when(
      host %in% "Homo sapiens" ~ "human",
      animal_host ~ "animal",
      source_type %in% "food" | host %in% "Food" |
        grepl(food_words, isolation_source, ignore.case = TRUE) ~ "food",
      source_type %in% "animal" ~ "animal",
      TRUE ~ "unknown host"
    )
  }

  read_group <- function(g) {
    d <- vroom::vroom(
      file.path("raw", paste0(g, ".US_AST.metadata.tsv")), delim = "\t",
      col_select = c(geo_loc_name, collection_date, AST_phenotypes,
                     host, source_type, isolation_source),
      col_types = vroom::cols(.default = "c"), na = c("NULL", "", "NA"),
      show_col_types = FALSE
    )
    # collection_date is free text ("2019", "2019-06", "2019-06-14"); keep the year
    collected_year <- if_else(grepl("^\\d{4}", d$collection_date), substr(d$collection_date, 1, 4), NA_character_)
    d |>
      mutate(
        isolate = paste(g, row_number()),
        organism = group_map$organism[group_map$group == g],
        geography = to_fips(geo_loc_name),
        year = collected_year,
        type = isolate_type(host, source_type, isolation_source)
      ) |>
      filter(!is.na(AST_phenotypes)) |>
      select(isolate, organism, geography, year, type, AST_phenotypes)
  }

  # Long table: one row per isolate x antibiotic
  ast <- bind_rows(lapply(group_map$group, read_group)) |>
    mutate(AST_phenotypes = gsub('"', "", AST_phenotypes)) |>
    separate_rows(AST_phenotypes, sep = ",") |>
    separate(AST_phenotypes, c("antibiotic", "phenotype"), sep = "=", extra = "merge", fill = "right") |>
    filter(!is.na(phenotype)) |>
    mutate(
      antibiotic = tolower(trimws(antibiotic)),
      antibiotic = coalesce(unname(antibiotic_synonyms[antibiotic]), antibiotic),
      phenotype = toupper(trimws(phenotype)),
      phenotype = coalesce(unname(phenotype_synonyms[phenotype]), phenotype)
    ) |>
    arrange(isolate, antibiotic, coalesce(unname(phenotype_rank[phenotype]), 7)) |>
    distinct(isolate, antibiotic, .keep_all = TRUE)

  count_ast <- function(d, by) {
    d |>
      group_by(across(all_of(by))) |>
      summarize(
        ncbi_ast_tested = n(),
        ncbi_ast_s = sum(phenotype == "S"),
        ncbi_ast_i = sum(phenotype == "I"),
        ncbi_ast_r = sum(phenotype == "R"),
        ncbi_ast_nd = sum(phenotype == "ND"),
        ncbi_ast_other = sum(!phenotype %in% c("S", "I", "R", "ND")),
        .groups = "drop"
      )
  }

  # State FIPS rows plus a national total "00" that also counts isolates whose
  # state could not be identified. Years with no isolates are written as 0
  # rather than left out: each geography x organism x antibiotic (x type)
  # series runs from its first year to the latest year in the file.
  add_national <- function(d) {
    vals <- grep("^ncbi_", names(d), value = TRUE)
    strata <- setdiff(names(d), c("geography", vals))
    years <- seq(as.integer(substr(min(d$time), 1, 4)), as.integer(substr(max(d$time), 1, 4)))
    periods <- paste0(years, "-12-31")
    bind_rows(
      filter(d, !is.na(geography)),
      d |>
        group_by(across(all_of(strata))) |>
        summarize(across(all_of(vals), sum), .groups = "drop") |>
        mutate(geography = "00")
    ) |>
      group_by(across(all_of(c("geography", setdiff(strata, "time"))))) |>
      complete(time = periods[periods >= min(time)],
               fill = setNames(as.list(rep(0L, length(vals))), vals)) |>
      ungroup() |>
      relocate(geography, time) |>
      arrange(across(all_of(c(setdiff(strata, "time"), "geography", "time"))))
  }

  # Only complete years, by year collected: drop the latest collection year in
  # the data (still being filled in) and isolates with no collection year.
  # Taken from the data, not the system date, so the output depends only on the
  # raw files. Computed over all isolates so both files share one cut-off.
  latest_year <- max(ast$year, na.rm = TRUE)
  annual <- ast |>
    filter(!is.na(year), year < latest_year) |>
    mutate(time = paste0(year, "-12-31"))

  keys <- c("geography", "time", "organism", "antibiotic")

  # --- 5. Write standardized output ---
  vroom::vroom_write(
    add_national(count_ast(filter(annual, type == "human"), keys)),
    outputs[["human"]], ","
  )
  vroom::vroom_write(
    add_national(count_ast(filter(annual, type != "human"), c(keys, "type"))),
    outputs[["other"]], ","
  )

  # --- 6. Update process record ---
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
