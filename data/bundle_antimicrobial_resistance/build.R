# =============================================================================
# Bundle: Antimicrobial Resistance
# Combines: NARMS (Human Clinical, Retail Meats, Animal Pathogen, Food Animals),
#           NCBI Pathogen Detection, Pfizer ATLAS
# Output:
#   1. resistance_by_agent.parquet  - NARMS, NCBI and ATLAS per-antimicrobial resistance
#   2. resistance_by_pattern.parquet - Human clinical multi-drug resistance patterns (NARMS)
#   3. resistance_by_gene.parquet   - ATLAS resistance gene counts
# =============================================================================

library(dplyr)
library(arrow)

process <- dcf::dcf_process_record()

# -----------------------------------------------------------------------------
# 1. Load FIPS lookup for geography name conversion
# -----------------------------------------------------------------------------
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(fips = geography, geography_name)

# -----------------------------------------------------------------------------
# 2. Load standardized source files
# -----------------------------------------------------------------------------
human_agent   <- vroom::vroom("../narms/standard/data_resistance_agent.csv.gz", show_col_types = FALSE)
human_pattern <- vroom::vroom("../narms/standard/data_resistance_pattern.csv.gz", show_col_types = FALSE)
retail_meats  <- vroom::vroom("../narms/standard/data_retail_meats.csv.gz", show_col_types = FALSE)
animal_path   <- vroom::vroom("../narms/standard/data_animal_pathogen.csv.gz", show_col_types = FALSE)
food_animals  <- vroom::vroom("../narms/standard/data_food_animals.csv.gz", show_col_types = FALSE)
ncbi_human    <- vroom::vroom("../ncbi/standard/data_ast_human_annual.csv.gz",
                              col_types = vroom::cols(geography = "c", time = "D"))
ncbi_other    <- vroom::vroom("../ncbi/standard/data_ast_other_annual.csv.gz",
                              col_types = vroom::cols(geography = "c", time = "D"))
atlas_abx     <- vroom::vroom("../atlas_amr/standard/data_antibiotics.csv.gz",
                              col_types = vroom::cols(geography = "c", time = "D"))
atlas_genes   <- vroom::vroom("../atlas_amr/standard/data_genes.csv.gz",
                              col_types = vroom::cols(geography = "c", time = "D"))

# Convert FIPS to display names ("00" -> "United States"), as in the NARMS outputs
fips_to_name <- function(d) {
  d %>%
    left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
    mutate(
      geography = case_when(
        geography == "00" ~ "United States",
        !is.na(geography_name) ~ geography_name,
        TRUE ~ geography
      )
    ) %>%
    select(-geography_name)
}

# One name per drug. Sources spell the same drug differently (e.g. ATLAS
# "Amoxycillin clavulanate", NARMS "Amoxicillin-Clavulanic Acid", FDA
# "Amoxicillin/Clavulanic Acid"); combinations use a hyphen and title case.
# Anything not listed keeps its source spelling.
antimicrobial_names <- c(
  "Amoxycillin clavulanate"          = "Amoxicillin-Clavulanic Acid",
  "Amoxicillin-clavulanic acid"      = "Amoxicillin-Clavulanic Acid",
  "Amoxicillin/Clavulanic Acid"      = "Amoxicillin-Clavulanic Acid",
  "Ampicillin sulbactam"             = "Ampicillin-Sulbactam",
  "Ampicillin/Sulbactam"             = "Ampicillin-Sulbactam",
  "Ceftazidime avibactam"            = "Ceftazidime-Avibactam",
  "Ceftolozane tazobactam"           = "Ceftolozane-Tazobactam",
  "Meropenem vaborbactam"            = "Meropenem-Vaborbactam",
  "Nalidixic acid"                   = "Nalidixic Acid",
  "Piperacillin tazobactam"          = "Piperacillin-Tazobactam",
  "Piperacillin/Tazobactam"          = "Piperacillin-Tazobactam",
  "Polymyxin b"                      = "Polymyxin B",
  "Polymyxin-B"                      = "Polymyxin B",
  "Quinupristin dalfopristin"        = "Quinupristin-Dalfopristin",
  "Quinupristin-dalfopristin"        = "Quinupristin-Dalfopristin",
  "Ticarcillin/clavulanic Acid"      = "Ticarcillin-Clavulanic Acid",
  "Ticarcillin/Clavulanic Acid"      = "Ticarcillin-Clavulanic Acid",
  "Trimethoprim sulfa"               = "Trimethoprim-Sulfamethoxazole",
  "Trimethoprim-sulfamethoxazole"    = "Trimethoprim-Sulfamethoxazole",
  "Trimethoprim/Sulfamethoxazole"    = "Trimethoprim-Sulfamethoxazole"
)
antimicrobial_names_lc <- setNames(unname(antimicrobial_names), tolower(names(antimicrobial_names)))
harmonize_antimicrobial <- function(x) {
  hit <- unname(antimicrobial_names_lc[tolower(x)])
  if_else(is.na(hit), x, hit)
}

# =============================================================================
# RESISTANCE BY AGENT (NARMS x4, NCBI x2, ATLAS combined)
# =============================================================================

# -----------------------------------------------------------------------------
# 3a. Human clinical — by agent
# -----------------------------------------------------------------------------
human_long <- human_agent %>%
  mutate(source = "NARMS Now (Human Clinical)") %>%
  select(
    geography, time, source, genus_species_serotype, antimicrobial,
    test_method,
    pct_resistant = narms_pct_resistant,
    n_resistant   = narms_n_resistant,
    n_tested      = narms_n_tested,
    narms_flag
  )

# -----------------------------------------------------------------------------
# 3b. Retail meats
# -----------------------------------------------------------------------------
retail_long <- retail_meats %>%
  mutate(source = "FDA Retail Meats") %>%
  select(
    geography, time, source, genus_species_serotype,
    antimicrobial, meat_source,
    pct_resistant = narms_pct_resistant,
    n_resistant   = narms_n_resistant,
    n_tested      = narms_n_tested,
    mic50         = narms_mic50,
    mic90         = narms_mic90,
    narms_flag
  )

# -----------------------------------------------------------------------------
# 3c. Animal pathogen
# -----------------------------------------------------------------------------
animal_long <- animal_path %>%
  mutate(
    source = "FDA Animal Pathogen"
  ) %>%
  select(
    geography, time, source, genus,
    antimicrobial, host_species, collection_source,
    pct_resistant = narms_pct_resistant,
    n_resistant   = narms_n_resistant,
    n_tested      = narms_n_tested,
    mic50         = narms_mic50,
    mic90         = narms_mic90,
    narms_flag
  )

# -----------------------------------------------------------------------------
# 3d. Food-producing animals
# -----------------------------------------------------------------------------
# NOTE: narms/ingest.R no longer preserves a per-file source label
# (formerly `source_program`, e.g. "HACCP"/"Cecal"/"Minor Species") through
# its aggregation step for data_food_animals.csv.gz, so that distinction is
# no longer available here.
food_long <- food_animals %>%
  mutate(source = "FDA Food Animals") %>%
  select(
    geography, time, source, genus_species_serotype,
    antimicrobial, host_species,
    source_type,
    pct_resistant = narms_pct_resistant,
    n_resistant   = narms_n_resistant,
    n_tested      = narms_n_tested,
    mic50         = narms_mic50,
    mic90         = narms_mic90,
    narms_flag
  )

# -----------------------------------------------------------------------------
# 3e. NCBI Pathogen Detection (human and non-human isolates)
# -----------------------------------------------------------------------------
# n_tested counts isolates with an interpretable result (S, I, R or other,
# i.e. NS/DD); ND (not defined) is excluded so pct_resistant is not diluted by
# isolates that are not classed as S, I or R. Rows with no usable isolates keep
# n_tested = 0 and a missing pct_resistant. Rows with no interpretable isolates (zero-filled
# years, or all ND) are flagged no_isolates_tested, as in NARMS.
ncbi_long <- function(d, source_label) {
  if (!"type" %in% names(d)) d$type <- NA_character_
  d %>%
    mutate(
      n_tested = ncbi_ast_tested - ncbi_ast_nd,
      pct_resistant = if_else(n_tested > 0, 100 * ncbi_ast_r / n_tested, NA_real_)
    ) %>%
    transmute(
      geography, time,
      source = source_label,
      genus_species_serotype = organism,
      antimicrobial = tools::toTitleCase(antibiotic),
      isolate_type = type,
      pct_resistant,
      n_resistant = ncbi_ast_r,
      n_tested,
      narms_flag = if_else(n_tested == 0, "no_isolates_tested", "tested")
    )
}
ncbi_human_long <- ncbi_long(ncbi_human, "NCBI Pathogen Detection (Human)")
ncbi_other_long <- ncbi_long(ncbi_other, "NCBI Pathogen Detection (Non-human)")

# -----------------------------------------------------------------------------
# 3f. Pfizer ATLAS
# -----------------------------------------------------------------------------
# Counts under 10 isolates are suppressed upstream (NA counts, suppressed_flag = 1).
# ATLAS n_tested includes isolates with no MIC breakpoint, so, as for NCBI, n_tested
# here is the isolates with an interpretation (S + I + R) and pct_resistant is
# resistant / that count.
atlas_long <- atlas_abx %>%
  mutate(
    n_tested = n_susceptible + n_intermediate + n_resistant,
    pct_resistant = if_else(n_tested > 0, 100 * n_resistant / n_tested, NA_real_)
  ) %>%
  transmute(
    geography, time,
    source = "Pfizer ATLAS",
    genus_species_serotype = species,
    antimicrobial = antibiotic,
    age, family,
    pct_resistant, n_resistant, n_tested,
    suppressed_flag
  )

# -----------------------------------------------------------------------------
# 4. Combine all sources (bind_rows fills missing columns with NA)
# -----------------------------------------------------------------------------
resistance_agent <- bind_rows(
  human_long,
  retail_long,
  animal_long,
  food_long,
  ncbi_human_long,
  ncbi_other_long,
  atlas_long
) %>%
  fips_to_name() %>%
  mutate(antimicrobial = harmonize_antimicrobial(antimicrobial)) %>%
  arrange(source, geography, time, antimicrobial)

arrow::write_parquet(
  resistance_agent,
  "dist/resistance_by_agent.parquet",
  compression = "snappy"
)
message(sprintf("Wrote %d rows to dist/resistance_by_agent.parquet", nrow(resistance_agent)))

# =============================================================================
# RESISTANCE BY PATTERN (human clinical only)
# =============================================================================

resistance_pattern <- human_pattern %>%
  mutate(source = "NARMS Now (Human Clinical)") %>%
  left_join(state_fips_lookup, by = c("geography" = "fips")) %>%
  mutate(
    geography = case_when(
      geography == "00" ~ "United States",
      !is.na(geography_name) ~ geography_name,
      TRUE ~ geography
    )
  ) %>%
  select(-geography_name) %>%
  select(
    geography, time, source, genus_species_serotype,
    pattern, test_method,
    pct_resistant = narms_pct_resistant,
    n_resistant   = narms_n_resistant,
    n_tested      = narms_n_tested,
    narms_flag
  ) %>%
  arrange(geography, time, genus_species_serotype, pattern)

arrow::write_parquet(
  resistance_pattern,
  "dist/resistance_by_pattern.parquet",
  compression = "snappy"
)
message(sprintf("Wrote %d rows to dist/resistance_by_pattern.parquet", nrow(resistance_pattern)))

# =============================================================================
# RESISTANCE BY GENE (ATLAS) - long format: one `value` per row, `measure` names it
# =============================================================================

resistance_gene <- atlas_genes %>%
  mutate(fips = geography, source = "Pfizer ATLAS", measure = "atlas_gene_isolates") %>%
  fips_to_name() %>%
  select(
    geography, fips, time, source, species, family, age,
    gene, resistance_pattern, measure, value = count, suppressed_flag
  ) %>%
  arrange(geography, time, species, gene)

arrow::write_parquet(
  resistance_gene,
  "dist/resistance_by_gene.parquet",
  compression = "snappy"
)
message(sprintf("Wrote %d rows to dist/resistance_by_gene.parquet", nrow(resistance_gene)))
