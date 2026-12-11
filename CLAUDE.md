# PopHIVE/Ingest - Claude Code Configuration

## Project Overview

This repository standardizes public health surveillance data for the PopHIVE platform (pophive.org). Data sources are transformed into a consistent format and combined into bundles for visualization. The project uses the `dcf` R package from Yale's Data-Intensive Social Science Center (DISSC) for workflow management.

**Repository**: https://github.com/PopHIVE/Ingest  
**Documentation**: https://pophive.github.io/processing-documentation/  
**Data Status**: https://dissc-yale.github.io/dcf/report/?repo=PopHIVE/Ingest

---

## Standard Data Format Specification

All standardized output files must conform to these column specifications:

### Required Columns

| Column | Description | Format | Examples |
|--------|-------------|--------|----------|
| `geography` | Geographic identifier | FIPS code string | `"00"` (national), `"06"` (California), `"06037"` (LA County) |
| `time` | Time period end date | `YYYY-mm-dd` | `"2025-01-04"` (Saturday for weekly data) |

### Common Optional Columns

| Column | Description | Values |
|--------|-------------|--------|
| `age` | Age group | `"0-4"`, `"5-17"`, `"18-49"`, `"50-64"`, `"65+"`, `"Overall"` |
| `race_ethnicity` | Race/ethnicity category | `"White"`, `"Black"`, `"Hispanic"`, `"Asian"`, `"Overall"` |
| `sex` | Sex category | `"Male"`, `"Female"`, `"Overall"` |
| `virus` | Pathogen (respiratory data) | `"rsv"`, `"influenza"`, `"covid"` |

### Value Columns

| Column | Description |
|--------|-------------|
| `value` | Primary measure (closest to source data) |
| `value_smooth` | 3-week moving average |
| `value_smooth_scale` | Smoothed value scaled 0-100 |
| `suppressed_flag` | `1` if value was suppressed and imputed, `0` otherwise |

### Geography Standards

- **National**: Use `"00"` (not `"US"` or `"0"`)
- **State**: 2-digit FIPS code as string (`"06"` not `6`)
- **County**: 5-digit FIPS code as string (`"06037"`)
- **PREFERRED**: Convert state/county names to FIPS codes using merge with `resources/all_fips.csv.gz` (much faster than `cdlTools::fips()`)

#### all_fips.csv.gz Structure

The file contains three columns:
| Column | Description | Examples |
|--------|-------------|----------|
| `geography` | FIPS code | `"06"` (state), `"06037"` (county), `"00"` (national) |
| `geography_name` | Full name | `"California"`, `"Los Angeles County"`, `"United States"` |
| `state` | State abbreviation | `"CA"`, `"US"` |

**Important notes:**
- County names include their suffix (e.g., "Los Angeles County", "Orleans Parish", "Anchorage Municipality")
- State-level entries have 2-digit FIPS codes; county-level have 5-digit codes
- National entry uses `"00"` for geography and `"United States"` for geography_name

#### State-level FIPS lookup
  ```r
  # Load FIPS crosswalk (do this once per script)
  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

  # For state abbreviations (e.g., "CA", "TX"):
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, state)

  # For full state names (e.g., "California", "Texas"):
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, geography_name)

  # Merge to get FIPS codes
  data <- data %>%
    left_join(state_fips_lookup, by = c("state_column" = "state"))
  ```

#### County-level FIPS lookup
  ```r
  # County names in all_fips include suffixes that must be handled
  county_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 5) %>%
    select(geography, geography_name, state) %>%
    mutate(
      # Strip common suffixes to match raw data formats
      county_name = sub(" County$", "", geography_name),
      county_name = sub(" Parish$", "", county_name),      # Louisiana
      county_name = sub(" Borough$", "", county_name),     # Alaska
      county_name = sub(" Census Area$", "", county_name), # Alaska
      county_name = sub(" Municipality$", "", county_name), # Alaska
      state_fips = substr(geography, 1, 2)
    )

  # Merge using both state and county name to avoid ambiguity
  data <- data %>%
    left_join(county_fips_lookup, by = c("state_fips", "county_name"))
  ```

- **Alternative**: Use `cdlTools::fips(state, to='FIPS')` only if merge approach is not feasible (note: this is very slow)

### Time Standards

- **Format**: `YYYY-mm-dd` (ISO 8601 format with leading zeros)
- **Weekly data**: Use Saturday at end of week (epiweek convention)
- **Monthly data**: Use last day of month
- **Annual data**: Use `YYYY-12-31`

---

## Directory Structure

```
PopHIVE/Ingest/
├── data/
│   ├── {source_name}/           # Individual data source
│   │   ├── raw/                 # Downloaded source files (compressed)
│   │   ├── standard/            # Standardized output files
│   │   │   ├── data.csv.gz      # Main standardized file
│   │   │   ├── data_state.csv.gz    # State-level (if separate)
│   │   │   └── data_county.csv.gz   # County-level (if separate)
│   │   ├── ingest.R             # Transformation script (SINGLE FILE PER SOURCE)
│   │   ├── measure_info.json    # Variable metadata
│   │   └── process.json         # Processing state (auto-generated)
│   │
│   ├── bundle_{category}/       # Combined datasets
│   │   ├── build.R              # Bundle assembly script
│   │   ├── process.json         # Lists source files used
│   │   └── dist/                # Final outputs for visualization
│   │       └── *.parquet        # Parquet format only (no CSV)
│   │
│   ├── epic/                    # Epic Cosmos data
│   ├── gtrends/                 # Google Health Trends
│   ├── wastewater/              # CDC NWSS
│   ├── nssp/                    # CDC NSSP ED visits
│   ├── respnet/                 # CDC RESP-NET hospitalizations
│   ├── abcs/                    # CDC ABCs pneumococcal
│   ├── NREVSS/                  # CDC lab testing
│   └── nis/                     # National Immunization Survey
│
├── scripts/                     # Utility scripts
├── resources/                   # Reference files (FIPS codes, etc.)
├── settings.json               # Project configuration
├── file_log.json               # File tracking
└── renv.lock                   # R package versions
```

---

## Key dcf Package Functions

```r
# Create new data source folder structure
### Important!! When adding a new data source, you MUST run this function. Otherwise the process.json files will not be initialized correctly, causing the pieplein to fail
dcf::dcf_add_source("source_name")

# Initialize processing record for tracking changes
process <- dcf::dcf_process_record()

# Download data from CDC data.gov (Socrata API)
raw_state <- dcf::dcf_download_cdc(
  "dataset-id",      # e.g., "kvib-3txy"
  "raw",             # output directory
  process$raw_state  # previous state for change detection
)

# Update processing record after changes
process$raw_state <- raw_state
dcf::dcf_process_record(updated = process)

# Create or update a bundle
dcf::dcf_process("bundle_respiratory", ".")

# Build all sources (run from project root)
dcf::dcf_build()
```

---

## Important Convention: Single ingest.R Per Data Source

**CRITICAL**: Each data source directory must contain exactly **ONE** `ingest.R` script.

### Multiple Data Sources in One Directory

When a single data source directory needs to process multiple related datasets (e.g., data from different URLs or APIs), **integrate all processing into the single `ingest.R` file** rather than creating separate scripts.

### Example: SchoolVaxView

The `schoolvaxview` directory processes data from two sources:
1. CDC SchoolVaxView (via Socrata API)
2. Washington Post School Vaccination Rates (via GitHub)

Both are integrated into a single `ingest.R` file:

```r
# ingest.R structure for multiple sources
process <- dcf::dcf_process_record()

# Source 1: CDC SchoolVaxView
raw_state <- dcf::dcf_download_cdc("ijqb-a7ye", "raw", process$raw_state)
if (!identical(process$raw_state, raw_state)) {
  # Process CDC data...
  # Write to standard/data.csv.gz and standard/data_exemptions.csv.gz
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}

# Source 2: Washington Post
download.file(wapo_url, "raw/wapo_file.csv")
current_wapo_state <- list(hash = tools::md5sum("raw/wapo_file.csv"))
if (!identical(process$wapo_state, current_wapo_state)) {
  # Process WaPo data...
  # Write to standard/data_wapo_counties.csv.gz and standard/data_wapo_schools.csv.gz
  process$wapo_state <- current_wapo_state
  dcf::dcf_process_record(updated = process)
}
```

### Key Points

- Use the `process` object to track multiple raw data states (e.g., `process$raw_state`, `process$wapo_state`)
- Each source can have its own change detection logic
- Output multiple standardized files with descriptive names (e.g., `data_wapo_counties.csv.gz`)
- All variables from secondary sources should use prefixes to avoid naming conflicts (e.g., `wapo_`)

### Why This Matters

- The `dcf` package expects one `ingest.R` per source directory
- Running `dcf::dcf_process("source_name", "..")` executes the single `ingest.R`
- Multiple scripts would require manual orchestration outside of `dcf`

---

## ingest.R Template

```r
# =============================================================================
# {SOURCE_NAME} Data Ingestion
# Source: {URL or description}
# =============================================================================

library(dplyr)

# Initialize process record (creates process.json if it doesn't exist)
if (!file.exists("process.json")) {
  process <- list(raw_state = NULL)
} else {
  process <- dcf::dcf_process_record()
}

# -----------------------------------------------------------------------------
# 1. Download raw data
# -----------------------------------------------------------------------------
raw_state <- dcf::dcf_download_cdc(
  "{dataset-id}",
  "raw",
  process$raw_state
)

# Only process if data has changed
if (!identical(process$raw_state, raw_state)) {

  # ---------------------------------------------------------------------------
  # 2. Load FIPS lookup and read raw data
  # ---------------------------------------------------------------------------
  # Load FIPS crosswalk (preferred over cdlTools::fips())
  all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

  # State-level lookup (for full state names like "California")
  state_fips_lookup <- all_fips %>%
    filter(nchar(geography) == 2) %>%
    select(geography, geography_name)

  data_raw <- vroom::vroom("raw/{dataset-id}.csv.xz", show_col_types = FALSE)

  # ---------------------------------------------------------------------------
  # 3. Transform data
  # ---------------------------------------------------------------------------
  data_standard <- data_raw %>%
    # Filter to relevant subset
    filter(
      Type == "Unadjusted Rate",
      Sex == "Overall",
      `Race/Ethnicity` == "Overall"
    ) %>%
    # Rename to standard columns
    rename(
      time = `Week Ending Date`,
      age = `Age group`,
      state_name = Site
    ) %>%
    # Transform geography using FIPS lookup
    left_join(state_fips_lookup, by = c("state_name" = "geography_name")) %>%
    mutate(
      geography = case_when(
        state_name == "Overall" ~ "00",
        !is.na(geography) ~ geography,
        TRUE ~ NA_character_
      )
    ) %>%
    # Format time
    mutate(
      time = format(as.Date(time), "%Y-%m-%d")
    ) %>%
    # Select and order columns
    select(geography, time, age, value = `Weekly Rate`)

  # ---------------------------------------------------------------------------
  # 4. Write standardized output
  # ---------------------------------------------------------------------------
  vroom::vroom_write(
    data_standard,
    "standard/data.csv.gz",
    delim = ","
  )

  # ---------------------------------------------------------------------------
  # 5. Record processed state
  # ---------------------------------------------------------------------------
  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
```

---

## measure_info.json Template

Each `measure_info.json` file should include variable definitions and a centralized `_sources` object. Variables reference sources by ID.

```json
{
  "variable_name": {
    "id": "variable_name",
    "short_name": "Brief description (< 100 chars)",
    "long_name": "Full descriptive name",
    "category": "respiratory|immunization|chronic|injury|demographic|access|environment|utilization|maternal and child health",
    "short_description": "One sentence description",
    "long_description": "Detailed description with methodology notes",
    "statement": "Template for narrative: 'In {location}, {value} cases were reported'",
    "measure_type": "Incidence|Prevalence|Rate|Percent|Count",
    "unit": "Cases per 100,000|Percent|Count",
    "time_resolution": "Week|Month|Year",
    "sources": [{ "id": "source_id" }],
    "citations": [
      {
        "title": "Publication title",
        "url": "https://doi.org/..."
      }
    ]
  },

  "_sources": {
    "source_id": {
      "name": "Full source name",
      "url": "https://data.source.url",
      "organization": "Organization name",
      "organization_url": "https://organization.url",
      "location": "Specific dataset location (optional)",
      "location_url": "https://specific.dataset.url (optional)",
      "description": "Detailed narrative description of the data source, including methodology, coverage, limitations, and any important caveats for users.",
      "restrictions": "License and usage restrictions. Examples: 'Public domain. CDC data is generally not subject to copyright restrictions.' or 'CC BY 4.0. Attribution required for reuse.' or 'Attribution required. Cite [citation].'",
      "date_accessed": 2025
    }
  },

  "_catalog": {
    "name": "Display name (optional — omit unless it must differ from _sources[].name)",
    "summary": "One to two plain-English sentences describing the dataset.",
    "search_terms": ["Respiratory", "flu", "rsv"],
    "bucket": ["Infectious disease"],
    "files": {
      "data.csv.gz": "How this file is stratified beyond time and geography"
    }
  }
}
```

### _catalog Field Requirements

`_catalog` is the source of truth for this dataset's entry on the website data
page. `scripts/build_docs.R` reads it to generate `docs/data_sources_index.json`
— see **Updating the Data Sources Index** below for what each field means and
how to write it.

### _sources Field Requirements

Every `_sources` entry MUST include:
- **name**: Full name of the data source
- **url**: Primary URL for the data source
- **organization**: Name of the organization providing the data
- **organization_url**: URL for the organization
- **description**: Narrative description of the source (methodology, coverage, limitations)
- **restrictions**: License and usage restrictions

Special restriction wording:
- **Epic Cosmos**: "The data can be re-used with appropriate attribution. A suggested citation relating to this data is 'Results of research performed with Epic Cosmos were obtained from the PopHIVE platform (https://github.com/PopHIVE/Ingest).'"
- **Google Health Trends**: "Data can be reused with attribution of data from the Google Health Trends API, obtained via the PopHIVE platform (https://github.com/PopHIVE/Ingest)."
- **CDC/CMS data**: "Public domain. CDC data is generally not subject to copyright restrictions."
- **Academic publications**: "Attribution required. Cite [full citation]."

---

## Bundle measure_info.json Schema

Bundle `measure_info.json` files use a different schema from source files to handle tall-format data and multiple output files. Three special mechanisms are available.

### 1. Path Prefix for Duplicate Column Names

When the same column name (e.g., `measure`) appears in multiple dist files, prefix the key with the relative path from the data directory, separated by `|`:

```
"bundle_name/dist/file.parquet|column_name": { ... }
```

### 2. `levels` Entry for Tall-Format Data

For tall-format data where a single column identifies which measure each row represents, use `levels` to map column values to measure metadata. Each level can:
- Be empty `{}` to inherit info from a measure with the same name in a source's `measure_info.json`
- Use `"source_id": "existing_measure_name"` to inherit from a differently-named measure

```json
"bundle_name/dist/rsv.parquet|measure": {
  "levels": {
    "epic_rsv":    { "source_id": "n_rsv" },
    "gtrends_rsv": {},
    "wastewater_rsv": {}
  }
}
```

### 3. `categories` and `variants` with Dynamic Placeholders

Use `{category}` and `{variant}` placeholders in a measure key to document multiple files or value transformations without duplication. The `measure_column` entry points to the column containing measure identifiers.

- **`categories`**: Typically the path prefix for each dist file (e.g., `"bundle_name/dist/rsv.parquet|"`)
- **`variants`**: Different transformations of the same variable (e.g., raw value vs. scaled)
- **`blank`**: Special value that expands to an empty string (use for the unmodified variant name)

```json
"{category}value{variant}": {
  "measure_column": "{category}measure",
  "categories": {
    "bundle_tall/dist/rsv.parquet|": {},
    "bundle_tall/dist/flu.parquet|": {}
  },
  "variants": {
    "blank":   {},
    "_scaled": { "description": "Values are min-max scaled and multiplied by 100." }
  }
}
```

This expands to four entries: `bundle_tall/dist/rsv.parquet|value`, `bundle_tall/dist/rsv.parquet|value_scaled`, `bundle_tall/dist/flu.parquet|value`, and `bundle_tall/dist/flu.parquet|value_scaled`.

### Complete Bundle Example

```json
{
  "bundle_tall/dist/rsv.parquet|measure": {
    "levels": {
      "epic_all_encounters": { "source_id": "n_all_encounters" },
      "epic_rsv":            { "source_id": "n_rsv" },
      "gtrends_rsv_vaccine": {},
      "gtrends_rsv":         {},
      "wastewater_rsv":      {}
    }
  },
  "bundle_tall/dist/flu.parquet|measure": {
    "levels": {
      "epic_all_encounters": { "source_id": "n_all_encounters" },
      "epic_flu":            { "source_id": "n_flu" },
      "wastewater_flua":     {}
    }
  },
  "{category}value{variant}": {
    "measure_column": "{category}measure",
    "categories": {
      "bundle_tall/dist/rsv.parquet|": {},
      "bundle_tall/dist/flu.parquet|": {}
    },
    "variants": {
      "blank":   {},
      "_scaled": { "description": "Values are min-max scaled and multiplied by 100." }
    }
  }
}
```

> **Reference**: [dcf_measure_info bundle documentation](https://dissc-yale.github.io/dcf/reference/dcf_measure_info.html#bundle-entries) | [Example](https://github.com/DISSC-yale/pophive_demo/blob/main/data/bundle_tall/measure_info.json)

---

## Common Data Source Patterns

### CDC data.gov (Socrata API)

```r
# Dataset ID is in the URL: data.cdc.gov/d/{dataset-id}
raw_state <- dcf::dcf_download_cdc("kvib-3txy", "raw", process$raw_state)
data <- vroom::vroom("raw/kvib-3txy.csv.xz")
```

### Epic Cosmos SlicerDicer Exports

Epic data requires special handling for suppression:
```r
data <- data %>%
  mutate(
    suppressed_flag = if_else(count < 10, 1, 0),
    # Impute suppressed values as halfway between 0 and minimum
    value = if_else(
      suppressed_flag == 1,
      min(value[suppressed_flag == 0], na.rm = TRUE) / 2,
      value
    )
  )
```

### Google Health Trends API

Requires adjustment for vaccination-related searches:
```r
# Adjusted RSV searches (removing vaccine signal)
data <- data %>%
  mutate(
    value_adjusted = rsv_volume - season * 2.72 * vax_volume - 
                     (1 - season) * 3.41 * vax_volume
  )
```

### National Averages from State Data

When national totals aren't provided, calculate population-weighted average:
```r
# Load state populations
state_pop <- read.csv("resources/state_populations.csv")

data_national <- data %>%
  left_join(state_pop, by = "geography") %>%
  group_by(time, age) %>%
  summarize(
    value = weighted.mean(value, population, na.rm = TRUE),
    .groups = "drop"
  ) %>%
  mutate(geography = "00")

data_final <- bind_rows(data, data_national)
```

---

## Bundle build.R Template

```r
# =============================================================================
# Bundle: {bundle_name}
# Combines: {list of sources}
# =============================================================================

library(dplyr)
library(arrow)

# -----------------------------------------------------------------------------
# 1. Load standardized source files
# -----------------------------------------------------------------------------
epic <- vroom::vroom("../epic/standard/weekly.csv.gz")
nssp <- vroom::vroom("../nssp/standard/data.csv.gz")
wastewater <- vroom::vroom("../wastewater/standard/data.csv.gz")

# -----------------------------------------------------------------------------
# 2. Harmonize and combine
# -----------------------------------------------------------------------------
combined <- bind_rows(
  epic %>% mutate(source = "epic_cosmos"),
  nssp %>% mutate(source = "nssp_ed"),
  wastewater %>% mutate(source = "wastewater")
)

# -----------------------------------------------------------------------------
# 3. Create derived measures
# -----------------------------------------------------------------------------
combined <- combined %>%
  group_by(geography) %>%
  arrange(time) %>%
  mutate(
    # 3-week moving average
    value_smooth = zoo::rollmean(value, k = 3, fill = NA, align = "right"),
    # Scale to 0-100
    value_smooth_scale = scales::rescale(value_smooth, to = c(0, 100))
  ) %>%
  ungroup()

# -----------------------------------------------------------------------------
# 4. Write outputs (parquet only, no CSV)
# -----------------------------------------------------------------------------
arrow::write_parquet(
  combined,
  "dist/overall_trends.parquet",
  compression = "snappy"  # Use "gzip" for smaller files
)
```

---

## Validation Checklist

When creating or reviewing ingestion scripts, verify:

- [ ] **Geography**: All values are valid FIPS codes; national = `"00"`
- [ ] **Time**: Format is `YYYY-mm-dd`; weekly data uses Saturday
- [ ] **Column names**: Use standard names (lowercase, underscores)
- [ ] **Missing data**: Handled appropriately (NA, not empty strings)
- [ ] **Suppression**: Flagged with `suppressed_flag` column if imputed
- [ ] **measure_info.json**: Entry exists for each variable
- [ ] **Compression**: Standard output files are gzip compressed (`.csv.gz`)
- [ ] **Bundle outputs**: Dist files are parquet only (`.parquet`), no CSV
- [ ] **process.json**: Updated in bundle with source file paths

---

## Common Issues and Solutions

### Issue: State names instead of FIPS codes

See the **Geography Standards** section above for the preferred approach using `all_fips.csv.gz`.

```r
# SLOWER Alternative: Use cdlTools only if merge is not feasible
mutate(geography = cdlTools::fips(state_name, to = "FIPS"))
```

### Issue: Date in wrong format
```r
# Solution: Parse and reformat to ISO 8601
mutate(time = format(as.Date(time, "%m-%d-%Y"), "%Y-%m-%d"))
```

### Issue: National data missing
```r
# Solution: Calculate population-weighted average (see pattern above)
```

### Issue: Weekly dates not on Saturday
```r
# Solution: Adjust to end-of-week Saturday
mutate(time = ceiling_date(as.Date(time), "week", week_start = 7) - 1)
```

### Issue: Multiple records per geography/time
```r
# Solution: Check for duplicates, aggregate if needed
data %>%
  group_by(geography, time, age) %>%
  summarize(value = sum(value), .groups = "drop")
```

### Issue: Source not running during dcf_build() (misidentified as bundle)

When creating a new data source, **always use `dcf::dcf_add_source("source_name")`** to initialize the `process.json`. If a `process.json` is copied from a bundle directory or manually created with incorrect fields, the source will be silently skipped or treated as a bundle during `dcf_build()`.

**Critical fields that must be correct in `process.json` for sources:**
- `"name"` must match the directory name (e.g., `"respnet"` not `"bundle_respiratory"`)
- `"type"` must be `"source"` (not `"bundle"`)
- `"scripts"` must reference `"ingest.R"` (not `"build.R"`)

**Symptoms:** `dcf_build()` output shows `"no standard data files found"` or `"processing bundle"` for what should be a source directory.

**Fix:** Update the `name`, `type`, and `scripts` fields to match the source template (see manual fix below). Never copy a bundle's `process.json` into a source directory.

### Issue: Error "process file process.json does not exist"
This is caused by failure to initialize a new datasource with `dcf::dcf_add_source()`. If this is not done, the process.json file is not properly initialized.

**Preferred solution**: Run `dcf::dcf_add_source("source_name")` to create the folder structure properly.

**Manual fix**: If you need to create the process.json manually, use this structure (replace `source_name` with your data folder name):

```json
{
  "name": "source_name",
  "type": "source",
  "scripts": [
    {
      "path": "ingest.R",
      "manual": false,
      "frequency": 0,
      "last_run": "",
      "run_time": "",
      "last_status": {
        "log": "",
        "success": true
      }
    }
  ],
  "checked": "",
  "check_results": []
}
```

### Issue: Error "raw/file.csv.gz does not exist in current working directory"
```r
# Problem: ingest.R uses relative paths and must be run from source directory
# Solution: Change to source directory before running, then change back
setwd("data/source_name")
source("ingest.R")
setwd("../..")
```

### Issue: Error "missing process file: ../ingest/process.json" when using dcf_process
```r
# Problem: Wrong directory parameter or missing project files
# Solution: From project root, just use the source name (no directory parameter)
dcf::dcf_process("source_name")

# Also ensure project.Rproj and README.md exist in the source folder
```

### Issue: Error "vec_math.arrow_binary() not implemented" when running dcf_process()

This error occurs when a script works fine when run directly but fails via `dcf_process()`. The cause is vroom's Arrow ALTREP (lazy loading) backend:

- **When running directly**: Interactive sessions may materialize data earlier or have different environment state
- **When running via dcf_process()**: Scripts run in a cleaner context where Arrow ALTREP stays active, keeping columns as Arrow binary types until an operation forces materialization

The error typically triggers when using `if_else()` with mixed types (e.g., comparing integers with Arrow-backed columns) or when `cdlTools::fips()` returns integers that get mixed with other types.

```r
# Problem: cdlTools::fips() with if_else causes Arrow type issues
mutate(geography = cdlTools::fips(statename, to='FIPS'),
       geography = if_else(statename=='United States', 0, geography))

# Solution: Use FIPS lookup merge instead (also faster)
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)
state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(geography, geography_name)

data <- data %>%
  left_join(state_fips_lookup, by = c("statename" = "geography_name")) %>%
  mutate(geography = if_else(statename == 'United States', "00", geography))

# Alternative: Disable Arrow ALTREP (less preferred)
data <- vroom::vroom("file.csv.xz", show_col_types = FALSE, altrep = FALSE)
```

### Issue: Connecticut county FIPS codes not matching

Connecticut abolished its 8 counties in 2022 and replaced them with 9 planning regions as county-equivalents. This means:

- **Old FIPS codes (pre-2022)**: `09001`-`09015` (8 counties: Fairfield, Hartford, Litchfield, etc.)
- **New FIPS codes (2022+)**: `09110`-`09190` (9 planning regions: Capitol, Greater Bridgeport, etc.)

The Census 2021 data uses old codes, while newer datasets (2022+) use new codes. Both sets are included in `resources/all_fips.csv.gz`.

```r
# For datasets using new CT planning region codes, load supplemental population data:
ct_pop <- vroom::vroom("../../resources/ct_planning_regions_pop_under5.csv.gz",
                        show_col_types = FALSE)

# Combine with standard county population data
pop_county <- bind_rows(pop_county, ct_pop)
```

**Resource files:**
- `resources/all_fips.csv.gz` - Contains both old (09001-09015) and new (09110-09190) CT codes
- `resources/ct_planning_regions_pop_under5.csv.gz` - Population under 5 years for CT planning regions (source: 2022 ACS 1-year estimates)

| New FIPS | Planning Region |
|----------|-----------------|
| 09110 | Capitol |
| 09120 | Greater Bridgeport |
| 09130 | Lower Connecticut River Valley |
| 09140 | Naugatuck Valley |
| 09150 | Northeastern Connecticut |
| 09160 | Northwest Hills |
| 09170 | South Central Connecticut |
| 09180 | Southeastern Connecticut |
| 09190 | Western Connecticut |

### Issue: Bundle does not rebuild after editing build.R

`dcf_process()` reruns a bundle only when the md5 of a file listed in its
`process.json` `source_files` differs from the stored `source_state`. It does not
look at `build.R`, and `force = TRUE` only applies to sources. So after changing
`build.R` (e.g. adding a source) with no change in the source data, nothing runs
and the "success" in `process.json` is from the previous build.

```r
# 1. add the new file to process.json source_files by hand, e.g.
#    "nccr/standard/data.csv.gz": ["nccr_incidence.parquet"]
# 2. rebuild with the stored state cleared
dcf::dcf_process("bundle_name", clear_state = TRUE)
```

`source_files` is never derived from `build.R`: `dcf_add_bundle(source_files = ...)`
seeds it and it is hand-maintained afterwards. An empty map means the bundle
rebuilds on every run (no change detection).

### Issue: `crlf-hash` error on a bundle process.json (Windows)

dcf before 0.1.1 wrote the files it generates, such as `standard/datapackage.json`,
with CRLF line endings on Windows. A bundle built after a source records the md5 of
that file in its `dist_state`, and git then commits the file with LF (see
`.gitattributes`), so the recorded hash never matches on another machine or in CI.
The `ingest-code-review` checks report this as `crlf-hash`.

Update dcf, then rebuild the bundle:

```r
remotes::install_github("dissc-yale/dcf")
packageVersion("dcf")  # 0.1.1 or later
dcf::dcf_process("bundle_name", clear_state = TRUE)
```

### Issue: `<U+2013>` appearing in docs/data_sources_index.json

`scripts/build_docs.R` was run without a UTF-8 locale, so en-dashes in the
`summary` fields were written as `<U+2013>`. Run the script with
`LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8 Rscript scripts/build_docs.R`; the index is
regenerated from the `_catalog` blocks in `measure_info.json`, so a rebuild in a
UTF-8 locale fixes it (check the `_catalog.summary` source text too).

---

## Quick Reference Commands

```r
# Check current data status
dcf::dcf_status()

# Rebuild single source (from project root)
dcf::dcf_process("source_name")

# Rebuild single bundle
dcf::dcf_process("bundle_measles")

# Full rebuild
dcf::dcf_build()

# Validate standard file format
source("scripts/validate_standard.R")
validate_standard_file("data/source_name/standard/data.csv.gz")

# Rebuild data source documentation (generates docs/index.html + resources/data_manifest.json)
Rscript scripts/build_docs.R
```

### Reviewing a pull request

Before a PR is merged, run the `ingest-code-review` skill on it (`/ingest-code-review <PR number>`, files in `.claude/skills/ingest-code-review/`). It checks the change against the QC SOP with read-only checks and reports what a person still has to look at.

---

## Validating a New Dataset (Visual QA Report)

`scripts/validate_dataset.Rmd` is a parameterized R Markdown report for visually
QA-ing any standardized dataset. It opens with a **QC SOP checklist**: one
PASS / FAIL / WARN / REVIEW line per item of the team's QC SOP (raw vs standard
missing and suppressed counts, complete dates per stratum, age bands, date
conventions, category labels against the other datasets in the same bundle, percents
per 100, a scan for gaps / flat runs / jumps / outliers, `measure_info.json` and
`_sources`, `process.json`), each linked to its detail section. Set `raw_filter`
(the `ingest.R` filters) and `raw_value_cols` to make the raw-vs-standard count a
hard check, and `compare_categories: false` to skip the cross-dataset label
comparison. It also tabulates demographic categories (and diffs
them against a prior version — by default the **previous git version of the same
file**, pulled automatically: working-tree edits vs the last commit, otherwise
the last commit vs the one before, so you can see whether variables or demographic
levels changed since the last ingest without specifying anything; set
`git_compare: false` or an explicit `old_data_file` to override), reports NA
values and lists value measures that
are >50% suppressed or >50% not asked/collected, runs format checks, plots
national + random-state time series (4 panels/row; suppressed/not-asked points
are shown but dropped from the trend line), draws state/county choropleths
(4 random years per measure in a 2×2 grid, with suppressed cells white-hatched
and not-asked/not-collected cells solid black), and can overlay a comparison
source. Confidence-bound (`_lcl`/`_ucl`) columns are auto-excluded from plots and
maps. The suppressed/not-asked map legend uses the `ggnewscale` and `ggpattern`
packages (install once with `install.packages(c("ggnewscale", "ggpattern"))`);
without them the map degrades gracefully to solid fills (and, lacking
`ggnewscale`, a caption instead of a legend entry).

Render it from R (or via "Knit with Parameters" in RStudio / VS Code):

```r
rmarkdown::render(
  "scripts/validate_dataset.Rmd",
  params = list(
    data_file     = "data/source_name/standard/data.csv.gz",  # required
    old_data_file = "",   # optional: prior version of the SAME dataset
    compare_file  = "",   # optional: a different source with SIMILAR measures
    make_maps     = TRUE  # set FALSE to skip choropleths (no internet needed)
  )
)
```

### Pandoc requirement (rendering any .Rmd outside RStudio)

RStudio bundles pandoc, but the VS Code R extension and bare `Rscript` do not, so
`rmarkdown::render()` fails with *"pandoc version 1.12.3 or higher is required
and was not found."* This repo installs and locates pandoc without admin rights:

```r
# One-time install of a user-managed pandoc (run once per machine).
# Note: if downloads fail with an SSL error, switch the method first:
#   options(download.file.method = "wininet")
install.packages("pandoc")
pandoc::pandoc_install("latest")
```

Pandoc is then activated automatically via two `.Rprofile` files, each calling
`pandoc::pandoc_activate("latest")` (version-independent — survives upgrades):

- **Project `.Rprofile`** (repo root) — sourced when R starts in the project root
  (RStudio, R console).
- **Home `.Rprofile`** (`path.expand("~")`, e.g. `…\OneDrive\Documents\.Rprofile`)
  — sourced when R starts in any other directory. **This is the one the VS Code R
  extension needs:** its "Knit" spawns R with the working directory set to the
  *document's* folder (`scripts/`), which has no `.Rprofile`, so R falls back to
  the home one. The home file is **not** in the repo, so re-create it on a new
  machine (same guarded `pandoc_activate` block as the project `.Rprofile`).

Both blocks are guarded, so they are silent no-ops if pandoc is not installed.
The pandoc binary lives in the user profile (`%LOCALAPPDATA%\r-pandoc\`) and is
**not** committed to the repo. After a fresh clone on a new machine, run the
one-time install above. Because each Knit launches a fresh R process, the fix
takes effect on the next Knit — no editor restart required.

---

## Data Manifest (Machine-Readable API)

`scripts/build_docs.R` generates two outputs:
1. **HTML documentation** (`docs/index.html`) — human-readable with tables and source links
2. **JSON manifest** (`resources/data_manifest.json`) — machine-readable contract for programmatic use

The manifest includes:
- **Direct URLs** to each dist parquet file (GitHub raw content links)
- **Column metadata** (short names, descriptions, types, units)
- **Tall-format support** — `levels` field for categorical measure columns
- **Source metadata** — description, organization, and restrictions
- **Generation timestamp** — for freshness validation

### Manifest Structure

```json
{
  "generated": "2026-06-11T14:18:00Z",
  "repository": "PopHIVE/Ingest",
  "github_raw_base": "https://raw.githubusercontent.com/PopHIVE/Ingest/main",
  "bundles": {
    "bundle_respiratory": {
      "name": "bundle_respiratory",
      "display_name": "Bundle: Respiratory",
      "dist_files": [
        {
          "filename": "rsv.parquet",
          "path": "data/bundle_respiratory/dist/rsv.parquet",
          "url": "https://raw.githubusercontent.com/PopHIVE/Ingest/main/data/bundle_respiratory/dist/rsv.parquet",
          "columns": [
            {
              "name": "geography",
              "short_name": "Geography",
              "description": "FIPS code identifier (00 = national, 2-digit = state, 5-digit = county)",
              "measure_type": "identifier",
              "unit": "FIPS code",
              "levels": null
            },
            {
              "name": "measure",
              "short_name": "Measure",
              "description": "Tall-format identifier",
              "measure_type": "category",
              "unit": "",
              "levels": {
                "epic_rsv": {"source_id": "n_rsv"},
                "gtrends_rsv": {}
              }
            }
          ]
        }
      ]
    }
  },
  "data_sources": {
    "epic": {
      "name": "epic",
      "display_name": "Epic",
      "description": "Epic Cosmos encounter data...",
      "standard_files": [...]
    }
  }
}
```

### Key Advantages Over HTML

- **Schema validation**: Programmatically compare actual parquets against expected schema
- **Automated download**: Use URLs directly in ingestion pipelines
- **Freshness**: Regenerate on every data update (not weekly), so URLs stay synchronized
- **Tool integration**: Parse JSON for dashboards, validation scripts, or metadata services

### CI/CD Integration

Update your daily data workflow to rebuild docs after each data commit:

```yaml
# .github/workflows/update_daily_data.yaml
- name: Rebuild documentation and manifest
  run: Rscript scripts/build_docs.R
- name: Commit documentation
  if: success()
  run: |
    git add docs/ resources/data_manifest.json
    git commit -m "docs: rebuild on data update"
    git push
```

This ensures `data_manifest.json` is fresh every time data changes, keeping URLs and metadata current.

---

## Updating the Data Sources Index

`docs/data_sources_index.json` is a lightweight, per-source catalog used by the
website data page. It is **fully generated** by `scripts/build_docs.R` alongside
the HTML docs and manifest, so it refreshes on every build (including the daily
GitHub Action). **Never hand-edit it.**

The hand-written text lives in each source's `measure_info.json`, under a
top-level `_catalog` block:

```json
"_catalog": {
  "name": "Display name (optional override of _sources[].name)",
  "summary": "One to two plain-English sentences describing the dataset.",
  "search_terms": ["Respiratory", "flu", "rsv"],
  "bucket": ["Infectious disease"],
  "files": { "data.csv.gz": "Vaccination uptake by vaccine and age" }
}
```

| Index field | Comes from | Notes |
|-------------|------------|-------|
| `dataset`, `github_folder`, `data_url`, `data_dictionary`, `latest_date` | computed from the repo on every build | never editable |
| `files[].dataset_link` | computed (direct raw csv.gz link) | never editable |
| `name` | `_catalog.name`, else `_sources[].name` | omit unless a more specific label is needed (e.g. the `epic_*` dirs, which otherwise all read "Epic Cosmos") |
| `summary` | `_catalog.summary` | 1–2 sentences, ~25 words, 15-year-old reading level |
| `search_terms` | `_catalog.search_terms` | website search box; ~3–4 terms, capitalized topic label(s) first, then lowercase specifics |
| `bucket` | `_catalog.bucket` | site-navigation grouping; one or more labels, reusing an existing label where one fits: `"Infectious disease"`, `"Immunization"`, `"Chronic disease"`, `"Maternal health"`, `"Youth well-being"`, `"Injury/Overdose"`, `"Social determinants of health"`, `"Rural health"`, `"Prevention"`. `[]` only if none fits |
| `files[].dataset_stratification` | `_catalog.files["<file name>"]` | keyed by bare file name; ~5-word noun phrase |

### Defaults when a `_catalog` field is absent

- `name` → `_sources[].name`.
- `summary` → a mechanical extractive stub (first sentence of the `_sources`
  descriptions), plus a build warning (below).
- `search_terms` and `bucket` → both from bundle membership
  (`bundle_chronic_diseases` → `"Chronic diseases"`). They are two independent
  fields: deleting one from `_catalog` re-derives only that one, and an explicit
  `[]` is respected as an intentional "none" and sticks.
- a file with no key in `_catalog.files` → a blurb derived from the file name
  (`"Stratified by <tokens>."` / `"Overall; no stratification beyond time and
  geography."`). Both are placeholders, never ship them.

**Warning — never blank a `summary` and run `build_docs.R` on its own.** A
blanked `_catalog.summary` falls back to the extractive stub, which reads as an
abrupt, often mid-sentence fragment — this has already happened once and
silently flattened nearly every dataset's hand-written summary in a single
commit. The sequence must always be: write the real replacement text into
`_catalog` **before** running `Rscript scripts/build_docs.R` — never
blank-then-rebuild-then-fill. `build_docs.R` prints `WARNING: <dataset> has no
hand-written summary in measure_info.json _catalog` whenever it falls back,
precisely so this regression is visible in build/CI logs instead of slipping
through silently — treat that warning line as a signal to stop and write a real
summary before committing.

### After ingesting a new dataset

1. **Write `_catalog`** into `data/<source_name>/measure_info.json` — `summary`,
   `search_terms`, `bucket`, and one `files` entry per `standard/*.csv.gz`.
2. **Rebuild** from the repo root:
   ```r
   Rscript scripts/build_docs.R
   ```
3. **Verify** the generated entry in `docs/data_sources_index.json` and **commit**
   `measure_info.json` together with the regenerated `docs/` and
   `resources/data_manifest.json`.

---

## Adding a New Data Source: Step-by-Step

1. **Create folder structure**
   ```r
   dcf::dcf_add_source("new_source")
   ```

2. **Edit `ingest.R`**: Follow template above, adapting for source format

3. **Create `measure_info.json`**: Add entries for all output variables

4. **Test transformation**
   ```r
   source("data/new_source/ingest.R")
   ```

5. **Validate output**
   ```r
   validate_standard_file("data/new_source/standard/data.csv.gz")
   ```

6. **Add to bundle**: Update relevant `bundle_*/build.R` and `process.json`

7. **Rebuild bundle**
   ```r
   dcf::dcf_process("bundle_category", ".")
   ```

8. **Update documentation**: The data source documentation is auto-generated from `measure_info.json` files
   ```r
   Rscript scripts/build_docs.R
   ```
   This generates `docs/index.html` with variable tables and source information. The GitHub Action will also rebuild docs automatically when `measure_info.json` files change.

9. **Commit changes**: Include raw data sample, ingest.R, measure_info.json, standard output, and updated docs/

---

## Contact and Resources

- **Processing Documentation**: https://pophive.github.io/processing-documentation/
- **dcf Package**: https://dissc-yale.github.io/dcf/
- **Data Status Report**: https://dissc-yale.github.io/dcf/report/?repo=PopHIVE/Ingest
- **Feedback Form**: https://docs.google.com/forms/d/e/1FAIpQLSchAasiq7ovCCNz9ussb7C2ntkZ-8Rjc7-tNSglkf5boS-A0w/viewform