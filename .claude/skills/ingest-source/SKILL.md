---
name: ingest-source
description: Ingest a new data source into the PopHIVE/Ingest repository — creates the folder structure via the dcf R package (required), writes an ingest.R script that standardizes raw data into wide format, and generates measure_info.json including the _catalog block that drives the website data-sources index. Also covers the alternative repo-per-source pattern (e.g. arbonet, crisis-text-line), where the source's ingest.R lives in its own standalone PopHIVE repo (no dcf calls) and Ingest keeps a thin pull-script. Use when the user wants to add a new CDC/Socrata/URL/file-based data source, mentions "ingest", "new data source", or provides a dataset ID to onboard.
---

# ingest-source

Ingest a new data source: create the folder structure, write the ingest.R script to standardize raw data, and create the measure_info.json.

## Usage

```
/ingest-source <source_name> [description of data source and where to get it]
```

## Description

End-to-end skill for adding and ingesting a new data source into the PopHIVE/Ingest repository. This skill:

1. Creates the folder structure **exclusively via `dcf::dcf_add_source()`** — never by hand
2. Examines the raw data to understand its structure
3. Writes an `ingest.R` script that transforms raw data into the standard wide format
4. Creates a `measure_info.json` documenting all output variables **and a `_catalog` block**
   carrying the catalog text (`summary`, `search_terms`, `bucket`, per-file stratification)
   that the website data-sources page shows
5. Runs `scripts/build_docs.R`, which generates `docs/data_sources_index.json` from that
   `_catalog` block

## Instructions

When the user invokes this skill:

### Phase 1: Create Folder Structure

**CRITICAL — this phase is non-negotiable.** The directory and **every file inside it** MUST be
created by the `dcf` R package via `dcf::dcf_add_source()`. This is the only supported way to
initialize a source.

**You MUST NOT:**
- Create `data/<source_name>/` (or any subdirectory) with `mkdir`, `New-Item`, or the Write tool
- Hand-write `process.json`, or copy one from another source or from a `bundle_*` directory
- Scaffold empty `ingest.R` / `measure_info.json` files before running `dcf_add_source()`
- Work around a missing/broken `dcf` installation by writing the structure manually

**Why `process.json` in particular:** `dcf_add_source()` writes `process.json` with the exact
`name`, `type: "source"`, and `scripts: [{path: "ingest.R", ...}]` fields that `dcf_build()` and
`dcf_process()` depend on. A hand-written or copied `process.json` causes the source to be
silently skipped or misidentified as a bundle during `dcf_build()` (symptoms: "no standard data
files found", "processing bundle", or `process file process.json does not exist`). These failures
are quiet and easy to miss, so there is no acceptable shortcut.

**If `dcf_add_source()` fails** (package not installed, R not found, permissions), STOP and report
the error to the user. Do not proceed to Phase 4/5 and do not fabricate the structure — fix the
`dcf` installation first (`install.packages("dcf")` or `remotes::install_github("dissc-yale/dcf")`).

Steps:

1. **Validate the source name**:
   - Must be lowercase with underscores (e.g., `cdc_flu_data`, `epic_diabetes`)
   - No spaces or special characters
   - Should be descriptive of the data source

2. **Detect the R installation** (Windows only). Find available R versions:
   ```bash
   powershell -Command "Get-ChildItem 'C:\Program Files\R' | Select-Object Name"
   ```
   Use the most recent version found (e.g., `R-4.3.0`).

3. **Run the dcf command** from the project root:

   **On Windows**, use PowerShell with the detected R version:
   ```bash
   cd "<project_root>" && powershell -Command "& 'C:\Program Files\R\<R_VERSION>\bin\Rscript.exe' -e \"dcf::dcf_add_source('<source_name>')\""
   ```
   Replace `<R_VERSION>` with the detected version (e.g., `R-4.3.0`).

   **On macOS/Linux**:
   ```bash
   cd "<project_root>" && Rscript -e 'dcf::dcf_add_source("<source_name>")'
   ```

4. **Verify the created structure** — confirm `dcf` actually produced all of it:
   ```
   data/<source_name>/
   ├── raw/                  # For downloaded source files
   ├── standard/             # For standardized output files
   ├── ingest.R              # Transformation script (filled in below)
   ├── measure_info.json     # Variable metadata (filled in below)
   └── process.json          # Processing state (dcf-generated — DO NOT hand-edit or create)
   ```

5. **Confirm `process.json` is correct** before continuing. Read it and verify:
   - `"name"` matches the source directory name exactly
   - `"type"` is `"source"` (not `"bundle"`)
   - `"scripts"` references `"ingest.R"` (not `"build.R"`)

   If any of these are wrong, the source was not initialized properly — re-run
   `dcf::dcf_add_source()` rather than patching the file by hand.

From this point on, only `ingest.R` and `measure_info.json` are edited by you. `process.json` is
owned by `dcf` and is updated at runtime through `dcf::dcf_process_record()` inside `ingest.R`.

### Alternative to Phase 1: the source lives in its own repo

Some sources are ingested into their own standalone repo under the PopHIVE GitHub org instead of
living inside `PopHIVE/Ingest` as `data/<source_name>/`. Two sources already follow this pattern:
[`PopHIVE/arbonet`](https://github.com/PopHIVE/arbonet) (CDC ArboNET arboviral disease data) and
`PopHIVE/crisis-text-line` (Crisis Text Line contact data). The default for a new
source is a folder inside Ingest created with `dcf`. Per the team's QC SOP, reach for this
pattern only when the raw data is very large relative to the standard file, is proprietary, or
is another documented exception.

This is a two-repo handoff:

- The **standalone repo** (`PopHIVE/<source_name>`) does the real ingestion work: downloads raw
  data, transforms it, and writes `standard/*.csv.gz` and `measure_info.json`. It does **not** use
  the `dcf` package at all — no `dcf::dcf_add_source()`, no `dcf::dcf_process_record()`. It
  hand-rolls its own idempotency check in `process.json` (an MD5 fingerprint of the raw download,
  or a simpler "latest vintage year" check — whichever fits the source; see arbonet for the
  fingerprint approach).
- `PopHIVE/Ingest` keeps a thin **pull-script** at `data/<source_name>/ingest.R` that does nothing
  but download the standalone repo's `standard/*.csv.gz` and `measure_info.json` from
  `raw.githubusercontent.com` into its own `data/<source_name>/standard/` folder, where they get
  committed and feed bundles exactly as before. This pull-script *does* still call
  `dcf::dcf_process_record()` — only the standalone repos have dropped `dcf`, not Ingest itself.

Because Claude never commits or pushes to a PopHIVE remote, prepare both repos' contents locally
and hand the user the exact `gh repo create` / `git` commands to run themselves.

**Setting up the standalone repo:**

1. **Naming**: prefer hyphens for multi-word source names to match the majority convention
   (`hud-chas`, `bureau-labor-statistics`, `usda-food-access`, `crisis-text-line`), though a
   single-word name is fine as-is (`arbonet`). This differs from the underscore convention used
   for in-repo sources (`cdc_flu_data`).
2. **Create the local folder** (a plain local directory, not a git action):
   ```
   mkdir -p <source_name>/raw <source_name>/standard
   ```
3. **Target structure** (repo root — no `data/<source_name>/` nesting):
   ```
   <source_name>/
   ├── raw/                  # downloaded source files — gitignored, never committed
   ├── standard/             # standardized output files
   ├── ingest.R              # download + transform script (no dcf:: calls)
   ├── measure_info.json     # variable metadata, INCLUDING the _catalog block (see Phase 5)
   ├── process.json          # hand-rolled idempotency state, written by ingest.R itself
   ├── .gitignore            # must ignore raw/
   ├── .gitattributes        # `* text=auto`
   └── README.md             # what's ingested, output columns, caveats, "consumed by" pointer
   ```
4. Once the files below are written locally, give the user the commands to create and populate
   the repo themselves:
   ```
   gh repo create PopHIVE/<source_name> --public --source=. --remote=origin
   git add .
   git commit -m "Initial ingest of <source_name>"
   git push -u origin main
   ```

Phases 2–4 below (gather info, examine raw data, write `ingest.R`) still apply — just write
`ingest.R` at the repo root with hand-rolled state tracking instead of
`dcf::dcf_process_record()`, and skip the `dcf::dcf_add_source()` call above entirely.

**Technical guidance for the download step** — some sources need special handling to get past bot
protection, or don't publish on a fixed schedule:

- **Akamai-fronted CDC pages** (`www.cdc.gov`) 403 most non-browser clients — use
  `download.file(url, dest, method = "libcurl", mode = "wb", quiet = TRUE)`; `httr`/plain curl
  often don't get through.
- **AWS WAF JS-challenge pages** (e.g. `huduser.gov`) return a 202 with no content to a bare
  `download.file()`. Visit the HTML page first with a shared `httr::handle()`, then reuse that
  same handle for the actual download.
- **No fixed release schedule** (e.g. HUD CHAS's 5-year ACS windows): probe forward from a
  known-good starting point (e.g. increment the vintage year and check for a 200) rather than
  hard-coding the current vintage.
- **Geography**: if the raw data already carries Census geoid-style strings, a simple prefix strip
  may be all that's needed (e.g. `sub("^0500000US", "", geoid)` for county-level data) — don't
  reach for the FIPS crosswalk if the raw geography is already usable. When conversion genuinely
  is needed, fetch the canonical crosswalk at runtime rather than vendoring a copy, so the
  standalone repo stays in step with Ingest:
  ```r
  FIPS_URL <- "https://raw.githubusercontent.com/PopHIVE/Ingest/main/resources/all_fips.csv.gz"
  download.file(FIPS_URL, "raw/all_fips.csv.gz", method = "libcurl", mode = "wb", quiet = TRUE)
  all_fips <- vroom::vroom("raw/all_fips.csv.gz", show_col_types = FALSE)
  ```

**`measure_info.json` still needs the `_catalog` block.** Follow Phase 5 below exactly, including
the `_catalog` block (`summary`, `search_terms`, `bucket`, `files`) — this drives the website's
data-sources index, and that dependency doesn't go away just because the source lives in its own
repo. Write it into `measure_info.json` at the standalone repo's root, following the same rules
and examples as an in-repo source (see arbonet's `measure_info.json` for a worked example of
`_catalog` alongside a `variants`-based schema for its six diseases).

Because the standalone repo's own re-runs of `ingest.R` may regenerate `measure_info.json` without
knowing about `_catalog` (it's Ingest/website-specific metadata, not something the source repo's
own logic needs), the Ingest-side pull-script must preserve whatever `_catalog` block is already
committed locally across re-pulls, rather than blindly overwriting it with whatever the upstream
repo currently has:

```r
# =============================================================================
# {SOURCE_NAME} Data
# Source: https://github.com/PopHIVE/{source_name}
# Pulls pre-processed standard files from the {source_name} repository.
# =============================================================================

library(dplyr)

process <- dcf::dcf_process_record()

base_url <- "https://raw.githubusercontent.com/PopHIVE/{source_name}/main"

standard_files <- c(
  "data.csv.gz"        # match whatever the standalone repo actually writes,
                        # e.g. data_state.csv.gz / data_county.csv.gz
)

current_hashes <- list()

for (f in standard_files) {
  url  <- paste0(base_url, "/standard/", f)
  dest <- file.path("standard", f)

  tryCatch({
    download.file(url, dest, mode = "wb", quiet = TRUE)
    current_hashes[[f]] <- tools::md5sum(dest)
  }, error = function(e) {
    message("Warning: failed to download ", f, ": ", e$message)
  })
}

# Preserve the local `_catalog` block (drives the website data-sources index)
# across re-downloads: the upstream measure_info.json doesn't carry it, so
# overwriting the file outright would erase it on every ingest run.
local_catalog <- NULL
if (file.exists("measure_info.json")) {
  local_catalog <- tryCatch({
    jsonlite::fromJSON("measure_info.json", simplifyVector = FALSE)[["_catalog"]]
  }, error = function(e) NULL)
}

tryCatch({
  download.file(
    paste0(base_url, "/measure_info.json"),
    "measure_info.json",
    mode = "wb",
    quiet = TRUE
  )
  if (!is.null(local_catalog)) {
    downloaded <- jsonlite::fromJSON("measure_info.json", simplifyVector = FALSE)
    downloaded[["_catalog"]] <- local_catalog
    jsonlite::write_json(downloaded, "measure_info.json", auto_unbox = TRUE, pretty = TRUE)
  }
}, error = function(e) {
  message("Warning: failed to download measure_info.json: ", e$message)
})

if (!identical(process$raw_state, current_hashes)) {
  process$raw_state <- current_hashes
  dcf::dcf_process_record(updated = process)
}
```

This pull-script does no transformation at all — it's purely a fetch, which is why it still calls
`dcf::dcf_process_record()` even though the standalone repo doesn't. The pulled
`standard/*.csv.gz` and `measure_info.json` files are committed inside `PopHIVE/Ingest` too (not
gitignored there), so bundles reference `data/<source_name>/standard/...` exactly as they did
under the old single-repo pattern. Phases 6 and 7 below (validate/report, rebuild docs) still run
against the pulled files inside Ingest.

### Phase 2: Gather Information

Ask the user (if not already provided):
- **Data source URL or file location**: Where is the raw data? (CDC Socrata dataset ID, direct URL, API, or local file)
- **What does the data measure?**: Brief description of the outcomes/variables
- **Geographic level**: National, state, county, or multiple?
- **Time resolution**: Weekly, monthly, annual?
- **Demographic breakdowns**: Age, race/ethnicity, sex, other?

If the user has already placed raw files in the `raw/` directory, examine them directly. If the user provides a URL or dataset ID, note it for the download step in ingest.R.

### Phase 3: Examine Raw Data

Before writing any code, understand the raw data structure:

1. **If raw files exist**: Read the first 20-30 rows to understand columns, types, and values
2. **If a CDC dataset ID is provided**: Note it for `dcf::dcf_download_cdc()` — the raw file will be at `raw/{dataset-id}.csv.xz`
3. **If a URL is provided**: Note it for `download.file()` in ingest.R

Identify:
- All column names and their meanings
- Which columns map to `geography`, `time`, and demographic dimensions (`age`, `sex`, `race_ethnicity`)
- Which columns contain outcome/measure values
- Any filtering needed (e.g., selecting specific record types, removing aggregates)
- Geographic format (state names, abbreviations, FIPS codes, county names)
- Date format in the raw data

### Phase 4: Write ingest.R

Write the `ingest.R` script at `data/<source_name>/ingest.R` following these rules:

#### Script Structure

```r
# =============================================================================
# {SOURCE_NAME} Data Ingestion
# Source: {URL or description}
# =============================================================================

library(dplyr)

# Initialize process record
process <- dcf::dcf_process_record()

# --- 1. Download raw data ---
# (Use dcf::dcf_download_cdc(), download.file(), or other method)

# --- 2. Check for changes ---
if (!identical(process$raw_state, raw_state)) {

  # --- 3. Read raw data ---
  # --- 4. Transform to standard wide format ---
  # --- 5. Write standardized output ---
  # --- 6. Update process record ---

  process$raw_state <- raw_state
  dcf::dcf_process_record(updated = process)
}
```

#### Output Format: Standard Wide Format

The standardized output MUST be in **wide format** with:

- **Index columns**: `geography`, `time`, and optionally `age`, `sex`, `race_ethnicity` (one row per unique combination)
- **Value columns**: Each unique outcome variable gets its own column

#### Column Naming Convention

All value columns MUST follow this naming pattern:

```
{prefix}_{descriptive_name}
```

Where:
- **`{prefix}`**: A short identifier for the data source (e.g., `wastewater`, `nssp`, `acs`, `respnet`, `epic`). This should match or abbreviate the source directory name. Use the same prefix for ALL value columns from this source.
- **`{descriptive_name}`**: A short, descriptive name for the specific measure (e.g., `covid`, `flu`, `rsv`, `hospitalization_rate`, `pct_vaccinated`)

Examples of good column names:
- `wastewater_covid`, `wastewater_flua`, `wastewater_rsv`
- `nssp_pct_visits_covid`, `nssp_pct_visits_flu`, `nssp_pct_visits_rsv`
- `respnet_rate_covid`, `respnet_rate_rsv`, `respnet_rate_flu`
- `brfss_pct_obesity`, `brfss_pct_diabetes`, `brfss_pct_depression`
- `acs_pop_total`, `acs_pop_male`, `acs_pct_poverty`

Rules:
- All lowercase with underscores
- Prefix is consistent across all columns from the same source
- Names should be short but unambiguous
- Avoid redundancy (don't repeat "rate" if measure_type already says it's a rate)

#### Geography Handling

- Convert state names/abbreviations to FIPS codes using `resources/all_fips.csv.gz` (preferred, fast)
- National level = `"00"`
- State = 2-digit FIPS string (e.g., `"06"`)
- County = 5-digit FIPS string (e.g., `"06037"`)
- See CLAUDE.md for FIPS lookup patterns

```r
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)

# For state abbreviations:
state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(geography, state)

# For state names:
state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(geography, geography_name)
```

#### Time Handling

- Format as `YYYY-mm-dd`
- Weekly data: use Saturday at end of epiweek
- Monthly data: use last day of month
- Annual data: use `YYYY-12-31`

#### National Averages

If the raw data does not include national-level aggregates, calculate population-weighted averages for state-level data and append with `geography = "00"`.

#### Data Quality

- Handle suppressed values: either leave them missing, or impute a placeholder (usually 5 for a suppressed `<10` or `1-10` cell, never 0) and mark it with `suppressed_flag = 1`. Rates for imputed cells are computed from the placeholder. The number of missing plus flagged cells in the standard file must match the missing and suppressed cells in the raw file
- Remove or filter irrelevant rows (totals that would cause double-counting, non-standard geographies)
- Ensure no duplicate rows per (geography, time, demographic) combination
- Every date is present for every stratum. If the source skips dates, decide with the user whether to impute, and flag any imputed value

#### Conventions Bundles, pophive.org and the MCP Server Rely On

Standard files feed bundles, and bundle `dist/` files are served by pophive.org and the PopHIVE MCP server. The MCP server's checklist (summarized under "MCP bundle rules" in `.claude/skills/ingest-code-review/references/sop-checklist.md`) can only be met downstream if the standard file already follows these:

- **Column names**: lowercase letters, digits and `_` only, starting with a letter.
- **Geography**: FIPS codes as strings, never numbers. DC (`"11"`) and territories get their real codes, never a blank or `NA`. Keep state and county rows in separate files (`data_state.csv.gz`, `data_county.csv.gz`) when both exist. Keep the national `"00"` rows.
- **Time**: every value row has a valid `YYYY-mm-dd` date. Never put season or range labels such as `2019-2020` in the time column; map them to a date by the conventions in CLAUDE.md and, if needed, keep the label in a separate column.
- **All-groups rows**: every stratifier column (`age`, `sex`, `race_ethnicity`, `vaccine`, `insurance`, …) has an all-groups level, `Overall` (or `Total` where the bundle the source feeds already uses it; never both in one file). If the source doesn't publish it, compute it where that's valid, or ask the user.
- **Stratifiers**: one stratifier per column, 60 levels or fewer each. No generic `stratum_type` + `stratum` pair. Labels match those other PopHIVE datasets use (CLAUDE.md lists age, race/ethnicity and sex labels), and every recoding from the raw label is faithful (don't collapse "Medicaid + CHIP" into "Medicaid").
- **Values and units**: one unit per value column. Percents are 0–100, never 0–1. No placeholder numbers such as `-999`, and no text markers left in numeric columns.
- **No empty shell rows**: drop rows where every value column is missing, unless the row is a flagged suppressed cell.
- **Series kind**: say in the `measure_info.json` description whether a measure is incident, cumulative (and when it resets) or a level.
- **Revisions**: if the source revises recent weeks, say so in the `_sources` description.
- **Bounds**: confidence bounds come in pairs (`_lcl` and `_ucl`).

#### Output Writing

```r
vroom::vroom_write(data_standard, "standard/data.csv.gz", ",")
```

If state and county data are separate, write to `standard/data_state.csv.gz` and `standard/data_county.csv.gz`, or combine into a single file.

### Phase 5: Write measure_info.json

Create `data/<source_name>/measure_info.json` with an entry for every value column in the standardized output. Follow the schema from CLAUDE.md.

#### For Each Value Column

```json
{
  "column_name": {
    "id": "column_name",
    "short_name": "Human-readable short name",
    "long_name": "Full descriptive name",
    "category": "respiratory|immunization|chronic|injury|demographic",
    "short_description": "One sentence description.",
    "long_description": "Detailed description with methodology notes.",
    "statement": "Template: 'In {location}, the {measure} was {value}.'",
    "measure_type": "Incidence|Prevalence|Rate|Percent|Count",
    "unit": "Cases per 100,000|Percent|Count",
    "time_resolution": "Week|Month|Year",
    "sources": [{ "id": "source_id" }]
  }
}
```

#### Use Variants When Columns Follow a Pattern

If multiple columns share the same structure differing only by a variant (e.g., `wastewater_covid`, `wastewater_flu`, `wastewater_rsv`), use the `variants` mechanism:

```json
{
  "{prefix}_{variant}": {
    "short_name": "{prefix}: {variant.short_name}",
    "long_name": "Full name of {variant.short_name}",
    "variants": {
      "covid": { "short_name": "COVID-19" },
      "flu":   { "short_name": "Influenza" },
      "rsv":   { "short_name": "RSV" }
    },
    ...
  }
}
```

#### Units and Measure Types

Every value entry needs `measure_type` and `unit` that match the scale of the data (a `Percent` unit next to 0–100 values). A rate's unit names its denominator (`Cases per 100,000`). These carry through to the bundle `measure_info.json`, where the MCP server reads them for each level of the measure column.

#### Always Include `_sources`

If the source has several datasets (e.g. NSSP ED visits and labs), only the first `_sources` description is shown, so write it to cover the whole source.

```json
{
  "_sources": {
    "source_id": {
      "name": "Full source name",
      "url": "https://...",
      "organization": "Organization name",
      "organization_url": "https://...",
      "description": "Detailed narrative description.",
      "restrictions": "License and usage restrictions."
    }
  }
}
```

#### Always Include `_catalog`

`_catalog` is the **source of truth for the website data-sources catalog**.
`scripts/build_docs.R` reads it to generate each dataset's entry in
`docs/data_sources_index.json` — that file is fully generated output and must never be
hand-edited. Write `_catalog` as the last top-level key, after `_sources`:

```json
{
  "_catalog": {
    "name": "Display name (OPTIONAL — omit unless it must differ from _sources[].name)",
    "summary": "One to two plain-English sentences describing the dataset.",
    "search_terms": ["Respiratory", "flu", "rsv"],
    "bucket": [],
    "files": {
      "data.csv.gz": "How this file is stratified beyond time and geography",
      "data_county.csv.gz": "..."
    }
  }
}
```

Everything else in the index entry (`github_folder`, `data_url`, `data_dictionary`,
`latest_date`, and the `dataset_link` URLs) is computed from the repo on every build.

**`name`** — omit it. `build_docs.R` falls back to `_sources[].name`, which is right
almost always. Only set it when one source directory needs a label more specific than its
source name — e.g. the `epic_*` directories, which would otherwise all read "Epic Cosmos"
(`epic_concussions` → `"Epic Concussions"`, `epic_injury` → `"Epic Injury"`).

**`summary`** — one to two sentences, **~25 words** (the existing catalog runs 12–70).
Write at roughly a 15-year-old reading level: short sentences, everyday words, one idea
each. Derive it from the `_sources` `description` field(s) — read **all** `_sources`
entries, since a multi-source dataset covers several things — but compress hard; the
catalog summary is a "should I click this?" blurb, not the methodology. Cut model names,
survey-instrument citations, ICD code lists, catchment sizes, and lag times; those stay in
`_sources.description`. Expand an acronym on first use unless it is in the dataset name.
No preamble, no quotes, no markdown.

The house pattern is *`<source short name> <verb> <what it measures>`*:

- `"The NSSP records the percentage of emergency department patient visits for RSV, flu, and COVID-19."`
- `"NARMS tracks antimicrobial resistance in bacteria infecting people and animals in the food supply chain."`
- `"Annual average county unemployment rate from the BLS's LAUS program, covering the labor force ages 16 and older."`
- `"SchoolVaxView monitors vaccination coverage among U.S. school-aged children. Data are collected annually by states, territories, and select local jurisdictions through school vaccination assessments, which review student vaccination records at kindergarten entry."`

**`search_terms`** — the website search box matches on these. **Typically 3–4 terms**
(range 1–9), ordered *topic label(s) first, then specific keywords*:

1. **Topic labels**, capitalized. Start from the labels of the bundles that consume this
   source (`bundle_chronic_diseases` → `"Chronic diseases"`), then reuse the established
   vocabulary rather than inventing a synonym: `Antimicrobial resistance`, `Cancer
   screening`, `Childhood immunizations`, `Chronic diseases`, `County access`, `Enteric
   diseases`, `Injury and overdose`, `Maternal health`, `Measles`, `Preventative
   services`, `Respiratory`, `Rural health`, `Vector borne`, `Youth wellbeing`.
2. **Specific keywords**, lowercase — how a visitor would actually type it: disease and
   pathogen names, colloquial synonyms, and the domain words behind the measures
   (`flu`, `rsv`, `overdose`, `gun`, `firearm`, `hep b`, `diarrhea`, `unemployment`,
   `heat`, `food access`, `traumatic brain injury`, `maternal mortality`).

Examples: `["Respiratory", "flu", "rsv", "Covid"]`, `["Childhood immunizations", "Measles"]`,
`["Rural health", "unemployment", "labor force", "economic determinants"]`,
`["Maternal health", "maternal mortality", "maternal deaths", "pregnancy-related deaths"]`.

**`bucket`** — the site-navigation grouping. Every entry MUST come from this fixed list —
never invent a new category string or reuse a `search_terms` topic label as a bucket:

- `Infectious disease`
- `Chronic disease`
- `Immunization`
- `Injury/Overdose`
- `Youth well-being`
- `Rural health`
- `Prevention`
- `Social determinants of health`
- `Maternal health`

A dataset can belong to more than one bucket, e.g. `["Injury/Overdose", "Youth well-being"]`.
If none of these genuinely fits a new dataset, ask the user rather than adding a category
to this list yourself. (`bucket` and `search_terms` are independent fields. Omitting either
from `_catalog` re-derives it from bundle membership on the next build; an explicit `[]` is
respected as an intentional "none" and sticks.)

**`files`** — one key per `standard/*.csv.gz` the ingest produces, mapping **file name**
(not path or URL) to a short blurb saying what that file holds and how it is stratified
**beyond time and geography**. The stratifiers are exactly the non-`time`, non-`geography`,
non-value columns (`age`, `sex`, `race_ethnicity`, `serotype`, `vaccine`, `virus`,
`grade`, …); read a header with `vroom::vroom(path, n_max = 0)`.

Keep each to a **noun phrase of ~5 words** (the existing catalog runs 2–16, no trailing
period). Multi-file sources: say what distinguishes each file from its siblings.
Single-file sources: still name the stratifiers — do not leave a `"Stratified by <tokens>."`
or `"Overall; no stratification beyond time and geography."` placeholder. Only when a file
genuinely has no dimension beyond time and geography, name its measure instead.

```json
"files": {
  "data.csv.gz":            "Vaccination uptake by vaccine and age",
  "data_insurance.csv.gz":  "Vaccination uptake by vaccine and insurance coverage type",
  "data_urban.csv.gz":      "Vaccination uptake by vaccine and urban/rural residence"
}
```

More: `"County level unemployment rates"`, `"School-level vaccination and exemption rates"`,
`"Antimicrobial resistance in people by antimicrobial agent"`, `"Rt data by state"`,
`"Weekly measles case counts"`.

### Phase 6: Validate and Report

After writing all files:

1. **Check file structure**: Verify `ingest.R`, `measure_info.json`, and the dcf-generated
   `process.json` all exist, and that `process.json` still has `type: "source"`, the correct
   `name`, and `scripts: ["ingest.R"]`. If `process.json` is missing, the source was not created
   with `dcf::dcf_add_source()` — go back to Phase 1 and do so; do not write the file yourself.
2. **If raw data is available**: Offer to run the ingest.R script to test. Check the output for warnings and errors, and investigate each one. If the script already ran successfully once, it skips reprocessing until the raw data changes, so after an edit clear the stored state in `process.json` (or run the code inside the change-detection conditional by hand) to actually test the edit.
2a. **Verify against the original source**: after the standard file exists, compare it with the raw file in code, following rule 11 of `.claude/skills/pophive-code-review/SKILL.md`: row and stratum counts, a join-and-diff of values (after undoing documented transformations), totals, missing and suppressed counts, category mapping, date range, and a few numbers against the source's published dashboard or table. Report any mismatch to the user before moving on.
3. **Run the visual QA report for each standardized output file**: For every `standard/data*.csv.gz` file the ingest produced (e.g. `standard/data.csv.gz`, plus `standard/data_state.csv.gz` / `standard/data_county.csv.gz` if split), render `scripts/validate_dataset.Rmd` against it and open the result as a pop-up browser window — do **not** let the report be written into the repo. Render to the OS temp directory and open it with `browseURL()` instead of the default in-place output:

   ```r
   standard_files <- list.files(
     "data/<source_name>/standard",
     pattern = "\\.csv\\.gz$", full.names = TRUE
   )

   for (f in standard_files) {
     rel_path <- sub("^.*(data/.*)$", "\\1", f)  # path relative to project root
     report <- rmarkdown::render(
       "scripts/validate_dataset.Rmd",
       output_file = tempfile("validate_", fileext = ".html"),
       output_dir  = tempdir(),
       params  = list(data_file = rel_path),
       envir   = new.env(),
       quiet   = TRUE
     )
     utils::browseURL(report)
   }
   ```

   Run this from the project root (the Rmd's `project_root: ".."` param resolves `data_file` relative to it). Because `output_file`/`output_dir` point at `tempdir()`, nothing lands in `scripts/` or `data/<source_name>/`; `rmarkdown::render()`'s default `clean = TRUE` also removes any intermediate knitting artifacts, and `browseURL()` pops the finished HTML report open in the user's default browser as its own window/tab. Requires pandoc to be set up per the "Pandoc requirement" section of CLAUDE.md — if rendering fails with a pandoc-not-found error, point the user there. Do this for each standardized file even if `git_compare` finds no prior version (a brand-new source has no history yet, so the report just skips that section).
4. **Report what was created**:
   - Source directory path
   - List of standardized output columns (prefix + name)
   - Geographic levels covered
   - Time resolution
   - Next steps (run ingest, add to bundle, etc.)

### Phase 7: Regenerate the Docs and Data Sources Index

Once the source's `standard/*.csv.gz` files exist and `measure_info.json` has its
`_catalog` block (Phase 5), the website catalog entry is just a build away.
`docs/data_sources_index.json` is **fully generated** by `scripts/build_docs.R`
(which also runs automatically every day and on every `measure_info.json`
change) — **never hand-edit it**; edit `_catalog` in `measure_info.json` and
rebuild.

1. **Rebuild.** From the repo **root** (not `docs/`):
   ```powershell
   Rscript scripts/build_docs.R
   ```
   This rewrites `docs/index.html`, `resources/data_manifest.json`, and
   `docs/data_sources_index.json`.

2. **Watch for the fallback warning.** If `_catalog.summary` is missing or empty,
   the build prints:
   ```
   WARNING: <dataset> has no hand-written summary in measure_info.json _catalog
   ```
   and falls back to a mechanical first-sentence stub, which reads as an abrupt
   fragment. Treat that line as a stop signal: write a real `_catalog.summary`
   and rebuild.

3. **Verify** the new entry in `docs/data_sources_index.json`: the `summary`,
   `search_terms`, and `bucket` match what you wrote in `_catalog`; `latest_date`
   looks right; and `files` has one entry per `standard/*.csv.gz`, each with a
   `dataset_link` pointing at a real file and the `dataset_stratification` you
   wrote. A `"Stratified by <tokens>."` blurb means `_catalog.files` is missing
   that file name (the keys are bare file names — no path, no URL).

**Commit** `data/<source_name>/measure_info.json` together with the regenerated
`docs/` and `resources/data_manifest.json`.

## Example

User: `/ingest-source nssp_ili CDC NSSP ILI data, dataset ID abc-1234, state and county level weekly ED visits for ILI`

The skill would:
1. Run `dcf::dcf_add_source("nssp_ili")` to create the directory and all of its contents, then
   verify the generated `process.json`
2. Write `ingest.R` that downloads via `dcf::dcf_download_cdc("abc-1234", ...)`, transforms to wide format with columns like `nssp_ili_pct_visits`
3. Write `measure_info.json` with entries for each output column, plus a `_catalog` block
   holding the dataset `summary`, `search_terms`, `bucket`, and a per-file stratification blurb
4. Run `Rscript scripts/build_docs.R` to regenerate `docs/data_sources_index.json` from that
   `_catalog`, verify the entry, and commit
5. Report the created structure and suggest next steps
