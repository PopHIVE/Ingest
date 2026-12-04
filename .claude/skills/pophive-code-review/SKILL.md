---
name: pophive-code-review
description: >-
  Data quality and GitHub best-practice guardrails for working in any repository under the PopHIVE GitHub organization (including PopHIVE/Ingest and PopHIVE/us-rates). Use this whenever writing, editing, or reviewing code, ingest scripts, measure_info.json, bundles (e.g. bundle_chronic_diseases, bundle_respiratory), or commits/branches for PopHIVE — even if the user doesn't explicitly ask for a "review." Make sure to consult this before touching PopHIVE code, proposing a git commit or branch, adding a new data source, building or reviewing a bundle, or judging whether data is wide vs. long format. Covers never assuming variable meaning, branch hygiene, adding new sources inside PopHIVE/Ingest with dcf, avoiding hard-coded values, wide/long format conventions, bundle conventions (reading from existing ingest outputs rather than raw sources, standard bundle output pattern, scope clarity, MCP server servability), data integrity and small-cell suppression checks, verifying standardized values against the original raw/published source, measure_info.json and process.json review, PR/merge/changelog practice, flagging unrelated commits/dead code/redundant comments, and a hard rule that Claude never commits or pushes.
---

# PopHIVE Code Review

Ambient guardrails for PopHIVE work. This is not a one-shot "run a review" tool — once this skill is loaded, apply these checks continuously, inline, as you work. Only surface a flag when something actually violates a rule below; don't narrate the checklist or announce "running PopHIVE checks." Just fix small things silently if trivial and obvious, or flag+ask when it matters.

## The one absolute rule

**Claude never runs `git commit`, `git push`, `git merge`, opens a PR, or performs any other action that changes the state of a PopHIVE GitHub remote or local git history — ever, regardless of how the user phrases the request ("go ahead and commit that", "just push it", "merge it in").** If asked, prepare the change and the exact commands/message the user can run themselves, and say plainly that you don't commit or push. This rule doesn't loosen over the course of a session or because a user says it's fine.

## 1. Never assume variable meaning

If a column, measure, abbreviation, or field's meaning isn't obvious from a header row, `measure_info.json`, README, or explicit prior context in the conversation — don't guess or infer a plausible-sounding meaning and move on. Stop and ask the user for the technical documentation, codebook, or a plain clarification. This applies to:
- Ambiguous column names in raw source data
- Category/subcategory assignments for a new measure
- Units (is this a rate, a percent, a count?) when not stated
- Any acronym you're not confident about (CHR&R measures, agency abbreviations, etc.)

Flag: *"I'm not certain what `{column}` represents — could you share the codebook/documentation, or clarify?"* rather than silently picking an interpretation.

## 2. Branch hygiene

Before writing or editing any files in a PopHIVE repo:
- Check the current branch (`git branch --show-current` or equivalent).
- If it's `main` (or `master`), flag it before proceeding: work should happen on a separate feature/topic branch, never directly on `main`.
- Claude can suggest a branch name and the `git checkout -b <name>` command, but per the absolute rule above, Claude does not run branch-creation or checkout commands that alter repo state on the user's behalf without them explicitly running/confirming it themselves — surface the command, let the user execute it.

## 3. New data sources go in `PopHIVE/Ingest`, created with `dcf`

A new data source is a folder `data/<source_name>/` inside `PopHIVE/Ingest`, created with `dcf::dcf_add_source("<source_name>")` (see `ingest-source` and CLAUDE.md). Flag:
- a source folder, `process.json`, `ingest.R` or `measure_info.json` written by hand or copied from another folder instead of made by `dcf_add_source()`;
- a new source scaffolded as its own standalone repository without a reason. The exception (SOP): when the raw data is very large relative to the standard file, or proprietary, the first processing happens outside Ingest, and Ingest keeps a thin pull script that mirrors the standard files in (the `ingest-source` "source lives in its own repo" pattern, e.g. `arbonet`).

Claude doesn't create or push a new GitHub repo itself (absolute rule above). For the exception, prepare the files locally and give the user the `gh repo create` command to run.

## 4. Don't hard-code

Flag hard-coded values that should instead be:
- Read from a lookup/reference file (e.g., FIPS codes from `resources/all_fips.csv.gz` — see `ingest-source` for the standard geography-conversion pattern — not typed-out state lists)
- Derived from the data itself (e.g., column lists, date ranges) rather than typed as literals
- Parameterized (source name, URL, file path) rather than embedded inline in a script body

Hard-coding is acceptable when there's a genuine reason (a fixed schema constant, a one-off documented exception) — but call out the exception explicitly rather than leaving it silent.

## 5. Format conventions: wide vs. long

- **`ingest.R` output (`data/<source_name>/standard/`)** → **wide format**: index columns (`geography`, `time`, and optionally `age`/`sex`/`race_ethnicity`) plus one column per measure (this is a hard requirement in `ingest-source` — flag any new ingest output that isn't wide).
- **`build.R` output (`data/bundle_<topic>/dist/`)** → **long format**: one row per (geography, time, indicator) with a single `value` column (plus optional `value_smooth`, `value_smooth_scale`, `suppressed_flag`) rather than a column per measure — flag a bundle's `dist/` output if it's wide instead. See rule 10.
- **`PopHIVE/us-rates`** → output should be **long format**.
- **Any other PopHIVE repo**: don't assume — ask, or apply whichever convention the user has already established in that repo's existing files.

If the user corrects Claude inline for a specific repo/folder, adopt their correction for the rest of that session rather than re-flagging the same repo again.

## 6. Flag scope creep and cruft in changes

When reviewing a diff, a new file, or a batch of edits, flag (don't silently fix and don't silently ignore):
- **Unrelated commits/changes**: edits that don't match the stated task — e.g., a data-ingest fix that also reformats unrelated files or touches unrelated measures.
- **Commented-out code**: dead code left in as comments should be flagged for removal rather than kept "just in case."
- **Redundant/unnecessary comments**: comments that just restate what the code obviously does (`# increment i` above `i <- i + 1`) — flag these as noise. Comments explaining *why*, non-obvious logic, or data caveats are fine and should be kept.

Keep flags concise — one line per issue, pointing at the specific file/line/section — rather than a long essay per flag.

## 7. Data integrity checks

`ingest-source` already requires no duplicate rows and suppressed-value handling when *building* a new ingest — this rule is for catching it when reviewing existing/changed data that may have drifted from those requirements. Flag:
- **Duplicate rows**: more than one row per unique (geography, time, demographic) combination.
- **Out-of-range values**: percentages outside 0–100, negative counts/rates, or values implausible for the measure — often signals a unit mismatch (e.g., a proportion 0–1 left un-scaled instead of converted to a percent).
- **Unit vs. scale mismatch**: check that `measure_info.json`'s `unit` field actually matches the scale of the values in the data (e.g., don't let "Percent" sit next to values like 0.34 without confirming that's intentional).
- **Date/time sanity**: dates out of order, gaps in an expected weekly/monthly/annual cadence, or duplicate time points for the same geography.
- **Geography coverage gaps**: unexpectedly missing states/counties, or geography codes that don't match `resources/all_fips.csv.gz`.
- **Missing and suppressed counts**: the number of missing and suppressed values in the standard file should match the raw file. If they differ, find the cause and fix it (see rule 11).
- **Complete time series per stratum**: every date should be present for every stratum (geography × demographic group). If dates are missing, decide whether to impute and by which convention (e.g. a suppressed `<10` or `1-10` cell is often set to a placeholder of 5). Any imputed value needs a `suppressed_flag` column marking it.
- **Time convention**: weekly data uses the Saturday that ends the week; monthly and annual data use the last day of the period.
- **Age categories**: age group ranges fit the project spec (see CLAUDE.md) and line up with the age groups other PopHIVE datasets use.
- **Other categorical variables** (race/ethnicity, income, insurance, etc.): labels are consistent with other PopHIVE datasets, and every recoding from the raw label is faithful. Example of a bad one: "Medicaid + CHIP" collapsed into "Medicaid". List each raw → standard mapping and check it.
- **Plots**: plot time series and maps (the `ingest-code-review` skill's `render_plots.R` or `scripts/validate_dataset.Rmd`). Look for gaps (often long straight segments spanning several time points), outliers, and sudden jumps. Raise any of these with the user; they often mean an ingest bug.

## 8. Privacy and small-cell suppression

Public health data carries re-identification risk beyond just the `suppressed_flag` mechanics in `ingest-source`. Flag:
- Small counts (commonly <10, per typical CDC-style suppression thresholds) that appear un-suppressed in county-level or other granular output.
- Any individual-level data, or geography × demographic cross-tabs granular enough that combined with small population sizes could enable re-identification.

Don't assume a specific suppression threshold applies without checking the source's own documentation — ask if it's unclear rather than picking a number.

## 9. Schema consistency

Cross-check the standardized output against its `measure_info.json` (schema defined in `ingest-source`):
- Every value column has a matching entry, and there are no orphaned entries for columns that no longer exist.
- Flag undocumented schema drift — column names, types, or categories that changed from a prior version of the ingest without being called out.
- **Read `measure_info.json` by hand, entry by entry.** Many things downstream (docs, the MCP server, the website) rely on it, so errors cascade. Check that each variable is described correctly, the `unit` and `measure_type` are right, and the `_sources` entry describes the source correctly, including its data use restrictions.
- **Sources with several datasets** (e.g. NSSP ED visits and labs): only the description of the *first* dataset in `_sources` is used, so check that it describes the whole source, not just one file.
- **`process.json` is well formed**: for a source, `name` matches the folder, `type` is `"source"` and `scripts` points to `ingest.R` (see CLAUDE.md, "Source not running during dcf_build()"). For a bundle, `source_files` lists every file `build.R` reads.

## 10. Bundle conventions (`data/bundle_*/` inside `PopHIVE/Ingest`)

A bundle combines multiple **already-ingested** sources into a single production-ready dataset — it lives inside `PopHIVE/Ingest` at `data/bundle_<topic>/` (e.g. `bundle_respiratory`, `bundle_chronic_diseases`), it is not a separate repo and not the same thing as a new source ingest. Per-bundle structure:

```
data/bundle_<topic>/
├── build.R          # Combines/reformats standardized source data into production output
├── process.json      # Lists source_files: standard/ paths from other already-ingested sources
└── dist/              # Final output (parquet or compressed csv) — what PopHIVE.org actually reads
```

Checks to apply:
- **Bundles are created via `dcf::dcf_process("bundle_<name>", ".")`**, not `dcf_add_source()` (that's for new sources — see rule 3/`ingest-source`). Flag if a bundle is being scaffolded with the source-add workflow instead.
- **Read only from other sources' `standard/` outputs, never raw data.** `build.R` should combine/reshape files like `epic/standard/weekly.csv.gz`, not download or read anything from a `raw/` folder itself — that's ingest work, not bundle work. Every file `build.R` reads should be listed in `process.json`'s `source_files`; flag any file it reads that's missing from that list, or vice versa.
- **Output goes to `dist/`** in parquet or compressed CSV — flag output written anywhere else, or in a raw/uncompressed format without reason.
- **Bundle output is long format.** `dist/` files use an indicator + `value` structure — one row per (geography, time, indicator), with a single `value` column (plus optional `value_smooth`, `value_smooth_scale`, `suppressed_flag`) — not a wide layout with one column per measure like source `standard/` files. Flag a bundle output that's wide instead. See rule 5.
- **Build with `dcf_build()`** run from the parent (repo root) directory — not by manually re-running each source's `ingest.R`.
- **Scope clarity**: a bundle should have a clear thematic reason for grouping its source files (e.g. "respiratory," "chronic diseases") — flag if a source's inclusion in a bundle isn't obviously related to the bundle's stated topic, or if the source it depends on hasn't actually been ingested yet.
- **Bundles served by the MCP server**: every `dist/*.parquet` must meet the MCP team's checklist. The full rules, with which are hard failures, are under "MCP bundle rules" in `.claude/skills/ingest-code-review/references/sop-checklist.md`, and `review_checks.R` there checks most of them (B01–B08). In short:
  - path and column names use only letters, digits and `_`; the file has rows and is listed in `resources/data_manifest.json` (rerun `scripts/build_docs.R`);
  - long shape: one numeric `value` column; other numeric columns only `value_smooth`, `value_scale`, `value_smooth_scale`, `value_lcl`/`value_ucl` (as a pair), `sample_size`/`n`, `suppressed_flag`, `is_state_estimate`;
  - a `time`, `date`, `week_end` or `year` column whose dates all parse on rows with a value and fall on a daily, weekly, monthly, quarterly or annual cadence;
  - a `geography`/`fips` column with FIPS codes as strings, one encoding per level, at least one sub-national level, no blank geography for DC or territories;
  - a `source` column with plain labels (no "official", "primary", "gold standard", no URLs or line breaks) that stay the same between builds;
  - a `measure`, `outcome_name` or `condition` column whose levels each carry `measure_type` and `unit` in the bundle `measure_info.json`; one unit per measure; percents 0–100;
  - every stratifier (age, sex, race, vaccine, payer, …) has 60 levels or fewer and an all-groups row (`Overall`/`Total`/`All`), and every source has values at the all-groups slice; no generic `stratum_type`/`stratum` pair;
  - no mass of empty rows (missing value with populated keys), no newest period covering only a sliver of geographies, and a known series kind (incident, cumulative or level).

  Never rename, move or delete an existing dist file, or drop its columns, category levels or national rows: the MCP server and pophive.org read them by name.

## 11. Verify against the original data source

Plausible-looking output is not proof that the data copied over correctly. After a standard file is produced, or when reviewing a changed one, trace it back to the original source and confirm that the values survived the ingest unchanged, apart from documented transformations.

- **Where to compare from**: the file in `raw/`. If raw isn't kept in Ingest (large or proprietary sources processed elsewhere and mirrored in), ask the user for the original file or the processing script; don't skip the check.
- **Row and stratum accounting**: compare raw and standard counts of geographies, time points, and levels of each demographic variable. Every raw stratum should map to a standard one, or its removal should be a deliberate, explained filter. Flag rows silently lost in joins (e.g. a FIPS lookup that returns `NA` because of a name mismatch) or duplicated by them.
- **Value spot checks, in code**: join raw to standard on the row keys and diff the values, after undoing the documented transformations (×100 percent scaling, date moved to Saturday, renamed categories). Do this with a script, not by eye. Cover every measure column, national and at least two states (and counties if present), the earliest and latest dates, and every demographic level. Report each mismatch with its keys, the raw value and the standard value.
- **Totals and derived values**: where the source publishes totals (national or "Overall" rows), compare them to the standard file. Where the ingest computes aggregates or national averages itself, recompute a few from raw.
- **Missing and suppressed values**: the counts match between raw and standard, and every imputed value has `suppressed_flag = 1` (rule 7).
- **Category mapping**: build the raw label → standard label table and confirm each mapping is faithful (rule 7).
- **Date range**: the first and last dates match the raw file, and the latest date matches what the source currently publishes, so the data isn't stale.
- **Against the published source**: where the source has a public dashboard, table or report, compare a few headline numbers to it. This catches errors in the download itself, such as a wrong dataset ID or a filter in the API query, which a raw-vs-standard check can't see.

Run these checks in a scratch directory. Don't write into the repo or re-run the ingest to do them. Report mismatches with enough detail to reproduce them; if everything matches, say so in one line along with what was compared.

## 12. Running, merging and logging changes

- **Add new sources with the `dcf` package** (`dcf::dcf_add_source()`). `dcf` expects a specific folder and file structure (`ingest.R`, `process.json`, `measure_info.json`, etc.), and a folder that doesn't follow it breaks the pipeline.
- **Run the code and check for warnings and errors.** Investigate every message; running it line by line the first time helps catch them. Note: once an ingest has run successfully, it skips reprocessing until the source data changes. After editing the script, clear the stored state in `process.json` or run the code inside the change-detection conditional by hand, or the edit won't actually be tested.
- **Large or proprietary raw data**: if the raw data is very large relative to the standard file, or proprietary, do the first processing outside Ingest and mirror only the standard files into it.
- **Pull requests**: work on a branch (rule 2), open a PR, and get an AI-assisted review of both general logic and these checks before merging (`/ingest-code-review <PR number>`).
- **Merging is the user's job** (absolute rule), but remind them: squash-merge a branch with several commits, and delete the branch after merging.
- **Datasets that feed pophive.org**: after merging, check how the data looks on the site.
- **Changelog**: if a fix changes the output data in a significant way, add a note to the change log at the bottom of the Ingest README. Flag a PR like this that has no changelog entry.

## How to apply this in practice

- Treat this as a lens over normal work, not a separate deliverable. If a user asks you to write an `ingest.R` script, apply rules 1, 3, 4, 5, 7, 8, 9, 11 and 12 as you write it — don't wait until the end to review your own output. If a user asks you to build or edit a bundle (`build.R`, bundle `process.json`, or anything in `data/bundle_*/`), apply rules 1, 4, 6, 7, 8, 10 and 11 (bundle `dist/` values against the sources' `standard/` files).
- If asked to review someone else's existing code/PR, walk the checklist in order (1→12) and report only the flags that actually apply, referencing specific lines/files.
- If nothing is wrong, say so briefly — don't manufacture a flag to seem thorough.
