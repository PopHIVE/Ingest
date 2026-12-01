# atlas_amr

US antimicrobial resistance data from Pfizer's **ATLAS** (Antimicrobial Testing
Leadership and Surveillance) program, obtained through the
[Vivli AMR Register](https://amr.vivli.org).

The restricted isolate-level extract is processed in the private
[PopHIVE/atlas-amr](https://github.com/PopHIVE/atlas-amr) repository. This
folder only brings over its aggregated standard files and `measure_info.json`,
unchanged:

- `standard/data_antibiotics.csv.gz`: tested / resistant / susceptible /
  intermediate isolate counts and MIC low / moderate / high counts, per antibiotic
- `standard/data_genes.csv.gz`: isolate counts per resistance gene and resistance pattern

Both are stratified by `geography` (state FIPS or `"00"`), `time`
(`YYYY-12-31`), `age`, `species` and `family`. Cells with fewer than 10
isolates are suppressed upstream (`suppressed_flag = 1`). Column definitions
are in `measure_info.json`.

## Access

`ingest.R` needs one of:

- `ATLAS_READ_TOKEN`: a GitHub token with read access to PopHIVE/atlas-amr
  (a repository secret in CI; put it in `.Renviron` locally), or
- `ATLAS_LOCAL_REPO`: the path to a local clone of atlas-amr.

With neither set, it skips and keeps the existing files.

## Data use restrictions

Access to the ATLAS extract was granted by Vivli under an approved data
request. Any publication or presentation using this data must include the
acknowledgement:

> This publication or presentation is based on research using data from
> Pfizer, obtained through https://amr.vivli.org
