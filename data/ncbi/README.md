# ncbi_pathogens

US antibiotic susceptibility testing (AST) data from [NCBI Pathogen Detection](https://www.ncbi.nlm.nih.gov/pathogens/), built with `dcf`.

**Scope:** US isolates only (`geo_loc_name` = `USA:*`), isolates with AST results only, for:
Candidozyma auris, Acinetobacter baumannii, *Escherichia coli*, *Klebsiella*, *Enterobacter*, Neisseria gonorrhoeae.
These are the urgent threats in CDC's [Antibiotic Resistance Threats in the United States, 2019](https://www.cdc.gov/antimicrobial-resistance/data-research/threats/index.html) report: carbapenem-resistant *Acinetobacter*, *Candida auris*, carbapenem-resistant Enterobacterales (mainly *E. coli*, *Klebsiella*, *Enterobacter*) and drug-resistant *N. gonorrhoeae*. *C. difficile*, also urgent, is left out because it is rarely tested for antibiotic susceptibility. All isolates with AST results are counted, not only resistant ones.

## Layout
- `ingest.R` downloads each organism group's metadata TSV from the NCBI FTP site and rebuilds the outputs when NCBI publishes a new release.
- `raw/<group>.US_AST.metadata.tsv` all original columns, unmodified, for every in-scope row (US + AST), written by `ingest.R`. Full-country files are not kept (E. coli alone is ~560 MB). `raw/` is git-ignored in this repository: only `standard/` is committed, and `ingest.R` re-downloads any missing group when it runs.
- `standard/` one row per geography (state FIPS; `00` = US total) x time x organism x antibiotic, with counts of isolates tested, S, I, R, ND and other (tested = S + I + R + ND + other):
  - `data_ast_human_annual.csv.gz` human isolates (host *Homo sapiens*) by year collected (`collection_date`, `YYYY-12-31`).
  - `data_ast_other_annual.csv.gz` non-human isolates by year collected, with a `type` column: `animal`, `food` or `other`.

  Isolates with no collection year are left out. The date the isolate reached NCBI (`target_creation_date`) is not used: uploads often come years after collection and in large batches, so it says little about when infections occurred.

Phenotypes: S susceptible, I intermediate, R resistant, ND not defined (tested, no interpretive breakpoint), other = NS nonsusceptible or DD susceptible-dose dependent (SDD and SSD are counted as DD). When an isolate lists an antibiotic more than once, the most resistant result is counted. Antibiotic names are lowercase, with `cefalexin` merged into `cephalexin`.

The current, incomplete year is left out. Years with no isolates are 0: each geography x organism x antibiotic series runs from its first year to the latest year in the file. The US total also counts isolates whose state could not be identified. State codes come from PopHIVE's reference file (`resources/all_fips.csv.gz` in PopHIVE/Ingest), downloaded at run time.

**Caveat:** isolates are often submitted years after collection (median about 1.3 years). For human isolates collected in 2021 or earlier, only about 70% were in NCBI within 3 years, so roughly the last three collection years are substantially incomplete and will rise as more isolates arrive. Older years can also change when archives are uploaded.

```R
dcf::dcf_process()
```
