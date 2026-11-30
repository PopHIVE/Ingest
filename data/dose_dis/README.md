# dose_dis

This is a dcf data source project, initialized with `dcf::dcf_add_source`.

You can use the `dcf` package to check the project:

```R
dcf_check()
```

And process it:

```R
dcf_process()
```

## Data notes

- **The dashboard page links old releases too.** `ingest.R` collects every
  `DOSE_dx_Dashboard_*.xlsx` link and uses the one with the latest date stamp
  (`_011325` = MMDDYY, `_11_12_2026` = M_D_YYYY). A new stamp style stops the
  script rather than being guessed. An earlier version took the first link and
  ingested the January 2025 workbook instead of the November 2026 one.
- **Only the used sheets are kept.** The workbook (~2 MB) is not saved; the four
  sheets `ingest.R` reads are written to `raw/*.csv.gz` as text, exactly as in
  the workbook (blank cells empty, CDC's "NA" kept as "NA").
- **The latest year is partial.** In the November 2026 release, 24
  jurisdictions report 2025 ED data (30 for 2021-2024) and 27 report inpatient
  data (34 earlier).
- **Geography `00` is not the whole country.** It is CDC's total for the
  jurisdictions that submitted data that year, and the set changes by year and
  differs between ED and inpatient. CDC does not publish counts for this total
  for the latest year (2025), only rates. The race/ethnicity file covers a
  smaller set (jurisdictions with usable race/ethnicity data), so its rates are
  not comparable with the age/sex totals.
