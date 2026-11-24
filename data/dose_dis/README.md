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

- **Wisconsin 2024 looks incomplete.** In the workbook released with the
  November 2026 dashboard update (`DOSE_dx_Dashboard_011325.xlsx`), Wisconsin's 2024 ED all-drug rate
  is 22.5 per 100,000, against 109.2 in 2023 (inpatient: 8.4 against 32.1).
  Monthly ED all-drug visits fall from about 500 to about 100. These are the
  values CDC published, so they are kept as is; treat Wisconsin 2024 with
  caution.
- **Geography `00` is not the whole country.** It is CDC's total for the
  jurisdictions that submitted data that year, and the set changes by year and
  differs between ED and inpatient. CDC does not publish counts for this total
  for 2024, only rates.
