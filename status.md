## bundle_adolescent_vaccination

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey-Teen (NIS-Teen)</a></strong>"))
    s2(("<strong><a href="https://github.com/PopHIVE/school_immunizations" target="_blank" rel="noreferrer">PopHIVE school immunization assessments</a></strong>"))
    s4(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    subgraph nis_teen["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nis_teen" target="_blank" rel="noreferrer">nis_teen</a></strong>`"]
        direction LR
        n1["`data_insurance.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n2["`data_poverty.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n3["`data_race_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: race_ethnicity, sex</code></li></ul>`"]:::warn
        n4["`data_urban.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n5["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
    end
    subgraph school_immunizations_adolescent["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/school_immunizations_adolescent" target="_blank" rel="noreferrer">school_immunizations_adolescent</a></strong>`"]
        direction LR
        n6["`data.csv.gz`"]:::pass
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n7["`data_adult_core_set.csv.gz`"]:::pass
        n8["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph bundle_adolescent_vaccination["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_adolescent_vaccination" target="_blank" rel="noreferrer">bundle_adolescent_vaccination</a></strong>`"]
        direction LR
        n9["`adolescent_vax_county.parquet`"]
        n10["`adolescent_vax_demographics.parquet`"]
        n11["`adolescent_vax_state.parquet`"]
    end
    s0---s1["<strong><a href="https://data.cdc.gov/d/ee48-w5t6" target="_blank" rel="noreferrer">Vaccination Coverage among Adolescents (13-17 Years), TeenVaxView</a></strong>"]
    s1 --> n1
    s1 --> n2
    s1 --> n3
    s1 --> n4
    s1 --> n5
    s2---s3["<strong><a href="https://github.com/PopHIVE/school_immunizations/blob/main/data/DATA_SOURCES.md" target="_blank" rel="noreferrer">Per-state standard files and source notes</a></strong>"]
    s3 --> n6
    s4---s5["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s5 --> n7
    s5 --> n8
    n5 --> bundle_adolescent_vaccination
    n1 --> bundle_adolescent_vaccination
    n2 --> bundle_adolescent_vaccination
    n3 --> bundle_adolescent_vaccination
    n4 --> bundle_adolescent_vaccination
    n6 --> bundle_adolescent_vaccination
    n8 --> bundle_adolescent_vaccination
```

## bundle_antimicrobial_resistance

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/narms/data/index.html" target="_blank" rel="noreferrer">NARMS Now: Human Data - Antimicrobial Resistance</a></strong>"))
    s2(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Retail Meats Surveillance Data</a></strong>"))
    s3(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Animal Pathogen Surveillance Data</a></strong>"))
    s4(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Food-Producing Animals Surveillance Data</a></strong>"))
    s5(("<strong><a href="https://www.ncbi.nlm.nih.gov/pathogens/" target="_blank" rel="noreferrer">NCBI Pathogen Detection</a></strong>"))
    s6(("<strong><a href="https://amr.vivli.org" target="_blank" rel="noreferrer">Pfizer ATLAS (Antimicrobial Testing Leadership and Surveillance)</a></strong>"))
    subgraph narms["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/narms" target="_blank" rel="noreferrer">narms</a></strong>`"]
        direction LR
        n1["`data_animal_pathogen.csv.gz`"]:::pass
        n2["`data_food_animals.csv.gz`"]:::pass
        n3["`data_resistance_agent.csv.gz`"]:::pass
        n4["`data_resistance_pattern.csv.gz`"]:::pass
        n5["`data_retail_meats.csv.gz`"]:::pass
    end
    subgraph ncbi["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/ncbi" target="_blank" rel="noreferrer">ncbi</a></strong>`"]
        direction LR
        n6["`data_ast_human_annual.csv.gz`"]:::pass
        n7["`data_ast_other_annual.csv.gz`"]:::pass
    end
    subgraph atlas_amr["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/atlas_amr" target="_blank" rel="noreferrer">atlas_amr</a></strong>`"]
        direction LR
        n8["`data_antibiotics.csv.gz<br/><br/><ul><li><code>missing_info: age</code></li></ul>`"]:::warn
        n9["`data_genes.csv.gz<br/><br/><ul><li><code>missing_info: age</code></li></ul>`"]:::warn
    end
    subgraph bundle_antimicrobial_resistance["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_antimicrobial_resistance" target="_blank" rel="noreferrer">bundle_antimicrobial_resistance</a></strong>`"]
        direction LR
        n10["`resistance_by_agent.parquet`"]
        n11["`resistance_by_gene.parquet`"]
        n12["`resistance_by_pattern.parquet`"]
    end
    s0---s1["<strong><a href="https://app.powerbigov.us/view?r=eyJrIjoiZmU5ZjA2ZDItNTU0MS00M2EzLWEyZmQtZmY3Y2RlZjdjYTdjIiwidCI6IjljZTcwODY5LTYwZGItNDRmZC1hYmU4LWQyNzY3MDc3ZmM4ZiJ9" target="_blank" rel="noreferrer">NARMS Now Interactive Dashboard - Human Data</a></strong>"]
    s1 --> n1
    s2 --> n1
    s3 --> n1
    s4 --> n1
    s1 --> n2
    s2 --> n2
    s3 --> n2
    s4 --> n2
    s1 --> n3
    s2 --> n3
    s3 --> n3
    s4 --> n3
    s1 --> n4
    s2 --> n4
    s3 --> n4
    s4 --> n4
    s1 --> n5
    s2 --> n5
    s3 --> n5
    s4 --> n5
    s5 --> n6
    s5 --> n7
    s6 --> n8
    s6 --> n9
    n3 --> bundle_antimicrobial_resistance
    n4 --> bundle_antimicrobial_resistance
    n5 --> bundle_antimicrobial_resistance
    n1 --> bundle_antimicrobial_resistance
    n2 --> bundle_antimicrobial_resistance
    n6 --> bundle_antimicrobial_resistance
    n7 --> bundle_antimicrobial_resistance
    n8 --> bundle_antimicrobial_resistance
    n9 --> bundle_antimicrobial_resistance
```

## bundle_cancer_screening

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s2(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    s3(("<strong><a href="https://nccrexplorer.ccdi.cancer.gov/" target="_blank" rel="noreferrer">National Childhood Cancer Registry Explorer (NCCR*Explorer)</a></strong>"))
    s5(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n1["`data_state_county_age_by_race.csv.gz`"]:::pass
        n2["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n3["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph nccr["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nccr" target="_blank" rel="noreferrer">nccr</a></strong>`"]
        direction LR
        n4["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex, race_ethnicity</code></li></ul>`"]:::warn
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n5["`data_adult_core_set.csv.gz`"]:::pass
        n6["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph bundle_cancer_screening["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_cancer_screening" target="_blank" rel="noreferrer">bundle_cancer_screening</a></strong>`"]
        direction LR
        n7["`cms_cancer_screening_by_race.parquet`"]
        n8["`cms_cancer_screening_by_sex.parquet`"]
        n9["`cms_cancer_screening_state.parquet`"]
        n10["`combined_cancer_screening.parquet`"]
        n11["`medicaid_cancer_screening.parquet`"]
        n12["`nccr_incidence.parquet`"]
    end
    s0---s1["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s1 --> n1
    s2 --> n1
    s1 --> n2
    s2 --> n2
    s1 --> n3
    s2 --> n3
    s3---s4["<strong><a href="https://nccrexplorer.ccdi.cancer.gov/application.html" target="_blank" rel="noreferrer">NCCR*Explorer: An interactive website for NCCR cancer statistics</a></strong>"]
    s4 --> n4
    s5---s6["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s6 --> n5
    s6 --> n6
    n3 --> bundle_cancer_screening
    n2 --> bundle_cancer_screening
    n1 --> bundle_cancer_screening
    n4 --> bundle_cancer_screening
    n5 --> bundle_cancer_screening
```

## bundle_census

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.census.gov/programs-surveys/acs/data.html" target="_blank" rel="noreferrer">2024 American Community Survey 5-Year Estimates, Powered by Metopio</a></strong>"))
    s2(("<strong><a href="https://www.census.gov/programs-surveys/geography/guidance/geo-areas/urban-rural.html" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File</a></strong>"))
    s4(("<strong><a href="https://www.census.gov/programs-surveys/decennial-census/decade/2020/planning-management/process/data-quality.html" target="_blank" rel="noreferrer">2020 Census Operational Quality Metrics</a></strong>"))
    s6(("<strong><a href="https://www.census.gov/programs-surveys/popest.html" target="_blank" rel="noreferrer">Population Estimates Program (PEP): Annual Population Estimates by Age, Sex, Race, and Hispanic Origin</a></strong>"))
    s8(("<strong><a href="https://www.census.gov/programs-surveys/sahie.html" target="_blank" rel="noreferrer">Small Area Health Insurance Estimates (SAHIE)</a></strong>"))
    s10(("<strong><a href="https://www.census.gov/programs-surveys/saipe.html" target="_blank" rel="noreferrer">Small Area Income and Poverty Estimates (SAIPE)</a></strong>"))
    subgraph ACS_estimates["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/ACS_estimates" target="_blank" rel="noreferrer">ACS_estimates</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz`"]:::pass
        n2["`data_state.csv.gz`"]:::pass
    end
    subgraph census["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/census" target="_blank" rel="noreferrer">census</a></strong>`"]
        direction LR
        n3["`data_oqm.csv.gz`"]:::pass
        n4["`data_pep.csv.gz`"]:::pass
        n5["`data_sahie.csv.gz`"]:::pass
        n6["`data_saipe.csv.gz`"]:::pass
    end
    subgraph bundle_census["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_census" target="_blank" rel="noreferrer">bundle_census</a></strong>`"]
        direction LR
        n7["`census_county.parquet`"]
        n8["`census_state.parquet`"]
    end
    s0---s1["<strong><a href="https://api.census.gov/data.html" target="_blank" rel="noreferrer">Census API — ACS 5-Year Detailed Tables and Subject Tables</a></strong>"]
    s1 --> n1
    s2---s3["<strong><a href="https://www2.census.gov/geo/docs/reference/ua/2020_UA_COUNTY.xlsx" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File (XLSX)</a></strong>"]
    s3 --> n1
    s1 --> n2
    s4---s5["<strong><a href="https://www2.census.gov/programs-surveys/decennial/2020/data/operational-quality-metrics/census-operational-quality-metrics-release_4.xlsx" target="_blank" rel="noreferrer">Release 4 county-level file (October 2022)</a></strong>"]
    s5 --> n3
    s6---s7["<strong><a href="https://api.census.gov/data/2025/pep/charv.html" target="_blank" rel="noreferrer">Census API — pep/charv</a></strong>"]
    s7 --> n4
    s8---s9["<strong><a href="https://api.census.gov/data/timeseries/healthins/sahie.html" target="_blank" rel="noreferrer">Census API — timeseries/healthins/sahie</a></strong>"]
    s9 --> n5
    s10---s11["<strong><a href="https://api.census.gov/data/timeseries/poverty/saipe.html" target="_blank" rel="noreferrer">Census API — timeseries/poverty/saipe</a></strong>"]
    s11 --> n6
    n2 --> bundle_census
    n1 --> bundle_census
    n4 --> bundle_census
    n6 --> bundle_census
    n5 --> bundle_census
    n3 --> bundle_census
```

## bundle_childhood_immunizations

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s1(("<strong><a href="https://www.cdc.gov/schoolvaxview/index.html" target="_blank" rel="noreferrer">SchoolVaxView</a></strong>"))
    s3(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey (NIS)</a></strong>"))
    s4(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey</a></strong>"))
    s6(("<strong><a href="https://github.com/washingtonpost/data-school-vaccination-rates" target="_blank" rel="noreferrer">Washington Post School Vaccination Rates</a></strong>"))
    s7(("<strong><a href="https://www.tn.gov/health/cedep/immunization/school-immunization-requirements.html" target="_blank" rel="noreferrer">Tennessee Kindergarten Immunization Compliance Assessment</a></strong>"))
    s8(("<strong><a href="https://www.dhs.wisconsin.gov/publications/p01892.xlsx" target="_blank" rel="noreferrer">Wisconsin School Immunization Assessment Data (P-01892)</a></strong>"))
    subgraph epic_birth_vaccines["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_birth_vaccines" target="_blank" rel="noreferrer">epic_birth_vaccines</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
        n2["`data_cpt_birth.csv.gz`"]:::pass
    end
    subgraph schoolvaxview["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/schoolvaxview" target="_blank" rel="noreferrer">schoolvaxview</a></strong>`"]
        direction LR
        n3["`data_exemptions.csv.gz<br/><br/><ul><li><code>type_changed: value</code></li></ul>`"]:::warn
        n4["`data.csv.gz<br/><br/><ul><li><code>type_changed: value</code></li></ul>`"]:::warn
    end
    subgraph nis["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nis" target="_blank" rel="noreferrer">nis</a></strong>`"]
        direction LR
        n5["`data_insurance.csv.gz`"]:::pass
        n6["`data_urban.csv.gz`"]:::pass
        n7["`data.csv.gz`"]:::pass
    end
    subgraph schoolvax_washpost["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/schoolvax_washpost" target="_blank" rel="noreferrer">schoolvax_washpost</a></strong>`"]
        direction LR
        n8["`data_counties.csv.gz`"]:::pass
        n9["`data_schools.csv.gz`"]:::pass
    end
    subgraph bundle_childhood_immunizations["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_childhood_immunizations" target="_blank" rel="noreferrer">bundle_childhood_immunizations</a></strong>`"]
        direction LR
        n10["`epic_birth_vaccines_cpt_birth.parquet`"]
        n11["`epic_birth_vaccines_long.parquet`"]
        n12["`epic_birth_vaccines.parquet`"]
        n13["`nis_insurance.parquet`"]
        n14["`nis_overall.parquet`"]
        n15["`nis_urban.parquet`"]
        n16["`overall_rates_by_source.parquet`"]
        n17["`schoolvaxview_exemptions.parquet`"]
        n18["`schoolvaxview_overall.parquet`"]
        n19["`state_compare.parquet`"]
        n20["`wapo_vax_counties.parquet`"]
        n21["`wapo_vax_schools.parquet`"]
    end
    s0 --> n1
    s0 --> n2
    s1---s2["<strong><a href="https://data.cdc.gov/Vaccinations/Vaccination-Coverage-and-Exemptions-among-Kinderga/ijqb-a7ye/about_data" target="_blank" rel="noreferrer">Vaccination Coverage and Exemptions among Kindergartners</a></strong>"]
    s2 --> n3
    s2 --> n4
    s3 --> n5
    s4---s5["<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">About the National Immunization Surveys (NIS)</a></strong>"]
    s5 --> n5
    s3 --> n6
    s5 --> n6
    s3 --> n7
    s5 --> n7
    s6 --> n8
    s7 --> n8
    s8 --> n8
    s6 --> n9
    n1 --> bundle_childhood_immunizations
    n2 --> bundle_childhood_immunizations
    n4 --> bundle_childhood_immunizations
    n3 --> bundle_childhood_immunizations
    n7 --> bundle_childhood_immunizations
    n6 --> bundle_childhood_immunizations
    n5 --> bundle_childhood_immunizations
    n8 --> bundle_childhood_immunizations
    n9 --> bundle_childhood_immunizations
```

## bundle_chronic_diseases

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/brfss/index.html" target="_blank" rel="noreferrer">Behavioral Risk Factor Surveillance System (BRFSS)</a></strong>"))
    s2(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s3(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s5(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    subgraph brfss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/brfss" target="_blank" rel="noreferrer">brfss</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
    end
    subgraph epic_chronic["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_chronic" target="_blank" rel="noreferrer">epic_chronic</a></strong>`"]
        direction LR
        n2["`county_no_time.csv.gz<br/><br/><ul><li><code>missing_info: bmi_30_49.8, obesity_(%), n_obesity_county, Year</code></li></ul>`"]:::warn
        n3["`county_year.csv.gz`"]:::pass
        n4["`state_no_time.csv.gz<br/><br/><ul><li><code>missing_info: bmi_30_49.8, dm_(%), n_patients, Year</code></li></ul>`"]:::warn
        n5["`state_year.csv.gz`"]:::pass
    end
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n6["`data_state_county_age_by_race.csv.gz`"]:::pass
        n7["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n8["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph bundle_chronic_diseases["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_chronic_diseases" target="_blank" rel="noreferrer">bundle_chronic_diseases</a></strong>`"]
        direction LR
        n9["`brfss_prevalence_by_geography.parquet`"]
        n10["`epic_prevalence_by_geography_county_and_source.parquet`"]
        n11["`epic_prevalence_by_geography_year.parquet`"]
        n12["`prevalence_by_geography_and_source.csv`"]
        n13["`prevalence_by_geography_and_year_and_source.parquet`"]
    end
    s0---s1["<strong><a href="https://data.cdc.gov/Behavioral-Risk-Factors/Behavioral-Risk-Factor-Surveillance-System-BRFSS-P/dttw-5yxu/about_data" target="_blank" rel="noreferrer">Behavioral Risk Factor Surveillance System (BRFSS) Prevalence Data (2011 to present)</a></strong>"]
    s1 --> n1
    s2 --> n2
    s2 --> n3
    s2 --> n4
    s2 --> n5
    s3---s4["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s4 --> n6
    s5 --> n6
    s4 --> n7
    s5 --> n7
    s4 --> n8
    s5 --> n8
    n1 --> bundle_chronic_diseases
    n5 --> bundle_chronic_diseases
    n3 --> bundle_chronic_diseases
    n8 --> bundle_chronic_diseases
```

## bundle_county_access

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.countyhealthrankings.org" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps</a></strong>"))
    s2(("<strong><a href="https://www.huduser.gov/portal/datasets/cp.html" target="_blank" rel="noreferrer">Comprehensive Housing Affordability Strategy (CHAS) data</a></strong>"))
    s4(("<strong><a href="https://data.hrsa.gov/topics/health-workforce/ahrf" target="_blank" rel="noreferrer">Area Health Resource File (AHRF)</a></strong>"))
    s6(("<strong><a href="https://www.bls.gov/lau/" target="_blank" rel="noreferrer">Local Area Unemployment Statistics (LAUS)</a></strong>"))
    s8(("<strong><a href="https://www.ers.usda.gov/data-products/food-environment-atlas/" target="_blank" rel="noreferrer">Food Environment Atlas</a></strong>"))
    s10(("<strong><a href="https://www.census.gov/programs-surveys/acs/data.html" target="_blank" rel="noreferrer">2024 American Community Survey 5-Year Estimates, Powered by Metopio</a></strong>"))
    s12(("<strong><a href="https://www.census.gov/programs-surveys/geography/guidance/geo-areas/urban-rural.html" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File</a></strong>"))
    s14(("<strong><a href="https://www.census.gov/programs-surveys/decennial-census/decade/2020/planning-management/process/data-quality.html" target="_blank" rel="noreferrer">2020 Census Operational Quality Metrics</a></strong>"))
    s16(("<strong><a href="https://www.census.gov/programs-surveys/popest.html" target="_blank" rel="noreferrer">Population Estimates Program (PEP): Annual Population Estimates by Age, Sex, Race, and Hispanic Origin</a></strong>"))
    s18(("<strong><a href="https://www.census.gov/programs-surveys/sahie.html" target="_blank" rel="noreferrer">Small Area Health Insurance Estimates (SAHIE)</a></strong>"))
    s20(("<strong><a href="https://www.census.gov/programs-surveys/saipe.html" target="_blank" rel="noreferrer">Small Area Income and Poverty Estimates (SAIPE)</a></strong>"))
    subgraph county_health_rankings["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/county_health_rankings" target="_blank" rel="noreferrer">county_health_rankings</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
        n2["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
    end
    subgraph hud_chas["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/hud_chas" target="_blank" rel="noreferrer">hud_chas</a></strong>`"]
        direction LR
        n3["`data_county.csv.gz`"]:::pass
        n4["`data_state.csv.gz`"]:::pass
    end
    subgraph area_health_resource_file["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/area_health_resource_file" target="_blank" rel="noreferrer">area_health_resource_file</a></strong>`"]
        direction LR
        n5["`data.csv.gz`"]:::pass
    end
    subgraph bls_laus["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bls_laus" target="_blank" rel="noreferrer">bls_laus</a></strong>`"]
        direction LR
        n6["`data_county.csv.gz`"]:::pass
        n7["`data_state.csv.gz`"]:::pass
    end
    subgraph usda_food_access["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/usda_food_access" target="_blank" rel="noreferrer">usda_food_access</a></strong>`"]
        direction LR
        n8["`data_county.csv.gz`"]:::pass
    end
    subgraph ACS_estimates["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/ACS_estimates" target="_blank" rel="noreferrer">ACS_estimates</a></strong>`"]
        direction LR
        n9["`data_county.csv.gz`"]:::pass
        n10["`data_state.csv.gz`"]:::pass
    end
    subgraph census["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/census" target="_blank" rel="noreferrer">census</a></strong>`"]
        direction LR
        n11["`data_oqm.csv.gz`"]:::pass
        n12["`data_pep.csv.gz`"]:::pass
        n13["`data_sahie.csv.gz`"]:::pass
        n14["`data_saipe.csv.gz`"]:::pass
    end
    subgraph bundle_county_access["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_county_access" target="_blank" rel="noreferrer">bundle_county_access</a></strong>`"]
        direction LR
        n15["`county_access.parquet`"]
        n16["`county_determinants.parquet`"]
        n17["`state_determinants.parquet`"]
    end
    s0---s1["<strong><a href="https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps Annual Data</a></strong>"]
    s1 --> n1
    s1 --> n2
    s2---s3["<strong><a href="https://www.huduser.gov/portal/datasets/cp.html" target="_blank" rel="noreferrer">CHAS county-level (sumlevel 050) CSV download</a></strong>"]
    s3 --> n3
    s3 --> n4
    s4---s5["<strong><a href="https://data.hrsa.gov/topics/health-workforce/ahrf" target="_blank" rel="noreferrer">AHRF County-Level Data Files</a></strong>"]
    s5 --> n5
    s6---s7["<strong><a href="https://www.bls.gov/developers/api_signature_v2.htm" target="_blank" rel="noreferrer">BLS API v2 — api.bls.gov/publicAPI/v2/timeseries/data/</a></strong>"]
    s7 --> n6
    s7 --> n7
    s8---s9["<strong><a href="https://www.ers.usda.gov/data-products/food-environment-atlas/data-access-and-documentation-downloads" target="_blank" rel="noreferrer">Food Environment Atlas data download</a></strong>"]
    s9 --> n8
    s10---s11["<strong><a href="https://api.census.gov/data.html" target="_blank" rel="noreferrer">Census API — ACS 5-Year Detailed Tables and Subject Tables</a></strong>"]
    s11 --> n9
    s12---s13["<strong><a href="https://www2.census.gov/geo/docs/reference/ua/2020_UA_COUNTY.xlsx" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File (XLSX)</a></strong>"]
    s13 --> n9
    s11 --> n10
    s14---s15["<strong><a href="https://www2.census.gov/programs-surveys/decennial/2020/data/operational-quality-metrics/census-operational-quality-metrics-release_4.xlsx" target="_blank" rel="noreferrer">Release 4 county-level file (October 2022)</a></strong>"]
    s15 --> n11
    s16---s17["<strong><a href="https://api.census.gov/data/2025/pep/charv.html" target="_blank" rel="noreferrer">Census API — pep/charv</a></strong>"]
    s17 --> n12
    s18---s19["<strong><a href="https://api.census.gov/data/timeseries/healthins/sahie.html" target="_blank" rel="noreferrer">Census API — timeseries/healthins/sahie</a></strong>"]
    s19 --> n13
    s20---s21["<strong><a href="https://api.census.gov/data/timeseries/poverty/saipe.html" target="_blank" rel="noreferrer">Census API — timeseries/poverty/saipe</a></strong>"]
    s21 --> n14
    n1 --> bundle_county_access
    n3 --> bundle_county_access
    n4 --> bundle_county_access
    n5 --> bundle_county_access
    n6 --> bundle_county_access
    n7 --> bundle_county_access
    n8 --> bundle_county_access
    n10 --> bundle_county_access
    n9 --> bundle_county_access
    n13 --> bundle_county_access
    n14 --> bundle_county_access
    n11 --> bundle_county_access
```

## bundle_county_chronic

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.countyhealthrankings.org" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps</a></strong>"))
    subgraph county_health_rankings["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/county_health_rankings" target="_blank" rel="noreferrer">county_health_rankings</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
        n2["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
    end
    subgraph bundle_county_chronic["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_county_chronic" target="_blank" rel="noreferrer">bundle_county_chronic</a></strong>`"]
        direction LR
        n3["`county_chronic.parquet`"]
    end
    s0---s1["<strong><a href="https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps Annual Data</a></strong>"]
    s1 --> n1
    s1 --> n2
    n1 --> bundle_county_chronic
```

## bundle_enteric_diseases

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    s1(("<strong><a href="https://data.cdc.gov/Foodborne-Waterborne-and-Related-Diseases/BEAM-Dashboard-Report-Data/jbhn-e8xn/about_data" target="_blank" rel="noreferrer">BEAM Dashboard - Report Data</a></strong>"))
    s3(("<strong><a href="https://www.cdc.gov/narms/data/index.html" target="_blank" rel="noreferrer">NARMS Now: Human Data - Antimicrobial Resistance</a></strong>"))
    s5(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Retail Meats Surveillance Data</a></strong>"))
    s6(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Animal Pathogen Surveillance Data</a></strong>"))
    s7(("<strong><a href="https://www.fda.gov/animal-veterinary/national-antimicrobial-resistance-monitoring-system/integrated-reportssummaries" target="_blank" rel="noreferrer">FDA NARMS Food-Producing Animals Surveillance Data</a></strong>"))
    s8(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s9(("<strong><a href="https://www.epicresearch.org/health-alerts/" target="_blank" rel="noreferrer">Epic Research Health Alerts</a></strong>"))
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
    end
    subgraph beam["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/beam" target="_blank" rel="noreferrer">beam</a></strong>`"]
        direction LR
        n2["`data.csv.gz`"]:::pass
    end
    subgraph narms["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/narms" target="_blank" rel="noreferrer">narms</a></strong>`"]
        direction LR
        n3["`data_animal_pathogen.csv.gz`"]:::pass
        n4["`data_food_animals.csv.gz`"]:::pass
        n5["`data_resistance_agent.csv.gz`"]:::pass
        n6["`data_resistance_pattern.csv.gz`"]:::pass
        n7["`data_retail_meats.csv.gz`"]:::pass
    end
    subgraph epic_diarrhea["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_diarrhea" target="_blank" rel="noreferrer">epic_diarrhea</a></strong>`"]
        direction LR
        n8["`data_weekly.csv.gz`"]:::pass
        n9["`rotavirus_tests_monthly.csv.gz`"]:::pass
        n10["`weekly_tests.csv.gz`"]:::pass
    end
    subgraph epic_health_alerts["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_health_alerts" target="_blank" rel="noreferrer">epic_health_alerts</a></strong>`"]
        direction LR
        n11["`data.csv.gz`"]:::pass
    end
    subgraph bundle_enteric_diseases["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_enteric_diseases" target="_blank" rel="noreferrer">bundle_enteric_diseases</a></strong>`"]
        direction LR
        n12["`enteric_diseases.parquet`"]
        n13["`epic_diarrhea.parquet`"]
        n14["`epic_health_alerts.parquet`"]
        n15["`resistance_by_agent.parquet`"]
        n16["`resistance_by_pattern.parquet`"]
    end
    s0 --> n1
    s1---s2["<strong><a href="https://www.cdc.gov/beam/dashboard/" target="_blank" rel="noreferrer">BEAM (Bacteria, Enterics, Amoeba, and Mycotics) Dashboard</a></strong>"]
    s2 --> n2
    s3---s4["<strong><a href="https://app.powerbigov.us/view?r=eyJrIjoiZmU5ZjA2ZDItNTU0MS00M2EzLWEyZmQtZmY3Y2RlZjdjYTdjIiwidCI6IjljZTcwODY5LTYwZGItNDRmZC1hYmU4LWQyNzY3MDc3ZmM4ZiJ9" target="_blank" rel="noreferrer">NARMS Now Interactive Dashboard - Human Data</a></strong>"]
    s4 --> n3
    s5 --> n3
    s6 --> n3
    s7 --> n3
    s4 --> n4
    s5 --> n4
    s6 --> n4
    s7 --> n4
    s4 --> n5
    s5 --> n5
    s6 --> n5
    s7 --> n5
    s4 --> n6
    s5 --> n6
    s6 --> n6
    s7 --> n6
    s4 --> n7
    s5 --> n7
    s6 --> n7
    s7 --> n7
    s8 --> n8
    s8 --> n9
    s8 --> n10
    s9 --> n11
    n1 --> bundle_enteric_diseases
    n2 --> bundle_enteric_diseases
    n5 --> bundle_enteric_diseases
    n7 --> bundle_enteric_diseases
    n3 --> bundle_enteric_diseases
    n4 --> bundle_enteric_diseases
    n6 --> bundle_enteric_diseases
    n8 --> bundle_enteric_diseases
    n11 --> bundle_enteric_diseases
```

## bundle_flu

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s1(("<strong><a href="https://www.cdc.gov/nssp/index.html" target="_blank" rel="noreferrer">NSSP Commercial Laboratory Data: COVID-19, Flu, and RSV</a></strong>"))
    s3(("<strong><a href="https://www.cdc.gov/nssp/index.html" target="_blank" rel="noreferrer">National Syndromic Surveillance Program (NSSP)</a></strong>"))
    s5(("<strong><a href="https://www.cdc.gov/resp-net/dashboard/index.html" target="_blank" rel="noreferrer">Respiratory Virus Hospitalization Surveillance Network (RESP-NET)</a></strong>"))
    s9(("<strong><a href="https://www.cdc.gov/nwss/" target="_blank" rel="noreferrer">CDC National Wastewater Surveillance System (NWSS)</a></strong>"))
    s11(("<strong><a href="https://delphi.cmu.edu/epidata/v5/" target="_blank" rel="noreferrer">CMU Delphi Epidata - Inpatient Claims</a></strong>"))
    s13(("<strong><a href="https://delphi.cmu.edu/epidata/v5/" target="_blank" rel="noreferrer">CMU Delphi Epidata - FluView (ILINet)</a></strong>"))
    s14(("<strong><a href="https://apiv2.kinsainsights.com/api/v1/docs" target="_blank" rel="noreferrer">Kinsa Insights API</a></strong>"))
    s16(("<strong><a href="https://www.cdc.gov/nhsn/psc/hospital-respiratory-reporting.html" target="_blank" rel="noreferrer">NHSN Hospital Respiratory Data</a></strong>"))
    s18(("<strong><a href="https://data.cdc.gov/d/ahfs-x44r" target="_blank" rel="noreferrer">CDC Epidemic Trends and Rt</a></strong>"))
    s20(("<strong><a href="https://data.cdc.gov/d/xkb8-kh2a" target="_blank" rel="noreferrer">NCHS VSRR Provisional Drug Overdose Death Counts (State)</a></strong>"))
    s21(("<strong><a href="https://data.cdc.gov/d/gb4e-yj24" target="_blank" rel="noreferrer">NCHS VSRR Provisional County-Level Drug Overdose Death Counts</a></strong>"))
    s22(("<strong><a href="https://data.cdc.gov/d/489q-934x" target="_blank" rel="noreferrer">NCHS VSRR Quarterly Provisional Estimates for Selected Indicators of Mortality</a></strong>"))
    s23(("<strong><a href="https://data.cdc.gov/d/r8kw-7aab" target="_blank" rel="noreferrer">Provisional COVID-19 Death Counts by Week Ending Date and State</a></strong>"))
    s25(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    s26(("<strong><a href="https://www.cdc.gov/fluvaxview/interactive/general-population-coverage.html" target="_blank" rel="noreferrer">National Immunization Survey-Flu (NIS-Flu), FluVaxView Interactive</a></strong>"))
    s28(("<strong><a href="https://www.cdc.gov/brfss/index.html" target="_blank" rel="noreferrer">Behavioral Risk Factor Surveillance System (BRFSS), FluVaxView Interactive</a></strong>"))
    s29(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey-Flu (NIS-Flu)</a></strong>"))
    s31(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey-Fall Respiratory Virus Module (NIS-FRVM)</a></strong>"))
    s33(("<strong><a href="https://www.cdc.gov/iis/about/index.html" target="_blank" rel="noreferrer">Immunization Information Systems (IIS) monthly submissions to CDC</a></strong>"))
    s35(("<strong><a href="https://www2.ccwdata.org/web/guest/home" target="_blank" rel="noreferrer">Medicare Fee-For-Service claims (CMS Chronic Conditions Warehouse)</a></strong>"))
    s37(("<strong><a href="https://www.cdc.gov/vaccine-safety-systems/vsd/index.html" target="_blank" rel="noreferrer">Vaccine Safety Datalink (VSD) pregnancy vaccination coverage</a></strong>"))
    s39(("<strong><a href="https://www.cdc.gov/fluvaxview/dashboard/adult-vaccinations-administered.html" target="_blank" rel="noreferrer">IQVIA pharmacy and physician-office vaccination claims (CDC estimates)</a></strong>"))
    s41(("<strong><a href="https://www.cdc.gov/fluvaxview/dashboard/vaccine-doses-distributed.html" target="_blank" rel="noreferrer">Influenza vaccine doses distributed (CDC FluVaxView)</a></strong>"))
    s43(("<strong><a href="https://doi.org/10.7910/DVN/VOQCHQ" target="_blank" rel="noreferrer">County Presidential Election Returns</a></strong>"))
    s45(("<strong><a href="https://usafacts.org/articles/more-voters-are-registering-outside-the-two-party-system/" target="_blank" rel="noreferrer">USAFacts Voter Registration by Party Affiliation</a></strong>"))
    subgraph epic_resp_infections["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_resp_infections" target="_blank" rel="noreferrer">epic_resp_infections</a></strong>`"]
        direction LR
        n1["`monthly_tests.csv.gz`"]:::pass
        n2["`quarterly_gas.csv.gz`"]:::pass
        n3["`weekly.csv.gz`"]:::pass
    end
    subgraph nssp["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nssp" target="_blank" rel="noreferrer">nssp</a></strong>`"]
        direction LR
        n4["`data_lab.csv.gz`"]:::pass
        n5["`data.csv.gz`"]:::pass
    end
    subgraph respnet["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/respnet" target="_blank" rel="noreferrer">respnet</a></strong>`"]
        direction LR
        n6["`data.csv.gz`"]:::pass
    end
    subgraph wastewater["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wastewater" target="_blank" rel="noreferrer">wastewater</a></strong>`"]
        direction LR
        n7["`data.csv.gz`"]:::pass
    end
    subgraph delphi_hospital_claims["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_hospital_claims" target="_blank" rel="noreferrer">delphi_hospital_claims</a></strong>`"]
        direction LR
        n8["`data.csv.gz`"]:::pass
    end
    subgraph delphi_ili_fluview["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_ili_fluview" target="_blank" rel="noreferrer">delphi_ili_fluview</a></strong>`"]
        direction LR
        n9["`data.csv.gz`"]:::pass
    end
    subgraph kinsa_ili["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/kinsa_ili" target="_blank" rel="noreferrer">kinsa_ili</a></strong>`"]
        direction LR
        n10["`data.csv.gz<br /><br />Script Failed:<br />Kinsa credentials not found. Set KINSA_EMAIL and KINSA_PASSWORD.`"]:::fail
    end
    subgraph nhsn_hospital_capacity["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nhsn_hospital_capacity" target="_blank" rel="noreferrer">nhsn_hospital_capacity</a></strong>`"]
        direction LR
        n11["`data_age.csv.gz`"]:::pass
        n12["`data_region_age.csv.gz`"]:::pass
        n13["`data_region.csv.gz`"]:::pass
        n14["`data.csv.gz`"]:::pass
    end
    subgraph cdc_cfa_rt["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cdc_cfa_rt" target="_blank" rel="noreferrer">cdc_cfa_rt</a></strong>`"]
        direction LR
        n15["`data.csv.gz`"]:::pass
    end
    subgraph nchs_mortality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nchs_mortality" target="_blank" rel="noreferrer">nchs_mortality</a></strong>`"]
        direction LR
        n16["`data_county.csv.gz`"]:::pass
        n17["`data_state_21_causes.csv.gz`"]:::pass
        n18["`data.csv.gz`"]:::pass
    end
    subgraph nchs_respiratory_deaths["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nchs_respiratory_deaths" target="_blank" rel="noreferrer">nchs_respiratory_deaths</a></strong>`"]
        direction LR
        n19["`data.csv.gz`"]:::pass
    end
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n20["`data.csv.gz`"]:::pass
    end
    subgraph fluvaxview["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/fluvaxview" target="_blank" rel="noreferrer">fluvaxview</a></strong>`"]
        direction LR
        n21["`data_county.csv.gz`"]:::pass
        n22["`data_race.csv.gz`"]:::pass
        n23["`data_region.csv.gz`"]:::pass
        n24["`data_setting.csv.gz`"]:::pass
        n25["`data_state.csv.gz`"]:::pass
        n26["`data_substate.csv.gz`"]:::pass
    end
    subgraph nis_flu_rsv["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nis_flu_rsv" target="_blank" rel="noreferrer">nis_flu_rsv</a></strong>`"]
        direction LR
        n27["`data_age.csv.gz`"]:::pass
        n28["`data_demographics.csv.gz`"]:::pass
        n29["`data_region.csv.gz`"]:::pass
        n30["`data_substate.csv.gz`"]:::pass
        n31["`data.csv.gz`"]:::pass
    end
    subgraph iis_vax["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/iis_vax" target="_blank" rel="noreferrer">iis_vax</a></strong>`"]
        direction LR
        n32["`data_substate.csv.gz`"]:::pass
        n33["`data.csv.gz`"]:::pass
    end
    subgraph medicare_vax["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicare_vax" target="_blank" rel="noreferrer">medicare_vax</a></strong>`"]
        direction LR
        n34["`data.csv.gz<br/><br/><ul><li><code>type_changed: geography</code></li></ul>`"]:::warn
    end
    subgraph vsd_pregnancy_vax["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/vsd_pregnancy_vax" target="_blank" rel="noreferrer">vsd_pregnancy_vax</a></strong>`"]
        direction LR
        n35["`data.csv.gz`"]:::pass
    end
    subgraph iqvia_vax_administered["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/iqvia_vax_administered" target="_blank" rel="noreferrer">iqvia_vax_administered</a></strong>`"]
        direction LR
        n36["`data.csv.gz`"]:::pass
    end
    subgraph flu_doses_distributed["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/flu_doses_distributed" target="_blank" rel="noreferrer">flu_doses_distributed</a></strong>`"]
        direction LR
        n37["`data.csv.gz`"]:::pass
    end
    subgraph medsl_president["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medsl_president" target="_blank" rel="noreferrer">medsl_president</a></strong>`"]
        direction LR
        n38["`data_county.csv.gz`"]:::pass
        n39["`data_state.csv.gz`"]:::pass
    end
    subgraph usafacts_voter_registration["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/usafacts_voter_registration" target="_blank" rel="noreferrer">usafacts_voter_registration</a></strong>`"]
        direction LR
        n40["`data_county.csv.gz`"]:::pass
        n41["`data_state.csv.gz`"]:::pass
    end
    subgraph bundle_flu["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_flu" target="_blank" rel="noreferrer">bundle_flu</a></strong>`"]
        direction LR
        n42["`flu_ed_visits_by_county.parquet`"]
        n43["`flu_hospital_capacity.parquet`"]
        n44["`flu_lab_testing.parquet`"]
        n45["`flu_overall_trends.parquet`"]
        n46["`flu_rt_and_mortality.parquet`"]
        n47["`flu_trends_by_age.parquet`"]
        n48["`flu_vax_coverage.parquet`"]
        n49["`flu_vax_doses.parquet`"]
        n50["`flu_vax_substate.parquet`"]
        n51["`flu_voter_politics.parquet`"]
    end
    s0 --> n1
    s0 --> n2
    s0 --> n3
    s1---s2["<strong><a href="https://data.cdc.gov/d/jqxy-cyu2" target="_blank" rel="noreferrer">NSSP Commercial Laboratory Test Volumes and Results by State</a></strong>"]
    s2 --> n4
    s3---s4["<strong><a href="https://data.cdc.gov/resource/rdmq-nq56" target="_blank" rel="noreferrer">National Syndromic Surveillance Program</a></strong>"]
    s4 --> n5
    s5---s6["<strong><a href="https://healthdata.gov/CDC/Weekly-Rates-of-Laboratory-Confirmed-COVID-19-Hosp/gk5r-vjtt/about_data" target="_blank" rel="noreferrer">Weekly Rates of Laboratory-Confirmed COVID-19 Hospitalizations from the COVID-NET Surveillance System</a></strong>"]
    s6 --> n6
    s5---s7["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/Weekly-Rates-of-Laboratory-Confirmed-RSV-Hospitali/29hc-w46k/about_data" target="_blank" rel="noreferrer">Weekly Rates of Laboratory-Confirmed RSV Hospitalizations from the RSV-NET Surveillance System</a></strong>"]
    s7 --> n6
    s5---s8["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/Rates-of-Laboratory-Confirmed-RSV-COVID-19-and-Flu/kvib-3txy/about_data" target="_blank" rel="noreferrer">Rates of Laboratory-Confirmed RSV, COVID-19, and Flu Hospitalizations from the RESP-NET Surveillance Systems</a></strong>"]
    s8 --> n6
    s9---s10["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Viral-Activity-Level-for-SARS-CoV-2/atcp-73re/" target="_blank" rel="noreferrer">CDC Wastewater Viral Activity Level for SARS-CoV-2, Influenza A and RSV</a></strong>"]
    s10 --> n7
    s11---s12["<strong><a href="https://cmu-delphi.github.io/delphi-epidata/" target="_blank" rel="noreferrer">Epidata API, claims_inpatient source</a></strong>"]
    s12 --> n8
    s12 --> n9
    s14---s15["<strong><a href="https://apiv2.kinsainsights.com/api/v1/docs" target="_blank" rel="noreferrer">Kinsa Insights API - Signal Endpoint</a></strong>"]
    s15 --> n10
    s16---s17["<strong><a href="https://data.cdc.gov/d/ua7e-t2fy" target="_blank" rel="noreferrer">Weekly Hospital Respiratory Data (HRD) Metrics by Jurisdiction, National Healthcare Safety Network (NHSN)</a></strong>"]
    s17 --> n11
    s17 --> n12
    s17 --> n13
    s17 --> n14
    s18---s19["<strong><a href="https://data.cdc.gov/d/ahfs-x44r" target="_blank" rel="noreferrer">data.cdc.gov dataset ahfs-x44r, 'Epidemic Trends and Rt: COVID-19, Influenza, and RSV at National, State, Local Level'. Location changed in October 2026: updated estimates were previously published in dataset 5dqz-y4ea ('CDC Epidemic Trends and Rt'), which CDC emptied on 2026-10-23.</a></strong>"]
    s19 --> n15
    s20 --> n16
    s21 --> n16
    s22 --> n17
    s20 --> n18
    s21 --> n18
    s23---s24["<strong><a href="https://data.cdc.gov/National-Center-for-Health-Statistics/Provisional-COVID-19-Death-Counts-by-Week-Ending-D/r8kw-7aab/about_data" target="_blank" rel="noreferrer">National Vital Statistics System, provisional mortality</a></strong>"]
    s24 --> n19
    s25 --> n20
    s26---s27["<strong><a href="https://data.cdc.gov/d/vh55-3he6" target="_blank" rel="noreferrer">Influenza Vaccination Coverage for All Ages (6+ Months)</a></strong>"]
    s27 --> n21
    s27 --> n22
    s27 --> n23
    s27 --> n24
    s27 --> n25
    s27 --> n26
    s29---s30["<strong><a href="https://data.cdc.gov/d/judz-8etw" target="_blank" rel="noreferrer">Weekly Influenza Vaccination Status and Intent for Vaccination, Children 6 Months-17 Years (FluVaxView dashboard)</a></strong>"]
    s30 --> n27
    s31---s32["<strong><a href="https://data.cdc.gov/d/sw5n-wg2p" target="_blank" rel="noreferrer">Weekly Influenza and RSV Vaccination Coverage and Intent, Adults 18 Years and Older (FluVaxView and RSVVaxView dashboards)</a></strong>"]
    s32 --> n27
    s30 --> n28
    s32 --> n28
    s30 --> n29
    s32 --> n29
    s30 --> n30
    s32 --> n30
    s30 --> n31
    s32 --> n31
    s33---s34["<strong><a href="https://data.cdc.gov/d/ivdz-qhnr" target="_blank" rel="noreferrer">Monthly Cumulative Number and Percent of Persons Who Received Influenza and RSV Immunizations by Jurisdiction (FluVaxView and RSVVaxView dashboards)</a></strong>"]
    s34 --> n32
    s34 --> n33
    s35---s36["<strong><a href="https://data.cdc.gov/d/agz7-4mvg" target="_blank" rel="noreferrer">Weekly Cumulative Influenza (and RSV) Vaccination Coverage, by Race and Ethnicity, Medicare Fee-For-Service Beneficiaries (FluVaxView and RSVVaxView dashboards)</a></strong>"]
    s36 --> n34
    s37---s38["<strong><a href="https://data.cdc.gov/d/8fbp-accd" target="_blank" rel="noreferrer">Percent of Pregnant Women Ages 18-49 Years Who Have Received an Influenza (or RSV) Vaccine, by Race and Ethnicity (FluVaxView and RSVVaxView dashboards)</a></strong>"]
    s38 --> n35
    s39---s40["<strong><a href="https://data.cdc.gov/d/ysd3-txwj" target="_blank" rel="noreferrer">Weekly Cumulative Estimated Number of Influenza (and RSV) Vaccinations Administered in Retail Pharmacies and Physicians' Medical Offices, Adults, United States (FluVaxView and RSVVaxView dashboards)</a></strong>"]
    s40 --> n36
    s41---s42["<strong><a href="https://data.cdc.gov/d/ph8r-wzxn" target="_blank" rel="noreferrer">Weekly Cumulative Doses (in Millions) of Influenza Vaccines Distributed by Season, United States</a></strong>"]
    s42 --> n37
    s43---s44["<strong><a href="https://dataverse.harvard.edu/dataverse/medsl_president" target="_blank" rel="noreferrer">Harvard Dataverse</a></strong>"]
    s44 --> n38
    s44 --> n39
    s45 --> n40
    s45 --> n41
    n3 --> bundle_flu
    n5 --> bundle_flu
    n4 --> bundle_flu
    n6 --> bundle_flu
    n7 --> bundle_flu
    n8 --> bundle_flu
    n9 --> bundle_flu
    n10 --> bundle_flu
    n14 --> bundle_flu
    n13 --> bundle_flu
    n11 --> bundle_flu
    n15 --> bundle_flu
    n17 --> bundle_flu
    n19 --> bundle_flu
    n20 --> bundle_flu
    n25 --> bundle_flu
    n22 --> bundle_flu
    n24 --> bundle_flu
    n21 --> bundle_flu
    n23 --> bundle_flu
    n26 --> bundle_flu
    n31 --> bundle_flu
    n27 --> bundle_flu
    n28 --> bundle_flu
    n29 --> bundle_flu
    n30 --> bundle_flu
    n33 --> bundle_flu
    n32 --> bundle_flu
    n34 --> bundle_flu
    n35 --> bundle_flu
    n36 --> bundle_flu
    n37 --> bundle_flu
    n39 --> bundle_flu
    n38 --> bundle_flu
    n41 --> bundle_flu
    n40 --> bundle_flu
```

## bundle_health_outcomes

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="" target="_blank" rel="noreferrer">10-year ASCVD risk</a></strong>"))
    s3(("<strong><a href="" target="_blank" rel="noreferrer">nhtsa_alcohol</a></strong>"))
    s4(("<strong><a href="" target="_blank" rel="noreferrer">Alcohol-related EMS encounters</a></strong>"))
    s9(("<strong><a href="" target="_blank" rel="noreferrer">Opioid-related EMS encounters</a></strong>"))
    s14(("<strong><a href="" target="_blank" rel="noreferrer">Key indicators of maternal health -- severe obstetric complications (SOC)</a></strong>"))
    subgraph ascvd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/ascvd" target="_blank" rel="noreferrer">ascvd</a></strong>`"]
        direction LR
        n1["`data.csv.gz<br/><br/><ul><li><code>missing_info: geography_type, age, race_ethnicity, sex</code></li></ul>`"]:::warn
    end
    subgraph alcohol["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/alcohol" target="_blank" rel="noreferrer">alcohol</a></strong>`"]
        direction LR
        n2["`data.csv.gz<br/><br/><ul><li><code>missing_info: geography_type</code></li></ul>`"]:::warn
    end
    subgraph opioid["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/opioid" target="_blank" rel="noreferrer">opioid</a></strong>`"]
        direction LR
        n3["`data.csv.gz<br/><br/><ul><li><code>missing_info: geography_type</code></li></ul>`"]:::warn
    end
    subgraph maternal["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/maternal" target="_blank" rel="noreferrer">maternal</a></strong>`"]
        direction LR
        n4["`data.csv.gz<br/><br/><ul><li><code>missing_info: geography_type</code></li></ul>`"]:::warn
    end
    subgraph bundle_health_outcomes["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_health_outcomes" target="_blank" rel="noreferrer">bundle_health_outcomes</a></strong>`"]
        direction LR
        n5["`alcohol.parquet`"]
        n6["`ascvd.parquet`"]
        n7["`maternal.parquet`"]
        n8["`opioid.parquet`"]
    end
    s0---s1["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s1 --> n1
    s0---s2["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s2 --> n1
    s3 --> n2
    s4---s5["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s5 --> n2
    s4---s6["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s6 --> n2
    s4---s7["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s7 --> n2
    s4---s8["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s8 --> n2
    s9---s10["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s10 --> n3
    s9---s11["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s11 --> n3
    s9---s12["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s12 --> n3
    s9---s13["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s13 --> n3
    s14---s15["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s15 --> n4
    s14---s16["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s16 --> n4
    s14---s17["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s17 --> n4
    s14---s18["<strong><a href="" target="_blank" rel="noreferrer"></a></strong>"]
    s18 --> n4
    n1 --> bundle_health_outcomes
    n2 --> bundle_health_outcomes
    n3 --> bundle_health_outcomes
    n4 --> bundle_health_outcomes
```

## bundle_injury_overdose

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://wisqars.cdc.gov/" target="_blank" rel="noreferrer">Web-based Injury Statistics Query and Reporting System (WISQARS)</a></strong>"))
    s2(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s4(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    s5(("<strong><a href="https://data.cdc.gov/d/xkb8-kh2a" target="_blank" rel="noreferrer">NCHS VSRR Provisional Drug Overdose Death Counts (State)</a></strong>"))
    s6(("<strong><a href="https://data.cdc.gov/d/gb4e-yj24" target="_blank" rel="noreferrer">NCHS VSRR Provisional County-Level Drug Overdose Death Counts</a></strong>"))
    s7(("<strong><a href="https://data.cdc.gov/d/489q-934x" target="_blank" rel="noreferrer">NCHS VSRR Quarterly Provisional Estimates for Selected Indicators of Mortality</a></strong>"))
    s8(("<strong><a href="https://trends.google.com" target="_blank" rel="noreferrer">Google Trends</a></strong>"))
    s10(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s11(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    s13(("<strong><a href="https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dashboard-nonfatal-discharge-data.html" target="_blank" rel="noreferrer">CDC DOSE Nonfatal Overdose Discharge Data (DOSE-DIS)</a></strong>"))
    subgraph wisqars["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wisqars" target="_blank" rel="noreferrer">wisqars</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
    end
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n2["`data_state_county_age_by_race.csv.gz`"]:::pass
        n3["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n4["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph nchs_mortality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nchs_mortality" target="_blank" rel="noreferrer">nchs_mortality</a></strong>`"]
        direction LR
        n5["`data_county.csv.gz`"]:::pass
        n6["`data_state_21_causes.csv.gz`"]:::pass
        n7["`data.csv.gz`"]:::pass
    end
    subgraph gtrends["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/gtrends" target="_blank" rel="noreferrer">gtrends</a></strong>`"]
        direction LR
        n8["`data_dma_year.csv.gz`"]:::pass
        n9["`data_dma.csv.gz`"]:::pass
        n10["`data_year.csv.gz`"]:::pass
        n11["`data.csv.gz`"]:::pass
    end
    subgraph epic_injury["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_injury" target="_blank" rel="noreferrer">epic_injury</a></strong>`"]
        direction LR
        n12["`heat_year_county.csv.gz<br/><br/><ul><li><code>missing_info: geography_name</code></li></ul>`"]:::warn
        n13["`monthly_injury.csv.gz`"]:::pass
        n14["`yearly_injury.csv.gz`"]:::pass
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n15["`data_adult_core_set.csv.gz`"]:::pass
        n16["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph dose_dis["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/dose_dis" target="_blank" rel="noreferrer">dose_dis</a></strong>`"]
        direction LR
        n17["`data_annual.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n18["`data_county.csv.gz`"]:::pass
        n19["`data_monthly.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n20["`data_race_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: race_ethnicity</code></li></ul>`"]:::warn
    end
    subgraph bundle_injury_overdose["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_injury_overdose" target="_blank" rel="noreferrer">bundle_injury_overdose</a></strong>`"]
        direction LR
        n21["`county_opioid_by_source.parquet`"]
        n22["`deaths_cause_age_demographics.parquet`"]
        n23["`deaths_cause_age.parquet`"]
        n24["`dose_overdose_annual.parquet`"]
        n25["`dose_overdose_county.parquet`"]
        n26["`dose_overdose_monthly.parquet`"]
        n27["`firearms_by_demographics.parquet`"]
        n28["`firearms_by_geography_and_source_state_year.parquet`"]
        n29["`firearms_geography_source.parquet`"]
        n30["`google_dma.parquet`"]
        n31["`heat_by_geography_and_source_state_year.parquet`"]
        n32["`heat_risk.parquet`"]
        n33["`medicaid_injury_overdose.parquet`"]
        n34["`overdose_by_demographics.parquet`"]
        n35["`overdose_by_geography_and_source_county.parquet`"]
        n36["`overdose_by_geography_and_source_state_year.parquet`"]
        n37["`overdose_by_geography_and_source.parquet`"]
        n38["`overdose_deaths_county.parquet`"]
        n39["`overdose_deaths_state.parquet`"]
        n40["`overdose_ed_hosp_by_drug_state_year.parquet`"]
        n41["`state_opioid_by_source.parquet`"]
    end
    s0---s1["<strong><a href="https://wisqars.cdc.gov/reports/?o=MORT&i=8&m=20810&s=0&r=0&ry=2&y1=2018&y2=2023&a=ALL&g1=0&g2=199&a1=0&a2=199&r1=MECH&r2=AGEGP&r3=STATE&r4=YEAR&r5=NONE&r6=NONE&g=00&e=0&yp=65&me=0&t=0" target="_blank" rel="noreferrer">Fatal Injury Report</a></strong>"]
    s1 --> n1
    s2---s3["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s3 --> n2
    s4 --> n2
    s3 --> n3
    s4 --> n3
    s3 --> n4
    s4 --> n4
    s5 --> n5
    s6 --> n5
    s7 --> n6
    s5 --> n7
    s6 --> n7
    s8---s9["<strong><a href="https://github.com/DISSC-yale/gtrends_collection" target="_blank" rel="noreferrer">Yale Data-Intensive Social Sciences, Google Trends Collection Framework</a></strong>"]
    s9 --> n8
    s9 --> n9
    s9 --> n10
    s9 --> n11
    s10 --> n12
    s10 --> n13
    s10 --> n14
    s11---s12["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s12 --> n15
    s12 --> n16
    s13---s14["<strong><a href="https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dis-accessible.html" target="_blank" rel="noreferrer">DOSE-DIS dashboard data download (accessible version)</a></strong>"]
    s14 --> n17
    s14 --> n18
    s14 --> n19
    s14 --> n20
    n1 --> bundle_injury_overdose
    n4 --> bundle_injury_overdose
    n7 --> bundle_injury_overdose
    n5 --> bundle_injury_overdose
    n10 --> bundle_injury_overdose
    n13 --> bundle_injury_overdose
    n14 --> bundle_injury_overdose
    n8 --> bundle_injury_overdose
    n15 --> bundle_injury_overdose
    n17 --> bundle_injury_overdose
    n18 --> bundle_injury_overdose
    n19 --> bundle_injury_overdose
    n20 --> bundle_injury_overdose
```

## bundle_maternal_health

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.census.gov/programs-surveys/acs/data.html" target="_blank" rel="noreferrer">2024 American Community Survey 5-Year Estimates, Powered by Metopio</a></strong>"))
    s2(("<strong><a href="https://www.census.gov/programs-surveys/geography/guidance/geo-areas/urban-rural.html" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File</a></strong>"))
    s4(("<strong><a href="https://www.countyhealthrankings.org" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps</a></strong>"))
    s6(("<strong><a href="https://wonder.cdc.gov/natality-expanded-current.html" target="_blank" rel="noreferrer">CDC WONDER Natality, 2016-2024 expanded</a></strong>"))
    s8(("<strong><a href="https://data.cdc.gov/d/e2d5-ggg7" target="_blank" rel="noreferrer">NCHS VSRR Provisional Maternal Death Counts and Rates</a></strong>"))
    s9(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    subgraph ACS_estimates["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/ACS_estimates" target="_blank" rel="noreferrer">ACS_estimates</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz`"]:::pass
        n2["`data_state.csv.gz`"]:::pass
    end
    subgraph county_health_rankings["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/county_health_rankings" target="_blank" rel="noreferrer">county_health_rankings</a></strong>`"]
        direction LR
        n3["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
        n4["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
    end
    subgraph cdc_wonder_natality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cdc_wonder_natality" target="_blank" rel="noreferrer">cdc_wonder_natality</a></strong>`"]
        direction LR
        n5["`data_county_detail.csv.gz`"]:::pass
        n6["`data_county.csv.gz`"]:::pass
        n7["`data_state_detail.csv.gz`"]:::pass
        n8["`data_state.csv.gz`"]:::pass
    end
    subgraph cdc_vssr["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cdc_vssr" target="_blank" rel="noreferrer">cdc_vssr</a></strong>`"]
        direction LR
        n9["`data.csv.gz`"]:::pass
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n10["`data_adult_core_set.csv.gz`"]:::pass
        n11["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph bundle_maternal_health["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_maternal_health" target="_blank" rel="noreferrer">bundle_maternal_health</a></strong>`"]
        direction LR
        n12["`maternal_county.parquet`"]
        n13["`maternal_mortality.parquet`"]
        n14["`maternal_state.parquet`"]
    end
    s0---s1["<strong><a href="https://api.census.gov/data.html" target="_blank" rel="noreferrer">Census API — ACS 5-Year Detailed Tables and Subject Tables</a></strong>"]
    s1 --> n1
    s2---s3["<strong><a href="https://www2.census.gov/geo/docs/reference/ua/2020_UA_COUNTY.xlsx" target="_blank" rel="noreferrer">2020 Census Urban Area to County Allocation File (XLSX)</a></strong>"]
    s3 --> n1
    s1 --> n2
    s4---s5["<strong><a href="https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps Annual Data</a></strong>"]
    s5 --> n3
    s5 --> n4
    s6---s7["<strong><a href="https://wonder.cdc.gov/natality-expanded-current.html" target="_blank" rel="noreferrer">Natality, 2016-2024 expanded (Single Race), database D149</a></strong>"]
    s7 --> n5
    s7 --> n6
    s7 --> n7
    s7 --> n8
    s8 --> n9
    s9---s10["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s10 --> n10
    s10 --> n11
    n2 --> bundle_maternal_health
    n1 --> bundle_maternal_health
    n4 --> bundle_maternal_health
    n3 --> bundle_maternal_health
    n8 --> bundle_maternal_health
    n9 --> bundle_maternal_health
    n11 --> bundle_maternal_health
    n10 --> bundle_maternal_health
```

## bundle_measles

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://data.cdc.gov/d/akvg-8vrb" target="_blank" rel="noreferrer">CDC National Wastewater Surveillance System (NWSS) - Measles</a></strong>"))
    s1(("<strong><a href="https://jamanetwork.com/journals/jama/fullarticle/2843870" target="_blank" rel="noreferrer">Medical Exemptions From Childhood Vaccination in the US (Kiang et al. 2025)</a></strong>"))
    s2(("<strong><a href="https://github.com/CSSEGISandData/measles_data" target="_blank" rel="noreferrer">Johns Hopkins University Measles Tracking Team</a></strong>"))
    s3(("<strong><a href="https://github.com/PopHIVE/VMOC_Measles" target="_blank" rel="noreferrer">Yale School of Public Health Virtual Medical Operations Center (VMoC) Measles Special Reports</a></strong>"))
    s4(("<strong><a href="https://github.com/PopHIVE/VMOC_Measles/tree/main/direct_scrapers" target="_blank" rel="noreferrer">VMOC_Measles direct scrapers of state health department measles pages</a></strong>"))
    s6(("<strong><a href="https://www.argentina.gob.ar/salud/sarampion" target="_blank" rel="noreferrer">Ministerio de Salud de la Nación Argentina / PAHO — Measles Surveillance (Argentina)</a></strong>"))
    s7(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">RIVM / Caribbean Netherlands Public Health / PAHO — Measles Surveillance (Bonaire)</a></strong>"))
    s8(("<strong><a href="https://www.pressoffice.gov.bz/wp-content/uploads/2025/08/July-21-PR130-25-MoHW-Announces-Containment-of-Recent-Measles-Outbreak.pdf" target="_blank" rel="noreferrer">Ministry of Health and Wellness of Belize / PAHO — Measles Surveillance (Belize)</a></strong>"))
    s9(("<strong><a href="https://www.minsalud.gob.bo/" target="_blank" rel="noreferrer">Ministerio de Salud y Deportes de Bolivia / PAHO Measles Dashboard — Measles Surveillance (Bolivia)</a></strong>"))
    s10(("<strong><a href="https://agenciabrasil.ebc.com.br/saude/noticia/2025-10/brasil-registra-34-casos-de-sarampo-ministerio-da-saude-emite-alerta" target="_blank" rel="noreferrer">Ministério da Saúde do Brasil / PAHO — Measles Surveillance (Brazil)</a></strong>"))
    s11(("<strong><a href="https://health-infobase.canada.ca/measles-rubella/" target="_blank" rel="noreferrer">Public Health Agency of Canada (PHAC) — Measles and Rubella Weekly Monitoring Report — Measles Surveillance (Canada)</a></strong>"))
    s12(("<strong><a href="https://www.alberta.ca/measles" target="_blank" rel="noreferrer">Alberta Health / Government of Alberta Measles Dashboard — Measles Surveillance (Alberta, Canada)</a></strong>"))
    s13(("<strong><a href="https://www.bccdc.ca/health-info/diseases-conditions/measles" target="_blank" rel="noreferrer">BC Centre for Disease Control (BCCDC) — Measles Surveillance (British Columbia, Canada)</a></strong>"))
    s14(("<strong><a href="https://www.gov.mb.ca/health/publichealth/diseases/measles.html" target="_blank" rel="noreferrer">Manitoba Health, Seniors and Long-Term Care — Measles Surveillance (Manitoba, Canada)</a></strong>"))
    s15(("<strong><a href="https://www.gnb.ca/en/topic/laws-safety/health-environment-advisories/current-outbreaks.html" target="_blank" rel="noreferrer">Government of New Brunswick Public Health — Measles Surveillance (New Brunswick, Canada)</a></strong>"))
    s16(("<strong><a href="https://www.hss.gov.nt.ca/en/services/measles" target="_blank" rel="noreferrer">Northwest Territories Health and Social Services — Measles Surveillance (Northwest Territories, Canada)</a></strong>"))
    s17(("<strong><a href="https://www.nshealth.ca/public-health/infectious-diseases/measles" target="_blank" rel="noreferrer">Nova Scotia Health Public Health — Measles Surveillance (Nova Scotia, Canada)</a></strong>"))
    s18(("<strong><a href="https://www.publichealthontario.ca/-/media/Documents/M/24/measles-ontario-epi-summary.pdf?rev=4a12b7e5656f446183ebc28c6a1c54c8&sc_lang=en&hash=F6B7451D53B1027FE47A0A142E4EEBA2" target="_blank" rel="noreferrer">Public Health Ontario (PHO) — Measles Surveillance (Ontario, Canada)</a></strong>"))
    s19(("<strong><a href="https://www.princeedwardisland.ca/en/news/measles-cases-on-pei" target="_blank" rel="noreferrer">Government of Prince Edward Island Health and Wellness — Measles Surveillance (Prince Edward Island, Canada)</a></strong>"))
    s20(("<strong><a href="https://www.quebec.ca/en/health/health-issues/a-z/measles/measles-outbreak" target="_blank" rel="noreferrer">Ministère de la Santé et des Services sociaux du Québec (MSSS) — Measles Surveillance (Quebec, Canada)</a></strong>"))
    s21(("<strong><a href="https://www.saskatchewan.ca/residents/health/diseases-and-conditions/measles" target="_blank" rel="noreferrer">Government of Saskatchewan Ministry of Health — Measles Surveillance (Saskatchewan, Canada)</a></strong>"))
    s22(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Pan American Health Organization (PAHO) / CARPHA Measles Surveillance — Measles Surveillance (Caribbean (unspecified PAHO))</a></strong>"))
    s23(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud de Chile (MINSAL) / PAHO — Measles Surveillance (Chile)</a></strong>"))
    s24(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Instituto Nacional de Salud de Colombia (INS) / PAHO — Measles Surveillance (Colombia)</a></strong>"))
    s25(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud de Costa Rica / PAHO — Measles Surveillance (Costa Rica)</a></strong>"))
    s26(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud Pública del Ecuador / PAHO — Measles Surveillance (Ecuador)</a></strong>"))
    s27(("<strong><a href="https://saludjuntos.gt/situacion-actual/" target="_blank" rel="noreferrer">Ministerio de Salud Pública y Asistencia Social de Guatemala (MSPAS) / PAHO — Measles Surveillance (Guatemala)</a></strong>"))
    s28(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Secretaría de Salud de Honduras / PAHO — Measles Surveillance (Honduras)</a></strong>"))
    s29(("<strong><a href="https://www.gob.mx/salud/documentos/informe-diario-del-brote-de-sarampion-en-mexico-2026" target="_blank" rel="noreferrer">Secretaría de Salud / Dirección General de Epidemiología (SSA/DGE México — Informe Diario del Brote de Sarampión) — Measles Surveillance (Mexico)</a></strong>"))
    s30(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud de Nicaragua / PAHO — Measles Surveillance (Nicaragua)</a></strong>"))
    s31(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud de Panamá / PAHO — Measles Surveillance (Panama)</a></strong>"))
    s32(("<strong><a href="https://app7.dge.gob.pe/maps3/shiny_SYR_web/" target="_blank" rel="noreferrer">Ministerio de Salud del Perú / Centro Nacional de Epidemiología, Prevención y Control de Enfermedades (MINSA / CDC Perú) — Measles Surveillance (Peru)</a></strong>"))
    s33(("<strong><a href="https://www.mspbs.gov.py/portal/34088/sarampion-riesgo-de-dispersion-sigue-latente-debido-a-poblaciones-no-vacunadas.html" target="_blank" rel="noreferrer">Ministerio de Salud Pública y Bienestar Social del Paraguay / PAHO — Measles Surveillance (Paraguay)</a></strong>"))
    s34(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio de Salud de El Salvador / PAHO — Measles Surveillance (El Salvador)</a></strong>"))
    s35(("<strong><a href="https://www.gub.uy/ministerio-salud-publica/comunicacion/publicaciones/reporte-nacional-sarampion-diciembre-2025-enero-febrero-marzo-2026" target="_blank" rel="noreferrer">Ministerio de Salud Pública del Uruguay / PAHO — Measles Surveillance (Uruguay)</a></strong>"))
    s36(("<strong><a href="https://www.cdc.gov/measles/data-research/index.html#cdc_data_surveillance_section_10-measles-cases-in-2025" target="_blank" rel="noreferrer">US Centers for Disease Control and Prevention (CDC) / State Health Departments / JHU IVAC US Measles Tracker — Measles Surveillance (United States)</a></strong>"))
    s37(("<strong><a href="https://www.alabamapublichealth.gov/blog/2025/08/nr-25.html" target="_blank" rel="noreferrer">Alabama Department of Public Health (ADPH) — Measles Surveillance (Alabama, United States)</a></strong>"))
    s38(("<strong><a href="https://bbahc.org/index.asp?SEC=8A76256B-9F25-49CE-9907-4F2256459D71&DE=D5F67A87-7811-4E5A-AFB6-B842E843FD6B" target="_blank" rel="noreferrer">Alaska Department of Health — Measles Surveillance (Alaska, United States)</a></strong>"))
    s39(("<strong><a href="https://www.azdhs.gov/preparedness/epidemiology-disease-control/measles/index.php" target="_blank" rel="noreferrer">Arizona Department of Health Services (AZDHS) — Measles Surveillance (Arizona, United States)</a></strong>"))
    s40(("<strong><a href="https://healthy.arkansas.gov/programs-services/diseases-conditions/communicable-diseases/measles-rubeola/arkansas-measles-exposure-locations/" target="_blank" rel="noreferrer">Arkansas Department of Health (ADH) — Measles Surveillance (Arkansas, United States)</a></strong>"))
    s41(("<strong><a href="https://www.cdph.ca.gov/Programs/CID/DCDC/Pages/Immunization/measles.aspx" target="_blank" rel="noreferrer">California Department of Public Health (CDPH) — Measles Surveillance (California, United States)</a></strong>"))
    s42(("<strong><a href="https://cdphe.colorado.gov/diseases-a-to-z/measles/2026-case-information" target="_blank" rel="noreferrer">Colorado Department of Public Health and Environment (CDPHE) — Measles Surveillance (Colorado, United States)</a></strong>"))
    s43(("<strong><a href="https://portal.ct.gov/dph/individuals-and-families/immunizations/measles?language=en_US" target="_blank" rel="noreferrer">Connecticut Department of Public Health (CT DPH) — Measles Surveillance (Connecticut, United States)</a></strong>"))
    s44(("<strong><a href="https://publichealthalerts.delaware.gov/measles/" target="_blank" rel="noreferrer">Delaware Division of Public Health — Measles Surveillance (Delaware, United States)</a></strong>"))
    s45(("<strong><a href="https://www.flhealthcharts.gov/ChartsReports/rdPage.aspx?rdReport=FrequencyMerlin.Frequency&FirstTime=True" target="_blank" rel="noreferrer">Florida Department of Health (FLHealthCHARTS / Merlin) — Measles Surveillance (Florida, United States)</a></strong>"))
    s46(("<strong><a href="https://dph.georgia.gov/epidemiology/acute-disease-epidemiology/vaccine-preventable-diseases/measles" target="_blank" rel="noreferrer">Georgia Department of Public Health (GDPH) — Measles Surveillance (Georgia, United States)</a></strong>"))
    s47(("<strong><a href="https://health.hawaii.gov/docd/disease_listing/measles/" target="_blank" rel="noreferrer">Hawaii State Department of Health — Measles Surveillance (Hawaii, United States)</a></strong>"))
    s48(("<strong><a href="https://public.tableau.com/app/profile/idaho.division.of.public.health/viz/TrackingIdahoMeasles/StatewideSummary?publish=yes" target="_blank" rel="noreferrer">Idaho Department of Health and Welfare — Measles Surveillance (Idaho, United States)</a></strong>"))
    s49(("<strong><a href="https://dph.illinois.gov/topics-services/diseases-and-conditions/measles.html" target="_blank" rel="noreferrer">Illinois Department of Public Health (IDPH) — Measles Surveillance (Illinois, United States)</a></strong>"))
    s50(("<strong><a href="https://www.in.gov/health/idepd/diseases-and-conditions-resource-page/measles/" target="_blank" rel="noreferrer">Indiana Department of Health (IDOH) — Measles Surveillance (Indiana, United States)</a></strong>"))
    s51(("<strong><a href="https://hhs.iowa.gov/center-acute-disease-epidemiology/disease-information" target="_blank" rel="noreferrer">Iowa Department of Health and Human Services (Iowa HHS) — Measles Surveillance (Iowa, United States)</a></strong>"))
    s52(("<strong><a href="https://www.kdhe.ks.gov/2314/Measles-Data" target="_blank" rel="noreferrer">Kansas Department of Health and Environment (KDHE) — Measles Surveillance (Kansas, United States)</a></strong>"))
    s53(("<strong><a href="https://dashboard.chfs.ky.gov/views/MeaslesDashboard/MeaslesDashboard?%3Aembed=y&%3AisGuestRedirectFromVizportal=y" target="_blank" rel="noreferrer">Kentucky Department for Public Health (KDPH) — Measles Surveillance (Kentucky, United States)</a></strong>"))
    s54(("<strong><a href="https://ldh.la.gov/page/measles" target="_blank" rel="noreferrer">Louisiana Department of Health (LDH) — Measles Surveillance (Louisiana, United States)</a></strong>"))
    s55(("<strong><a href="https://www.maine.gov/dhhs/mecdc/diseases-conditions/infectious-diseases/rash-illness/measles" target="_blank" rel="noreferrer">Maine Center for Disease Control and Prevention — Measles Surveillance (Maine, United States)</a></strong>"))
    s56(("<strong><a href="https://health.maryland.gov/phpa/OIDEOR/IMMUN/Pages/Measles.aspx" target="_blank" rel="noreferrer">Maryland Department of Health (MDH) — Measles Surveillance (Maryland, United States)</a></strong>"))
    s57(("<strong><a href="https://www.mass.gov/news/state-public-health-officials-announce-first-two-confirmed-measles-cases-in-massachusetts-this-year" target="_blank" rel="noreferrer">Massachusetts Department of Public Health (MDPH) — Measles Surveillance (Massachusetts, United States)</a></strong>"))
    s58(("<strong><a href="https://www.michigan.gov/mdhhs/adult-child-serv/childrenfamilies/immunizations/measlesupdates" target="_blank" rel="noreferrer">Michigan Department of Health and Human Services (MDHHS) — Measles Surveillance (Michigan, United States)</a></strong>"))
    s59(("<strong><a href="https://www.health.state.mn.us/diseases/measles/stats.html" target="_blank" rel="noreferrer">Minnesota Department of Health (MDH) — Measles Surveillance (Minnesota, United States)</a></strong>"))
    s60(("<strong><a href="https://health.mo.gov/living/healthcondiseases/communicable/measles/" target="_blank" rel="noreferrer">Missouri Department of Health and Senior Services (DHSS) — Measles Surveillance (Missouri, United States)</a></strong>"))
    s61(("<strong><a href="https://dphhs.mt.gov/InteractiveDashboards/Health/MeaslesCases" target="_blank" rel="noreferrer">Montana Department of Public Health and Human Services (DPHHS) — Measles Surveillance (Montana, United States)</a></strong>"))
    s62(("<strong><a href="https://dhhs.ne.gov/Pages/Measles.aspx" target="_blank" rel="noreferrer">Nebraska Department of Health and Human Services (DHHS) — Measles Surveillance (Nebraska, United States)</a></strong>"))
    s63(("<strong><a href="https://nvose.org/data-statistics/" target="_blank" rel="noreferrer">Nevada Department of Health and Human Services — Measles Surveillance (Nevada, United States)</a></strong>"))
    s64(("<strong><a href="https://www.nj.gov/health/measles/" target="_blank" rel="noreferrer">New Jersey Department of Health (NJDOH) — Measles Surveillance (New Jersey, United States)</a></strong>"))
    s65(("<strong><a href="https://www.nmhealth.org/about/erd/ideb/mog/" target="_blank" rel="noreferrer">New Mexico Department of Health (NMDOH) — Measles Surveillance (New Mexico, United States)</a></strong>"))
    s66(("<strong><a href="https://www.health.ny.gov/diseases/communicable/measles/data.htm" target="_blank" rel="noreferrer">New York State Department of Health (NYSDOH) — Measles Surveillance (New York, United States)</a></strong>"))
    s67(("<strong><a href="https://www.nyc.gov/site/doh/health/health-topics/measles.page" target="_blank" rel="noreferrer">New York City Department of Health and Mental Hygiene (NYC DOHMH) — Measles Surveillance (New York City, United States)</a></strong>"))
    s68(("<strong><a href="https://www.dph.ncdhhs.gov/programs/epidemiology/communicable-disease/infectious-respiratory-diseases/measles-rubeola/measles-cases-and-outbreaks-north-carolina" target="_blank" rel="noreferrer">North Carolina Department of Health and Human Services (NCDHHS) — Measles Surveillance (North Carolina, United States)</a></strong>"))
    s69(("<strong><a href="https://www.hhs.nd.gov/immunizations/measles" target="_blank" rel="noreferrer">North Dakota Health and Human Services (NDHHS) — Measles Surveillance (North Dakota, United States)</a></strong>"))
    s70(("<strong><a href="https://data.ohio.gov/wps/portal/gov/data/view/summary-of-infectious-diseases-in-ohio?visualize=true" target="_blank" rel="noreferrer">Ohio Department of Health (ODH) — Measles Surveillance (Ohio, United States)</a></strong>"))
    s71(("<strong><a href="https://www.oregon.gov/oha/PH/DISEASESCONDITIONS/DISEASESAZ/Pages/measles.aspx?utm_medium=email&utm_source=govdelivery" target="_blank" rel="noreferrer">Oregon Health Authority (OHA) — Measles Surveillance (Oregon, United States)</a></strong>"))
    s72(("<strong><a href="https://www.pa.gov/agencies/health/diseases-conditions/infectious-disease/measles" target="_blank" rel="noreferrer">Pennsylvania Department of Health (PA DOH) — Measles Surveillance (Pennsylvania, United States)</a></strong>"))
    s73(("<strong><a href="https://www.ri.gov/press/view/48669" target="_blank" rel="noreferrer">Rhode Island Department of Health (RIDOH) — Measles Surveillance (Rhode Island, United States)</a></strong>"))
    s74(("<strong><a href="https://dph.sc.gov/diseases-conditions/infectious-diseases/measles-rubeola/2025-measles-outbreak" target="_blank" rel="noreferrer">South Carolina Department of Public Health (SCDPH) — Measles Surveillance (South Carolina, United States)</a></strong>"))
    s75(("<strong><a href="https://doh.sd.gov/diseases/measles/" target="_blank" rel="noreferrer">South Dakota Department of Health (SD DOH) — Measles Surveillance (South Dakota, United States)</a></strong>"))
    s76(("<strong><a href="https://www.tn.gov/health/rpd/measles.html" target="_blank" rel="noreferrer">Tennessee Department of Health (TDH) — Measles Surveillance (Tennessee, United States)</a></strong>"))
    s77(("<strong><a href="https://www.dshs.texas.gov/vaccine-preventable-diseases/vaccine-preventable-disease-conditions/measles-rubeola/measles-rubeola/measles-rubeola-data" target="_blank" rel="noreferrer">Texas Department of State Health Services (TX DSHS) — Measles Surveillance (Texas, United States)</a></strong>"))
    s78(("<strong><a href="https://epi.utah.gov/measles-response/" target="_blank" rel="noreferrer">Utah Department of Health and Human Services (Utah DHHS) — Measles Surveillance (Utah, United States)</a></strong>"))
    s79(("<strong><a href="https://avrpublic.dhhs.utah.gov/uwss/" target="_blank" rel="noreferrer">Utah Wastewater Surveillance System (UWSS / Utah DHHS) — Measles Surveillance (Utah Local Health Departments (Wastewater Surveillance))</a></strong>"))
    s80(("<strong><a href="https://www.healthvermont.gov/media/current-news-releases/vermont-department-health-confirms-measles-cases-orleans-county" target="_blank" rel="noreferrer">Vermont Department of Health — Measles Surveillance (Vermont, United States)</a></strong>"))
    s81(("<strong><a href="https://www.vdh.virginia.gov/measles/" target="_blank" rel="noreferrer">Virginia Department of Health (VDH) — Measles Surveillance (Virginia, United States)</a></strong>"))
    s82(("<strong><a href="https://doh.wa.gov/you-and-your-family/illness-and-disease-z/measles/measles-cases-washington-state-2025" target="_blank" rel="noreferrer">Washington State Department of Health (WA DOH) — Measles Surveillance (Washington, United States)</a></strong>"))
    s83(("<strong><a href="https://health.wv.gov/" target="_blank" rel="noreferrer">West Virginia Department of Health — Measles Surveillance (West Virginia, United States)</a></strong>"))
    s84(("<strong><a href="https://www.dhs.wisconsin.gov/immunization/measles.htm" target="_blank" rel="noreferrer">Wisconsin Department of Health Services (WI DHS) — Measles Surveillance (Wisconsin, United States)</a></strong>"))
    s85(("<strong><a href="https://health.wyo.gov/publichealth/infectious-disease-epidemiology-unit/disease/measles/" target="_blank" rel="noreferrer">Wyoming Department of Health (WDH) — Measles Surveillance (Wyoming, United States)</a></strong>"))
    s86(("<strong><a href="https://www.paho.org/en/topics/measles" target="_blank" rel="noreferrer">Ministerio del Poder Popular para la Salud / PAHO — Measles Surveillance (Venezuela)</a></strong>"))
    s87(("<strong><a href="https://github.com/eric-gengzhou/MMR_vaccine_estimates" target="_blank" rel="noreferrer">HealthMap MMR Vaccine Coverage Estimates</a></strong>"))
    s88(("<strong><a href="https://www.cdc.gov/measles/data-research/index.html" target="_blank" rel="noreferrer">CDC Measles Cases and Outbreaks</a></strong>"))
    s89(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    s90(("<strong><a href="https://github.com/washingtonpost/data-school-vaccination-rates" target="_blank" rel="noreferrer">Washington Post School Vaccination Rates</a></strong>"))
    s91(("<strong><a href="https://www.tn.gov/health/cedep/immunization/school-immunization-requirements.html" target="_blank" rel="noreferrer">Tennessee Kindergarten Immunization Compliance Assessment</a></strong>"))
    s92(("<strong><a href="https://www.dhs.wisconsin.gov/publications/p01892.xlsx" target="_blank" rel="noreferrer">Wisconsin School Immunization Assessment Data (P-01892)</a></strong>"))
    s93(("<strong><a href="https://www.cdc.gov/measles/data-research/index.html" target="_blank" rel="noreferrer">CDC Measles Cases and Outbreaks - Age and Vaccination Status</a></strong>"))
    subgraph wastewater_measles["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wastewater_measles" target="_blank" rel="noreferrer">wastewater_measles</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz`"]:::pass
        n2["`data.csv.gz`"]:::pass
    end
    subgraph vaccine_exemptions_fattah["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/vaccine_exemptions_fattah" target="_blank" rel="noreferrer">vaccine_exemptions_fattah</a></strong>`"]
        direction LR
        n3["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: is_state_estimate</code></li></ul>`"]:::warn
        n4["`data_state.csv.gz<br/><br/><ul><li><code>geography_dropped</code></li><li><code>type_changed: exemption_rate_mmr_med, exemption_rate_mmr_nonmed</code></li></ul>`"]:::warn
        n5["`data.csv.gz<br/><br/><ul><li><code>geography_dropped</code></li><li><code>type_changed: exemption_rate_mmr_med, exemption_rate_mmr_nonmed</code></li></ul>`"]:::warn
    end
    subgraph measles_jhu["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/measles_jhu" target="_blank" rel="noreferrer">measles_jhu</a></strong>`"]
        direction LR
        n6["`data_county.csv.gz`"]:::pass
        n7["`data_state.csv.gz`"]:::pass
        n8["`data.csv.gz`"]:::pass
    end
    subgraph yale_measles_vmoc["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/yale_measles_vmoc" target="_blank" rel="noreferrer">yale_measles_vmoc</a></strong>`"]
        direction LR
        n9["`data_county_combined.csv.gz`"]:::pass
        n10["`data_county.csv.gz`"]:::pass
        n11["`data_state_combined.csv.gz`"]:::pass
        n12["`data_state.csv.gz`"]:::pass
        n13["`data_substate_americas.csv.gz`"]:::pass
        n14["`data.csv.gz`"]:::pass
    end
    subgraph mmr_healthmap["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/mmr_healthmap" target="_blank" rel="noreferrer">mmr_healthmap</a></strong>`"]
        direction LR
        n15["`data_county.csv.gz<br/><br/><ul><li><code>levels_changed: time</code></li></ul>`"]:::warn
        n16["`data_state.csv.gz<br/><br/><ul><li><code>levels_changed: time</code></li></ul>`"]:::warn
        n17["`data_zcta.csv.gz<br/><br/><ul><li><code>levels_changed: time</code></li></ul>`"]:::warn
    end
    subgraph measles_cdc["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/measles_cdc" target="_blank" rel="noreferrer">measles_cdc</a></strong>`"]
        direction LR
        n18["`data.csv.gz`"]:::pass
    end
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n19["`data.csv.gz`"]:::pass
    end
    subgraph schoolvax_washpost["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/schoolvax_washpost" target="_blank" rel="noreferrer">schoolvax_washpost</a></strong>`"]
        direction LR
        n20["`data_counties.csv.gz`"]:::pass
        n21["`data_schools.csv.gz`"]:::pass
    end
    subgraph measles_age_cdc2["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/measles_age_cdc2" target="_blank" rel="noreferrer">measles_age_cdc2</a></strong>`"]
        direction LR
        n22["`data.csv.gz<br/><br/><ul><li><code>missing_info: year, week</code></li></ul>`"]:::warn
    end
    subgraph bundle_measles["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_measles" target="_blank" rel="noreferrer">bundle_measles</a></strong>`"]
        direction LR
        n23["`measles_cases_by_age.parquet`"]
        n24["`measles_county.parquet`"]
        n25["`measles_state.parquet`"]
    end
    s0 --> n1
    s0 --> n2
    s1 --> n3
    s1 --> n4
    s1 --> n5
    s2 --> n6
    s2 --> n7
    s2 --> n8
    s3 --> n9
    s4---s5["<strong><a href="https://github.com/PopHIVE/VMOC_Measles/tree/main/data/tables" target="_blank" rel="noreferrer">us_state_cases_combined.csv and us_county_cases_combined.csv</a></strong>"]
    s5 --> n9
    s3 --> n10
    s6 --> n10
    s7 --> n10
    s8 --> n10
    s9 --> n10
    s10 --> n10
    s11 --> n10
    s12 --> n10
    s13 --> n10
    s14 --> n10
    s15 --> n10
    s16 --> n10
    s17 --> n10
    s18 --> n10
    s19 --> n10
    s20 --> n10
    s21 --> n10
    s22 --> n10
    s23 --> n10
    s24 --> n10
    s25 --> n10
    s26 --> n10
    s27 --> n10
    s28 --> n10
    s29 --> n10
    s30 --> n10
    s31 --> n10
    s32 --> n10
    s33 --> n10
    s34 --> n10
    s35 --> n10
    s36 --> n10
    s37 --> n10
    s38 --> n10
    s39 --> n10
    s40 --> n10
    s41 --> n10
    s42 --> n10
    s43 --> n10
    s44 --> n10
    s45 --> n10
    s46 --> n10
    s47 --> n10
    s48 --> n10
    s49 --> n10
    s50 --> n10
    s51 --> n10
    s52 --> n10
    s53 --> n10
    s54 --> n10
    s55 --> n10
    s56 --> n10
    s57 --> n10
    s58 --> n10
    s59 --> n10
    s60 --> n10
    s61 --> n10
    s62 --> n10
    s63 --> n10
    s64 --> n10
    s65 --> n10
    s66 --> n10
    s67 --> n10
    s68 --> n10
    s69 --> n10
    s70 --> n10
    s71 --> n10
    s72 --> n10
    s73 --> n10
    s74 --> n10
    s75 --> n10
    s76 --> n10
    s77 --> n10
    s78 --> n10
    s79 --> n10
    s80 --> n10
    s81 --> n10
    s82 --> n10
    s83 --> n10
    s84 --> n10
    s85 --> n10
    s86 --> n10
    s3 --> n11
    s5 --> n11
    s3 --> n12
    s6 --> n12
    s7 --> n12
    s8 --> n12
    s9 --> n12
    s10 --> n12
    s11 --> n12
    s12 --> n12
    s13 --> n12
    s14 --> n12
    s15 --> n12
    s16 --> n12
    s17 --> n12
    s18 --> n12
    s19 --> n12
    s20 --> n12
    s21 --> n12
    s22 --> n12
    s23 --> n12
    s24 --> n12
    s25 --> n12
    s26 --> n12
    s27 --> n12
    s28 --> n12
    s29 --> n12
    s30 --> n12
    s31 --> n12
    s32 --> n12
    s33 --> n12
    s34 --> n12
    s35 --> n12
    s36 --> n12
    s37 --> n12
    s38 --> n12
    s39 --> n12
    s40 --> n12
    s41 --> n12
    s42 --> n12
    s43 --> n12
    s44 --> n12
    s45 --> n12
    s46 --> n12
    s47 --> n12
    s48 --> n12
    s49 --> n12
    s50 --> n12
    s51 --> n12
    s52 --> n12
    s53 --> n12
    s54 --> n12
    s55 --> n12
    s56 --> n12
    s57 --> n12
    s58 --> n12
    s59 --> n12
    s60 --> n12
    s61 --> n12
    s62 --> n12
    s63 --> n12
    s64 --> n12
    s65 --> n12
    s66 --> n12
    s67 --> n12
    s68 --> n12
    s69 --> n12
    s70 --> n12
    s71 --> n12
    s72 --> n12
    s73 --> n12
    s74 --> n12
    s75 --> n12
    s76 --> n12
    s77 --> n12
    s78 --> n12
    s79 --> n12
    s80 --> n12
    s81 --> n12
    s82 --> n12
    s83 --> n12
    s84 --> n12
    s85 --> n12
    s86 --> n12
    s3 --> n13
    s6 --> n13
    s7 --> n13
    s8 --> n13
    s9 --> n13
    s10 --> n13
    s11 --> n13
    s12 --> n13
    s13 --> n13
    s14 --> n13
    s15 --> n13
    s16 --> n13
    s17 --> n13
    s18 --> n13
    s19 --> n13
    s20 --> n13
    s21 --> n13
    s22 --> n13
    s23 --> n13
    s24 --> n13
    s25 --> n13
    s26 --> n13
    s27 --> n13
    s28 --> n13
    s29 --> n13
    s30 --> n13
    s31 --> n13
    s32 --> n13
    s33 --> n13
    s34 --> n13
    s35 --> n13
    s36 --> n13
    s86 --> n13
    s37 --> n13
    s38 --> n13
    s39 --> n13
    s40 --> n13
    s41 --> n13
    s42 --> n13
    s43 --> n13
    s44 --> n13
    s45 --> n13
    s46 --> n13
    s47 --> n13
    s48 --> n13
    s49 --> n13
    s50 --> n13
    s51 --> n13
    s52 --> n13
    s53 --> n13
    s54 --> n13
    s55 --> n13
    s56 --> n13
    s57 --> n13
    s58 --> n13
    s59 --> n13
    s60 --> n13
    s61 --> n13
    s62 --> n13
    s63 --> n13
    s64 --> n13
    s65 --> n13
    s66 --> n13
    s67 --> n13
    s68 --> n13
    s69 --> n13
    s70 --> n13
    s71 --> n13
    s72 --> n13
    s73 --> n13
    s74 --> n13
    s75 --> n13
    s76 --> n13
    s77 --> n13
    s78 --> n13
    s79 --> n13
    s80 --> n13
    s81 --> n13
    s82 --> n13
    s83 --> n13
    s84 --> n13
    s85 --> n13
    s3 --> n14
    s6 --> n14
    s7 --> n14
    s8 --> n14
    s9 --> n14
    s10 --> n14
    s11 --> n14
    s12 --> n14
    s13 --> n14
    s14 --> n14
    s15 --> n14
    s16 --> n14
    s17 --> n14
    s18 --> n14
    s19 --> n14
    s20 --> n14
    s21 --> n14
    s22 --> n14
    s23 --> n14
    s24 --> n14
    s25 --> n14
    s26 --> n14
    s27 --> n14
    s28 --> n14
    s29 --> n14
    s30 --> n14
    s31 --> n14
    s32 --> n14
    s33 --> n14
    s34 --> n14
    s35 --> n14
    s36 --> n14
    s37 --> n14
    s38 --> n14
    s39 --> n14
    s40 --> n14
    s41 --> n14
    s42 --> n14
    s43 --> n14
    s44 --> n14
    s45 --> n14
    s46 --> n14
    s47 --> n14
    s48 --> n14
    s49 --> n14
    s50 --> n14
    s51 --> n14
    s52 --> n14
    s53 --> n14
    s54 --> n14
    s55 --> n14
    s56 --> n14
    s57 --> n14
    s58 --> n14
    s59 --> n14
    s60 --> n14
    s61 --> n14
    s62 --> n14
    s63 --> n14
    s64 --> n14
    s65 --> n14
    s66 --> n14
    s67 --> n14
    s68 --> n14
    s69 --> n14
    s70 --> n14
    s71 --> n14
    s72 --> n14
    s73 --> n14
    s74 --> n14
    s75 --> n14
    s76 --> n14
    s77 --> n14
    s78 --> n14
    s79 --> n14
    s80 --> n14
    s81 --> n14
    s82 --> n14
    s83 --> n14
    s84 --> n14
    s85 --> n14
    s86 --> n14
    s87 --> n15
    s87 --> n16
    s87 --> n17
    s88 --> n18
    s89 --> n19
    s90 --> n20
    s91 --> n20
    s92 --> n20
    s90 --> n21
    s93 --> n22
    n2 --> bundle_measles
    n5 --> bundle_measles
    n7 --> bundle_measles
    n11 --> bundle_measles
    n16 --> bundle_measles
    n18 --> bundle_measles
    n19 --> bundle_measles
    n6 --> bundle_measles
    n9 --> bundle_measles
    n15 --> bundle_measles
    n3 --> bundle_measles
    n20 --> bundle_measles
    n1 --> bundle_measles
    n21 --> bundle_measles
    n22 --> bundle_measles
```

## bundle_preventative_services

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s2(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    s3(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n1["`data_state_county_age_by_race.csv.gz`"]:::pass
        n2["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n3["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n4["`data_adult_core_set.csv.gz`"]:::pass
        n5["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph bundle_preventative_services["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_preventative_services" target="_blank" rel="noreferrer">bundle_preventative_services</a></strong>`"]
        direction LR
        n6["`cms_preventative_services_by_race.parquet`"]
        n7["`cms_preventative_services_by_sex.parquet`"]
        n8["`cms_preventative_services_state.parquet`"]
        n9["`combined_preventative_services.parquet`"]
        n10["`medicaid_preventative_services.parquet`"]
    end
    s0---s1["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s1 --> n1
    s2 --> n1
    s1 --> n2
    s2 --> n2
    s1 --> n3
    s2 --> n3
    s3---s4["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s4 --> n4
    s4 --> n5
    n3 --> bundle_preventative_services
    n2 --> bundle_preventative_services
    n1 --> bundle_preventative_services
    n4 --> bundle_preventative_services
```

## bundle_respiratory

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s1(("<strong><a href="https://trends.google.com" target="_blank" rel="noreferrer">Google Trends</a></strong>"))
    s3(("<strong><a href="https://www.cdc.gov/nssp/index.html" target="_blank" rel="noreferrer">NSSP Commercial Laboratory Data: COVID-19, Flu, and RSV</a></strong>"))
    s5(("<strong><a href="https://www.cdc.gov/nssp/index.html" target="_blank" rel="noreferrer">National Syndromic Surveillance Program (NSSP)</a></strong>"))
    s7(("<strong><a href="https://www.cdc.gov/resp-net/dashboard/index.html" target="_blank" rel="noreferrer">Respiratory Virus Hospitalization Surveillance Network (RESP-NET)</a></strong>"))
    s11(("<strong><a href="https://www.cdc.gov/nwss/" target="_blank" rel="noreferrer">CDC National Wastewater Surveillance System (NWSS)</a></strong>"))
    s13(("<strong><a href="https://delphi.cmu.edu/epidata/v5/" target="_blank" rel="noreferrer">CMU Delphi Epidata - Outpatient Claims</a></strong>"))
    s15(("<strong><a href="https://delphi.cmu.edu/epidata/v5/" target="_blank" rel="noreferrer">CMU Delphi Epidata - Inpatient Claims</a></strong>"))
    s16(("<strong><a href="https://www.cdc.gov/nhsn/psc/hospital-respiratory-reporting.html" target="_blank" rel="noreferrer">NHSN Hospital Respiratory Data</a></strong>"))
    s18(("<strong><a href="https://cmu-delphi.github.io/delphi-epidata/api/v5-signals/nrevss.html" target="_blank" rel="noreferrer">CMU Delphi Epidata - NREVSS Respiratory Virus Laboratory Data</a></strong>"))
    s20(("<strong><a href="https://cmu-delphi.github.io/delphi-epidata/api/v5-signals/sleepcycle.html" target="_blank" rel="noreferrer">CMU Delphi Epidata - Sleep Cycle Nocturnal Coughs</a></strong>"))
    s22(("<strong><a href="https://delphi.cmu.edu/epidata/v5/" target="_blank" rel="noreferrer">CMU Delphi Epidata - FluView (ILINet)</a></strong>"))
    s23(("<strong><a href="https://apiv2.kinsainsights.com/api/v1/docs" target="_blank" rel="noreferrer">Kinsa Insights API</a></strong>"))
    s25(("<strong><a href="https://www.cdc.gov/abcs/index.html" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs)</a></strong>"))
    s27(("<strong><a href="https://data.cdc.gov/d/95m5-agj4" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs) Group B Streptococcus</a></strong>"))
    s29(("<strong><a href="https://data.cdc.gov/d/9y49-tura" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs) Group A Streptococcus</a></strong>"))
    s30(("<strong><a href="https://pubmed.ncbi.nlm.nih.gov/39758745/" target="_blank" rel="noreferrer">Serotype-Specific Urinary Antigen Detection (SSUAD) Study</a></strong>"))
    s32(("<strong><a href="https://data.cdc.gov/d/ahfs-x44r" target="_blank" rel="noreferrer">CDC Epidemic Trends and Rt</a></strong>"))
    s34(("<strong><a href="https://data.cdc.gov/d/xkb8-kh2a" target="_blank" rel="noreferrer">NCHS VSRR Provisional Drug Overdose Death Counts (State)</a></strong>"))
    s35(("<strong><a href="https://data.cdc.gov/d/gb4e-yj24" target="_blank" rel="noreferrer">NCHS VSRR Provisional County-Level Drug Overdose Death Counts</a></strong>"))
    s36(("<strong><a href="https://data.cdc.gov/d/489q-934x" target="_blank" rel="noreferrer">NCHS VSRR Quarterly Provisional Estimates for Selected Indicators of Mortality</a></strong>"))
    s37(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    subgraph epic_resp_infections["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_resp_infections" target="_blank" rel="noreferrer">epic_resp_infections</a></strong>`"]
        direction LR
        n1["`monthly_tests.csv.gz`"]:::pass
        n2["`quarterly_gas.csv.gz`"]:::pass
        n3["`weekly.csv.gz`"]:::pass
    end
    subgraph gtrends["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/gtrends" target="_blank" rel="noreferrer">gtrends</a></strong>`"]
        direction LR
        n4["`data_dma_year.csv.gz`"]:::pass
        n5["`data_dma.csv.gz`"]:::pass
        n6["`data_year.csv.gz`"]:::pass
        n7["`data.csv.gz`"]:::pass
    end
    subgraph nssp["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nssp" target="_blank" rel="noreferrer">nssp</a></strong>`"]
        direction LR
        n8["`data_lab.csv.gz`"]:::pass
        n9["`data.csv.gz`"]:::pass
    end
    subgraph respnet["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/respnet" target="_blank" rel="noreferrer">respnet</a></strong>`"]
        direction LR
        n10["`data.csv.gz`"]:::pass
    end
    subgraph wastewater["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wastewater" target="_blank" rel="noreferrer">wastewater</a></strong>`"]
        direction LR
        n11["`data.csv.gz`"]:::pass
    end
    subgraph delphi_doctors_claims["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_doctors_claims" target="_blank" rel="noreferrer">delphi_doctors_claims</a></strong>`"]
        direction LR
        n12["`data.csv.gz`"]:::pass
    end
    subgraph delphi_hospital_claims["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_hospital_claims" target="_blank" rel="noreferrer">delphi_hospital_claims</a></strong>`"]
        direction LR
        n13["`data.csv.gz`"]:::pass
    end
    subgraph nhsn_hospital_capacity["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nhsn_hospital_capacity" target="_blank" rel="noreferrer">nhsn_hospital_capacity</a></strong>`"]
        direction LR
        n14["`data_age.csv.gz`"]:::pass
        n15["`data_region_age.csv.gz`"]:::pass
        n16["`data_region.csv.gz`"]:::pass
        n17["`data.csv.gz`"]:::pass
    end
    subgraph delphi_nrevss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_nrevss" target="_blank" rel="noreferrer">delphi_nrevss</a></strong>`"]
        direction LR
        n18["`data_nation.csv.gz`"]:::pass
        n19["`data_region.csv.gz`"]:::pass
        n20["`data_state.csv.gz`"]:::pass
    end
    subgraph delphi_sleepcycle["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_sleepcycle" target="_blank" rel="noreferrer">delphi_sleepcycle</a></strong>`"]
        direction LR
        n21["`data.csv.gz`"]:::pass
    end
    subgraph delphi_ili_fluview["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/delphi_ili_fluview" target="_blank" rel="noreferrer">delphi_ili_fluview</a></strong>`"]
        direction LR
        n22["`data.csv.gz`"]:::pass
    end
    subgraph kinsa_ili["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/kinsa_ili" target="_blank" rel="noreferrer">kinsa_ili</a></strong>`"]
        direction LR
        n23["`data.csv.gz<br /><br />Script Failed:<br />Kinsa credentials not found. Set KINSA_EMAIL and KINSA_PASSWORD.`"]:::fail
    end
    subgraph abcs["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/abcs" target="_blank" rel="noreferrer">abcs</a></strong>`"]
        direction LR
        n24["`data.csv.gz`"]:::pass
        n25["`gas_emm.csv.gz`"]:::pass
        n26["`gas_syndromes.csv.gz`"]:::pass
        n27["`gbs_alph.csv.gz`"]:::pass
        n28["`gbs_serotypes.csv.gz`"]:::pass
        n29["`gbs_syndromes.csv.gz`"]:::pass
        n30["`strep_counts.csv.gz`"]:::pass
        n31["`strep_rates.csv.gz`"]:::pass
        n32["`strep_resistance.csv.gz`"]:::pass
        n33["`uad.csv.gz`"]:::pass
    end
    subgraph cdc_cfa_rt["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cdc_cfa_rt" target="_blank" rel="noreferrer">cdc_cfa_rt</a></strong>`"]
        direction LR
        n34["`data.csv.gz`"]:::pass
    end
    subgraph nchs_mortality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nchs_mortality" target="_blank" rel="noreferrer">nchs_mortality</a></strong>`"]
        direction LR
        n35["`data_county.csv.gz`"]:::pass
        n36["`data_state_21_causes.csv.gz`"]:::pass
        n37["`data.csv.gz`"]:::pass
    end
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n38["`data.csv.gz`"]:::pass
    end
    subgraph bundle_respiratory["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_respiratory" target="_blank" rel="noreferrer">bundle_respiratory</a></strong>`"]
        direction LR
        n39["`abcs_strep.parquet`"]
        n40["`covid_ed_visits_by_county.parquet`"]
        n41["`covid_lab_testing.parquet`"]
        n42["`covid_overall_trends.parquet`"]
        n43["`covid_trends_by_age.parquet`"]
        n44["`flu_ed_visits_by_county.parquet`"]
        n45["`flu_lab_testing.parquet`"]
        n46["`flu_overall_trends.parquet`"]
        n47["`flu_trends_by_age.parquet`"]
        n48["`gas_state.parquet`"]
        n49["`nrevss_lab_testing.parquet`"]
        n50["`other_measures_trends.parquet`"]
        n51["`pneumococcus_by_geography_year.parquet`"]
        n52["`pneumococcus_by_geography.parquet`"]
        n53["`pneumococcus_comparison.parquet`"]
        n54["`pneumococcus_serotype_trends.parquet`"]
        n55["`rsv_ed_visits_by_county.parquet`"]
        n56["`rsv_google_dma.parquet`"]
        n57["`rsv_lab_testing.parquet`"]
        n58["`rsv_overall_trends.parquet`"]
        n59["`rsv_positive_tests.parquet`"]
        n60["`rsv_testing_pct.parquet`"]
        n61["`rsv_trends_by_age.parquet`"]
        n62["`sleepcycle_cough.parquet`"]
    end
    s0 --> n1
    s0 --> n2
    s0 --> n3
    s1---s2["<strong><a href="https://github.com/DISSC-yale/gtrends_collection" target="_blank" rel="noreferrer">Yale Data-Intensive Social Sciences, Google Trends Collection Framework</a></strong>"]
    s2 --> n4
    s2 --> n5
    s2 --> n6
    s2 --> n7
    s3---s4["<strong><a href="https://data.cdc.gov/d/jqxy-cyu2" target="_blank" rel="noreferrer">NSSP Commercial Laboratory Test Volumes and Results by State</a></strong>"]
    s4 --> n8
    s5---s6["<strong><a href="https://data.cdc.gov/resource/rdmq-nq56" target="_blank" rel="noreferrer">National Syndromic Surveillance Program</a></strong>"]
    s6 --> n9
    s7---s8["<strong><a href="https://healthdata.gov/CDC/Weekly-Rates-of-Laboratory-Confirmed-COVID-19-Hosp/gk5r-vjtt/about_data" target="_blank" rel="noreferrer">Weekly Rates of Laboratory-Confirmed COVID-19 Hospitalizations from the COVID-NET Surveillance System</a></strong>"]
    s8 --> n10
    s7---s9["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/Weekly-Rates-of-Laboratory-Confirmed-RSV-Hospitali/29hc-w46k/about_data" target="_blank" rel="noreferrer">Weekly Rates of Laboratory-Confirmed RSV Hospitalizations from the RSV-NET Surveillance System</a></strong>"]
    s9 --> n10
    s7---s10["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/Rates-of-Laboratory-Confirmed-RSV-COVID-19-and-Flu/kvib-3txy/about_data" target="_blank" rel="noreferrer">Rates of Laboratory-Confirmed RSV, COVID-19, and Flu Hospitalizations from the RESP-NET Surveillance Systems</a></strong>"]
    s10 --> n10
    s11---s12["<strong><a href="https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Viral-Activity-Level-for-SARS-CoV-2/atcp-73re/" target="_blank" rel="noreferrer">CDC Wastewater Viral Activity Level for SARS-CoV-2, Influenza A and RSV</a></strong>"]
    s12 --> n11
    s13---s14["<strong><a href="https://cmu-delphi.github.io/delphi-epidata/" target="_blank" rel="noreferrer">Epidata API, claims_outpatient source</a></strong>"]
    s14 --> n12
    s14 --> n13
    s16---s17["<strong><a href="https://data.cdc.gov/d/ua7e-t2fy" target="_blank" rel="noreferrer">Weekly Hospital Respiratory Data (HRD) Metrics by Jurisdiction, National Healthcare Safety Network (NHSN)</a></strong>"]
    s17 --> n14
    s17 --> n15
    s17 --> n16
    s17 --> n17
    s18---s19["<strong><a href="https://data.cdc.gov/d/rgnm-fkqb" target="_blank" rel="noreferrer">Epidata API (v5), nrevss source; upstream CDC dataset rgnm-fkqb</a></strong>"]
    s19 --> n18
    s19 --> n19
    s19 --> n20
    s20---s21["<strong><a href="https://cmu-delphi.github.io/delphi-epidata/api/v5-signals/sleepcycle.html" target="_blank" rel="noreferrer">Epidata API (v5), sleepcycle source</a></strong>"]
    s21 --> n21
    s14 --> n22
    s23---s24["<strong><a href="https://apiv2.kinsainsights.com/api/v1/docs" target="_blank" rel="noreferrer">Kinsa Insights API - Signal Endpoint</a></strong>"]
    s24 --> n23
    s25---s26["<strong><a href="https://data.cdc.gov/resource/qvzb-qs6p/" target="_blank" rel="noreferrer">Serotype Data for Invasive Pneumococcal Disease Cases by Age Group from Active Bacterial Core surveillance</a></strong>"]
    s26 --> n24
    s26 --> n25
    s27---s28["<strong><a href="https://www.cdc.gov/abcs/reports/" target="_blank" rel="noreferrer">CDC ABCs surveillance reports</a></strong>"]
    s28 --> n25
    s26 --> n26
    s28 --> n26
    s26 --> n27
    s28 --> n27
    s26 --> n28
    s28 --> n28
    s26 --> n29
    s28 --> n29
    s26 --> n30
    s28 --> n30
    s26 --> n31
    s28 --> n31
    s26 --> n32
    s28 --> n32
    s26 --> n33
    s30---s31["<strong><a href="https://pubmed.ncbi.nlm.nih.gov/39758745/" target="_blank" rel="noreferrer">Open Forum for Infectious Diseases</a></strong>"]
    s31 --> n33
    s32---s33["<strong><a href="https://data.cdc.gov/d/ahfs-x44r" target="_blank" rel="noreferrer">data.cdc.gov dataset ahfs-x44r, 'Epidemic Trends and Rt: COVID-19, Influenza, and RSV at National, State, Local Level'. Location changed in October 2026: updated estimates were previously published in dataset 5dqz-y4ea ('CDC Epidemic Trends and Rt'), which CDC emptied on 2026-10-23.</a></strong>"]
    s33 --> n34
    s34 --> n35
    s35 --> n35
    s36 --> n36
    s34 --> n37
    s35 --> n37
    s37 --> n38
    n3 --> bundle_respiratory
    n1 --> bundle_respiratory
    n2 --> bundle_respiratory
    n7 --> bundle_respiratory
    n5 --> bundle_respiratory
    n9 --> bundle_respiratory
    n8 --> bundle_respiratory
    n10 --> bundle_respiratory
    n11 --> bundle_respiratory
    n12 --> bundle_respiratory
    n13 --> bundle_respiratory
    n17 --> bundle_respiratory
    n14 --> bundle_respiratory
    n18 --> bundle_respiratory
    n20 --> bundle_respiratory
    n19 --> bundle_respiratory
    n21 --> bundle_respiratory
    n22 --> bundle_respiratory
    n23 --> bundle_respiratory
    n24 --> bundle_respiratory
    n33 --> bundle_respiratory
    n31 --> bundle_respiratory
    n30 --> bundle_respiratory
    n32 --> bundle_respiratory
    n26 --> bundle_respiratory
    n25 --> bundle_respiratory
    n29 --> bundle_respiratory
    n28 --> bundle_respiratory
    n27 --> bundle_respiratory
    n34 --> bundle_respiratory
    n36 --> bundle_respiratory
    n38 --> bundle_respiratory
```

## bundle_sex_disparities

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/abcs/index.html" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs)</a></strong>"))
    s2(("<strong><a href="https://data.cdc.gov/d/95m5-agj4" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs) Group B Streptococcus</a></strong>"))
    s4(("<strong><a href="https://data.cdc.gov/d/9y49-tura" target="_blank" rel="noreferrer">Active Bacterial Core surveillance (ABCs) Group A Streptococcus</a></strong>"))
    s5(("<strong><a href="https://pubmed.ncbi.nlm.nih.gov/39758745/" target="_blank" rel="noreferrer">Serotype-Specific Urinary Antigen Detection (SSUAD) Study</a></strong>"))
    s7(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s9(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    s10(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s11(("<strong><a href="https://nccrexplorer.ccdi.cancer.gov/" target="_blank" rel="noreferrer">National Childhood Cancer Registry Explorer (NCCR*Explorer)</a></strong>"))
    s13(("<strong><a href="https://www.cpsc.gov/Research--Statistics/NEISS-Injury-Data" target="_blank" rel="noreferrer">National Electronic Injury Surveillance System (NEISS)</a></strong>"))
    s15(("<strong><a href="https://www.nhtsa.gov/file-downloads?p=nhtsa/downloads/FARS/" target="_blank" rel="noreferrer">Fatality Analysis Reporting System (FARS)</a></strong>"))
    s17(("<strong><a href="https://www.cdc.gov/nis/about/index.html" target="_blank" rel="noreferrer">National Immunization Survey-Teen (NIS-Teen)</a></strong>"))
    s19(("<strong><a href="https://wisqars.cdc.gov/" target="_blank" rel="noreferrer">Web-based Injury Statistics Query and Reporting System (WISQARS)</a></strong>"))
    s21(("<strong><a href="https://yrbs-explorer.services.cdc.gov/" target="_blank" rel="noreferrer">CDC Youth Risk Behavior Surveillance System (YRBSS)</a></strong>"))
    subgraph abcs["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/abcs" target="_blank" rel="noreferrer">abcs</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
        n2["`gas_emm.csv.gz`"]:::pass
        n3["`gas_syndromes.csv.gz`"]:::pass
        n4["`gbs_alph.csv.gz`"]:::pass
        n5["`gbs_serotypes.csv.gz`"]:::pass
        n6["`gbs_syndromes.csv.gz`"]:::pass
        n7["`strep_counts.csv.gz`"]:::pass
        n8["`strep_rates.csv.gz`"]:::pass
        n9["`strep_resistance.csv.gz`"]:::pass
        n10["`uad.csv.gz`"]:::pass
    end
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n11["`data_state_county_age_by_race.csv.gz`"]:::pass
        n12["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n13["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph epic_concussions["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_concussions" target="_blank" rel="noreferrer">epic_concussions</a></strong>`"]
        direction LR
        n14["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
    end
    subgraph nccr["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nccr" target="_blank" rel="noreferrer">nccr</a></strong>`"]
        direction LR
        n15["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex, race_ethnicity</code></li></ul>`"]:::warn
    end
    subgraph neiss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/neiss" target="_blank" rel="noreferrer">neiss</a></strong>`"]
        direction LR
        n16["`data_agegroup_diagnosis_rate.csv.gz`"]:::pass
        n17["`data_agegroup_diagnosis.csv.gz`"]:::pass
        n18["`data_agegroup_product_code.csv.gz`"]:::pass
        n19["`data_agegroup_product_rate.csv.gz`"]:::pass
        n20["`data_agegroup_product.csv.gz`"]:::pass
        n21["`data_infant_diagnosis_rate.csv.gz`"]:::pass
        n22["`data_infant_diagnosis.csv.gz`"]:::pass
        n23["`data_infant_product_code.csv.gz`"]:::pass
        n24["`data_infant_product_rate.csv.gz`"]:::pass
        n25["`data_infant_product.csv.gz`"]:::pass
    end
    subgraph nhtsa_crash["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nhtsa_crash" target="_blank" rel="noreferrer">nhtsa_crash</a></strong>`"]
        direction LR
        n26["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n27["`data_crash_type.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n28["`data_person_type.csv.gz<br/><br/><ul><li><code>missing_info: person_type</code></li></ul>`"]:::warn
        n29["`data.csv.gz`"]:::pass
    end
    subgraph nis_teen["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nis_teen" target="_blank" rel="noreferrer">nis_teen</a></strong>`"]
        direction LR
        n30["`data_insurance.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n31["`data_poverty.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n32["`data_race_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: race_ethnicity, sex</code></li></ul>`"]:::warn
        n33["`data_urban.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n34["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
    end
    subgraph wisqars["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wisqars" target="_blank" rel="noreferrer">wisqars</a></strong>`"]
        direction LR
        n35["`data.csv.gz`"]:::pass
    end
    subgraph yrbss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/yrbss" target="_blank" rel="noreferrer">yrbss</a></strong>`"]
        direction LR
        n36["`data_age_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: age, race_ethnicity</code></li></ul>`"]:::warn
        n37["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n38["`data_age.csv.gz<br/><br/><ul><li><code>missing_info: age</code></li></ul>`"]:::warn
    end
    subgraph bundle_sex_disparities["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_sex_disparities" target="_blank" rel="noreferrer">bundle_sex_disparities</a></strong>`"]
        direction LR
        n39["`abcs_strep_by_sex.parquet`"]
        n40["`cms_prevalence_by_sex.parquet`"]
        n41["`epic_concussion_count_by_sex.parquet`"]
        n42["`epic_concussion_rate_by_sex.parquet`"]
        n43["`nccr_incidence_by_sex.parquet`"]
        n44["`neiss_count_by_sex.parquet`"]
        n45["`neiss_rate_by_sex.parquet`"]
        n46["`nhtsa_fatalities_by_sex.parquet`"]
        n47["`nis_teen_coverage_by_sex.parquet`"]
        n48["`wisqars_death_count_by_sex.parquet`"]
        n49["`wisqars_death_rate_by_sex.parquet`"]
        n50["`yrbss_behavior_by_sex.parquet`"]
    end
    s0---s1["<strong><a href="https://data.cdc.gov/resource/qvzb-qs6p/" target="_blank" rel="noreferrer">Serotype Data for Invasive Pneumococcal Disease Cases by Age Group from Active Bacterial Core surveillance</a></strong>"]
    s1 --> n1
    s1 --> n2
    s2---s3["<strong><a href="https://www.cdc.gov/abcs/reports/" target="_blank" rel="noreferrer">CDC ABCs surveillance reports</a></strong>"]
    s3 --> n2
    s1 --> n3
    s3 --> n3
    s1 --> n4
    s3 --> n4
    s1 --> n5
    s3 --> n5
    s1 --> n6
    s3 --> n6
    s1 --> n7
    s3 --> n7
    s1 --> n8
    s3 --> n8
    s1 --> n9
    s3 --> n9
    s1 --> n10
    s5---s6["<strong><a href="https://pubmed.ncbi.nlm.nih.gov/39758745/" target="_blank" rel="noreferrer">Open Forum for Infectious Diseases</a></strong>"]
    s6 --> n10
    s7---s8["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s8 --> n11
    s9 --> n11
    s8 --> n12
    s9 --> n12
    s8 --> n13
    s9 --> n13
    s10 --> n14
    s11---s12["<strong><a href="https://nccrexplorer.ccdi.cancer.gov/application.html" target="_blank" rel="noreferrer">NCCR*Explorer: An interactive website for NCCR cancer statistics</a></strong>"]
    s12 --> n15
    s13---s14["<strong><a href="https://www.cpsc.gov/cgibin/NEISSQuery/" target="_blank" rel="noreferrer">NEISS public query / archived data files</a></strong>"]
    s14 --> n16
    s14 --> n17
    s14 --> n18
    s14 --> n19
    s14 --> n20
    s14 --> n21
    s14 --> n22
    s14 --> n23
    s14 --> n24
    s14 --> n25
    s15---s16["<strong><a href="https://www.nhtsa.gov/file-downloads?p=nhtsa/downloads/FARS/" target="_blank" rel="noreferrer">NHTSA File Downloads — FARS National CSV archives</a></strong>"]
    s16 --> n26
    s16 --> n27
    s16 --> n28
    s16 --> n29
    s17---s18["<strong><a href="https://data.cdc.gov/d/ee48-w5t6" target="_blank" rel="noreferrer">Vaccination Coverage among Adolescents (13-17 Years), TeenVaxView</a></strong>"]
    s18 --> n30
    s18 --> n31
    s18 --> n32
    s18 --> n33
    s18 --> n34
    s19---s20["<strong><a href="https://wisqars.cdc.gov/reports/?o=MORT&i=8&m=20810&s=0&r=0&ry=2&y1=2018&y2=2023&a=ALL&g1=0&g2=199&a1=0&a2=199&r1=MECH&r2=AGEGP&r3=STATE&r4=YEAR&r5=NONE&r6=NONE&g=00&e=0&yp=65&me=0&t=0" target="_blank" rel="noreferrer">Fatal Injury Report</a></strong>"]
    s20 --> n35
    s21 --> n36
    s21 --> n37
    s21 --> n38
    n8 --> bundle_sex_disparities
    n12 --> bundle_sex_disparities
    n14 --> bundle_sex_disparities
    n15 --> bundle_sex_disparities
    n17 --> bundle_sex_disparities
    n16 --> bundle_sex_disparities
    n20 --> bundle_sex_disparities
    n19 --> bundle_sex_disparities
    n22 --> bundle_sex_disparities
    n21 --> bundle_sex_disparities
    n25 --> bundle_sex_disparities
    n24 --> bundle_sex_disparities
    n26 --> bundle_sex_disparities
    n27 --> bundle_sex_disparities
    n34 --> bundle_sex_disparities
    n35 --> bundle_sex_disparities
    n37 --> bundle_sex_disparities
```

## bundle_sti

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.countyhealthrankings.org" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps</a></strong>"))
    s2(("<strong><a href="https://data.cdc.gov" target="_blank" rel="noreferrer">Center of Medicare and Medicaid Services (CMS)</a></strong>"))
    s4(("<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"))
    s5(("<strong><a href="https://data.cdc.gov/d/xkb8-kh2a" target="_blank" rel="noreferrer">NCHS VSRR Provisional Drug Overdose Death Counts (State)</a></strong>"))
    s6(("<strong><a href="https://data.cdc.gov/d/gb4e-yj24" target="_blank" rel="noreferrer">NCHS VSRR Provisional County-Level Drug Overdose Death Counts</a></strong>"))
    s7(("<strong><a href="https://data.cdc.gov/d/489q-934x" target="_blank" rel="noreferrer">NCHS VSRR Quarterly Provisional Estimates for Selected Indicators of Mortality</a></strong>"))
    s8(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    s9(("<strong><a href="https://yrbs-explorer.services.cdc.gov/" target="_blank" rel="noreferrer">CDC Youth Risk Behavior Surveillance System (YRBSS)</a></strong>"))
    s10(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    subgraph county_health_rankings["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/county_health_rankings" target="_blank" rel="noreferrer">county_health_rankings</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
        n2["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
    end
    subgraph cms_mmd["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_mmd" target="_blank" rel="noreferrer">cms_mmd</a></strong>`"]
        direction LR
        n3["`data_state_county_age_by_race.csv.gz`"]:::pass
        n4["`data_state_county_age_by_sex.csv.gz`"]:::pass
        n5["`data_state_county_age.csv.gz`"]:::pass
    end
    subgraph nchs_mortality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nchs_mortality" target="_blank" rel="noreferrer">nchs_mortality</a></strong>`"]
        direction LR
        n6["`data_county.csv.gz`"]:::pass
        n7["`data_state_21_causes.csv.gz`"]:::pass
        n8["`data.csv.gz`"]:::pass
    end
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n9["`data.csv.gz`"]:::pass
    end
    subgraph yrbss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/yrbss" target="_blank" rel="noreferrer">yrbss</a></strong>`"]
        direction LR
        n10["`data_age_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: age, race_ethnicity</code></li></ul>`"]:::warn
        n11["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n12["`data_age.csv.gz<br/><br/><ul><li><code>missing_info: age</code></li></ul>`"]:::warn
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n13["`data_adult_core_set.csv.gz`"]:::pass
        n14["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph bundle_sti["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_sti" target="_blank" rel="noreferrer">bundle_sti</a></strong>`"]
        direction LR
        n15["`sti_county.parquet`"]
        n16["`sti_quarterly.parquet`"]
        n17["`sti_state.parquet`"]
        n18["`sti_weekly.parquet`"]
        n19["`sti_youth.parquet`"]
    end
    s0---s1["<strong><a href="https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps Annual Data</a></strong>"]
    s1 --> n1
    s1 --> n2
    s2---s3["<strong><a href="https://data.cms.gov/tools/mapping-medicare-disparities-by-population" target="_blank" rel="noreferrer">Mapping Medicare Disparities by Population Tool</a></strong>"]
    s3 --> n3
    s4 --> n3
    s3 --> n4
    s4 --> n4
    s3 --> n5
    s4 --> n5
    s5 --> n6
    s6 --> n6
    s7 --> n7
    s5 --> n8
    s6 --> n8
    s8 --> n9
    s9 --> n10
    s9 --> n11
    s9 --> n12
    s10---s11["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s11 --> n13
    s11 --> n14
    n2 --> bundle_sti
    n1 --> bundle_sti
    n5 --> bundle_sti
    n7 --> bundle_sti
    n9 --> bundle_sti
    n12 --> bundle_sti
    n11 --> bundle_sti
    n10 --> bundle_sti
    n14 --> bundle_sti
    n13 --> bundle_sti
```

## bundle_vector_borne

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://www.cdc.gov/mosquitoes/php/arbonet/index.html" target="_blank" rel="noreferrer">ArboNET Arboviral Disease Surveillance System</a></strong>"))
    s2(("<strong><a href="https://www.cdc.gov/nndss/" target="_blank" rel="noreferrer">National Notifiable Diseases Surveillance System (NNDSS)</a></strong>"))
    s3(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    subgraph arbonet["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/arbonet" target="_blank" rel="noreferrer">arbonet</a></strong>`"]
        direction LR
        n1["`data_county.csv.gz`"]:::pass
        n2["`data_state.csv.gz`"]:::pass
    end
    subgraph nnds["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nnds" target="_blank" rel="noreferrer">nnds</a></strong>`"]
        direction LR
        n3["`data.csv.gz`"]:::pass
    end
    subgraph epic_vector_borne["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_vector_borne" target="_blank" rel="noreferrer">epic_vector_borne</a></strong>`"]
        direction LR
        n4["`data_lab_tests.csv.gz`"]:::pass
        n5["`data_new_cases.csv.gz`"]:::pass
    end
    subgraph bundle_vector_borne["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_vector_borne" target="_blank" rel="noreferrer">bundle_vector_borne</a></strong>`"]
        direction LR
        n6["`vector_borne.parquet`"]
    end
    s0---s1["<strong><a href="https://www.cdc.gov/west-nile-virus/data-maps/historic-data.html" target="_blank" rel="noreferrer">CDC arboviral historic data dashboards</a></strong>"]
    s1 --> n1
    s1 --> n2
    s2 --> n3
    s3 --> n4
    s3 --> n5
    n2 --> bundle_vector_borne
    n3 --> bundle_vector_borne
    n1 --> bundle_vector_borne
    n5 --> bundle_vector_borne
    n4 --> bundle_vector_borne
```

## bundle_youth_wellbeing

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://wisqars.cdc.gov/" target="_blank" rel="noreferrer">Web-based Injury Statistics Query and Reporting System (WISQARS)</a></strong>"))
    s2(("<strong><a href="https://www.nhtsa.gov/file-downloads?p=nhtsa/downloads/FARS/" target="_blank" rel="noreferrer">Fatality Analysis Reporting System (FARS)</a></strong>"))
    s4(("<strong><a href="https://www.census.gov/programs-surveys/popest.html" target="_blank" rel="noreferrer">Census Bureau Population Estimates Program (PEP)</a></strong>"))
    s6(("<strong><a href="https://yrbs-explorer.services.cdc.gov/" target="_blank" rel="noreferrer">CDC Youth Risk Behavior Surveillance System (YRBSS)</a></strong>"))
    s7(("<strong><a href="https://www.census.gov/programs-surveys/nsch/data/datasets.html" target="_blank" rel="noreferrer">National Survey of Children's Health (NSCH)</a></strong>"))
    s9(("<strong><a href="https://cosmos.epic.com/" target="_blank" rel="noreferrer">Epic Cosmos</a></strong>"))
    s10(("<strong><a href="https://crisistrends.org" target="_blank" rel="noreferrer">Crisis Text Line Crisis Trends</a></strong>"))
    s11(("<strong><a href="https://wonder.cdc.gov/ucd-icd10-expanded.html" target="_blank" rel="noreferrer">CDC WONDER Underlying Cause of Death, 2018-2024 (ICD-10, expanded)</a></strong>"))
    s12(("<strong><a href="https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dashboard-nonfatal-discharge-data.html" target="_blank" rel="noreferrer">CDC DOSE Nonfatal Overdose Discharge Data (DOSE-DIS)</a></strong>"))
    s14(("<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid and CHIP Adult and Child Core Set Quality Measures</a></strong>"))
    s16(("<strong><a href="https://www.countyhealthrankings.org" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps</a></strong>"))
    s18(("<strong><a href="https://www.wpc.ncep.noaa.gov/heatrisk/data/archive/" target="_blank" rel="noreferrer">NOAA WPC HeatRisk</a></strong>"))
    s20(("<strong><a href="https://www.cpsc.gov/Research--Statistics/NEISS-Injury-Data" target="_blank" rel="noreferrer">National Electronic Injury Surveillance System (NEISS)</a></strong>"))
    subgraph wisqars["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/wisqars" target="_blank" rel="noreferrer">wisqars</a></strong>`"]
        direction LR
        n1["`data.csv.gz`"]:::pass
    end
    subgraph nhtsa_crash["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nhtsa_crash" target="_blank" rel="noreferrer">nhtsa_crash</a></strong>`"]
        direction LR
        n2["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n3["`data_crash_type.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n4["`data_person_type.csv.gz<br/><br/><ul><li><code>missing_info: person_type</code></li></ul>`"]:::warn
        n5["`data.csv.gz`"]:::pass
    end
    subgraph pep_population["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/pep_population" target="_blank" rel="noreferrer">pep_population</a></strong>`"]
        direction LR
        n6["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
    end
    subgraph yrbss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/yrbss" target="_blank" rel="noreferrer">yrbss</a></strong>`"]
        direction LR
        n7["`data_age_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: age, race_ethnicity</code></li></ul>`"]:::warn
        n8["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n9["`data_age.csv.gz<br/><br/><ul><li><code>missing_info: age</code></li></ul>`"]:::warn
    end
    subgraph nsch["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/nsch" target="_blank" rel="noreferrer">nsch</a></strong>`"]
        direction LR
        n10["`data_age_race_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: race_ethnicity</code></li></ul>`"]:::warn
        n11["`data_age_sex.csv.gz<br/><br/><ul><li><code>missing_info: sex</code></li></ul>`"]:::warn
        n12["`data_age.csv.gz`"]:::pass
    end
    subgraph epic_injury["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_injury" target="_blank" rel="noreferrer">epic_injury</a></strong>`"]
        direction LR
        n13["`heat_year_county.csv.gz<br/><br/><ul><li><code>missing_info: geography_name</code></li></ul>`"]:::warn
        n14["`monthly_injury.csv.gz`"]:::pass
        n15["`yearly_injury.csv.gz`"]:::pass
    end
    subgraph epic_chronic["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_chronic" target="_blank" rel="noreferrer">epic_chronic</a></strong>`"]
        direction LR
        n16["`county_no_time.csv.gz<br/><br/><ul><li><code>missing_info: bmi_30_49.8, obesity_(%), n_obesity_county, Year</code></li></ul>`"]:::warn
        n17["`county_year.csv.gz`"]:::pass
        n18["`state_no_time.csv.gz<br/><br/><ul><li><code>missing_info: bmi_30_49.8, dm_(%), n_patients, Year</code></li></ul>`"]:::warn
        n19["`state_year.csv.gz`"]:::pass
    end
    subgraph epic_concussions["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_concussions" target="_blank" rel="noreferrer">epic_concussions</a></strong>`"]
        direction LR
        n20["`data.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
    end
    subgraph epic_mental_health["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/epic_mental_health" target="_blank" rel="noreferrer">epic_mental_health</a></strong>`"]
        direction LR
        n21["`data.csv.gz`"]:::pass
    end
    subgraph crisis_text_line["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/crisis_text_line" target="_blank" rel="noreferrer">crisis_text_line</a></strong>`"]
        direction LR
        n22["`data.csv.gz`"]:::pass
    end
    subgraph drowning["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/drowning" target="_blank" rel="noreferrer">drowning</a></strong>`"]
        direction LR
        n23["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: age, sex, race_ethnicity</code></li></ul>`"]:::warn
        n24["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: age, sex, race_ethnicity</code></li></ul>`"]:::warn
    end
    subgraph dose_dis["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/dose_dis" target="_blank" rel="noreferrer">dose_dis</a></strong>`"]
        direction LR
        n25["`data_annual.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n26["`data_county.csv.gz`"]:::pass
        n27["`data_monthly.csv.gz<br/><br/><ul><li><code>missing_info: age, sex</code></li></ul>`"]:::warn
        n28["`data_race_ethnicity.csv.gz<br/><br/><ul><li><code>missing_info: race_ethnicity</code></li></ul>`"]:::warn
    end
    subgraph medicaid_quality["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/medicaid_quality" target="_blank" rel="noreferrer">medicaid_quality</a></strong>`"]
        direction LR
        n29["`data_adult_core_set.csv.gz`"]:::pass
        n30["`data_child_core_set.csv.gz`"]:::pass
    end
    subgraph county_health_rankings["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/county_health_rankings" target="_blank" rel="noreferrer">county_health_rankings</a></strong>`"]
        direction LR
        n31["`data_county.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
        n32["`data_state.csv.gz<br/><br/><ul><li><code>missing_info: chr_diabetes_monitoring, chr_binge_drinking, chr_college_degrees, chr_single_parent_households, chr_air_pollution_ozone_days, chr_access_to_healthy_foods, chr_hospice_use, chr_inadequate_social_support, chr_liquor_store_density, chr_violent_crime, chr_air_pollution_particulate_matter_days, chr_no_recent_dental_visit, chr_smoking_during_pregnancy, chr_motor_vehicle_crash_occupancy_rate, chr_on_road_motor_vehicle_crash_related_er_visits, chr_off_road_motor_vehicle_crash_related_er_visits, chr_municipal_water_wi, chr_lead_poisoned_children, chr_did_not_get_needed_health_care, chr_contaminants_in_municipal_water_wi, chr_high_housing_costs, chr_illiteracy, chr_access_to_recreational_facilities, chr_excessive_drinking_fl, chr_adequate_social_emotional_support_fl, chr_adult_smoking_fl, chr_overweight_or_obese_adults_fl, chr_fruit_and_vegetable_consumption_fl, chr_adults_who_have_a_personal_doctor_fl, chr_adults_engaging_in_moderate_physical_activity_fl, chr_insured_adults_fl, chr_binge_drinking_ny, chr_dental_visit_within_the_past_year_ny, chr_fair_or_poor_health_ny, chr_excessive_drinking_ny, chr_no_leisure_time_physical_activity_ny, chr_obese_adults_ny, chr_adult_smoking_ny, chr_fast_food_restaurants, chr_health_care_costs, chr_could_not_see_doctor_due_to_cost, chr_male_population_0_17, chr_male_population_18_44, chr_male_population_45_64, chr_male_population_65, chr_total_male_population, chr_female_population_0_17, chr_female_population_18_44, chr_female_population_45_64, chr_female_population_65, chr_total_female_population, chr_population_growth, chr_cancer_incidence, chr_coronary_heart_disease_hospitalizations, chr_cerebrovascular_disease_hospitalizations, chr_influenza_immunizations_65, chr_childhood_immunizations, chr_communicable_disease, chr_self_inflicted_injury_hospitalizations, chr_injury_hospitalizations, chr_fall_fatalities_65, chr_drug_arrests, chr_alcohol_related_hospitalizations, chr_breastfeeding, chr_dental_utilization, chr_local_health_department_staffing, chr_cervical_cancer_screening, chr_colon_cancer_screening, chr_cholesterol_screening, chr_reading_proficiency, chr_w_2_enrollment, chr_poverty, chr_child_abuse, chr_older_adults_living_alone, chr_hate_crimes, chr_year_structure_built, chr_residential_segregation_non_white_white, chr_drug_overdose_deaths_modeled, chr_opioid_hospital_visits, chr_juvenile_arrests, chr_covid_19_age_adjusted_mortality</code></li></ul>`"]:::warn
    end
    subgraph noaa_heat_risk["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/noaa_heat_risk" target="_blank" rel="noreferrer">noaa_heat_risk</a></strong>`"]
        direction LR
        n33["`data_county.csv.gz`"]:::pass
        n34["`data_state.csv.gz`"]:::pass
    end
    subgraph neiss["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/neiss" target="_blank" rel="noreferrer">neiss</a></strong>`"]
        direction LR
        n35["`data_agegroup_diagnosis_rate.csv.gz`"]:::pass
        n36["`data_agegroup_diagnosis.csv.gz`"]:::pass
        n37["`data_agegroup_product_code.csv.gz`"]:::pass
        n38["`data_agegroup_product_rate.csv.gz`"]:::pass
        n39["`data_agegroup_product.csv.gz`"]:::pass
        n40["`data_infant_diagnosis_rate.csv.gz`"]:::pass
        n41["`data_infant_diagnosis.csv.gz`"]:::pass
        n42["`data_infant_product_code.csv.gz`"]:::pass
        n43["`data_infant_product_rate.csv.gz`"]:::pass
        n44["`data_infant_product.csv.gz`"]:::pass
    end
    subgraph bundle_childhood_immunizations["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_childhood_immunizations" target="_blank" rel="noreferrer">bundle_childhood_immunizations</a></strong>`"]
        direction LR
        n45["`epic_birth_vaccines_cpt_birth.parquet`"]
        n46["`epic_birth_vaccines_long.parquet`"]
        n47["`epic_birth_vaccines.parquet`"]
        n48["`nis_insurance.parquet`"]
        n49["`nis_overall.parquet`"]
        n50["`nis_urban.parquet`"]
        n51["`overall_rates_by_source.parquet`"]
        n52["`schoolvaxview_exemptions.parquet`"]
        n53["`schoolvaxview_overall.parquet`"]
        n54["`state_compare.parquet`"]
        n55["`wapo_vax_counties.parquet`"]
        n56["`wapo_vax_schools.parquet`"]
    end
    subgraph bundle_youth_wellbeing["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/bundle_youth_wellbeing" target="_blank" rel="noreferrer">bundle_youth_wellbeing</a></strong>`"]
        direction LR
        n57["`chr_disconnected_county.parquet`"]
        n58["`chr_disconnected_state.parquet`"]
        n59["`chr_teen_births_food_county.parquet`"]
        n60["`ctl_state_age_quarter.parquet`"]
        n61["`dose_dis_national_age_sex_year.parquet`"]
        n62["`dose_dis_state_year.parquet`"]
        n63["`drowning_county_age.parquet`"]
        n64["`drowning_state_age.parquet`"]
        n65["`epic_chronic_county_age.parquet`"]
        n66["`epic_chronic_state_age.parquet`"]
        n67["`epic_concussions_state_age_sex.parquet`"]
        n68["`epic_injury_state_age_month.parquet`"]
        n69["`epic_injury_state_age_year.parquet`"]
        n70["`epic_mental_health_state_age_quarter.parquet`"]
        n71["`immunizations_state_age_vaccine.parquet`"]
        n72["`medicaid_state_payer.parquet`"]
        n73["`neiss_diagnosis_age_sex_year.parquet`"]
        n74["`neiss_product_age_sex_year.parquet`"]
        n75["`neiss_product_code_age_sex_year.parquet`"]
        n76["`nhtsa_county_age_sex.parquet`"]
        n77["`nhtsa_state_age_sex.parquet`"]
        n78["`noaa_heat_risk_county.parquet`"]
        n79["`noaa_heat_risk_state.parquet`"]
        n80["`nsch_state_age_demographics.parquet`"]
        n81["`wisqars_state_age_demographics.parquet`"]
        n82["`yrbss_state_age_demographics.parquet`"]
    end
    s0---s1["<strong><a href="https://wisqars.cdc.gov/reports/?o=MORT&i=8&m=20810&s=0&r=0&ry=2&y1=2018&y2=2023&a=ALL&g1=0&g2=199&a1=0&a2=199&r1=MECH&r2=AGEGP&r3=STATE&r4=YEAR&r5=NONE&r6=NONE&g=00&e=0&yp=65&me=0&t=0" target="_blank" rel="noreferrer">Fatal Injury Report</a></strong>"]
    s1 --> n1
    s2---s3["<strong><a href="https://www.nhtsa.gov/file-downloads?p=nhtsa/downloads/FARS/" target="_blank" rel="noreferrer">NHTSA File Downloads — FARS National CSV archives</a></strong>"]
    s3 --> n2
    s3 --> n3
    s3 --> n4
    s3 --> n5
    s4---s5["<strong><a href="https://www.census.gov/data/developers/data-sets/popest-popproj/popest.html" target="_blank" rel="noreferrer">Census Data API: pep/charagegroups (2019) and pep/charv (2023)</a></strong>"]
    s5 --> n6
    s6 --> n7
    s6 --> n8
    s6 --> n9
    s7---s8["<strong><a href="https://www2.census.gov/programs-surveys/nsch/datasets/" target="_blank" rel="noreferrer">NSCH public-use topical data files (Stata), 2016 onward, and the Title V measure code (SAS, 2016-2025)</a></strong>"]
    s8 --> n10
    s8 --> n11
    s8 --> n12
    s9 --> n13
    s9 --> n14
    s9 --> n15
    s9 --> n16
    s9 --> n17
    s9 --> n18
    s9 --> n19
    s9 --> n20
    s9 --> n21
    s10 --> n22
    s11 --> n23
    s11 --> n24
    s12---s13["<strong><a href="https://www.cdc.gov/overdose-prevention/data-research/facts-stats/dose-dis-accessible.html" target="_blank" rel="noreferrer">DOSE-DIS dashboard data download (accessible version)</a></strong>"]
    s13 --> n25
    s13 --> n26
    s13 --> n27
    s13 --> n28
    s14---s15["<strong><a href="https://data.medicaid.gov/datasets?theme%5B0%5D=Quality" target="_blank" rel="noreferrer">Medicaid.gov Open Data – Quality Measures datasets (2014–2025)</a></strong>"]
    s15 --> n29
    s15 --> n30
    s16---s17["<strong><a href="https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation" target="_blank" rel="noreferrer">County Health Rankings & Roadmaps Annual Data</a></strong>"]
    s17 --> n31
    s17 --> n32
    s18---s19["<strong><a href="https://www.wpc.ncep.noaa.gov/heatrisk/data.html" target="_blank" rel="noreferrer">HeatRisk GeoTIFF Archive and 7-Day Forecast</a></strong>"]
    s19 --> n33
    s19 --> n34
    s20---s21["<strong><a href="https://www.cpsc.gov/cgibin/NEISSQuery/" target="_blank" rel="noreferrer">NEISS public query / archived data files</a></strong>"]
    s21 --> n35
    s21 --> n36
    s21 --> n37
    s21 --> n38
    s21 --> n39
    s21 --> n40
    s21 --> n41
    s21 --> n42
    s21 --> n43
    s21 --> n44
    n1 --> bundle_youth_wellbeing
    n2 --> bundle_youth_wellbeing
    n6 --> bundle_youth_wellbeing
    n9 --> bundle_youth_wellbeing
    n8 --> bundle_youth_wellbeing
    n7 --> bundle_youth_wellbeing
    n12 --> bundle_youth_wellbeing
    n11 --> bundle_youth_wellbeing
    n10 --> bundle_youth_wellbeing
    n15 --> bundle_youth_wellbeing
    n14 --> bundle_youth_wellbeing
    n19 --> bundle_youth_wellbeing
    n17 --> bundle_youth_wellbeing
    n20 --> bundle_youth_wellbeing
    n21 --> bundle_youth_wellbeing
    n22 --> bundle_youth_wellbeing
    n24 --> bundle_youth_wellbeing
    n23 --> bundle_youth_wellbeing
    n25 --> bundle_youth_wellbeing
    n30 --> bundle_youth_wellbeing
    n32 --> bundle_youth_wellbeing
    n31 --> bundle_youth_wellbeing
    n34 --> bundle_youth_wellbeing
    n33 --> bundle_youth_wellbeing
    n39 --> bundle_youth_wellbeing
    n44 --> bundle_youth_wellbeing
    n36 --> bundle_youth_wellbeing
    n41 --> bundle_youth_wellbeing
    n37 --> bundle_youth_wellbeing
    n42 --> bundle_youth_wellbeing
```

```mermaid
flowchart LR
    classDef pass stroke:#66bb6a
    classDef warn stroke:#ffa726
    classDef fail stroke:#f44336
    s0(("<strong><a href="https://calcat.cdph.ca.gov" target="_blank" rel="noreferrer">CDPH CalCAT Modeling Nowcasts and Forecasts</a></strong>"))
    s2(("<strong><a href="https://data.cms.gov/provider-data/dataset/hbf-map" target="_blank" rel="noreferrer">Birthing Friendly Hospitals with Geocoded Addresses</a></strong>"))
    s3(("<strong><a href="https://github.com/ColinVu/CountyBuddy/blob/main/county_data.csv" target="_blank" rel="noreferrer">County Buddy</a></strong>"))
    subgraph calcat["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/calcat" target="_blank" rel="noreferrer">calcat</a></strong>`"]
        direction LR
        n1["`data_forecast_substate.csv.gz`"]:::pass
        n2["`data_forecast.csv.gz`"]:::pass
        n3["`data_rt.csv.gz`"]:::pass
        n4["`data_variants.csv.gz`"]:::pass
    end
    subgraph cms_birth["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/cms_birth" target="_blank" rel="noreferrer">cms_birth</a></strong>`"]
        direction LR
        n5["`data_county.csv.gz<br/><br/><ul><li><code>geography_dropped</code></li><li><code>levels_changed: time</code></li></ul>`"]:::warn
        n6["`data_state.csv.gz<br/><br/><ul><li><code>levels_changed: time</code></li></ul>`"]:::warn
    end
    subgraph countybuddy["`<strong><a href="https://github.com/PopHIVE/Ingest/tree/main/data/countybuddy" target="_blank" rel="noreferrer">countybuddy</a></strong>`"]
        direction LR
        n7["`data.csv.gz`"]:::pass
    end
    s0---s1["<strong><a href="https://data.chhs.ca.gov/dataset/calcat" target="_blank" rel="noreferrer">California Health and Human Services Open Data Portal</a></strong>"]
    s1 --> n1
    s1 --> n2
    s1 --> n3
    s1 --> n4
    s2 --> n5
    s2 --> n6
    s3 --> n7
```
