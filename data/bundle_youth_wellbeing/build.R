# =============================================================================
# Bundle: youth_wellbeing
#
# Organized by DATASET (one block per source), not by dashboard page. Every row
# carries `section` and `focus_area`, so a page selects its content with a
# single filter and a dataset feeding several pages is still read only once.
#
# The section / focus_area / variable mapping comes from the 'Overview' tab of
# 'dashboard overview for dataface.xlsx' in this folder. It is transcribed into
# the SPEC table below rather than read at build time, so the pipeline does not
# depend on readxl or on the workbook staying in place. Update SPEC when the
# sheet changes.
#
# Four corrections applied to the sheet:
#   * epic_rate_ed_opioid / epic_n_ed_opioid are listed under "Epic Chronic" but
#     actually live in epic_injury, alongside the firearm and heat measures.
#   * Row 29 (Preventative -> Vaccinations) listed no variables; it is sourced
#     from the childhood immunization bundle's combined dist file.
#   * chr_food_environment_index and chr_limited_access_to_healthy_foods each
#     appear under two section/focus_area pairs. That is intentional -- those
#     rows are emitted twice, once per pair.
#   * wisqars_{rate,deaths}_firearm_legal_intervention are dropped: WISQARS
#     reports them for only 3 geography-years nationally across all ages, and
#     for none at youth ages.
#
# Scope: youth only. Age bands entirely under 18 are kept, plus bands that
# straddle 18 where the source cannot split them any finer (WISQARS/NHTSA/
# DOSE-DIS/Epic Injury 15-24).
# Two exceptions keep a straddling 0-24 total even
# though the source also splits it: drowning and Epic Mental Health, where 0-24
# is the youth headline figure on the dashboard. Crisis Text Line also keeps its
# 18-24 band as a young-adult comparison. Datasets with no age
# dimension are kept whole and carry age = 'Not stratified'.
#
# Output naming: dist/<dataset>_<geography>_<demographics>.parquet
# =============================================================================

library(tidyverse)
library(arrow)

# =============================================================================
# 0. SHARED SETUP
# =============================================================================

all_fips <- vroom::vroom('../../resources/all_fips.csv.gz', show_col_types = FALSE)

# 50 states + DC + national, keyed on FIPS. Excludes territories and the DC
# county record (11001), which would otherwise duplicate DC.
state_cw <- all_fips %>%
  filter(geography == '00' |
           (geography_name %in% c(state.name, 'District of Columbia') & geography != '11001')) %>%
  mutate(geography_name = if_else(geography == '00', 'United States', geography_name)) %>%
  select(fips = geography, geography_name, state)

county_cw <- all_fips %>%
  filter(nchar(geography) == 5) %>%
  select(fips = geography, geography_name, state)

# Harmonized youth age labels. Bands that are genuinely the same range across
# sources get the same label: WISQARS/NHTSA '0-14' and Epic Injury '<15 Years'
# are both '0-14 years'. 'Not stratified' marks a source with no age
# dimension at all -- deliberately not 'Overall', which would read as a youth
# total it is not.
AGE_WISQARS <- c('0-14 Years' = '0-14 years', '15-24 Years' = '15-24 years')
AGE_NHTSA   <- c('0-14'       = '0-14 years', '15-24'       = '15-24 years')
# '15-25 Years' is the old upstream label; epic_preprocessing now writes '15-24 Years'.
AGE_EPIC_I  <- c('<15 Years'  = '0-14 years', '15-24 Years' = '15-24 years',
                 '15-25 Years' = '15-24 years')
AGE_EPIC_C  <- c('<18 Years'  = '0-17 years')
AGE_EPIC_MH <- c('0-9' = '0-9 years', '10-14' = '10-14 years', '15-19' = '15-19 years',
                 '20-24' = '20-24 years', '0-24' = '0-24 years', 'Overall' = 'All ages')
AGE_CTL     <- c('<14' = '0-13 years', '14-17' = '14-17 years', '18-24' = '18-24 years',
                 'Overall' = 'All ages')
AGE_EPIC_CC <- c('<1 Years' = '<1 year', '1-4 Years' = '1-4 years', '5-9 Years' = '5-9 years',
                 '10-13 Years' = '10-13 years', '14-17 Years' = '14-17 years',
                 'Overall' = 'All ages')
AGE_DROWN   <- c('<1' = '<1 year', '1-4' = '1-4 years', '5-14' = '5-14 years',
                 '15-24' = '15-24 years', '0-24' = '0-24 years')
# 'Overall' (every age) is kept as 'All ages' so the file has an all-groups
# row, as for Epic Mental Health and Epic Concussions.
AGE_DOSE    <- c('0-14' = '0-14 years', '15-24' = '15-24 years', 'Overall' = 'All ages')
AGE_YRBSS   <- c('14' = '14 years', '15' = '15 years', '16' = '16 years',
                 '17' = '17 years', 'Overall' = 'Overall')
# NSCH ages arrive already cut to each measure's own age range ('3-5',
# '3-17', '6mo-5', ...; see nsch/ingest.R), so they only gain ' years'.
nsch_age_label <- function(age) if_else(age == '6mo-5', '6 months-5 years', paste0(age, ' years'))

# YRBSS and NSCH report race and Hispanic ethnicity in one column (Hispanic,
# then non-Hispanic single races and 2+ races); WISQARS keeps them separate.
# Map YRBSS/NSCH onto the WISQARS scheme so all use `race` / `ethnicity`.
# The schemes are not exactly equivalent: YRBSS/NSCH race levels are
# single-race non-Hispanic, while WISQARS reports race regardless of ethnicity.
YRBSS_RACE <- c('AI/AN'    = 'American Indian/Alaska Native',
                'Asian'    = 'Asian',
                'Black'    = 'Black',
                'NH/PI'    = 'Native Hawaiian/Pacific Islander',
                'White'    = 'White',
                'Multiple' = 'More than one race')

# Epic Cosmos strata are dropped, every measure in them, when their denominator
# is missing, flagged suppressed, or below EPIC_MIN_DENOM: the Epic patient
# count (n_patients_*) for Epic Chronic, and the all-diagnosis ED count for Epic
# Injury, Concussions and Mental Health. Below it a rate rests on too few
# patients to be stable. Epic suppresses counts of 10 or fewer and imputes them
# as 5, so the cutoff also removes every imputed denominator, flagged or not.
EPIC_MIN_DENOM <- 100

# A rate or percent whose numerator was suppressed (imputed as 5) is computed
# from that 5. It is dropped when it is more than EPIC_NATIONAL_MULT times the
# national value (fips '00') for the same measure, time and stratum: over a
# small denominator, 5 inflates it far beyond anything observed. The imputed
# count stays, as do imputed rates within the limit, and both keep
# suppressed = 1. A row with no national value to compare against is kept.
# This applies on top of the EPIC_MIN_DENOM rule above, to the strata it keeps.
EPIC_NATIONAL_MULT <- 4

# Canonical column order; each file carries the subset that applies to it.
COL_ORDER <- c('geography', 'fips', 'state', 'time', 'year',
               'age', 'sex', 'race', 'ethnicity', 'race_ethnicity', 'payer',
               'population_match', 'domain',
               'vaccine', 'product', 'diagnosis', 'forecast_day',
               'section', 'focus_area', 'source', 'measure', 'measure_stem', 'rank', 'value', 'pct_captured',               'pct_of_all', 'value_lcl', 'value_ucl', 'deaths', 'pct_25', 'pct_75', 'sample_size', 'n_sampled',
               'suppressed', 'not_asked', 'unreliable', 'low_coverage_flag', 'unstable_flag',
               'percent_surveyed', 'survey_type')

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------

# Pivot wide measure columns to tall: one row per stratum x measure.
tall_simple <- function(df, measures, strata) {
  measures <- intersect(measures, names(df))
  df %>%
    select(all_of(c(strata, measures))) %>%
    pivot_longer(all_of(measures), names_to = 'measure', values_to = 'value',
                 values_transform = list(value = as.numeric))
}

# Pivot wide measure columns to tall, carrying per-measure companion columns
# named <measure><suffix>. Each suffix becomes a column of its own, e.g.
# '_lcl' -> lcl (callers rename to value_lcl). Measures are matched longest-first so that overlapping names
# (one measure name being a prefix of another) resolve correctly.
tall_flagged <- function(df, measures, strata, suffixes) {
  measures <- intersect(measures, names(df))
  measures <- measures[order(-nchar(measures))]
  wanted <- c(measures, paste0(rep(measures, each = length(suffixes)),
                               rep(suffixes, length(measures))))
  df %>%
    select(all_of(c(strata, intersect(wanted, names(df))))) %>%
    # Suffix the bare measure column so every column reads <measure>_<field>
    # and pivot_longer's .value can split them in one pass.
    rename_with(~ paste0(.x, '_value'), all_of(measures)) %>%
    pivot_longer(
      cols          = -all_of(strata),
      names_to      = c('measure', '.value'),
      names_pattern = sprintf('^(%s)_(%s)$',
                              paste(measures, collapse = '|'),
                              paste(c('value', sub('^_', '', suffixes)), collapse = '|'))
    )
}

# Attach section / focus_area and tidy up. A measure mapped to two
# section/focus_area pairs is emitted once per pair (many-to-many is expected).
label <- function(df, dataset, source) {
  sp <- SPEC %>% filter(dataset == !!dataset) %>% select(section, focus_area, measure)
  df %>%
    inner_join(sp, by = 'measure', relationship = 'many-to-many') %>%
    mutate(source = source, year = as.integer(lubridate::year(time))) %>%
    relocate(any_of(COL_ORDER)) %>%
    arrange(section, focus_area, measure, fips, time)
}

# Join state names onto a FIPS-keyed frame, dropping territories.
as_state <- function(df) {
  df %>%
    inner_join(state_cw, by = 'fips') %>%
    rename(geography = geography_name) %>%
    select(-state)
}

# Drop imputed Epic rates / percents more than EPIC_NATIONAL_MULT times the
# national value (see EPIC_NATIONAL_MULT). `df` is tall with fips, measure,
# value and suppressed; `keys` are the strata other than fips that the national
# value must match. `national` holds the fips '00' rows: `df` itself by
# default, or the state frame for a county file.
epic_drop_imputed_outliers <- function(df, rates, keys, national = df) {
  nat <- national %>%
    filter(fips == '00', measure %in% rates, !is.na(value)) %>%
    select(all_of(c(keys, 'measure')), national_value = value)
  stopifnot(!anyDuplicated(nat[c(keys, 'measure')]))
  df %>%
    left_join(nat, by = c(keys, 'measure')) %>%
    filter(!(measure %in% rates & coalesce(suppressed, 0) == 1 &
               coalesce(value > EPIC_NATIONAL_MULT * national_value, FALSE))) %>%
    select(-national_value)
}

# =============================================================================
# SPEC -- variable to section / focus_area, transcribed from the Overview tab
# =============================================================================

sp <- function(dataset, section, focus_area, measure) {
  tibble(dataset = dataset, section = section, focus_area = focus_area, measure = measure)
}
# WISQARS ships each cause as a rate_ and a deaths_ column.
wq <- function(causes) as.vector(outer(c('wisqars_rate_', 'wisqars_deaths_'), causes, paste0))

SPEC <- bind_rows(
  # ---- WISQARS ----
  sp('wisqars', 'Injury and violence', 'Motor vehicle accidents',
     wq(c('pedal_cyclist_mv_traffic', 'pedestrian_mv_traffic', 'motor_vehicle_traffic'))),
  # firearm_legal_intervention is omitted: WISQARS reports it for only 3
  # geography-years nationally across all ages, and none at youth ages.
  sp('wisqars', 'Injury and violence', 'Firearms',
     wq(c('firearm_accident', 'firearm_homicide', 'firearm_suicide',
          'firearm_intentional'))),
  sp('wisqars', 'Substance abuse', 'Overdose trends', wq('drug_poisoning')),

  # ---- NHTSA ----
  sp('nhtsa', 'Injury and violence', 'Motor vehicle accidents',
     c('nhtsa_fatalities', 'nhtsa_fatality_rate')),

  # ---- NEISS (not in the workbook; added for the injury page) ----
  # `product` / `diagnosis` are dimensions, so both datasets carry the same
  # single measure and are separated by focus_area.
  sp('neiss_product', 'Injury and violence', 'Consumer product injuries',
     'neiss_injuries_weighted'),
  sp('neiss_diagnosis', 'Injury and violence', 'Injury diagnoses',
     'neiss_injuries_weighted'),
  sp('neiss_product_code', 'Injury and violence', 'Consumer product injuries',
     c('neiss_product_injuries_weighted', 'neiss_product_pct_of_all')),

  # ---- Drowning (CDC WONDER underlying cause of death) ----
  sp('drowning', 'Injury and violence', 'Drowning',
     'drowning_crude_rate'),

  # ---- YRBSS ----
  sp('yrbss', 'Injury and violence', 'Dangerous driving',
     c('pct_no_seatbelt', 'pct_rode_drinking_driver', 'pct_drove_drinking',
       'pct_text_while_driving')),
  sp('yrbss', 'Injury and violence', 'Concussions', 'pct_sports_concussion'),
  sp('yrbss', 'Injury and violence', 'Firearms',
     c('pct_carried_weapon_school', 'pct_carried_gun', 'pct_threatened_weapon_school')),
  sp('yrbss', 'Substance abuse', 'Substances used',
     c('pct_ever_cigarette', 'pct_ever_vape', 'pct_current_smokeless_tobacco',
       'pct_current_alcohol', 'pct_binge_drinking', 'pct_ever_marijuana',
       'pct_early_marijuana', 'pct_current_marijuana', 'pct_ever_rx_opioid_misuse',
       'pct_current_rx_opioid_misuse', 'pct_ever_cocaine', 'pct_ever_inhalants',
       'pct_ever_heroin', 'pct_ever_methamphetamines', 'pct_ever_ecstasy',
       'pct_ever_hallucinogens', 'pct_ever_inject_drug', 'pct_ever_illicit_drug')),
  sp('yrbss', 'Mental health', 'Suicide and suicidal ideation',
     c('pct_considered_suicide', 'pct_planned_suicide', 'pct_attempted_suicide',
       'pct_injurious_suicide_attempt')),
  sp('yrbss', 'Mental health', 'Bullying', c('pct_bullied_at_school', 'pct_bullied_electronic')),
  sp('yrbss', 'Mental health', 'General mental health measures',
     c('pct_sad_hopeless', 'pct_social_media_daily', 'pct_poor_mental_health',
       'pct_insufficient_sleep', 'pct_close_at_school')),
  sp('yrbss', 'Preventative health and wellness', 'Activity levels',
     c('pct_inactive_60min_5days', 'pct_no_pe_classes', 'pct_no_sports_team',
       'pct_no_daily_pe', 'pct_inactive_all_days')),
  sp('yrbss', 'Preventative health and wellness', 'Nutrition',
     c('pct_no_breakfast', 'pct_breakfast_not_daily', 'pct_no_fruit', 'pct_no_vegetables')),

  # ---- NSCH (not in the workbook) -- parent-reported, children 0-17. Each
  # measure sits with the matching YRBSS / CHR focus area where one exists;
  # 'Adverse childhood experiences', 'Oral health' and 'Special health care
  # needs' are new focus areas. ----
  sp('nsch', 'Mental health', 'General mental health measures',
     c('nsch_pct_flourishing_6_17', 'nsch_pct_flourishing_6mo_5',
       'nsch_pct_depression_anxiety_12_17', 'nsch_pct_anxiety_12_17',
       'nsch_pct_depression_12_17', 'nsch_pct_behavior_conduct_6_11',
       'nsch_pct_adult_mentor_12_17', 'nsch_pct_share_ideas_well_6_17')),
  sp('nsch', 'Mental health', 'Care seeking', 'nsch_pct_mh_treatment_12_17'),
  sp('nsch', 'Mental health', 'Bullying',
     c('nsch_pct_bullied_12_17', 'nsch_pct_bullies_others_12_17')),
  sp('nsch', 'Chronic disease', 'Obesity', 'nsch_pct_obesity_6_17'),
  sp('nsch', 'Chronic disease', 'Environmental health', 'nsch_pct_household_smoking'),
  sp('nsch', 'Chronic disease', 'Special health care needs',
     c('nsch_pct_cshcn', 'nsch_pct_adhd_3_17', 'nsch_pct_autism_3_17')),
  sp('nsch', 'Preventative health and wellness', 'Activity levels',
     c('nsch_pct_active_daily_6_11', 'nsch_pct_active_daily_12_17')),
  sp('nsch', 'Preventative health and wellness', 'Preventative health',
     c('nsch_pct_health_excellent_vgood', 'nsch_pct_well_visit_12_17')),
  sp('nsch', 'Preventative health and wellness', 'Oral health',
     c('nsch_pct_preventive_dental_1_17', 'nsch_pct_tooth_decay_1_17')),
  sp('nsch', 'Social determinants of health', 'Access to care',
     c('nsch_pct_adequately_insured', 'nsch_pct_forgone_care')),
  sp('nsch', 'Social determinants of health', 'Poverty measures', 'nsch_pct_food_sufficient_0_11'),
  sp('nsch', 'Social determinants of health', 'Housing', 'nsch_pct_housing_instability_0_11'),
  sp('nsch', 'Social determinants of health', 'Adverse childhood experiences', 'nsch_pct_aces_2plus'),

  # ---- Epic Injury (includes the opioid measures the sheet filed under Epic Chronic) ----
  sp('epic_injury', 'Injury and violence', 'Firearms',
     c('epic_n_ed_firearm', 'epic_rate_ed_firearm')),
  sp('epic_injury', 'Substance abuse', 'Overdose trends',
     c('epic_rate_ed_opioid', 'epic_n_ed_opioid')),

  # ---- CDC DOSE-DIS (not in the workbook) -- nonfatal overdose ED visit and
  # hospitalization rates by drug group ----
  sp('dose_dis', 'Substance abuse', 'Overdose trends',
     as.vector(outer(c('dose_ed_rate_', 'dose_hosp_rate_'),
                     c('alldrug', 'opioid', 'fentanyl', 'heroin', 'stimulant',
                       'cocaine', 'methamphetamine', 'benzodiazepine'), paste0))),
  sp('epic_injury', 'Chronic disease', 'Environmental health',
     c('epic_rate_ed_heat', 'epic_n_ed_heat')),

  # ---- Epic Chronic ----
  sp('epic_chronic', 'Chronic disease', 'Obesity',
     c('obesity_bmi', 'obesity_dx_ccw')),
  sp('epic_chronic', 'Chronic disease', 'Diabetes', c('diabetes_a1c_6_5', 'diabetes_dx_ccw')),

  # ---- Epic Concussions (not in the workbook; added alongside YRBSS's
  # self-reported concussion measure so ED-diagnosed and self-reported
  # concussion data sit in the same focus area) ----
  sp('epic_concussions', 'Injury and violence', 'Concussions',
     c('epic_n_concussion', 'epic_pct_concussion', 'epic_n_ed_encounters')),

  # ---- Epic Mental Health (ED visits and length of stay; not in the
  # workbook). Each diagnosis group sits with the matching YRBSS focus area; the
  # all-diagnosis baselines (visit count = the pct_ denominator, all-ED length
  # of stay) are emitted under both so either page can compare against them. ----
  sp('epic_mental_health', 'Mental health', 'Suicide and suicidal ideation',
     c('epic_ed_n_visits_suicidal_behavior', 'epic_pct_ed_suicidal_behavior',
       'epic_ed_los_median_suicidal_behavior', 'epic_ed_n_visits', 'epic_ed_los_median_all')),
  sp('epic_mental_health', 'Mental health', 'General mental health measures',
     c('epic_ed_n_visits_other', 'epic_pct_ed_other',
       'epic_ed_los_median_other', 'epic_ed_n_visits', 'epic_ed_los_median_all')),

  # ---- Crisis Text Line (not in the workbook) -- topic share of tagged
  # conversations. Each topic sits with the matching YRBSS focus area. ----
  sp('ctl', 'Mental health', 'Suicide and suicidal ideation',
     c('ctl_pct_suicide', 'ctl_pct_self_harm')),
  sp('ctl', 'Mental health', 'Bullying', 'ctl_pct_bullying'),
  sp('ctl', 'Mental health', 'General mental health measures',
     c('ctl_pct_anxiety_stress', 'ctl_pct_depression_sadness', 'ctl_pct_isolation_loneliness',
       'ctl_pct_relationships', 'ctl_pct_grief', 'ctl_pct_eating_body_image',
       'ctl_pct_gender_sexual_identity', 'ctl_pct_abuse')),
  sp('ctl', 'Substance abuse', 'Substances used', 'ctl_pct_substance_use'),

  # ---- medicaid_quality ----
  sp('medicaid', 'Substance abuse', 'Follow up for ED visits for drug/alcohol related reasons',
     c('medicaid_fua_ch_30d_rate', 'medicaid_fua_ch_7d_rate')),
  sp('medicaid', 'Mental health', 'Care seeking',
     c('medicaid_fuh_ch_30d_rate', 'medicaid_fuh_ch_7d_rate')),
  # Retired CMS measures dropped: MMA (replaced by AMR), FPC and CAP. W34/AWC
  # (end FFY 2020) are replaced by the combined WCV (FFY 2021+).
  sp('medicaid', 'Chronic disease', 'Asthma', 'medicaid_amr_ch_rate'),
  sp('medicaid', 'Chronic disease', 'Lead testing', 'medicaid_lsc_ch_rate'),
  # Prenatal care timeliness: CMS replaced PPC-CH (all ages, through FFY 2023)
  # with PPC2-CH (women under 21) from FFY 2024. Both are kept, under their
  # own names, since the populations differ.
  sp('medicaid', 'Preventative health and wellness', 'Pregnancy',
     c('medicaid_ppc_ch_rate', 'medicaid_ppc2_ch_prenatal_rate')),
  sp('medicaid', 'Preventative health and wellness', 'Contraception', 'medicaid_ccp_ch_rate'),
  sp('medicaid', 'Preventative health and wellness', 'Preventative health',
     c('medicaid_ima_ch_rate', 'medicaid_wcv_ch_rate', 'medicaid_wcv_ch_3_11_rate',
       'medicaid_wcv_ch_12_17_rate', 'medicaid_wcv_ch_18_21_rate',
       'medicaid_w15_ch_rate', 'medicaid_w30_ch_rate', 'medicaid_oev_ch_rate',
       'medicaid_dev_ch_rate')),
  # WCC-CH's headline rate is BMI-percentile documentation, not nutrition;
  # its nutrition-counseling sub-measure (FFY 2020+) is the Nutrition measure.
  sp('medicaid', 'Preventative health and wellness', 'Nutrition', 'medicaid_wcc_ch_nutrition_rate'),

  # ---- County Health Rankings ----
  sp('chr', 'Mental health', 'General mental health measures', 'chr_disconnected_youth'),
  sp('chr', 'Chronic disease', 'Lead testing', 'chr_lead_poisoned_children'),
  sp('chr', 'Chronic disease', 'Environmental health',
     c('chr_air_pollution_ozone_days', 'chr_air_pollution_particulate_matter_days',
       'chr_contaminants_in_municipal_water_wi', 'chr_air_pollution_particulate_matter',
       'chr_adverse_climate_events')),
  sp('chr', 'Preventative health and wellness', 'Pregnancy', 'chr_teen_births'),
  # Added post-launch: chr_infant_mortality / chr_child_mortality are present
  # with substantial real data in the raw CHR source (unlike
  # chr_lead_poisoned_children, which is present but empty) -- they were
  # simply never transcribed from the workbook. Deaths per 1,000 live births
  # (infant) / per 100,000 population ages 1-19 (child), CHR's standard units.
  sp('chr', 'Preventative health and wellness', 'Child and infant mortality',
     c('chr_infant_mortality', 'chr_child_mortality')),
  sp('chr', 'Preventative health and wellness', 'Nutrition',
     c('chr_limited_access_to_healthy_foods', 'chr_food_environment_index')),
  sp('chr', 'Social determinants of health', 'Schools',
     c('chr_high_school_completion', 'chr_school_segregation', 'chr_school_funding_adequacy',
       'chr_child_care_centers', 'chr_high_school_graduation', 'chr_math_scores',
       'chr_reading_scores')),
  sp('chr', 'Social determinants of health', 'Access to care',
     c('chr_uninsured_children', 'chr_primary_care_physicians', 'chr_inadequate_social_support',
       'chr_other_primary_care_providers')),
  sp('chr', 'Social determinants of health', 'Poverty measures',
     c('chr_children_in_poverty', 'chr_income_inequality', 'chr_food_insecurity')),
  sp('chr', 'Social determinants of health', 'Housing',
     c('chr_single_parent_households', 'chr_high_housing_costs',
       'chr_severe_housing_problems', 'chr_severe_housing_cost_burden')),
  sp('chr', 'Social determinants of health', 'Surrounding community',
     c('chr_access_to_recreational_facilities', 'chr_limited_access_to_healthy_foods',
       'chr_access_to_parks', 'chr_access_to_exercise_opportunities',
       'chr_food_environment_index', 'chr_residential_segregation_black_white')),
  sp('chr', 'Social determinants of health', 'Crime/violence',
     c('chr_violent_crime', 'chr_juvenile_arrests', 'chr_firearm_fatalities')),

  # ---- NOAA heat risk ----
  sp('noaa_heat_risk', 'Chronic disease', 'Environmental health', 'heat_risk'),

  # ---- Childhood immunizations ----
  sp('immunizations', 'Preventative health and wellness', 'Vaccinations', 'pct_vaccinated')
)

stopifnot(!anyDuplicated(SPEC[c('dataset', 'section', 'focus_area', 'measure')]))


# =============================================================================
# 1. WISQARS -- injury deaths, state, age x (sex | race | ethnicity)
#
#   dist/wisqars_state_age_demographics.parquet
#
# WISQARS ships the demographic dimensions partially crossed: age alone,
# age x sex, age x race and age x ethnicity all exist, but race x ethnicity
# does not. Unstratified dimensions are already labelled 'All' at source.
# =============================================================================

wisqars_measures <- SPEC %>% filter(dataset == 'wisqars') %>% pull(measure) %>% unique()

vroom::vroom('../wisqars/standard/data.csv.gz', show_col_types = FALSE,
             guess_max = Inf) %>%
  filter(age %in% names(AGE_WISQARS)) %>%
  mutate(age = unname(AGE_WISQARS[age])) %>%
  tall_simple(wisqars_measures, c('geography', 'time', 'age', 'sex', 'race', 'ethnicity')) %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  as_state() %>%
  label('wisqars', 'CDC/WISQARS') %>%
  write_parquet('dist/wisqars_state_age_demographics.parquet')


# =============================================================================
# 2. NHTSA FARS -- motor vehicle fatalities, state + county, age x sex
#
#   dist/nhtsa_state_age_sex.parquet
#   dist/nhtsa_county_age_sex.parquet
# =============================================================================

nhtsa_youth <- vroom::vroom('../nhtsa_crash/standard/data_age_sex.csv.gz', show_col_types = FALSE) %>%
  filter(age %in% names(AGE_NHTSA)) %>%
  mutate(age = unname(AGE_NHTSA[age]))

# FARS supplies Male and Female only, with no sex total, so sum the two.
# Fatalities with unknown age or sex are absent from this file entirely (~0.5%
# nationally), so these totals sit slightly below the unstratified data.csv.gz.
nhtsa_tall <- nhtsa_youth %>%
  bind_rows(
    nhtsa_youth %>%
      group_by(geography, time, age) %>%
      summarize(nhtsa_fatalities = sum(nhtsa_fatalities, na.rm = TRUE), .groups = 'drop') %>%
      mutate(sex = 'All')
  ) %>%
  rename(fips = geography)

# Per-100,000 rate by youth age band and sex, using the same-year July 1 PEP
# population (pep_population, 2010-2023) as the denominator. PEP is published in
# 5-year bands, so 0-14 = 0-4 + 5-9 + 10-14 and 15-24 = 15-19 + 20-24. Years
# before 2010 have no denominator, so only counts are kept for them. PEP's
# 'Overall' sex is the sum of Male and Female, matching this file's 'All'.
nhtsa_pop <- vroom::vroom('../pep_population/standard/data.csv.gz', show_col_types = FALSE,
                          col_types = vroom::cols(geography = 'c', time = 'c', age = 'c',
                                                  sex = 'c', pep_population = 'd')) %>%
  mutate(age = case_when(age %in% c('0-4', '5-9', '10-14') ~ '0-14 years',
                         age %in% c('15-19', '20-24')      ~ '15-24 years'),
         sex = if_else(sex == 'Overall', 'All', sex),
         time = as.Date(time)) %>%
  filter(!is.na(age)) %>%
  group_by(fips = geography, time, age, sex) %>%
  summarize(population = sum(pep_population), .groups = 'drop')

nhtsa_tall <- nhtsa_tall %>%
  left_join(nhtsa_pop, by = c('fips', 'time', 'age', 'sex')) %>%
  mutate(nhtsa_fatality_rate = if_else(population > 0,
                                       round(nhtsa_fatalities / population * 100000, 2),
                                       NA_real_)) %>%
  tall_simple(c('nhtsa_fatalities', 'nhtsa_fatality_rate'),
              c('fips', 'time', 'age', 'sex')) %>%
  filter(!is.na(value))

nhtsa_tall %>%
  filter(nchar(fips) == 2) %>%
  as_state() %>%
  label('nhtsa', 'NHTSA FARS') %>%
  write_parquet('dist/nhtsa_state_age_sex.parquet')

nhtsa_tall %>%
  filter(nchar(fips) == 5) %>%
  inner_join(county_cw, by = 'fips') %>%
  rename(geography = geography_name) %>%
  label('nhtsa', 'NHTSA FARS') %>%
  write_parquet('dist/nhtsa_county_age_sex.parquet')


# =============================================================================
# 3. YRBSS -- high school risk behaviors, state, age x (sex | race/ethnicity)
#
#   dist/yrbss_state_age_demographics.parquet
#
# YRBSS crosses one dimension at a time: single-year ages 14-17 exist only
# unstratified, and sex / race / ethnicity exist only at age == 'Overall'.
#
# FLAGGED ROWS are kept, with value / value_lcl / value_ucl NA: the yrbss source
# leaves a suppressed or not-asked estimate missing (until November 2026 it
# wrote 0) and sets suppressed = 1 or not_asked = 1, so the dashboard can still
# tell "suppressed" from "not asked". A large share of YRBSS rows is flagged.
# =============================================================================

yrbss_measures <- SPEC %>% filter(dataset == 'yrbss') %>% pull(measure) %>% unique()
YRBSS_FLAGS <- c('_lcl', '_ucl', '_suppressed', '_not_asked')

yrbss_read <- function(file, strata) {
  # Explicit types: flagged cells are blank, so a sparse measure can start with
  # hundreds of NAs and would otherwise be guessed as logical and lose values.
  types <- c(list(geography = 'c', time = 'D', age = 'c', .default = 'd'),
             setNames(as.list(rep('c', length(strata))), strata))
  vroom::vroom(file.path('../yrbss/standard', file), show_col_types = FALSE,
               col_types = do.call(vroom::cols, types)) %>%
    filter(age %in% names(AGE_YRBSS)) %>%
    mutate(age = unname(AGE_YRBSS[age])) %>%
    tall_flagged(yrbss_measures, c('geography', 'time', 'age', strata), YRBSS_FLAGS)
}

# The sex and race/ethnicity files repeat the unstratified rows under an
# 'Overall' level; drop those so they aren't duplicated against the age file.
bind_rows(
  yrbss_read('data_age.csv.gz', character()),
  yrbss_read('data_age_sex.csv.gz', 'sex') %>% filter(sex != 'Overall'),
  yrbss_read('data_age_ethnicity.csv.gz', 'race_ethnicity') %>%
    filter(race_ethnicity != 'Overall') %>%
    mutate(race      = replace_na(unname(YRBSS_RACE[race_ethnicity]), 'All'),
           ethnicity = if_else(race_ethnicity == 'Hispanic', 'Hispanic', 'All')) %>%
    select(-race_ethnicity)
) %>%
  mutate(across(c(sex, race, ethnicity), ~ replace_na(.x, 'All'))) %>%
  rename(fips = geography) %>%
  as_state() %>%
  rename(value_lcl = lcl, value_ucl = ucl) %>%
  label('yrbss', 'CDC/YRBSS') %>%
  write_parquet('dist/yrbss_state_age_demographics.parquet')


# =============================================================================
# 3b. NSCH -- National Survey of Children's Health, state, age x (sex | race/ethnicity)
#
#   dist/nsch_state_age_demographics.parquet
#
# Single-year, design-based estimates (2016+). Like YRBSS, one dimension is
# crossed at a time: age x sex and age x race/ethnicity, each with an 'Overall'
# level that repeats the age-only rows and is dropped here.
#
# Many measures have their own age range, named by the _<lo>_<hi> suffix
# (e.g. _6_17; _6mo_5 = 6 months-5 years; no suffix = 0-17). nsch/ingest.R
# already labels each row with its band cut to that range ('6-17' for the
# total of nsch_pct_flourishing_6_17, '3-5' for the youngest band of
# nsch_pct_adhd_3_17, ...); here ' years' is appended.
#
# The source files are already long (one row per stratum x measure). Cells a
# measure does not cover have no row; suppressed cells (unweighted denominator
# < 30) have value NA and drop out with the !is.na(value) filter, so no
# suppressed column is carried. `unreliable` = 1 marks a wide CI (> 20 points
# or > 1.2x the estimate); `sample_size` is the unweighted denominator.
# =============================================================================

nsch_measures <- SPEC %>% filter(dataset == 'nsch') %>% pull(measure) %>% unique()

nsch_read <- function(file, strata) {
  types <- c(list(geography = 'c', time = 'D', age = 'c', measure = 'c', .default = 'd'),
             setNames(as.list(rep('c', length(strata))), strata))
  vroom::vroom(file.path('../nsch/standard', file), show_col_types = FALSE,
               col_types = do.call(vroom::cols, types)) %>%
    filter(measure %in% nsch_measures) %>%
    mutate(age = nsch_age_label(age)) %>%
    select(all_of(c('geography', 'time', 'age', strata, 'measure', 'value',
                    'value_lcl', 'value_ucl', 'sample_size', 'unreliable')))
}

bind_rows(
  nsch_read('data_age.csv.gz', character()),
  nsch_read('data_age_sex.csv.gz', 'sex') %>% filter(sex != 'Overall'),
  nsch_read('data_age_race_ethnicity.csv.gz', 'race_ethnicity') %>%
    filter(race_ethnicity != 'Overall') %>%
    mutate(race      = replace_na(unname(YRBSS_RACE[race_ethnicity]), 'All'),
           ethnicity = if_else(race_ethnicity == 'Hispanic', 'Hispanic', 'All')) %>%
    select(-race_ethnicity)
) %>%
  filter(!is.na(value)) %>%
  mutate(across(c(sex, race, ethnicity), ~ replace_na(.x, 'All')),
         unreliable = as.integer(coalesce(unreliable, 0)),
         # measure without its age-range suffix, e.g. nsch_pct_behavior_conduct_6_11
         # -> nsch_pct_behavior_conduct; names with no suffix are unchanged
         measure_stem = sub('_(\\d+|6mo)_\\d+$', '', measure)) %>%
  rename(fips = geography) %>%
  as_state() %>%
  label('nsch', 'HRSA/NSCH') %>%
  write_parquet('dist/nsch_state_age_demographics.parquet')


# =============================================================================
# 4. Epic Injury -- ED visits for firearm injury, opioid overdose, heat illness
#
#   dist/epic_injury_state_age_year.parquet
#   dist/epic_injury_state_age_month.parquet
#
# Alaska is not excluded as a state (bundle_injury_overdose nulls it out for
# these measures); its imputed rates are subject to the 4x-national rule below.
#
# The source has no denominator column or flag. Each rate is n per 100,000
# all-cause ED encounters in the stratum, the same denominator for every topic,
# so it is recovered as n / rate * 100,000 from any topic with a nonzero rate.
# Strata where it cannot be recovered (rates missing at source, a few Alaska
# months) or is under EPIC_MIN_DENOM (which also removes an imputed one) are
# dropped.
#
# Suppression is keyed on topic (firearm / opioid / heat) and shared by that
# topic's n and rate columns. When a cell is suppressed the source imputes
# n = 5, and the rate is 5 / denominator * 100,000. That rate is DROPPED when
# it is more than EPIC_NATIONAL_MULT times the national rate for the same
# time and age (Alaska 0-14 read 1,500-3,600 per 100,000 against a highest
# observed state rate of ~130); otherwise it is kept with suppressed = 1. The
# imputed count is always kept with suppressed = 1. Suppression is heavy at
# monthly resolution for the youngest band, so prefer the annual file there.
# =============================================================================

epic_injury_measures <- SPEC %>% filter(dataset == 'epic_injury') %>% pull(measure) %>% unique()

epic_injury_tall <- function(file) {
  raw <- vroom::vroom(file.path('../epic_injury/standard', file), show_col_types = FALSE) %>%
    filter(age %in% names(AGE_EPIC_I), !is.na(time)) %>%
    mutate(age = unname(AGE_EPIC_I[age]))
  denoms <- lapply(grep('^epic_rate_ed_', names(raw), value = TRUE), function(rate_col) {
    r <- raw[[rate_col]]
    if_else(!is.na(r) & r > 0, raw[[sub('^epic_rate_', 'epic_n_', rate_col)]] / r * 1e5, NA_real_)
  })
  raw <- raw %>%
    # Rounded: the rates are published rounded, so n / rate is not an exact integer.
    mutate(ed_denom = round(do.call(pmax, c(denoms, na.rm = TRUE)))) %>%
    filter(!is.na(ed_denom), ed_denom >= EPIC_MIN_DENOM)
  keys <- c('geography', 'time', 'age')
  suppressed <- raw %>%
    select(all_of(keys), starts_with('suppressed_')) %>%
    pivot_longer(starts_with('suppressed_'), names_to = 'topic',
                 names_prefix = 'suppressed_', values_to = 'suppressed')
  raw %>%
    tall_simple(epic_injury_measures, keys) %>%
    mutate(topic = sub('^epic_(n|rate)_ed_', '', measure)) %>%
    left_join(suppressed, by = c(keys, 'topic')) %>%
    select(-topic) %>%
    rename(fips = geography) %>%
    filter(!is.na(value)) %>%
    # Rates on an imputed count over 4x national are dropped (see header).
    epic_drop_imputed_outliers(grep('^epic_rate_', epic_injury_measures, value = TRUE),
                               c('time', 'age')) %>%
    as_state() %>%
    label('epic_injury', 'Epic Cosmos')
}

epic_injury_tall('yearly_injury.csv.gz') %>%
  write_parquet('dist/epic_injury_state_age_year.parquet')
epic_injury_tall('monthly_injury.csv.gz') %>%
  write_parquet('dist/epic_injury_state_age_month.parquet')


# =============================================================================
# 5. Epic Chronic -- obesity and diabetes, state + county, age
#
#   dist/epic_chronic_state_age.parquet
#   dist/epic_chronic_county_age.parquet
#
# Restricted to '<18 Years'. The source's next band up, '18-24 Years', begins
# at 18 and is entirely adult, so it is out of scope. Suppression flags are
# named suppressed_<measure> at source and are renamed to <measure>_suppressed
# so they pivot alongside their measure.
# =============================================================================

epic_chronic_measures <- SPEC %>% filter(dataset == 'epic_chronic') %>% pull(measure) %>% unique()

# 2021 census population under 18, as in bundle_chronic_diseases: states and
# counties by GEOID, plus a national row summed over the 50 states + DC.
epic_pop <- dcf::dcf_load_census(year = 2021, out_dir = './resources', overwrite = FALSE) %>%
  mutate(`<18 Years` = `<10 Years` + `10-18 Years`) %>%
  select(GEOID, region_name, `<18 Years`) %>%
  pivot_longer(`<18 Years`, names_to = 'age', values_to = 'pop_2021') %>%
  mutate(age = unname(AGE_EPIC_C[age]))
epic_pop <- bind_rows(
  epic_pop,
  epic_pop %>%
    filter(region_name %in% c(state.name, 'District of Columbia')) %>%
    group_by(age) %>%
    summarize(pop_2021 = sum(pop_2021), .groups = 'drop') %>%
    mutate(GEOID = '00')
) %>%
  select(fips = GEOID, age, pop_2021)

epic_chronic_tall <- function(file, national = NULL) {
  raw <- vroom::vroom(file.path('../epic_chronic/standard', file), show_col_types = FALSE) %>%
    filter(age %in% names(AGE_EPIC_C)) %>%
    mutate(age = unname(AGE_EPIC_C[age])) %>%
    rename_with(~ paste0(sub('^suppressed_', '', .x), '_suppressed'),
                any_of(paste0('suppressed_', epic_chronic_measures)))
  keys <- c('geography', 'time', 'age')
  # The sample size rides along as `sample_size` rather than being a measure of
  # its own, with pct_captured = sample_size as a percent of the under-18
  # population (NA where the measure itself was suppressed). Each measure is
  # paired with its own denominator: obesity measures use n_patients_ob
  # (n_patients_ob_county at county level), diabetes measures use
  # n_patients_chronic. Values over 100 (Epic counts can exceed the 2021 census
  # population) are capped at 100.
  #
  # Rows whose denominator is suppressed are DROPPED, not flagged. The source
  # reports such N as "10 or fewer", imputes it as 5, and fills the rate in as
  # 5 / 5 * 100 = 100%, so neither the rate nor pct_captured means anything.
  # The source's suppressed_n_* flag does not catch every case (it misses N
  # that arrived as "10 or fewer" rather than blank), so the count is checked
  # directly too. Rows whose denominator is under EPIC_MIN_DENOM (100) are
  # dropped as well -- this covers the imputed-5 case and also removes rates
  # resting on too few patients to be stable. The denominator flag itself is
  # not carried.
  #
  # A percent whose numerator is suppressed (imputed as 5) is dropped when it
  # is more than EPIC_NATIONAL_MULT times the national percent for the same
  # year and age (see EPIC_NATIONAL_MULT). The county file has no national
  # row, so `national` passes in the state frame's.
  ob_n <- grep('^n_patients_ob', names(raw), value = TRUE)
  raw %>%
    tall_flagged(epic_chronic_measures, keys, '_suppressed') %>%
    left_join(raw %>% select(all_of(keys),
                             n_Diabetes = n_patients_chronic, n_Obesity = all_of(ob_n),
                             n_suppressed_Diabetes = suppressed_n_patients_chronic,
                             n_suppressed_Obesity = all_of(paste0('suppressed_', ob_n))),
              by = keys) %>%
    mutate(is_obesity = grepl('^obesity', measure),
           sample_size = if_else(is_obesity, n_Obesity, n_Diabetes),
           n_patients_suppressed = if_else(is_obesity, n_suppressed_Obesity, n_suppressed_Diabetes)) %>%
    rename(fips = geography) %>%
    filter(!is.na(sample_size), sample_size >= EPIC_MIN_DENOM,
           coalesce(n_patients_suppressed, 0) != 1) %>%
    left_join(epic_pop, by = c('fips', 'age')) %>%
    mutate(pct_captured = if_else(suppressed == 1, NA_real_,
                                  pmin(sample_size / pop_2021 * 100, 100))) %>%
    select(-pop_2021, -n_patients_suppressed, -is_obesity,
           -n_Diabetes, -n_Obesity, -n_suppressed_Diabetes, -n_suppressed_Obesity) %>%
    filter(!is.na(value)) %>%
    { epic_drop_imputed_outliers(., epic_chronic_measures, c('time', 'age'),
                                 if (is.null(national)) . else national) }
}

epic_chronic_state <- epic_chronic_tall('state_year.csv.gz')

epic_chronic_state %>%
  as_state() %>%
  label('epic_chronic', 'Epic Cosmos') %>%
  write_parquet('dist/epic_chronic_state_age.parquet')

epic_chronic_tall('county_year.csv.gz', national = epic_chronic_state) %>%
  inner_join(county_cw, by = 'fips') %>%
  rename(geography = geography_name) %>%
  label('epic_chronic', 'Epic Cosmos') %>%
  write_parquet('dist/epic_chronic_county_age.parquet')


# =============================================================================
# 6. Epic Concussions -- ED visits with a concussion diagnosis, state, age x sex
#
#   dist/epic_concussions_state_age_sex.parquet
#
# Age bands entirely under 18 (Epic Concussions' own bands: <1, 1-4, 5-9,
# 10-13, 14-17 Years -- none straddle 18), plus the source's Overall row
# (every age, adults included) as 'All ages'.
#
# epic_n_ed_encounters (the all-diagnosis ED denominator behind
# epic_pct_concussion) is carried through as its own measure, the same
# treatment epic_chronic gives n_patients_chronic above.
#
# epic_pct_concussion has no suppression flag of its own at source: it is
# already left NA there when the denominator is suppressed, so the numerator's
# flag is what's left to carry -- see the "OR of the two flags" note in
# measure_info.json.
#
# Strata whose epic_n_ed_encounters is missing, flagged suppressed or under
# EPIC_MIN_DENOM are dropped, so no value rests on an imputed or very small
# denominator.
# epic_pct_concussion on a suppressed (imputed 5) numerator is dropped when it
# is more than EPIC_NATIONAL_MULT times the national percent for the same
# month, age and sex.
# =============================================================================

epic_concussions_measures <- SPEC %>% filter(dataset == 'epic_concussions') %>%
  pull(measure) %>% unique()

vroom::vroom('../epic_concussions/standard/data.csv.gz', show_col_types = FALSE) %>%
  filter(age %in% names(AGE_EPIC_CC),
         !is.na(epic_n_ed_encounters), epic_n_ed_encounters >= EPIC_MIN_DENOM,
         coalesce(epic_n_ed_encounters_suppressed_flag, 0) != 1) %>%
  mutate(age = unname(AGE_EPIC_CC[age]),
         epic_pct_concussion_suppressed_flag = epic_n_concussion_suppressed_flag) %>%
  rename_with(~ sub('_suppressed_flag$', '_suppressed', .x), ends_with('_suppressed_flag')) %>%
  tall_flagged(epic_concussions_measures, c('geography', 'time', 'age', 'sex'), '_suppressed') %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  epic_drop_imputed_outliers('epic_pct_concussion', c('time', 'age', 'sex')) %>%
  as_state() %>%
  label('epic_concussions', 'Epic Cosmos') %>%
  write_parquet('dist/epic_concussions_state_age_sex.parquet')


# =============================================================================
# 6b. Epic Mental Health -- ED visits for suicidal behavior and other mental
#     health diagnoses, with ED length of stay, state, age, quarterly
#
#   dist/epic_mental_health_state_age_quarter.parquet
#
# Age bands: the source's 0-9 and 10-14 (entirely under 18) and 15-19
# (straddles 18; no finer split), 20-24 (entirely adult, kept as a young-adult
# comparison), plus 0-24 -- kept as the dashboard's youth headline total even
# though the source also splits it (see the header) -- and 'All ages' (the
# source's Overall, adults included) as a baseline. The 25+ adult bands are
# out of scope.
#
# Measures per diagnosis group (suicidal_behavior, other):
#   epic_ed_n_visits_<dx>    ED visits with the diagnosis
#   epic_pct_ed_<dx>         those visits as a percent of all ED visits
#                            (derived here; numerator / epic_ed_n_visits)
#   epic_ed_los_median_<dx>  median ED length of stay (minutes), with the
#                            source's Q1 / Q3 carried as pct_25 / pct_75
# plus the all-diagnosis baselines epic_ed_n_visits and epic_ed_los_median_all.
#
# Visit counts of 10 or fewer are imputed as 5 at source and flagged. Strata
# whose all-diagnosis count (epic_ed_n_visits) is missing, flagged suppressed or
# under EPIC_MIN_DENOM are dropped, so no value rests on an imputed or very small
# denominator; a
# percent carries its numerator's flag, and is dropped when that numerator is
# imputed and the percent is more than EPIC_NATIONAL_MULT times the national
# percent for the same quarter and age. Length-of-stay cells are suppressed to NA at source (no
# imputation), so those rows drop out with the !is.na(value) filter; a Q1 or
# Q3 flagged suppressed in its own right is blanked even when the median
# survives.
# =============================================================================

epic_mh_measures <- SPEC %>% filter(dataset == 'epic_mental_health') %>%
  pull(measure) %>% unique()

epic_mh <- vroom::vroom('../epic_mental_health/standard/data.csv.gz', show_col_types = FALSE,
                        col_types = vroom::cols(geography = 'c', time = 'D', age = 'c',
                                                .default = 'd')) %>%
  filter(age %in% names(AGE_EPIC_MH),
         !is.na(epic_ed_n_visits), epic_ed_n_visits >= EPIC_MIN_DENOM,
         coalesce(epic_ed_n_visits_suppressed_flag, 0) != 1) %>%
  mutate(age = unname(AGE_EPIC_MH[age]))

for (dx in c('suicidal_behavior', 'other')) {
  n <- paste0('epic_ed_n_visits_', dx)
  epic_mh[[paste0('epic_pct_ed_', dx)]] <- round(100 * epic_mh[[n]] / epic_mh$epic_ed_n_visits, 3)
  epic_mh[[paste0('epic_pct_ed_', dx, '_suppressed_flag')]] <- epic_mh[[paste0(n, '_suppressed_flag')]]
}
for (dx in c('all', 'suicidal_behavior', 'other')) {
  q <- function(stat) {
    v <- epic_mh[[paste0('epic_ed_los_', stat, '_', dx)]]
    if_else(coalesce(epic_mh[[paste0('epic_ed_los_', stat, '_', dx, '_suppressed_flag')]], 0) == 1,
            NA_real_, v)
  }
  epic_mh[[paste0('epic_ed_los_median_', dx, '_pct_25')]] <- q('q1')
  epic_mh[[paste0('epic_ed_los_median_', dx, '_pct_75')]] <- q('q3')
}

epic_mh %>%
  rename_with(~ sub('_suppressed_flag$', '_suppressed', .x), ends_with('_suppressed_flag')) %>%
  tall_flagged(epic_mh_measures, c('geography', 'time', 'age'),
               c('_suppressed', '_pct_25', '_pct_75')) %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  mutate(suppressed = as.integer(coalesce(suppressed, 0))) %>%
  epic_drop_imputed_outliers(c('epic_pct_ed_suicidal_behavior', 'epic_pct_ed_other'),
                             c('time', 'age')) %>%
  as_state() %>%
  label('epic_mental_health', 'Epic Cosmos') %>%
  write_parquet('dist/epic_mental_health_state_age_quarter.parquet')


# =============================================================================
# 6c. Crisis Text Line -- share of tagged conversations by topic, state, age,
#     quarterly
#
#   dist/ctl_state_age_quarter.parquet
#
# Age bands: the source's '<14' (CTL's '13 or younger') and 14-17, both
# entirely under 18, plus 18-24 (entirely adult, but kept as a young-adult
# comparison, as with the 0-24 bands kept for drowning and Epic Mental Health)
# and 'All ages' (the source's Overall, adults included) as a baseline. 25+ is
# out of scope.
#
# value = percent of conversations with >= 1 issue tag that carry the topic
# (topics overlap, so they do not sum to 100). The source suppresses small
# cells to NA (no imputation) and leaves the percent NA where there were no
# tagged conversations; both drop out with the !is.na(value) filter, so no
# suppressed column is carried. Puerto Rico is dropped by as_state(). Age is
# recorded for only ~4-7% of conversations, so the age-specific rows rest on a
# small subset; 'All ages' covers every conversation.
# =============================================================================

ctl_measures <- SPEC %>% filter(dataset == 'ctl') %>% pull(measure) %>% unique()

vroom::vroom('../crisis_text_line/standard/data.csv.gz', show_col_types = FALSE,
             col_types = vroom::cols(geography = 'c', time = 'D', age = 'c', .default = 'd')) %>%
  filter(age %in% names(AGE_CTL)) %>%
  mutate(age = unname(AGE_CTL[age])) %>%
  tall_simple(ctl_measures, c('geography', 'time', 'age')) %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  as_state() %>%
  label('ctl', 'Crisis Text Line') %>%
  write_parquet('dist/ctl_state_age_quarter.parquet')


# =============================================================================
# 7. medicaid_quality -- Child Core Set quality measures, state
#
#   dist/medicaid_state_payer.parquet
#
# Source: standard/data_child_core_set.csv.gz, which is long and already has
# one value per state-year-measure, taken from the reported population closest
# to the Child Core Set target (all Medicaid + CHIP children). The
# population_match column says how close (target / broader / narrower /
# chip_only); it replaces the former payer column, as the source no longer
# keeps a separate rate per payer group. The file name is unchanged so
# existing consumers still find it.
#
# The source has no demographic stratification; age, sex and race_ethnicity
# are set to 'Total' as before. domain is the measure's most recent CMS domain.
# Each rate has 25th and 75th percentile companions describing the spread
# across states (pct_25 / pct_75). Geography arrives as a FIPS code; Puerto
# Rico and other territories are dropped for consistency with the other
# datasets.
# =============================================================================

medicaid_measures <- SPEC %>% filter(dataset == 'medicaid') %>% pull(measure) %>% unique()
medicaid_stems <- sub('_rate$', '', medicaid_measures)
# Preventative-care measures are limited to FFY 2021 onward.
medicaid_preventative <- SPEC %>%
  filter(dataset == 'medicaid', section == 'Preventative health and wellness') %>%
  pull(measure) %>% unique()

vroom::vroom('../medicaid_quality/standard/data_child_core_set.csv.gz',
             col_types = vroom::cols(geography = 'c', time = 'c'),
             show_col_types = FALSE) %>%
  filter(measure %in% medicaid_stems, !is.na(value)) %>%
  mutate(measure = paste0(measure, '_rate'),
         age = 'Total', sex = 'Total', race_ethnicity = 'Total') %>%
  select(fips = geography, time, age, sex, race_ethnicity, population_match,
         domain, measure, value, pct_25, pct_75) %>%
  # Preventative-care measures (incl. WCV, which replaces W34/AWC from FFY
  # 2021) are kept from 2021 onward only.
  filter(!(measure %in% medicaid_preventative & substr(time, 1, 4) < '2021')) %>%
  # inner_join to state_cw keeps only the 50 states + DC (drops territories).
  inner_join(state_cw %>% filter(geography_name != 'United States') %>%
               select(fips, geography = geography_name), by = 'fips') %>%
  label('medicaid', 'Medicaid/CHIP Child Core Set') %>%
  write_parquet('dist/medicaid_state_payer.parquet')


# =============================================================================
# 8. County Health Rankings -- state + county, no demographic stratification
#
#   dist/chr_disconnected_state.parquet
#   dist/chr_disconnected_county.parquet
#   dist/chr_teen_births_food_county.parquet
#
# CHR has no age, sex or race dimension, so age is 'Not stratified'. Some
# measures cover children by definition (children in poverty, teen births,
# uninsured children) even though the file is not stratified.
#
# UNITS ARE NOT UNIFORM across CHR measures: some are proportions on a 0-1
# scale (children_in_poverty ~0.07-0.34, uninsured_children ~0.01-0.18), some
# are rates per 100,000 (teen_births, violent_crime, firearm_fatalities), some
# are dollar amounts that can be negative (school_funding_adequacy), and some
# are provider-to-population ratios (~0.001). Read the unit per measure rather
# than assuming a common scale.
#
# chr_primary_care_physicians additionally mixes units WITHIN the column: most
# values are ratios around 0.001 but a handful are per-100,000 rates up to
# ~214. That is an upstream inconsistency, left as-is here.
#
# Two requested measures, chr_lead_poisoned_children and
# chr_contaminants_in_municipal_water_wi, are present as columns but hold no
# numbers at source (only NA and a few literal TRUE/FALSE placeholders, in
# either the state or county file), so they produce no rows. The placeholders
# are blanked in chr_read() below. chr_adverse_climate_events has the same
# placeholder at state level (one FALSE row) but real county values.
# The placeholders originate upstream (PopHIVE/county_health_rankings).
# =============================================================================

chr_measures <- SPEC %>% filter(dataset == 'chr') %>% pull(measure) %>% unique()

# Read every column as character so sparse measure columns aren't mistyped;
# tall_simple coerces value to numeric. Literal TRUE/FALSE cells are upstream
# placeholders, not values, so blank them first (as.numeric('FALSE') is NA with
# a warning).
chr_read <- function(file) {
  vroom::vroom(file.path('../county_health_rankings/standard', file),
               col_types = vroom::cols(.default = 'c'), show_col_types = FALSE) %>%
    mutate(across(any_of(chr_measures), ~ na_if(na_if(.x, 'TRUE'), 'FALSE'))) %>%
    tall_simple(chr_measures, c('geography', 'time')) %>%
    mutate(time = as.Date(time), age = 'Not stratified') %>%
    filter(!is.na(value))
}

# CHR parquets carry no section / focus_area: label()'s join on those would
# duplicate every measure that SPEC maps to two pairs, so skip it and just
# restrict to the chr measures (already done in chr_read).
chr_label <- function(df) {
  df %>%
    distinct() %>%
    mutate(source = 'County Health Rankings',
           year = as.integer(lubridate::year(time))) %>%
    relocate(any_of(COL_ORDER)) %>%
    arrange(measure, fips, time)
}

# Only the three standalone files below are published; the full chr_state /
# chr_county tables are intermediate and not written to dist/.
chr_state <- chr_read('data_state.csv.gz') %>%
  rename(fips = geography) %>%
  as_state() %>%
  chr_label()

chr_county <- chr_read('data_county.csv.gz') %>%
  mutate(fips = formatC(as.integer(geography), width = 5, flag = '0')) %>%
  select(-geography) %>%
  inner_join(county_cw, by = 'fips') %>%
  rename(geography = geography_name) %>%
  chr_label()

# Disconnected youth only, as standalone files for the dashboard page that
# uses just this measure.
chr_state %>%
  filter(measure == 'chr_disconnected_youth') %>%
  write_parquet('dist/chr_disconnected_state.parquet')

chr_county %>%
  filter(measure == 'chr_disconnected_youth') %>%
  write_parquet('dist/chr_disconnected_county.parquet')

# Teen births, limited access to healthy foods and food environment index only,
# county level.
CHR_TEEN_FOOD_MEASURES <- c('chr_teen_births', 'chr_limited_access_to_healthy_foods',
                            'chr_food_environment_index')

chr_county %>%
  filter(measure %in% CHR_TEEN_FOOD_MEASURES) %>%
  write_parquet('dist/chr_teen_births_food_county.parquet')


# =============================================================================
# 9. NOAA heat risk -- daily HeatRisk index, state + county
#
#   dist/noaa_heat_risk_state.parquet
#   dist/noaa_heat_risk_county.parquet
#
# Daily data, kept at full resolution. forecast_day 0 is the observed/current
# day and 1-5 are forecast days. low_coverage_flag exists only at county level
# and is NA for most rows. No age dimension, so age is 'Not stratified'. The
# state file covers the 50 states only -- no DC and no national row.
# =============================================================================

noaa_read <- function(file) {
  vroom::vroom(file.path('../noaa_heat_risk/standard', file), show_col_types = FALSE) %>%
    rename(fips = geography) %>%
    mutate(measure = 'heat_risk', age = 'Not stratified') %>%
    filter(!is.na(value))
}

noaa_read('data_state.csv.gz') %>%
  as_state() %>%
  label('noaa_heat_risk', 'NOAA/NWS HeatRisk') %>%
  write_parquet('dist/noaa_heat_risk_state.parquet')

noaa_read('data_county.csv.gz') %>%
  inner_join(county_cw, by = 'fips') %>%
  rename(geography = geography_name) %>%
  label('noaa_heat_risk', 'NOAA/NWS HeatRisk') %>%
  write_parquet('dist/noaa_heat_risk_county.parquet')


# =============================================================================
# 10. Childhood immunizations -- state, age x vaccine
#
#   dist/immunizations_state_age_vaccine.parquet
#
# Sourced from the childhood immunization bundle's combined dist file, which
# already harmonizes CDC NIS and CDC SchoolVaxView. `vaccine` is a dimension
# rather than a measure, so measure is the single value 'pct_vaccinated' and
# the vaccine sits in its own column. `source` is passed through from the file
# (CDC NIS / CDC SchoolVaxView) rather than overwritten. Every age level is a
# young child (0-1 Days through 5 years), so no age filter is needed.
#
# KNOWN UPSTREAM DUPLICATES: the immunization bundle emits 11 geography/year/
# vaccine/age/source groups twice with different values, all of them Varicella
# at age '5 years' from SchoolVaxView (e.g. Hawaii 2019 = 91.8 and 70.2). They
# are carried through rather than arbitrarily deduplicated -- picking a winner
# here would hide the upstream problem. 16 rows are affected.
# =============================================================================

read_parquet('../bundle_childhood_immunizations/dist/overall_rates_by_source.parquet') %>%
  transmute(
    geography, vaccine, age,
    time  = as.Date(paste0(year, '-12-31')),
    value = as.numeric(value),
    value_lcl = as.numeric(value_lcl),
    value_ucl = as.numeric(value_ucl),
    sample_size, percent_surveyed, survey_type,
    measure = 'pct_vaccinated',
    source
  ) %>%
  filter(!is.na(value), !is.na(time)) %>%
  inner_join(state_cw %>% select(fips, geography = geography_name), by = 'geography') %>%
  inner_join(SPEC %>% filter(dataset == 'immunizations') %>% select(section, focus_area, measure),
             by = 'measure', relationship = 'many-to-many') %>%
  mutate(year = as.integer(lubridate::year(time))) %>%
  relocate(any_of(COL_ORDER)) %>%
  arrange(section, focus_area, vaccine, fips, time, age) %>%
  write_parquet('dist/immunizations_state_age_vaccine.parquet')


# =============================================================================
# 11. NEISS -- ED injuries under 20, national, age x sex x year
#
#   dist/neiss_product_age_sex_year.parquet
#   dist/neiss_diagnosis_age_sex_year.parquet
#   dist/neiss_product_code_age_sex_year.parquet  (section 11b)
#
# NEISS is a national probability sample of ~100 EDs, so there is one geography
# ('United States') and no state breakdown. The source files are stratified by
# age x sex x race x hispanic; race and ethnicity are summed away here, leaving
# age x sex x year.
#
# AGE LEVELS ARE MUTUALLY EXCLUSIVE, so `age` can be summed freely:
#   '00 months' through '23 months' -- completed months of age, under 2
#   '2-4 years' / '5-9 years' / '10-14 years' / '15-19 years'
# NEISS reports two age schemes and the under-2s appear in both; the coarse
# 'Under 2 years' band is dropped in favour of the 24 month rows that partition
# it, so nothing is double counted.
#
# ONE MEASURE, so there is no `measure` column: `value` is always the weighted
# national estimate (the sum of NEISS survey weights).
#
# `n_sampled` is the raw count of sampled ED records behind that estimate -- a
# sample size, not a national figure -- and `unstable_flag` is 1 where it is
# below 20, the threshold under which CPSC considers a NEISS estimate unstable.
# Flagged values are real estimates, not suppressed cells, so they are kept
# as-is; treat them as indicative only. The flag fires on most of the
# single-month-of-age rows (some rest on one record) and hardly ever on the wider
# year bands, so anything plotting the month rows should either filter on
# unstable_flag == 0 or mark them.
#
# TOP 10, PER CELL: the 10 categories are chosen independently within each
# age x sex x year cell, ranked on that cell's weighted estimate,
# so THE SET OF CATEGORIES VARIES FROM CELL TO CELL. Comparing one category
# across cells requires care: its absence from a cell means it was outside that
# cell's top 10, NOT that it was zero. `rank` (1 = most injuries) is the
# within-cell ordering; ties are broken by category name so the build is
# reproducible. Categories with no sampled records in a cell are dropped rather
# than ranked, so a sparse cell can carry fewer than 10.
#
# RANK FOLLOWS `value`, NOT `n_sampled`, and the two orderings can disagree,
# because NEISS weights vary by ED size stratum: large
# and children's hospitals are sampled at higher rates and so carry smaller
# weights. A category concentrated in small community EDs can therefore outrank
# one with more sampled records (10-14 years, all sexes, 2019: strain/sprain is
# 7,678 records -> 243,444 estimated, fracture 8,772 -> 228,631, so
# strain/sprain ranks first). The weighted estimate is the national figure, so it
# is the right thing to rank on; the top-ranked category would differ in 44 of
# 650 cells if ranked on the sample count instead.
#
# The catch-all buckets ('other/unspecified' products, 'other or not stated'
# diagnoses) are excluded from the ranking -- they are large but say nothing
# about what caused the injury -- so the 10 categories are all substantive.
#
# `pct_of_all` is `value` as a percent of ALL injuries in the same cell, on the
# weighted scale throughout. The denominator is the summed weighted estimate over
# every category, catch-all included, which is the cell's total ED-treated
# injuries -- so it answers "what share of this group's ED injuries came from X".
# The 10 retained percentages therefore sum to well under 100: that gap is the
# catch-all plus whatever fell outside the top 10.
#
# Sex is Male / Female / Unknown as reported, plus an 'All' total that includes
# Unknown.
# =============================================================================

# Under-20 age groups only; 'Unknown' and every adult band are dropped, as is
# 'Under 2' -- the infant file partitions it into single months. The infant file
# needs no age filter -- it is entirely under 2.
NEISS_AGE_GROUP <- c('2-4'   = '2-4 years',   '5-9'   = '5-9 years',
                     '10-14' = '10-14 years', '15-19' = '15-19 years')

# Catch-all buckets, excluded from the top-10 ranking (see header).
NEISS_CATCHALL <- c('other_unspecified', 'other_or_not_stated')

# Slugged category -> display label. The product groups are the NEISS code-band
# names from neiss/ingest.R; the diagnoses are the hadley/neiss code table.
# Anything not listed (e.g. a category CPSC adds later) falls back to a
# de-slugged label rather than failing the build.
NEISS_PRODUCT_LABEL <- c(
  general_household_appliances           = 'General household appliances',
  kitchen_appliances                     = 'Kitchen appliances',
  heating_cooling_ventilation            = 'Heating, cooling & ventilation',
  housewares                             = 'Housewares',
  home_communication_entertainment_hobby = 'Home communication, entertainment & hobby',
  home_furnishings_fixtures              = 'Home furnishings & fixtures',
  home_structures_construction_materials = 'Home structures & construction materials',
  home_workshop_equipment_tools          = 'Home workshop equipment & tools',
  chemicals                              = 'Chemicals',
  packaging_containers                   = 'Packaging & containers',
  sports_recreation_equipment_toys       = 'Sports/recreation equipment & toys',
  yard_garden_equipment                  = 'Yard & garden equipment',
  child_nursery_equipment                = 'Child nursery equipment',
  personal_use_drugs_misc                = 'Personal use, drugs & misc.',
  sports_recreation_activities           = 'Sports & recreation activities',
  other_unspecified                      = 'Other/unspecified'
)

NEISS_DIAGNOSIS_LABEL <- c(
  amputation         = 'Amputation',            anoxia          = 'Anoxia',
  aspirated_object   = 'Aspirated object',      avulsion        = 'Avulsion',
  burns_chemical     = 'Burns, chemical',       burns_elec      = 'Burns, electrical',
  burns_not_spec     = 'Burns, not specified',  burns_radiation = 'Burns, radiation',
  burns_scald        = 'Burns, scald',          burns_thermal   = 'Burns, thermal',
  concussion         = 'Concussion',            crushing        = 'Crushing',
  dental_injury      = 'Dental injury',         dislocation     = 'Dislocation',
  electric_shock     = 'Electric shock',        foreign_body    = 'Foreign body',
  fracture           = 'Fracture',              hematoma        = 'Hematoma',
  hemorrhage         = 'Hemorrhage',            laceration      = 'Laceration',
  ingested_object    = 'Ingested object',       nerve_damage    = 'Nerve damage',
  poisoning          = 'Poisoning',             puncture        = 'Puncture',
  submersion         = 'Submersion',            strain_sprain   = 'Strain or sprain',
  contusion_or_abrasion = 'Contusion or abrasion',
  dermat_or_conj        = 'Dermatitis or conjunctivitis',
  inter_organ_injury    = 'Internal organ injury',
  other_or_not_stated   = 'Other or not stated'
)

deslug <- function(x) sub('^(.)', '\\U\\1', gsub('_', ' ', x), perl = TRUE)

# Read one wide NEISS count file, sum race x hispanic away, and go tall on the
# breakdown category. neiss_n_<cat> / neiss_wt_<cat> become columns n / wt.
neiss_read <- function(file, scheme) {
  d <- vroom::vroom(file.path('../neiss/standard', file), show_col_types = FALSE)
  if (scheme == 'Age group') {
    d <- d %>%
      filter(age %in% names(NEISS_AGE_GROUP)) %>%
      mutate(age = unname(NEISS_AGE_GROUP[age]))
  }
  d <- d %>%
    group_by(time, age, sex) %>%
    summarize(across(starts_with('neiss_'), ~ sum(.x, na.rm = TRUE)), .groups = 'drop') %>%
    pivot_longer(starts_with('neiss_'), names_to = c('.value', 'category'),
                 names_pattern = '^neiss_(n|wt)_(.+)$')
  bind_rows(
    d,
    d %>%
      group_by(time, age, category) %>%
      summarize(n = sum(n), wt = sum(wt), .groups = 'drop') %>%
      mutate(sex = 'All')
  )
}

NEISS_CELL <- c('age', 'sex', 'time')

# Youngest to oldest. `age` is left as character, so ordering is applied at
# arrange() time rather than by making it a factor (which arrow would write as a
# dictionary-encoded column).
NEISS_AGE_LEVELS <- c(sprintf('%02d months', 0:23),
                      '2-4 years', '5-9 years', '10-14 years', '15-19 years')

# Share of the cell total, as a percent. The denominator is every category in
# the cell -- catch-all included -- and is guarded against an all-zero cell.
pct_of <- function(x) if (sum(x) > 0) round(100 * x / sum(x), 2) else NA_real_

neiss_build <- function(agegroup_file, infant_file, dataset, cat_col, labels) {
  d <- bind_rows(neiss_read(agegroup_file, 'Age group'),
                 neiss_read(infant_file,   'Age in months'))
  stopifnot(all(d$age %in% NEISS_AGE_LEVELS))
  d %>%
    # Percents first, while the catch-all bucket is still present.
    group_by(across(all_of(NEISS_CELL))) %>%
    mutate(pct_of_all = pct_of(wt)) %>%
    ungroup() %>%
    # Then rank the substantive categories within each cell and keep the top 10.
    filter(!category %in% NEISS_CATCHALL, n > 0) %>%
    group_by(across(all_of(NEISS_CELL))) %>%
    arrange(desc(wt), category, .by_group = TRUE) %>%
    mutate(rank = row_number()) %>%
    ungroup() %>%
    filter(rank <= 10) %>%
    mutate(!!cat_col := coalesce(unname(labels[category]), deslug(category))) %>%
    select(-category) %>%
    # One measure, so no `measure` column in the output; it is carried only long
    # enough for label() to join section / focus_area on, then dropped.
    mutate(value         = as.numeric(wt),
           n_sampled     = n,
           unstable_flag = as.integer(n < 20),
           time          = as.Date(time),
           fips          = '00',
           measure       = 'neiss_injuries_weighted') %>%
    select(-n, -wt) %>%
    as_state() %>%
    label(dataset, 'CPSC NEISS') %>%
    select(-measure) %>%
    arrange(match(age, NEISS_AGE_LEVELS), sex, time, rank)
}

neiss_build('data_agegroup_product.csv.gz', 'data_infant_product.csv.gz',
            'neiss_product', 'product', NEISS_PRODUCT_LABEL) %>%
  write_parquet('dist/neiss_product_age_sex_year.parquet')

neiss_build('data_agegroup_diagnosis.csv.gz', 'data_infant_diagnosis.csv.gz',
            'neiss_diagnosis', 'diagnosis', NEISS_DIAGNOSIS_LABEL) %>%
  write_parquet('dist/neiss_diagnosis_age_sex_year.parquet')

# -----------------------------------------------------------------------------
# 11b. NEISS individual products (CPSC product codes)
#
#   dist/neiss_product_code_age_sex_year.parquet
#
# One row per individual CPSC product code (e.g. 1842 'Stairs or steps') rather
# than the reconstructed product groups above. Unlike the group file this one
# is long, in the shape the MCP server reads: a `measure` column with two
# measures, one `value`, the sampled count as `sample_size`, and an 'All ages'
# row. The neiss repo already ranks, flags and computes shares for each age
# band, and those are carried through as published:
#   - a visit counts under each of the (up to three) products on its record, so
#     neiss_product_pct_of_all can sum to more than 100 within a cell;
#   - rank is over every product in the cell (ties share the lower rank);
#     9999 'uncategorized product' is unranked (NA) and dropped here;
#   - unstable_flag is the neiss repo's flag: fewer than 20 sampled visits OR a
#     national estimate below 1,200 (thresholds set in the neiss repo's
#     ingest.R), not n < 20 alone.
# Ages are the same as the group file (months under 2, then 2-19 in bands;
# 'Under 2' is dropped for the month rows that partition it), plus 'All ages'.
#
# 'All ages' covers every age, adults included, as 'All ages' does in the Epic
# files. The source has no such cell, so it is built here the same way the
# neiss repo builds its cells: each product's sampled and weighted visits are
# summed over the age-group file's bands (Under 2 through 80+, which do not
# overlap), ranked with ties sharing the lower rank, and flagged with the same
# thresholds. The share's denominator is the cell's total weighted visits,
# taken from the product-group file, whose categories give each visit exactly
# one primary product. That total matches the one behind the source's
# per-band shares to within rounding.
# Only each cell's top 10 products are kept, as in the group file.
# -----------------------------------------------------------------------------

neiss_code_read <- function(file) {
  vroom::vroom(file.path('../neiss/standard', file), show_col_types = FALSE,
               col_types = vroom::cols(geography = 'c', age = 'c', sex = 'c',
                                       product = 'c', time = 'D', .default = 'd'))
}

neiss_code_agegroup <- neiss_code_read('data_agegroup_product_code.csv.gz')

# Total weighted ED injury visits per year x sex over every age band.
neiss_all_age_total <- vroom::vroom('../neiss/standard/data_agegroup_product.csv.gz',
                                    show_col_types = FALSE,
                                    col_types = vroom::cols(time = 'D', sex = 'c')) %>%
  group_by(time, sex) %>%
  summarize(total = sum(across(starts_with('neiss_wt_')), na.rm = TRUE), .groups = 'drop')
neiss_all_age_total <- bind_rows(
  neiss_all_age_total,
  neiss_all_age_total %>% group_by(time) %>% summarize(total = sum(total)) %>% mutate(sex = 'All')
)

neiss_code_all_ages <- neiss_code_agegroup %>%
  group_by(geography, time, sex, product_code, product) %>%
  summarize(n = sum(neiss_product_injuries), wt = sum(neiss_product_injuries_weighted),
            .groups = 'drop') %>%
  inner_join(neiss_all_age_total, by = c('time', 'sex')) %>%
  group_by(time, sex) %>%
  mutate(neiss_product_rank = if_else(
    product_code == 9999, NA_integer_,
    as.integer(rank(if_else(product_code == 9999, Inf, -wt), ties.method = 'min')))) %>%
  ungroup() %>%
  transmute(geography, time, age = 'All ages', sex, product_code, product,
            neiss_product_injuries          = n,
            neiss_product_injuries_weighted = wt,
            neiss_product_pct_of_all        = round(100 * wt / total, 2),
            neiss_product_rank,
            neiss_product_unstable          = as.integer(n < 20 | wt < 1200))

NEISS_CODE_AGE_LEVELS <- c('All ages', NEISS_AGE_LEVELS)

bind_rows(
  neiss_code_all_ages,
  neiss_code_agegroup %>%
    filter(age %in% names(NEISS_AGE_GROUP)) %>%
    mutate(age = unname(NEISS_AGE_GROUP[age])),
  neiss_code_read('data_infant_product_code.csv.gz')
) %>%
  { stopifnot(all(.$age %in% NEISS_CODE_AGE_LEVELS)); . } %>%
  filter(!is.na(neiss_product_rank), neiss_product_rank <= 10) %>%
  transmute(fips          = geography,
            time, age, sex,
            product_code  = as.integer(product_code),
            product,
            rank          = as.integer(neiss_product_rank),
            sample_size   = neiss_product_injuries,
            unstable_flag = as.integer(neiss_product_unstable),
            neiss_product_injuries_weighted,
            neiss_product_pct_of_all) %>%
  pivot_longer(c(neiss_product_injuries_weighted, neiss_product_pct_of_all),
               names_to = 'measure', values_to = 'value') %>%
  as_state() %>%
  label('neiss_product_code', 'CPSC NEISS') %>%
  arrange(measure, match(age, NEISS_CODE_AGE_LEVELS), sex, time, rank, product_code) %>%
  write_parquet('dist/neiss_product_code_age_sex_year.parquet')


# =============================================================================
# 12. Drowning -- CDC WONDER death rate, state + county, age
#
#   dist/drowning_state_age.parquet
#   dist/drowning_county_age.parquet
#
# Age bands are <1, 1-4, 5-14 and 15-24 (15-24 straddles 18, as in WISQARS),
# a true '0-24 years' band queried directly from WONDER (so it is suppressed
# only if the whole band has 1-9 deaths; it OVERLAPS the other bands, so never
# sum across age). The source's Overall row (every age, adults included) and
# older bands are dropped. At these ages the source carries only the
# sex = 'Overall' / race_ethnicity = 'Overall' stratum, so those columns are
# not carried. Years are 2018-2024.
#
# The source writes -999 for suppressed cells (WONDER suppresses counts under
# 10, and rates on counts under 20 are 'unreliable'). Those become NA and are
# dropped; suppressed = 1 marks the rows the source flagged where a value was
# still published. The crude rate is carried (with its value_lcl/value_ucl),
# plus the published death count as `deaths`, which the dashboard uses for
# hover text and WONDER's under-20-deaths unreliable flag.
# =============================================================================

drowning_read <- function(file) {
  vroom::vroom(file.path('../drowning/standard', file), show_col_types = FALSE) %>%
    filter(age %in% names(AGE_DROWN), sex == 'Overall', race_ethnicity == 'Overall') %>%
    # The source fills a suppressed death count with 5 (and derives a rate from
    # it) and sets suppressed_flag = 1; a published count is never 5, so those
    # rows are the imputed ones. Treat their rate as missing, as when it was -999.
    mutate(age = unname(AGE_DROWN[age]),
           imputed = drowning_deaths == 5 & suppressed_flag == 1,
           across(c(drowning_crude_rate, drowning_crude_rate_lcl, drowning_crude_rate_ucl),
                  ~ if_else(.x == -999 | imputed, NA_real_, .x))) %>%
    transmute(fips = geography, time, age,
              suppressed = as.integer(suppressed_flag),
              measure = 'drowning_crude_rate',
              value = drowning_crude_rate,
              value_lcl = drowning_crude_rate_lcl,
              value_ucl = drowning_crude_rate_ucl,
              # Published death count behind the rate; NA where the source
              # imputed it or wrote a negative sentinel. Under 20 deaths, CDC
              # WONDER calls the rate unreliable.
              deaths = if_else(imputed | drowning_deaths < 0, NA_real_,
                               as.numeric(drowning_deaths))) %>%
    filter(!is.na(value))
}

drowning_read('data_state.csv.gz') %>%
  as_state() %>%
  label('drowning', 'CDC WONDER') %>%
  write_parquet('dist/drowning_state_age.parquet')

drowning_read('data_county.csv.gz') %>%
  inner_join(county_cw, by = 'fips') %>%
  rename(geography = geography_name) %>%
  label('drowning', 'CDC WONDER') %>%
  write_parquet('dist/drowning_county_age.parquet')


# =============================================================================
# 13. DOSE-DIS -- nonfatal overdose ED visits and hospitalizations, age x sex
#
#   dist/dose_dis_national_age_sex_year.parquet
#   dist/dose_dis_state_year.parquet  (section 13b)
#
# CDC publishes age and sex only for the combined total of the jurisdictions
# that submitted data (geography '00'), not by state. 34 states and
# Washington, DC share discharge data with DOSE-DIS (31 states and DC share
# both ED and inpatient data, 3 states inpatient only), and not every one
# reports every year, so the total is not a whole-country figure. It keeps
# fips '00' but is named 'DOSE participating jurisdictions' (as in
# bundle_injury_overdose), not 'United States'; the measure_info entry says so. Age bands 0-14 and 15-24 are kept (15-24
# straddles 18, as in WISQARS), plus the all-ages total as 'All ages' so the
# file has an all-groups row. Sex is Female, Male and the both-sexes total
# (source 'Overall', written 'All' as in WISQARS/NHTSA; CDC added it in the
# November 2026 release). Only rates are carried; suppressed rates (NA in the
# source) are dropped.
# =============================================================================

dose_measures <- SPEC %>% filter(dataset == 'dose_dis') %>% pull(measure) %>% unique()

vroom::vroom('../dose_dis/standard/data_annual.csv.gz', show_col_types = FALSE,
             col_types = vroom::cols(geography = 'c', time = 'c')) %>%
  filter(geography == '00', age %in% names(AGE_DOSE), sex %in% c('Female', 'Male', 'Overall')) %>%
  mutate(age = unname(AGE_DOSE[age]), time = as.Date(time),
         sex = if_else(sex == 'Overall', 'All', sex)) %>%
  tall_simple(dose_measures, c('geography', 'time', 'age', 'sex')) %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  as_state() %>%
  # Not the whole country: name it as bundle_injury_overdose does.
  mutate(geography = if_else(fips == '00', 'DOSE participating jurisdictions', geography)) %>%
  label('dose_dis', 'CDC DOSE-DIS') %>%
  write_parquet('dist/dose_dis_national_age_sex_year.parquet')

# -----------------------------------------------------------------------------
# 13b. DOSE-DIS by state
#
#   dist/dose_dis_state_year.parquet
#
# CDC publishes state values only for all ages and both sexes combined, so
# age is always 'All ages' and sex 'All'. Only jurisdictions that submitted
# data that year appear (ED rates need ED data; 3 states share inpatient only).
# The combined total (fips '00', 'DOSE participating jurisdictions') is kept as
# a reference line. Suppressed rates (NA at source) are dropped.
# -----------------------------------------------------------------------------

vroom::vroom('../dose_dis/standard/data_annual.csv.gz', show_col_types = FALSE,
             col_types = vroom::cols(geography = 'c', time = 'c')) %>%
  filter(nchar(geography) == 2, age == 'Overall', sex == 'Overall') %>%
  mutate(age = 'All ages', sex = 'All', time = as.Date(time)) %>%
  tall_simple(dose_measures, c('geography', 'time', 'age', 'sex')) %>%
  rename(fips = geography) %>%
  filter(!is.na(value)) %>%
  as_state() %>%
  mutate(geography = if_else(fips == '00', 'DOSE participating jurisdictions', geography)) %>%
  label('dose_dis', 'CDC DOSE-DIS') %>%
  write_parquet('dist/dose_dis_state_year.parquet')


# =============================================================================
# 14. MAIN PAGE -- PLACEHOLDER
# =============================================================================
# TODO: to be defined; see the 'Main page' tab of the workbook.
# Expected output: dist/main_*.parquet
