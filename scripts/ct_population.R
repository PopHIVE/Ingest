# =============================================================================
# Connecticut population on both county code sets
#
# Connecticut replaced its 8 counties (09001-09015) with 9 planning regions
# (09110-09190) as county equivalents in 2022. Census publishes each year's
# population on one set only: counties through 2019, planning regions from 2020
# (Vintage 2023). A source that still reports by county then has no denominator
# from 2020 on. This script fills in the missing set.
#
# Every town lies in exactly one county and one planning region. Town population
# by age and sex (ACS 2018-2022) says how each region divides into counties. Town
# figures by age are survey estimates and noisy, so they are adjusted to agree
# with 2021, the last year Census published both sets (counties in Vintage 2021,
# regions in Vintage 2023). The resulting shares are applied to the published
# population, so the state total for each year, age and sex does not change.
#
# Outputs (resources/):
#   ct_town_crosswalk.csv.gz     the 169 towns with their county and region
#   ct_county_population.csv.gz  population by year, age and sex on both sets,
#                                estimated_flag = 1 where the shares were used
#
# Usage (from the repo root): Rscript scripts/ct_population.R
# =============================================================================

library(dplyr)
library(tidyr)

options(timeout = 1200)

POPEST <- "https://www2.census.gov/programs-surveys/popest/datasets/"
PEP_COUNTY <- paste0(POPEST, "2010-2019/counties/asrh/cc-est2019-alldata-09.csv")
PEP_REGION <- paste0(POPEST, "2020-2023/counties/asrh/cc-est2023-alldata-09.csv")
PEP_2021 <- paste0(POPEST, "2020-2021/counties/asrh/cc-est2021-alldata-09.csv")
TOWNS <- "https://www2.census.gov/geo/docs/reference/codes2020/cousub/st09_ct_cousub2020.txt"
ACS <- paste0(
  "https://www2.census.gov/programs-surveys/acs/summary_file/2022/",
  "table-based-SF/data/5YRData/acsdt5y2022-b01001.dat"
)

AGES <- c(
  "0-4", "5-9", "10-14", "15-19", "20-24", "25-29", "30-34", "35-39", "40-44",
  "45-49", "50-54", "55-59", "60-64", "65-69", "70-74", "75-79", "80-84", "85+"
)
# The 23 age bands of table B01001, in order, as positions in AGES
B01001_AGES <- c(1:3, 4, 4, 5, 5, 5, 6:12, 13, 13, 14, 14, 15:18)

read_text <- function(path, delim = ",") {
  vroom::vroom(path, delim = delim, col_types = vroom::cols(.default = "c"), altrep = FALSE)
}

# -----------------------------------------------------------------------------
# 1. Town lookup
# -----------------------------------------------------------------------------
all_fips <- vroom::vroom("resources/all_fips.csv.gz", show_col_types = FALSE) %>%
  select(geography, geography_name)

town_county <- read_text(TOWNS, "|") %>%
  filter(COUSUBFP != "00000") %>%
  transmute(
    town_fips = COUSUBFP, town_name = sub(" town$", "", COUSUBNAME),
    county_fips = paste0("09", COUNTYFP)
  )

acs_file <- tempfile(fileext = ".dat")
download.file(ACS, acs_file, mode = "wb", quiet = TRUE)
acs_lines <- readLines(acs_file)
acs <- read_text(I(acs_lines[c(1, grep("^0600000US09", acs_lines))]), "|") %>%
  mutate(
    region_fips = sub("^0600000US(\\d{5}).*$", "\\1", GEO_ID),
    town_fips = sub("^0600000US\\d{5}", "", GEO_ID)
  ) %>%
  filter(town_fips != "00000")
unlink(acs_file)

towns <- full_join(town_county, select(acs, town_fips, region_fips), by = "town_fips") %>%
  left_join(rename(all_fips, county_name = geography_name), by = c("county_fips" = "geography")) %>%
  left_join(rename(all_fips, region_name = geography_name), by = c("region_fips" = "geography")) %>%
  select(town_fips, town_name, county_fips, county_name, region_fips, region_name) %>%
  arrange(town_fips)

if (nrow(towns) != 169 || anyNA(towns) || anyDuplicated(towns$town_fips) ||
    n_distinct(towns$county_fips) != 8 || n_distinct(towns$region_fips) != 9) {
  stop("The town lookup does not hold 169 towns in 8 counties and 9 planning regions")
}

# -----------------------------------------------------------------------------
# 2. Published population
# -----------------------------------------------------------------------------
# YEAR is a position in the file: the rows before the first July 1 estimate are
# the April census count and base.
read_pep <- function(url, first_july, first_year) {
  read_text(url) %>%
    filter(as.integer(YEAR) >= first_july, AGEGRP != "0") %>%
    transmute(
      geography = paste0(STATE, COUNTY), year = as.integer(YEAR) - first_july + first_year,
      age = AGES[as.integer(AGEGRP)], Male = as.numeric(TOT_MALE), Female = as.numeric(TOT_FEMALE)
    ) %>%
    pivot_longer(c(Male, Female), names_to = "sex", values_to = "population")
}
pep_county <- read_pep(PEP_COUNTY, 3, 2010)
pep_region <- read_pep(PEP_REGION, 2, 2020)
county_2021 <- read_pep(PEP_2021, 2, 2020) %>% filter(year == 2021)
region_2021 <- pep_region %>% filter(year == 2021)

# -----------------------------------------------------------------------------
# 3. Population of each county and region overlap, by age and sex
# -----------------------------------------------------------------------------
band_cols <- function(first) sprintf("B01001_E%03d", first + seq_along(B01001_AGES) - 1)
overlap <- bind_rows(
  Male = acs %>% select(town_fips, all_of(setNames(band_cols(3), seq_along(B01001_AGES)))),
  Female = acs %>% select(town_fips, all_of(setNames(band_cols(27), seq_along(B01001_AGES)))),
  .id = "sex"
) %>%
  pivot_longer(-c(sex, town_fips), names_to = "band", values_to = "n") %>%
  mutate(age = AGES[B01001_AGES[as.integer(band)]], n = as.numeric(n)) %>%
  left_join(select(towns, town_fips, county_fips, region_fips), by = "town_fips") %>%
  group_by(county_fips, region_fips, age, sex) %>%
  summarize(n = sum(n), .groups = "drop")

# Scale the overlaps to the 2021 regions and counties in turn until they settle
scale_to <- function(df, column, target) {
  df %>%
    left_join(select(target, geography, age, sex, population),
              by = setNames(c("geography", "age", "sex"), c(column, "age", "sex"))) %>%
    group_by(.data[[column]], age, sex) %>%
    mutate(n = n * population / sum(n)) %>%
    ungroup() %>%
    select(-population)
}
for (i in seq_len(200)) {
  overlap <- overlap %>%
    scale_to("county_fips", county_2021) %>%
    scale_to("region_fips", region_2021)
}

shares <- function(from, to) {
  overlap %>%
    group_by(.data[[from]], age, sex) %>%
    mutate(share = n / sum(n)) %>%
    ungroup() %>%
    select(from = all_of(from), to = all_of(to), age, sex, share)
}

# -----------------------------------------------------------------------------
# 4. Move the published population to the other code set
# -----------------------------------------------------------------------------
move <- function(pep, share) {
  pep %>%
    inner_join(share, by = c("geography" = "from", "age", "sex"), relationship = "many-to-many") %>%
    group_by(geography = to, year, age, sex) %>%
    summarize(population = sum(population * share), .groups = "drop")
}

by_age <- bind_rows(
  mutate(pep_county, estimated_flag = 0L),
  mutate(pep_region, estimated_flag = 0L),
  mutate(move(pep_county, shares("county_fips", "region_fips")), estimated_flag = 1L),
  mutate(move(pep_region, shares("region_fips", "county_fips")), estimated_flag = 1L)
)

add_total <- function(df, column, label) {
  keys <- setdiff(c("geography", "year", "age", "sex", "estimated_flag"), column)
  total <- df %>%
    group_by(across(all_of(keys))) %>%
    summarize(population = sum(population), .groups = "drop")
  total[[column]] <- label
  bind_rows(df, total)
}
population <- by_age %>%
  add_total("age", "Overall") %>%
  add_total("sex", "Overall") %>%
  mutate(
    time = paste0(year, "-12-31"),
    population = round(population),
    age = factor(age, c(AGES, "Overall"))
  ) %>%
  arrange(geography, time, age, sex) %>%
  select(geography, time, age, sex, population, estimated_flag)

if (anyNA(population) || anyDuplicated(population[c("geography", "time", "age", "sex")])) {
  stop("Missing or duplicate rows in the Connecticut population")
}

vroom::vroom_write(towns, "resources/ct_town_crosswalk.csv.gz", ",")
vroom::vroom_write(population, "resources/ct_county_population.csv.gz", ",")
message("Wrote ", nrow(towns), " towns and ", nrow(population), " population rows")
