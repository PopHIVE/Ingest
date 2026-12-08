# Adds county boundaries that the bundle's data use but the original
# us_counties_fips.geojson.gz (2010-vintage Census boundaries) lacks, so county maps
# built from the bundle do not leave them blank. Not part of the build: run by hand
# (from data/bundle_flu/) when the boundary file needs refreshing. Needs sf and tigris
# (downloads Census 2022 cartographic boundaries).
#
# Added shapes (the old ones stay, since earlier years in the data still use them):
#   Connecticut planning regions 09110-09190   replaced the 8 counties in 2022
#                                              (FluVaxView adult coverage, 2022)
#   Chugach 02063, Copper River 02066          split from Valdez-Cordova 02261 (2019)
#   Kusilvak 02158                             was Wade Hampton 02270 (2015)
#   Oglala Lakota 46102                        was Shannon 46113 (2015)
#   Alaska 02201, 02232, 02280                 retired codes NSSP still reports (all state
#                                              estimates); drawn from the current areas
#                                              that cover the same ground:
#                                                02201 = Prince of Wales-Hyder (02198)
#                                                02232 = Skagway (02230) + Hoonah-Angoon (02105)
#                                                02280 = Petersburg (02195) + Wrangell (02275)
# Idempotent: features already in the file are not added twice.

suppressPackageStartupMessages({ library(sf); library(dplyr); library(jsonlite) })

geo_file <- "us_counties_fips.geojson.gz"
all_fips <- vroom::vroom("../../resources/all_fips.csv.gz", show_col_types = FALSE)
cb <- function(st) tigris::counties(state = st, year = 2022, cb = TRUE, progress_bar = FALSE)
cur <- bind_rows(cb("09"), cb("02"), cb("46")) %>% st_transform(4326) %>% st_make_valid()
sq_mi <- function(g) as.numeric(st_area(st_transform(g, 5070))) / 2589988.11

direct <- c(grep("^09", cur$GEOID, value = TRUE), "02063", "02066", "02158", "46102")
merged <- list("02201" = "02198", "02232" = c("02230", "02105"), "02280" = c("02195", "02275"))

shapes <- bind_rows(
  cur %>% filter(GEOID %in% direct) %>% transmute(id = GEOID, geometry),
  bind_rows(lapply(names(merged), function(id) {
    g <- cur %>% filter(GEOID %in% merged[[id]]) %>% st_union() %>% st_make_valid()
    st_sf(id = id, geometry = st_sfc(g, crs = 4326))
  }))
) %>% mutate(area = sq_mi(geometry))
# The Census cartographic files are far more detailed than the boundaries already in the
# file (Alaska coastlines especially); simplify (~300 m) to keep the file and web pages small.
suppressMessages(sf_use_s2(FALSE))
shapes <- shapes %>% mutate(geometry = suppressWarnings(  # tolerance is deliberately in degrees
  st_simplify(geometry, preserveTopology = TRUE, dTolerance = 0.003)))

meta <- all_fips %>% filter(geography %in% shapes$id) %>%
  transmute(id = geography, name = geography_name)
shapes <- shapes %>% left_join(meta, by = "id")
stopifnot(!anyNA(shapes$name), nrow(shapes) == 9 + 4 + 3)

tmp <- tempfile(fileext = ".geojson")
st_write(shapes["id"], tmp, driver = "GeoJSON", layer_options = c("ID_FIELD=id", "COORDINATE_PRECISION=4"), quiet = TRUE)
txt <- paste(readLines(tmp, warn = FALSE), collapse = "")
raw <- regmatches(txt, gregexpr('\\{ *"type": *"Feature".*?"geometry".*?\\} *\\}', txt, perl = TRUE))[[1]]
stopifnot(length(raw) == nrow(shapes))
feats <- vapply(raw, function(f) {
  id <- sub('.*?"id": *"?([0-9]+)"?.*', "\\1", f, perl = TRUE)
  geom <- sub('.*?("geometry": *\\{.*\\}) *\\}$', "\\1", f, perl = TRUE)
  s <- shapes[shapes$id == id, ]
  props <- toJSON(list(GEO_ID = paste0("0500000US", id), STATE = substr(id, 1, 2), COUNTY = substr(id, 3, 5),
                       NAME = s$name, LSAD = "", CENSUSAREA = round(s$area, 4)), auto_unbox = TRUE, digits = NA)
  sprintf('{"type": "Feature", "properties": %s, %s, "id": "%s"}', props, geom, id)
}, character(1), USE.NAMES = FALSE)

g <- paste(readLines(gzfile(geo_file), warn = FALSE), collapse = "")
have <- regmatches(g, gregexpr('"id": "[0-9]{5}"', g))[[1]]
have <- gsub("[^0-9]", "", have)
ids <- sub('.*"id": "([0-9]+)"\\}$', "\\1", feats)
new <- !ids %in% have
if (!any(new)) { message("Nothing to add."); quit(save = "no") }
g <- sub("\\]\\}\\s*$", paste0(", ", paste(feats[new], collapse = ", "), "]}"), g)
con <- gzfile(geo_file, "wb"); writeBin(charToRaw(g), con); close(con)
message("Added: ", paste(sort(ids[new]), collapse = " "))
