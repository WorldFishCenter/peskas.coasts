test_that("enrich_taxa writes one table per set of FAO areas from one read", {
  threshold <- logger::log_threshold()
  withr::defer(logger::log_threshold(threshold))
  assets <- withr::local_tempfile(fileext = ".rds")
  taxa <- tibble::tibble(alpha3_code = "EMP", scientific_name = "Lethrinidae")
  saveRDS(list(taxa = taxa), assets)
  uploads <- list()
  reads <- 0
  local_mocked_bindings(
    fb_tbl = function(...) {
      reads <<- reads + 1
      tibble::tibble(SpecCode = 1L)
    },
    .package = "rfishbase"
  )
  local_mocked_bindings(
    read_config = function(...) {
      list(
        metadata = list(
          airtable = list(name = "assets"),
          fishbase = list(
            fao_areas = c(51, 57),
            taxa_enriched = list(
              file_prefix = "taxa-enriched",
              other_areas = list(
                list(fao_areas = c(57, 71), file_prefix = "taxa-enriched-57-71")
              )
            )
          )
        ),
        storage = list(google = list(key = "gcs", options = list()))
      )
    },
    resolve_db_version = function(conf, version = NULL) "25.04",
    resolve_storage_opts = function(...) list(),
    cloud_object_name = function(...) "assets.rds",
    download_cloud_file = function(...) assets,
    expand_taxonomic_info = function(data, ...) data,
    enrich_species = function(expanded, fao_areas, version) {
      get_combined_tbl("species", version)
      tibble::tibble(alpha3_code = "EMP", species_found = toString(fao_areas))
    },
    upload_parquet_to_cloud = function(data, prefix, ...) {
      uploads[[prefix]] <<- data$species_found
    }
  )

  enrich_taxa(log_threshold = logger::FATAL)
  expect_equal(
    uploads,
    list(`taxa-enriched` = "51, 57", `taxa-enriched-57-71` = "57, 71")
  )
  # One download per server for both tables, and none kept after the run.
  expect_equal(reads, 2)
  get_combined_tbl("species", "25.04")
  expect_equal(reads, 4)

  # An explicit area changes the main table only.
  uploads <- list()
  enrich_taxa(log_threshold = logger::FATAL, fao_areas = 71)
  expect_equal(
    uploads,
    list(`taxa-enriched` = "71", `taxa-enriched-57-71` = "57, 71")
  )
})
