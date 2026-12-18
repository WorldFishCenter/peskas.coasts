#' Export Geospatial Data and Regional Metrics to MongoDB
#'
#' @description
#' Downloads and processes geospatial data from different countries,
#' harmonizes their structures, applies currency conversions to regional time series
#' metrics, and exports all data to MongoDB collections with appropriate indexing.
#'
#' @details
#' This function performs several key operations:
#'
#' **Geospatial Data Processing:**
#' 1. Downloads GeoJSON files for Kenya, Mozambique and Zanzibar regions from cloud storage
#' 2. Reads and combines the regional boundary data into a single dataset
#' 3. Uploads combined geospatial data to MongoDB with 2dsphere indexing for spatial queries
#'
#' **Regional Metrics Processing:**
#' 4. Downloads monthly summary parquet files for both countries from cloud storage
#' 5. Applies currency conversion factors to monetary metrics
#' 6. Converts the following monetary fields: mean_rpue, mean_rpua, mean_price_kg
#' 7. Uploads regional metrics to MongoDB without geospatial indexing
#'
#' **PDS Track Grid Processing:**
#' 8. Downloads PDS track grid summaries from cloud storage
#' 9. Uploads grid summaries to a separate MongoDB collection
#'
#' The function requires appropriate configuration parameters for cloud storage access
#' and MongoDB connection details, typically loaded via `read_config()`.
#'
#' @return None (invisible). Creates and uploads data to three MongoDB collections:
#'   - Regional boundary geometries (with 2dsphere index)
#'   - Regional time series metrics (currency-converted)
#'   - PDS track grid summaries
#'
#' @examples
#' \dontrun{
#' # Export all geospatial data and metrics to MongoDB
#' export_geos()
#' }
#'
#' @importFrom logger log_info log_success
#' @importFrom purrr map walk set_names
#' @importFrom dplyr select mutate bind_rows case_when %>%
#' @importFrom sf read_sf
#' @importFrom arrow read_parquet
#'
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`. Pass your own package name when calling from a downstream
#'   package with a compatible configuration.
#'
#' @seealso
#' \code{\link{mdb_collection_push}} for MongoDB upload functionality
#' \code{\link{download_cloud_file}} for cloud storage operations
#' \code{\link{read_config}} for configuration management
#'
#' @keywords database export geospatial mongodb timeseries
#' @export
export_geos <- function(package = "coasts") {
  # Load configuration settings
  conf <- read_config(package = package)
  logger::log_info("Loading geospatial data from cloud storage...")

  # Step 1: Download and read geospatial files from cloud storage
  maps <-
    c(
      "KEN_boundaries_gaul1",
      "ZAN_boundaries_gaul1",
      "TLS_boundaries_gaul1",
      "MOZ_boundaries_gaul1",
      "KEN_boundaries_gaul2",
      "ZAN_boundaries_gaul2",
      "MOZ_boundaries_gaul2",
      "TLS_boundaries_gaul2"
    ) |>
    purrr::map(
      ~ cloud_object_name(
        prefix = .x,
        provider = conf$storage$google$key,
        options = conf$storage$google$options,
        extension = "geojson",
        version = "latest"
      )
    ) |>
    purrr::walk(
      ~ download_cloud_file(
        name = .x,
        provider = conf$storage$google$key,
        options = conf$storage$google$options
      )
    ) |>
    purrr::flatten_chr() |>
    purrr::set_names() |>
    purrr::map(
      ~ sf::read_sf(.x)
    ) |>
    dplyr::bind_rows(.id = "source") |>
    dplyr::select(dplyr::any_of(c(
      "source",
      "iso3_code",
      "gaul1_name",
      "gaul2_name",
      "geometry"
    )))

  # define Gaul1 and Gaul2
  maps_gaul2 <- maps |>
    dplyr::filter(stringr::str_detect(.data$source, "gaul2")) |>
    dplyr::select(-"source")

  maps_gaul1 <- maps |>
    dplyr::filter(stringr::str_detect(.data$source, "gaul1")) |>
    dplyr::select(-c("source", "gaul2_name"))

  map_list <- list(maps_gaul1, maps_gaul2)
  # Step 2: Download and read time series data files from cloud storage and define gaul1 and gaul2 resolution
  series_gaul2 <-
    c(
      "kenya_monthly_summaries_map",
      "zanzibar_monthly_summaries_map",
      "mozambique_monthly_summaries_map",
      "timor_monthly_summaries_map"
    ) |>
    purrr::set_names() |>
    purrr::map(
      ~ cloud_object_name(
        prefix = .x,
        provider = conf$storage$google$key,
        options = conf$storage$google$options,
        extension = "parquet",
        version = "latest"
      )
    ) |>
    purrr::walk(
      ~ download_cloud_file(
        name = .x,
        provider = conf$storage$google$key,
        options = conf$storage$google$options
      )
    ) |>
    purrr::map(
      ~ arrow::read_parquet(.x)
    ) |>
    dplyr::bind_rows() |>
    dplyr::mutate(
      mean_rpue = dplyr::case_when(
        country == "zanzibar" ~ .data$mean_rpue * 0.00038,
        country == "kenya" ~ .data$mean_rpue * 0.0077,
        country == "mozambique" ~ .data$mean_rpue * 0.016,
        TRUE ~ .data$mean_rpue
      ),
      # mean_rpua = dplyr::case_when(
      #   country == "zanzibar" ~ .data$mean_rpua * 0.00038,
      #   country == "kenya" ~ .data$mean_rpua * 0.0077,
      #   country == "mozambique" ~ .data$mean_rpue * 0.016,
      #   TRUE ~ .data$mean_rpue
      # ),
      mean_price_kg = dplyr::case_when(
        country == "zanzibar" ~ .data$mean_price_kg * 0.00038,
        country == "kenya" ~ .data$mean_price_kg * 0.0077,
        country == "mozambique" ~ .data$mean_price_kg * 0.016,
        TRUE ~ .data$mean_price_kg
      ),
    ) |>
    #TODO: ensure there are no data in the future and then remove this filter
    dplyr::filter(.data$date <= Sys.Date())

  series_gaul1 <-
    series_gaul2 |>
    dplyr::select(-c("gaul_2_name")) |>
    dplyr::group_by(.data$country, .data$gaul1_name, .data$date) |>
    dplyr::summarise(
      dplyr::across(dplyr::everything(), ~ mean(.x, na.rm = TRUE)),
      .groups = "drop"
    )

  series_list <- list(series_gaul1, series_gaul2)

  # Step 6: Push combined geospatial data to MongoDB with 2dsphere indexing
  map_collection_names <- c(
    conf$storage$mongodb$coasts_portal$collection$wio_gaul1,
    conf$storage$mongodb$coasts_portal$collection$wio_gaul2
  )

  series_collection_names <- c(
    conf$storage$mongodb$coasts_portal$collection$metrics_gaul1,
    conf$storage$mongodb$coasts_portal$collection$metrics_gaul2
  )

  logger::log_info("Pushing combined geospatial data to MongoDB...")
  purrr::walk2(
    .x = map_list,
    .y = map_collection_names,
    .f = ~ {
      logger::log_info(paste("Uploading", .y, "data to MongoDB"))
      mdb_collection_push(
        data = .x,
        connection_string = conf$storage$mongodb$coasts_portal$connection_string,
        collection_name = .y,
        db_name = conf$storage$mongodb$coasts_portal$database_name,
        geo = TRUE
      )
    }
  )

  logger::log_info("Pushing regional time series metrics to MongoDB...")
  purrr::walk2(
    .x = series_list,
    .y = series_collection_names,
    .f = ~ {
      logger::log_info(paste("Uploading", .y, "data to MongoDB"))
      mdb_collection_push(
        data = .x,
        connection_string = conf$storage$mongodb$coasts_portal$connection_string,
        collection_name = .y,
        db_name = conf$storage$mongodb$coasts_portal$database_name,
        geo = FALSE
      )
    }
  )

  # Step 7: Download and process PDS track grid summaries
  logger::log_info("Downloading PDS track grid summaries...")
  grid_summaries <-
    download_parquet_from_cloud(
      prefix = "pds-tracks-grid_summaries",
      provider = conf$storage$google$key,
      options = conf$storage$google$options
    )

  # Step 8: Push grid summaries to MongoDB (without geospatial indexing)
  logger::log_info("Pushing PDS track grid summaries to MongoDB...")
  mdb_collection_push(
    data = grid_summaries,
    connection_string = conf$storage$mongodb$coasts_portal$connection_string,
    collection_name = conf$storage$mongodb$coasts_portal$collection$pds_grids,
    db_name = conf$storage$mongodb$coasts_portal$database_name,
    geo = FALSE # No geospatial indexing needed
  )

  logger::log_success("Successfully exported geospatial data to MongoDB")
  return(invisible(NULL))
}


#' Export Fisher Performance Statistics to MongoDB
#'
#' @description
#' Combines catch event data with GPS tracking trips to create fisher performance
#' metrics and exports them to MongoDB for analysis.
#'
#' @details
#' This function integrates two data sources:
#' 1. Downloads catch events from tracks-app MongoDB (fisher-reported landings)
#' 2. Retrieves corresponding GPS tracking data from PDS API
#' 3. Matches catch events to tracking trips by date and device ID
#' 4. Calculates fishing efficiency metrics (CPUE, fuel efficiency, search patterns)
#' 5. Exports fisher statistics and performance metrics to MongoDB collections
#'
#' Performance metrics include:
#' - CPUE (kg per hour, kg per km traveled)
#' - Search efficiency (distance vs range ratios)
#' - Fuel efficiency estimates
#' - Trip categorization (nearshore/mid-range/offshore)
#'
#' @return None (invisible). Creates and uploads data to two MongoDB collections:
#'   - Fisher catch statistics (aggregated summaries)
#'   - Trip-level performance metrics
#'
#' @examples
#' \dontrun{
#' # Export fisher statistics and performance metrics
#' export_fishers_stats()
#' }
#'
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`. Pass your own package name when calling from a downstream
#'   package with a compatible configuration.
#'
#' @seealso
#' \code{\link{export_geos}} for exporting geospatial data
#' \code{\link{mdb_collection_push}} for MongoDB upload functionality
#'
#' @keywords database export fisheries performance
#' @export
export_fishers_stats <- function(package = "coasts") {
  conf <- read_config(package = package)

  self_registered_users_df <-
    mdb_collection_pull(
      connection_string = conf$storage$mongodb$tracks_app$connection_string,
      collection_name = conf$storage$mongodb$tracks_app$collection$users,
      db_name = conf$storage$mongodb$tracks_app$database_name
    ) |>
    dplyr::as_tibble() |>
    dplyr::mutate(
      registrationType = dplyr::if_else(
        !is.na(.data$IMEI),
        "imei-registered",
        "self-registered"
      )
    ) |>
    dplyr::filter(.data$registrationType == "self-registered") |>
    dplyr::select(dplyr::any_of("username"))

  self_registered_users <-
    if (length(self_registered_users_df) == 0) {
      character(0)
    } else {
      self_registered_users_df |>
        dplyr::pull() |>
        unique()
    }

  trips <-
    mdb_collection_pull(
      connection_string = conf$storage$mongodb$tracks_app$connection_string,
      collection_name = conf$storage$mongodb$tracks_app$collection$catch_events,
      db_name = conf$storage$mongodb$tracks_app$database_name
    ) |>
    dplyr::as_tibble() |>
    dplyr::filter(is.na(.data$isAdminSubmission)) |>
    dplyr::select(
      -c("photos", "gps_photo", "community", "reportedAt", "createdAt")
    ) |>
    dplyr::mutate(
      quantity = dplyr::if_else(.data$catch_outcome == "0", 0, .data$quantity),
      date = lubridate::date(.data$date),
      date = lubridate::as_datetime(.data$date)
    ) |>
    dplyr::mutate(
      user_id = dplyr::if_else(
        .data$username %in% self_registered_users,
        .data$username,
        .data$imei
      )
    )

  fishers_stats <-
    unique(trips$user_id) |>
    purrr::map_dfr(get_fisher_summaries, catch_events = trips) |>
    dplyr::distinct() |>
    dplyr::arrange(.data$imei, .data$date) |>
    dplyr::relocate("imei", .after = "date")

  pds_trips <- get_trips(
    token = conf$pds$token,
    secret = conf$pds$secret,
    dateFrom = min(fishers_stats$date),
    dateTo = Sys.Date(),
    imeis = unique(fishers_stats$imei),
    deviceInfo = TRUE
  ) |>
    janitor::clean_names() |>
    dplyr::mutate(
      imei = as.character(.data$imei),
      trip = as.character(.data$trip)
    ) |>
    dplyr::rename(tripId = "trip")

  already_matched <-
    fishers_stats |>
    dplyr::inner_join(
      pds_trips,
      by = c("tripId", "imei")
    )

  unique_trips <-
    fishers_stats |>
    # exclude already matched trips
    dplyr::filter(!.data$tripId %in% unique(already_matched$tripId)) |>
    dplyr::group_by(.data$date, .data$imei) |>
    dplyr::mutate(
      unique_trip_per_day = dplyr::n_distinct(.data$tripId) == 1,
    ) |>
    dplyr::ungroup() %>%
    dplyr::filter(.data$unique_trip_per_day == TRUE) |>
    dplyr::select(-"unique_trip_per_day", trip = "tripId")

  unique_pds_trips <-
    pds_trips %>%
    # exclude already matched trips
    dplyr::filter(!.data$tripId %in% unique(already_matched$tripId)) |>
    # We assume the landing date to be the same as the date when the trip ended
    dplyr::mutate(
      date = lubridate::as_date(.data$ended),
      tripId = as.character(.data$tripId)
    ) %>%
    dplyr::group_by(.data$date, .data$imei) %>%
    dplyr::mutate(unique_trip_per_day = dplyr::n_distinct(.data$tripId) == 1) |>
    dplyr::ungroup() %>%
    dplyr::filter(.data$unique_trip_per_day == TRUE) |>
    dplyr::select(-"unique_trip_per_day")

  logger::log_info("Merging datasets datasets...")
  # Only join when we have one landing and one tracking per day, otherwise we
  # cannot do guarantee that the landing corresponds to a trip
  merged_trips <- dplyr::full_join(
    unique_trips,
    unique_pds_trips,
    by = c("date", "imei")
  ) |>
    # add already matched
    dplyr::bind_rows(already_matched) |>
    dplyr::filter(!is.na(.data$trip) & !is.na(.data$tripId))

  performance_metrics <-
    merged_trips |>
    dplyr::select(
      "tripId",
      "imei",
      "started",
      "ended",
      "duration_seconds",
      "range_meters",
      "distance_meters",
      "fishGroup",
      "catch_kg"
    ) |>
    dplyr::mutate(
      trip_duration = as.numeric(difftime(
        .data$ended,
        .data$started,
        units = "hours"
      ))
    ) |>
    dplyr::mutate(
      # Basic efficiency metrics
      cpue_kg_per_hour = .data$catch_kg / .data$trip_duration,
      cpue_kg_per_km = .data$catch_kg / (.data$distance_meters / 1000),
      # Search efficiency
      search_ratio = .data$distance_meters / .data$range_meters,
      catch_per_search = .data$catch_kg / .data$search_ratio,
      # Fuel estimates (rough)
      est_fuel_liters = (.data$distance_meters / 1000) * 0.4, # ~0.4 liters/km
      kg_per_liter = .data$catch_kg / .data$est_fuel_liters,
      # Time efficiency
      hour_of_day = lubridate::hour(.data$started),
      # Distance categories for comparison
      trip_type = dplyr::case_when(
        .data$range_meters / 1000 < 5 ~ "nearshore",
        .data$range_meters / 1000 < 20 ~ "mid-range",
        TRUE ~ "offshore"
      )
    ) |>
    dplyr::select(
      "tripId",
      "imei",
      "started",
      "ended",
      "trip_duration",
      "cpue_kg_per_hour",
      "cpue_kg_per_km",
      "search_ratio",
      "catch_per_search",
      "est_fuel_liters",
      "kg_per_liter",
      "hour_of_day",
      "trip_type"
    ) |>
    tidyr::pivot_longer(
      cols = c(
        "trip_duration",
        "cpue_kg_per_hour",
        "cpue_kg_per_km",
        "search_ratio",
        "catch_per_search",
        "est_fuel_liters",
        "kg_per_liter",
        "hour_of_day"
      ),
      names_to = "metric",
      values_to = "value"
    )

  # Step 6: Push combined geospatial data to MongoDB with 2dsphere indexing
  logger::log_info("Pushing fisher statistics to MongoDB...")
  mdb_collection_push(
    data = fishers_stats,
    connection_string = conf$storage$mongodb$tracks_app$connection_string,
    collection_name = conf$storage$mongodb$tracks_app$collection$stats,
    db_name = conf$storage$mongodb$tracks_app$database_name,
    geo = FALSE
  )

  logger::log_info("Pushing performance_metrics MongoDB...")
  mdb_collection_push(
    data = performance_metrics,
    connection_string = conf$storage$mongodb$tracks_app$connection_string,
    collection_name = conf$storage$mongodb$tracks_app$collection$performances,
    db_name = conf$storage$mongodb$tracks_app$database_name,
    geo = FALSE
  )
}

#' Export Summary Data to MongoDB
#'
#' @description
#' Downloads previously summarized WorldFish survey data from cloud storage, incorporates
#' modeled aggregated estimates, and exports everything to MongoDB collections for use
#' in data portals. The function also generates geographic regional summaries.
#'
#' @details
#' The function performs the following operations:
#' - Downloads eleven summary datasets from cloud storage:
#'   - Monthly summaries: Aggregated catch metrics by district and month
#'   - All monthly summaries: as above but without the dashboard exclusions
#'   - Taxa summaries: Species-specific metrics in long format
#'   - Districts summaries: District-level indicators over time
#'   - Gear summaries: Performance metrics by gear type
#'   - Grid summaries: Spatial grid data from vessel tracking
#'   - Taxa traits: FishBase traits per landed taxon
#'   - Length summaries: recorded catch per length class
#'   - Gear taxa summaries: recorded catch per gear and species
#'   - Habitat summaries: CPUE and RPUE per habitat fished and gear
#'   - Habitat taxa summaries: recorded catch per habitat fished and species
#' - Downloads aggregated catch estimates from the modeling step
#' - Creates geographic regional summaries from the unfiltered monthly data
#'   (`all_monthly_summaries`), so the coasts portal keeps every survey form
#'   while the MongoDB `dashboard` collections keep the filtered ones
#' - Joins aggregated estimates (fishing trips, catch tonnage, revenue) and the
#'   share of the fleet tracked behind them (`sampling_rate`) to the monthly
#'   and district summaries
#' - Transforms monthly summaries to long format for portal consumption
#' - Adds the FAO ARTFISH catch by species to the taxa summaries, as the
#'   metric `estimated_catch_tn_fao`, for a country that has it
#'   ([fao_portal_taxa()])
#' - Uploads all datasets to specified MongoDB collections
#' - Writes the district summaries with both methods' estimates and their
#'   GAUL codes to the API bucket as `<country>/aggregated/district-months`,
#'   served by peskas-api's `/data/district-months` ([api_district_months()]),
#'   unless the country's config sets `api.own_district_months` because its
#'   pipeline writes them (Timor-Leste)
#'
#' The function expects the summary files to be named with the pattern:
#' `{file_prefix}_{table_name}.parquet` where table_name is one of:
#' monthly_summaries, all_monthly_summaries, taxa_summaries, districts_summaries,
#' gear_summaries, grid_summaries, taxa_traits, length_summaries,
#' gear_taxa_summaries, habitat_summaries, habitat_taxa_summaries
#'
#' @param log_threshold The logging level threshold for the logger package (e.g., DEBUG, INFO)
#'   See `logger::log_levels` for available options.
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`. Pass your own package name when calling from a downstream
#'   package with a compatible configuration.
#'
#' @return NULL (invisible). The function uploads data to MongoDB as a side effect.
#'
#' @examples
#' \dontrun{
#' # Export WF summary data with default debug logging
#' export_portal()
#'
#' # Export with info-level logging only
#' export_portal(logger::INFO)
#' }
#'
#' @seealso
#' * [summarize_data()] for generating the summary datasets
#' * [download_parquet_from_cloud()] for retrieving data from cloud storage
#' * [mdb_collection_push()] for uploading data to MongoDB
#'
#' @keywords workflow export
#' @export
export_portal <- function(log_threshold = logger::DEBUG, package = "coasts") {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)

  map <- cloud_object_name(
    prefix = conf$metadata$map_boundaries$gaul2,
    provider = conf$storage$google$key,
    options = conf$storage$google$options_coasts,
    version = "latest",
    extension = "geojson"
  ) |>
    download_cloud_file(
      provider = conf$storage$google$key,
      options = conf$storage$google$options_coasts
    ) |>
    sf::st_read() |>
    dplyr::select(
      -c("map_code", "gaul0_code", "gaul0_name", "continent", "disp_en")
    )

  # Download each parquet file
  data_summaries <- list()

  table_names <- c(
    "monthly_summaries",
    "all_monthly_summaries",
    "taxa_summaries",
    "districts_summaries",
    "gear_summaries",
    "grid_summaries",
    "taxa_traits",
    "length_summaries",
    "gear_taxa_summaries",
    "habitat_summaries",
    "habitat_taxa_summaries"
  )

  for (name in table_names) {
    prefix <- conf$surveys$summaries$file_prefix %>%
      paste0("_", name)

    data_summaries[[name]] <- download_parquet_from_cloud(
      prefix = prefix,
      provider = conf$storage$google$key,
      options = conf$storage$google$options
    )
  }

  # Create geographic summaries. These feed the multi-country coasts portal via
  # export_geos(), so they are built from the unfiltered `all_monthly_summaries`
  # -- `exclude_dashboard_ids` is a country-dashboard concern only. The Mongo
  # push below stays on the filtered `monthly_summaries`.
  region_monthly_summaries <-
    data_summaries$all_monthly_summaries |>
    dplyr::left_join(map, by = c("gaul_2_name" = "gaul2_name")) |>
    dplyr::group_by(.data$gaul_2_name, .data$date) |>
    dplyr::summarise(
      gaul_1_name = dplyr::first(.data$gaul1_name),
      mean_cpue = stats::median(.data$mean_cpue_day, na.rm = TRUE),
      mean_rpue = stats::median(.data$mean_rpue_day, na.rm = TRUE),
      mean_price_kg = stats::median(.data$mean_price_kg, na.rm = TRUE),
      .groups = "drop"
    ) |>
    dplyr::distinct() |>
    dplyr::mutate(
      date = format(.data$date, "%Y-%m-%dT%H:%M:%SZ"),
      country = conf$country
    ) |>
    dplyr::select(
      "country",
      gaul1_name = "gaul_1_name",
      "gaul_2_name",
      "date",
      "mean_cpue",
      "mean_rpue",
      "mean_price_kg"
    )

  upload_parquet_to_cloud(
    data = region_monthly_summaries,
    prefix = paste0(conf$country, "_monthly_summaries_map"),
    provider = conf$storage$google$key,
    options = conf$storage$google$options_coasts
  )

  logger::log_info("Downloading aggregated catch data from cloud storage...")
  aggregated_filename <- cloud_object_name(
    prefix = conf$surveys$aggregated$file_prefix,
    provider = conf$storage$google$key,
    extension = "rds",
    options = conf$storage$google$options
  )

  download_cloud_file(
    name = aggregated_filename,
    provider = conf$storage$google$key,
    options = conf$storage$google$options
  )

  aggregated_data <- readr::read_rds(aggregated_filename)

  monthly_aggregated <-
    aggregated_data$district_totals |>
    dplyr::mutate(estimated_catch_tn = .data$estimated_total_catch_kg / 1000) |>
    dplyr::select(
      "gaul_2_name",
      "date" = "date_month",
      "estimated_fishing_trips" = "estimated_total_trips",
      "estimated_catch_tn",
      "estimated_revenue" = "estimated_total_revenue",
      "sampling_rate"
    )
  if (!is.null(aggregated_data$fao)) {
    monthly_aggregated <- dplyr::full_join(
      monthly_aggregated,
      fao_portal_metrics(aggregated_data$fao),
      by = c("gaul_2_name", "date")
    )
  }

  # The ARTFISH errors go to the API only: the dashboard collections keep the
  # metrics they had.
  dashboard_aggregated <- dplyr::select(
    monthly_aggregated,
    -dplyr::starts_with("relative_error_")
  )

  # Transform monthly summaries to long format for portal
  monthly_summaries <-
    data_summaries$monthly_summaries |>
    dplyr::left_join(dashboard_aggregated, by = c("gaul_2_name", "date")) |>
    dplyr::relocate(
      "estimated_fishing_trips",
      .after = "date"
    ) |>
    dplyr::select(-c("mean_cpue_day", "mean_rpue_day")) |> # Drop map-specific metrics
    tidyr::pivot_longer(
      -c("date", "gaul_2_name"),
      names_to = "metric",
      values_to = "value"
    )

  districts_summaries <-
    data_summaries$districts_summaries |>
    # The dashboard keys districts by name; the codes are for the API.
    dplyr::select(-dplyr::any_of(c("gaul_1_code", "gaul_1_name", "gaul_2_code"))) |>
    dplyr::full_join(dashboard_aggregated, by = c("gaul_2_name", "date")) |>
    dplyr::select(dplyr::where(~ !all(is.na(.)))) |>
    tidyr::pivot_longer(
      -c("date", "gaul_2_name"),
      names_to = "indicator",
      values_to = "value"
    )

  # Filter out NAs
  taxa_summaries_filtered <-
    data_summaries$taxa_summaries |>
    dplyr::filter(!is.na(.data$value))
  if (!is.null(aggregated_data$fao_species)) {
    taxa_summaries_filtered <- dplyr::bind_rows(
      taxa_summaries_filtered,
      fao_portal_taxa(aggregated_data$fao_species, data_summaries$taxa_traits)
    )
  }

  # Dataframes to upload
  dataframes_to_upload <- list(
    monthly_summaries = monthly_summaries,
    taxa_summaries = taxa_summaries_filtered,
    districts_summaries = districts_summaries,
    gear_summaries = data_summaries$gear_summaries,
    grid_summaries = data_summaries$grid_summaries,
    taxa_traits = data_summaries$taxa_traits,
    length_summaries = data_summaries$length_summaries,
    gear_taxa_summaries = data_summaries$gear_taxa_summaries,
    habitat_summaries = data_summaries$habitat_summaries,
    habitat_taxa_summaries = data_summaries$habitat_taxa_summaries
  )

  # Collection names. The newer tables fall back to their own name, so a
  # pipeline whose config predates them still publishes them.
  collections <- conf$storage$mongodb$databases$dashboard$collections
  collection_names <- list(
    monthly_summaries = collections$monthly_summaries,
    taxa_summaries = collections$taxa_summaries,
    districts_summaries = collections$districts_summaries,
    gear_summaries = collections$gear_summaries,
    grid_summaries = collections$grid_summaries,
    taxa_traits = collections$taxa_traits %||% "taxa_traits",
    length_summaries = collections$length_summaries %||% "length_summaries",
    gear_taxa_summaries = collections$gear_taxa_summaries %||% "gear_taxa_summaries",
    habitat_summaries = collections$habitat_summaries %||% "habitat_summaries",
    habitat_taxa_summaries = collections$habitat_taxa_summaries %||%
      "habitat_taxa_summaries"
  )

  # Iterate over the dataframes and upload them
  purrr::walk2(
    .x = dataframes_to_upload,
    .y = collection_names,
    .f = ~ {
      logger::log_info(paste("Uploading", .y, "data to MongoDB"))
      mdb_collection_push(
        data = .x,
        connection_string = conf$storage$mongodb$connection_strings$main,
        collection_name = .y,
        db_name = conf$storage$mongodb$databases$dashboard$database_name
      )
    }
  )

  # Skipped where the pipeline writes its own, so a failure there leaves the
  # API's last good file rather than rows keyed by the dashboard's districts.
  if (isTRUE(conf$api$own_district_months)) {
    return(invisible(NULL))
  }

  # The API's district-months, in the API bucket beside the country's trips
  # (`<country>/aggregated/` next to `<country>/validated/`). Written last, so
  # a failure here leaves the dashboard updated.
  district_months <- api_district_months(
    data_summaries$districts_summaries,
    monthly_aggregated,
    conf$country
  )
  filename <- add_version("district-months", extension = "parquet")
  arrow::write_parquet(
    district_months,
    sink = filename,
    compression = "lz4",
    compression_level = 12
  )
  cloud_name <- file.path(
    dirname(conf$api$trips$validated$cloud_path),
    "aggregated",
    filename
  )
  logger::log_info("Uploading {cloud_name} to the API bucket")
  upload_cloud_file(
    file = filename,
    provider = conf$storage$google$key,
    options = resolve_storage_opts(conf, "api", error_if_missing = TRUE),
    name = cloud_name
  )
  file.remove(filename)
}

#' The API's district-months
#'
#' One row per district (by GAUL code) and month, for the peskas-api
#' `/data/district-months` endpoint: the dashboard's district figures under the
#' API's names, then both methods' estimates for the whole fleet. Months a
#' district recorded nothing in are kept, with `n_submissions` 0, so gaps in
#' data collection show. Landings with no district are left out. A country
#' without the FAO ARTFISH method keeps its columns, empty, so every country
#' has the same 23.
#'
#' @param districts_summaries The `districts_summaries` table of
#'   [summarize_data()].
#' @param aggregated The estimates per `gaul_2_name` and `date` that
#'   [export_portal()] joins to the dashboard summaries.
#' @param country The country as the API names it (`conf$country`).
#' @return One row per district and month; the peskas-api field descriptions
#'   (`/metadata/district-months`) say what each column means.
#' @keywords internal
api_district_months <- function(districts_summaries, aggregated, country) {
  fao <- c(
    "estimated_fishing_trips_fao",
    "estimated_catch_tn_fao",
    "estimated_revenue_fao",
    "relative_error_catch_fao",
    "relative_error_revenue_fao"
  )
  aggregated[setdiff(fao, names(aggregated))] <- NA_real_

  districts_summaries |>
    dplyr::filter(!is.na(.data$gaul_2_code)) |>
    dplyr::left_join(
      aggregated,
      by = c("gaul_2_name", "date"),
      relationship = "many-to-one"
    ) |>
    dplyr::mutate(
      # A mean over no values is NaN; the API reads it as empty.
      dplyr::across(dplyr::where(is.numeric), ~ replace(.x, is.nan(.x), NA)),
      country = .env$country,
      month = as.Date(.data$date),
      n_submissions = dplyr::coalesce(.data$n_submissions, 0L)
    ) |>
    dplyr::select(
      "country",
      "month",
      "gaul_1_code",
      "gaul_1_name",
      "gaul_2_code",
      "gaul_2_name",
      "n_submissions",
      mean_n_fishers = "n_fishers",
      mean_trip_duration_hrs = "trip_duration_hrs",
      "mean_catch_kg",
      "mean_catch_price",
      "mean_price_kg",
      "mean_cpue",
      "mean_rpue",
      "estimated_fishing_trips",
      "estimated_catch_tn",
      "estimated_revenue",
      "sampling_rate",
      dplyr::all_of(fao)
    ) |>
    dplyr::arrange(.data$gaul_2_code, .data$month)
}


#' Export Spatial Pipeline Outputs as Web-Ready JSON / GeoJSON
#'
#' @description
#' Reads the pre-computed H3 effort grid and CPUE Parquet files from cloud
#' storage, derives fishing grounds, and uploads web-ready files that can be
#' fetched directly by a Next.js / DeckGL application.
#'
#' Versioned files are produced (following the package's `add_version()`
#' convention, i.e. `prefix__YYYYMMDDHHMMSS_<sha7>__extension`):
#' - `pds-h3-effort-r{h3_res}__*__json`: all-fleet JSON array for
#'   `H3HexagonLayer` (one row per `h3_index` × `year`)
#' - `pds-h3-effort-gear-r{h3_res}__*__json`: same metrics broken down by
#'   `gear` and `country` (one row per `h3_index` × `year` × `gear` × `country`);
#'   only emitted when the effort grid carries the `gear`/`country` columns
#' - `pds-cpue-r{h3_res}__*__json`: JSON array for `H3HexagonLayer`
#' - `pds-fishing-grounds__*__geojson`: GeoJSON `FeatureCollection` for `GeoJsonLayer`
#'
#' @details
#' Files follow the same versioning convention as other pipeline outputs
#' (`add_version()`). The consuming Next.js app uses `cloud_object_name()` or an
#' equivalent GCS listing + timestamp sort to discover the latest version.
#'
#' Schema for each file:
#' - **Effort JSON** (per H3 cell × year):
#'   `[{h3_index, year, fishing_hours, unique_trips, n_active_days,
#'   avg_fidelity, constancy, avg_hours_per_day, avg_visits_per_day,
#'   hours_per_trip}]`
#' - **Effort-by-gear JSON** (per H3 cell × year × gear × country): the effort
#'   schema with `gear` and `country` inserted after `year`.
#' - **CPUE JSON**: `[{h3_index, country, species, cpue, n_trips, lon, lat}]`
#' - **Fishing grounds GeoJSON** (same metrics, plus ground-specific; `country`
#'   is included when the effort grid carries it):
#'   `{ground_id, country, area_km2, n_cells, fishing_hours, unique_trips, n_active_days,
#'   avg_fidelity, constancy, avg_hours_per_day, avg_visits_per_day,
#'   hours_per_trip, fishing_hours_per_km2, unique_trips_per_km2,
#'   hours_per_day_per_km2}`
#'
#' When the effort grid carries `country`, the same cells and grounds also go
#' to the coasts portal MongoDB database for the country dashboards, which
#' filter them by `country`:
#' - `pds_effort`: one document per `h3_index` × `country`, all years pooled,
#'   `{h3_index, country, fishing_hours, unique_trips, n_active_days,
#'   avg_hours_per_day, lng, lat}` (`lng`/`lat` is the cell centre)
#' - `pds_fishing_grounds`: the fishing grounds GeoJSON, one document per ground
#'
#' @param h3_res Integer. H3 resolution of the effort grid to export.
#'   Default is `9L`.
#' @param min_trips_grounds Integer. Minimum unique trips per H3 cell to
#'   include in fishing grounds derivation and in `pds_effort`. Default is `3L`.
#' @param log_threshold Logging threshold. Default is `logger::DEBUG`.
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`.
#'
#' @return Invisibly `NULL`. Uploads the web-ready files described above to GCS
#'   and MongoDB as a side effect.
#'
#' @seealso [aggregate_pds_effort()], [model_cpue()], [derive_fishing_grounds()]
#'
#' @keywords workflow export
#' @export
export_pds_spatial <- function(
  h3_res = 9L,
  min_trips_grounds = 3L,
  log_threshold = logger::DEBUG,
  package = "coasts"
) {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)
  coasts_opts <- resolve_storage_opts(conf, "coasts")
  cloud_storage_authenticate(conf$storage$google$key, coasts_opts)

  logger::log_info("=== Web spatial export | H3 res = {h3_res} ===")

  # -- Effort grid ---------------------------------------------------------------
  grid_prefix <- paste0(conf$pds$pds_tracks_h3_grid$file_prefix, "_r", h3_res)
  logger::log_info("Loading effort grid ({grid_prefix}) ...")
  effort <- tryCatch(
    download_parquet_from_cloud(
      prefix = grid_prefix,
      provider = conf$storage$google$key,
      options = coasts_opts
    ),
    error = function(e) {
      logger::log_warn(
        "Effort grid not found -- skipping export ({conditionMessage(e)})"
      )
      NULL
    }
  )
  if (is.null(effort)) {
    return(invisible(NULL))
  }
  logger::log_info(
    "Effort grid: {nrow(effort)} rows |",
    " {dplyr::n_distinct(effort$h3_index)} cells"
  )

  # The stored grid is partitioned by gear/country (several rows per
  # (h3_index, year)). `effort_all` collapses those dimensions back to one row
  # per (h3_index, year) for the historical all-fleet export; the raw grid is
  # kept for the per-gear/country export below. No-op on older grids that
  # predate the gear/country columns.
  has_gear <- all(c("gear", "country") %in% names(effort))
  effort_all <- if (has_gear) {
    logger::log_info("Collapsing effort grid over gear/country ...")
    effort |>
      dplyr::group_by(.data$h3_index, .data$year) |>
      dplyr::summarise(
        fishing_hours = sum(.data$fishing_hours),
        unique_trips = sum(.data$unique_trips),
        active_dates = list(sort(unique(do.call(c, .data$active_dates)))),
        avg_fidelity_sum = sum(.data$avg_fidelity_sum, na.rm = TRUE),
        n_trips_for_fidelity = sum(.data$n_trips_for_fidelity, na.rm = TRUE),
        fishing_pings = sum(.data$fishing_pings),
        .groups = "drop"
      ) |>
      dplyr::mutate(
        n_active_days = lengths(.data$active_dates),
        first_active_date = as.Date(purrr::map_dbl(
          .data$active_dates,
          \(d) if (length(d) > 0) as.numeric(min(d)) else NA_real_
        )),
        last_active_date = as.Date(purrr::map_dbl(
          .data$active_dates,
          \(d) if (length(d) > 0) as.numeric(max(d)) else NA_real_
        ))
      )
  } else {
    effort
  }

  # Bounds of the study period, inferred from the stored date range. Cell rows
  # are per year, so `constancy` divides by the days of *that* year inside these
  # bounds; the ground export collapses years first and uses the whole span.
  has_dates <- all(
    c("first_active_date", "last_active_date") %in% names(effort_all)
  ) &&
    !all(is.na(effort_all$first_active_date))

  study_start <- if (has_dates) {
    min(effort_all$first_active_date, na.rm = TRUE)
  } else {
    as.Date(paste0(min(effort_all$year), "-01-01"))
  }
  study_end <- if (has_dates) {
    max(effort_all$last_active_date, na.rm = TRUE)
  } else {
    as.Date(paste0(max(effort_all$year), "-12-31"))
  }
  logger::log_info(
    "Study period inferred: {as.character(study_start)} to {as.character(study_end)}",
    " ({as.numeric(study_end - study_start) + 1} days)"
  )

  # -- All-fleet effort JSON (unchanged historical shape: one row per cell/year)
  effort_export <- effort_all |>
    add_cell_effort_metrics(study_start, study_end) |>
    dplyr::select(
      "h3_index",
      "year",
      "fishing_hours",
      "unique_trips",
      "n_active_days",
      "avg_fidelity",
      "constancy",
      "avg_hours_per_day",
      "avg_visits_per_day",
      "hours_per_trip"
    )

  effort_prefix <- paste0(conf$pds$portal$effort$file_prefix, h3_res)
  effort_filename <- add_version(effort_prefix, extension = "json")
  on.exit(
    if (file.exists(effort_filename)) file.remove(effort_filename),
    add = TRUE
  )
  writeLines(
    jsonlite::toJSON(effort_export, auto_unbox = TRUE),
    effort_filename
  )
  upload_cloud_file(
    file = effort_filename,
    provider = conf$storage$google$key,
    options = coasts_opts
  )
  logger::log_info("Uploaded: {basename(effort_filename)}")

  # -- Per-gear / per-country effort JSON (new; powers the future dashboard
  # filter). Identical per-cell metrics, but one row per
  # (h3_index, year, gear, country). Skipped on older grids without the columns.
  if (has_gear) {
    effort_gear_export <- effort |>
      add_cell_effort_metrics(study_start, study_end) |>
      dplyr::select(
        "h3_index",
        "year",
        "gear",
        "country",
        "fishing_hours",
        "unique_trips",
        "n_active_days",
        "avg_fidelity",
        "constancy",
        "avg_hours_per_day",
        "avg_visits_per_day",
        "hours_per_trip"
      )

    effort_gear_prefix <- paste0(
      conf$pds$portal$effort_gear$file_prefix,
      h3_res
    )
    effort_gear_filename <- add_version(effort_gear_prefix, extension = "json")
    on.exit(
      if (file.exists(effort_gear_filename)) file.remove(effort_gear_filename),
      add = TRUE
    )
    writeLines(
      jsonlite::toJSON(effort_gear_export, auto_unbox = TRUE),
      effort_gear_filename
    )
    upload_cloud_file(
      file = effort_gear_filename,
      provider = conf$storage$google$key,
      options = coasts_opts
    )
    logger::log_info("Uploaded: {basename(effort_gear_filename)}")

    # Country dashboards: all years pooled per country, ratio recomputed from
    # the totals as in the coasts portal's "all years" view.
    effort_country <- effort |>
      dplyr::summarise(
        fishing_hours = sum(.data$fishing_hours),
        unique_trips = sum(.data$unique_trips),
        n_active_days = dplyr::n_distinct(do.call(c, .data$active_dates)),
        .by = c("h3_index", "country")
      ) |>
      dplyr::filter(.data$unique_trips >= min_trips_grounds) |>
      dplyr::mutate(
        avg_hours_per_day = .data$fishing_hours / .data$n_active_days
      )
    centres <- sf::st_coordinates(
      h3jsr::cell_to_point(effort_country$h3_index, simple = TRUE)
    )
    effort_country$lng <- centres[, "X"]
    effort_country$lat <- centres[, "Y"]
    mdb_collection_push(
      data = effort_country,
      connection_string = conf$storage$mongodb$coasts_portal$connection_string,
      collection_name = conf$storage$mongodb$coasts_portal$collection$pds_effort,
      db_name = conf$storage$mongodb$coasts_portal$database_name
    )
    logger::log_info("Pushed {nrow(effort_country)} country effort cells")
  }

  # -- CPUE ----------------------------------------------------------------------
  cpue_prefix <- paste0(conf$pds$pds_cpue$file_prefix, "_r", h3_res)
  cpue <- tryCatch(
    {
      logger::log_info("Loading CPUE ({cpue_prefix}) ...")
      download_parquet_from_cloud(
        prefix = cpue_prefix,
        provider = conf$storage$google$key,
        options = coasts_opts
      )
    },
    error = function(e) {
      logger::log_warn(
        "CPUE file not found -- skipping ({conditionMessage(e)})"
      )
      NULL
    }
  )

  if (!is.null(cpue)) {
    logger::log_info("CPUE: {nrow(cpue)} rows")
    cpue_filename <- add_version(
      paste0(conf$pds$portal$cpue$file_prefix, h3_res),
      extension = "json"
    )
    on.exit(
      if (file.exists(cpue_filename)) file.remove(cpue_filename),
      add = TRUE
    )
    writeLines(
      jsonlite::toJSON(cpue, auto_unbox = TRUE, digits = 6),
      cpue_filename
    )
    upload_cloud_file(
      file = cpue_filename,
      provider = conf$storage$google$key,
      options = coasts_opts
    )
    logger::log_info("Uploaded: {basename(cpue_filename)}")
  }

  # -- Fishing grounds (GeoJSON) -------------------------------------------------
  logger::log_info(
    "Deriving fishing grounds (min_trips = {min_trips_grounds}) ..."
  )
  grounds <- derive_fishing_grounds(effort_all, min_trips = min_trips_grounds)

  if (!is.null(grounds)) {
    logger::log_info("Fishing grounds: {nrow(grounds)} polygons")

    # Tag each ground with its country. WIO countries are spatially disjoint, so
    # every contiguous ground sits inside exactly one of them: join cell
    # centroids (which carry country) to the ground polygons and take the
    # dominant country per ground. Geometry/metrics/thresholds are untouched --
    # this only appends a `country` attribute. No-op on grids without `country`.
    if ("country" %in% names(effort)) {
      cell_country <- dplyr::distinct(effort, .data$h3_index, .data$country)
      cell_pts <- sf::st_sf(
        cell_country["country"],
        geometry = h3jsr::cell_to_point(cell_country$h3_index, simple = TRUE),
        crs = 4326
      )
      ground_country <- sf::st_join(
        cell_pts,
        grounds["ground_id"],
        join = sf::st_within
      ) |>
        sf::st_drop_geometry() |>
        dplyr::filter(!is.na(.data$ground_id)) |>
        dplyr::count(.data$ground_id, .data$country) |>
        dplyr::slice_max(.data$n, by = "ground_id", with_ties = FALSE) |>
        dplyr::select("ground_id", "country")
      grounds <- dplyr::left_join(grounds, ground_country, by = "ground_id")
    }

    # Explicit column selection mirrors the cell-level export: same informative
    # metrics, plus ground-specific ones (area, n_cells, per-km² densities).
    grounds_export <- dplyr::select(
      grounds,
      "ground_id",
      dplyr::any_of("country"),
      "area_km2",
      "fishing_hours",
      "unique_trips",
      "n_active_days",
      "avg_fidelity",
      "constancy",
      "avg_hours_per_day",
      "avg_visits_per_day",
      "hours_per_trip",
      "fishing_hours_per_km2",
      "unique_trips_per_km2",
      "hours_per_day_per_km2",
      "geometry"
    )

    grounds_filename <- add_version(
      conf$pds$portal$fishing_grounds$file_prefix,
      extension = "geojson"
    )
    on.exit(
      if (file.exists(grounds_filename)) file.remove(grounds_filename),
      add = TRUE
    )
    writeLines(geojsonsf::sf_geojson(grounds_export), grounds_filename)
    upload_cloud_file(
      file = grounds_filename,
      provider = conf$storage$google$key,
      options = coasts_opts
    )
    logger::log_info("Uploaded: {basename(grounds_filename)}")

    if (has_gear) {
      mdb_collection_push(
        data = grounds_export,
        connection_string = conf$storage$mongodb$coasts_portal$connection_string,
        collection_name = conf$storage$mongodb$coasts_portal$collection$pds_fishing_grounds,
        db_name = conf$storage$mongodb$coasts_portal$database_name,
        geo = TRUE
      )
    }
  } else {
    logger::log_warn(
      "No fishing grounds passed min_trips = {min_trips_grounds}",
      " -- skipping GeoJSON upload."
    )
  }

  logger::log_info("=== Web spatial export complete ===")
  invisible(NULL)
}


#' Derive Informative Per-Cell Effort Metrics
#'
#' @description
#' Adds the normalised, dashboard-facing effort metrics (`avg_fidelity`,
#' `constancy`, `avg_hours_per_day`, `avg_visits_per_day`, `hours_per_trip`) to
#' an H3 effort table. Shared by the all-fleet and per-gear/country exports in
#' [export_pds_spatial()] so both use identical formulas.
#'
#' `constancy` is the share of the available days on which the cell was fished.
#' Rows are per `(cell, year)`, so the denominator is the days of that row's
#' year that fall inside the study period -- not the length of the whole series,
#' which would compare one year's activity against three years of calendar and
#' put every value in the third decimal. A cell fished every available day of
#' its year scores 1, and years are comparable with each other: the first and
#' last years of the series are measured against the part of them the study
#' actually covers.
#'
#' @param df A data frame with the raw effort columns `year`, `fishing_hours`,
#'   `unique_trips`, `n_active_days`, `avg_fidelity_sum`, and
#'   `n_trips_for_fidelity`.
#' @param study_start,study_end Dates bounding the study period. Each year's
#'   `constancy` denominator is clipped to them.
#'
#' @return `df` with the five metric columns appended.
#'
#' @keywords internal
add_cell_effort_metrics <- function(df, study_start, study_end) {
  df |>
    dplyr::mutate(
      year_days = as.numeric(
        pmin(as.Date(paste0(.data$year, "-12-31")), study_end) -
          pmax(as.Date(paste0(.data$year, "-01-01")), study_start)
      ) +
        1,
      avg_fidelity = dplyr::if_else(
        .data$n_trips_for_fidelity > 0,
        .data$avg_fidelity_sum / .data$n_trips_for_fidelity,
        NA_real_
      ),
      constancy = dplyr::if_else(
        .data$year_days > 0,
        .data$n_active_days / .data$year_days,
        NA_real_
      ),
      avg_hours_per_day = dplyr::if_else(
        .data$n_active_days > 0,
        .data$fishing_hours / .data$n_active_days,
        NA_real_
      ),
      avg_visits_per_day = dplyr::if_else(
        .data$n_active_days > 0,
        .data$unique_trips / .data$n_active_days,
        NA_real_
      ),
      hours_per_trip = dplyr::if_else(
        .data$unique_trips > 0,
        .data$fishing_hours / .data$unique_trips,
        NA_real_
      )
    ) |>
    dplyr::select(-"year_days")
}


#' Export Per-Country Gear-Specific Effort as Zipped Shapefiles
#'
#' @description
#' Builds, for each country, an all-time H3 fishing-effort layer broken down by
#' gear class, plus the country's fishing grounds, and uploads them to cloud
#' storage as a zipped ESRI Shapefile bundle (the shapefile sets plus a
#' plain-text data dictionary). Intended for partners who consume GIS files
#' rather than the web JSON exports from [export_pds_spatial()].
#'
#' @details
#' Reads the gear/country-partitioned H3 effort grid
#' (`predicted-pds-h3_grid_r{h3_res}`) produced by [aggregate_pds_effort()].
#' For each country it:
#' 1. Collapses the per-year rows to one row per `(h3_index, gear)`, summing
#'    `fishing_hours` and `unique_trips` and taking the **union** of
#'    `active_dates` for an exact active-day count (so `hrs_day` is correct
#'    across years), and drops rows with fewer than `min_trips` trips.
#' 2. Attaches H3 hexagon polygons via [create_spatial_grid()].
#' 3. Renames columns to <=10-character names (the ESRI Shapefile DBF limit).
#' 4. Adds the country's grounds from the latest `pds-fishing-grounds` GeoJSON
#'    written by [export_pds_spatial()], when there is one.
#' 5. Writes the shapefile sets and a `README.txt` data dictionary, zips them,
#'    uploads a versioned `.zip` to the coasts bucket, and the same zip to the
#'    public bucket (`storage.google.options_public`) as
#'    `pds-spatial/{code}/{country}_pds_spatial.zip`, a link that never
#'    changes. `{code}` is an HMAC of the country with the secret
#'    `pds.portal.spatial_zip.link_key`, so one country's link does not reveal
#'    another's; without the key nothing is made public.
#'
#' Shapefile fields: `h3_id`, `gear_class`, `fish_hrs` (total fishing hours),
#' `trips` (unique trips), `n_days` (active days), `hrs_day` (fishing hours per
#' active day).
#'
#' @param h3_res Integer. H3 resolution of the effort grid to export.
#'   Default `9L`.
#' @param min_trips Integer. Minimum trips per cell and gear for a row to be
#'   exported, so that no single boat can be singled out. Default `3L`, the
#'   threshold of the fishing grounds.
#' @param countries Optional character vector of country names to export. When
#'   `NULL` (default) every country present in the grid is exported, except the
#'   `"unknown"` bucket (trips with no device metadata).
#' @param log_threshold Logging threshold. Default `logger::DEBUG`.
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`.
#'
#' @return Invisibly, a character vector of the versioned `.zip` object names
#'   (or `NULL` if the grid was unavailable or lacked the gear/country columns).
#'
#' @seealso [aggregate_pds_effort()], [export_pds_spatial()],
#'   [create_spatial_grid()]
#'
#' @keywords workflow export
#' @export
export_effort_gear_shapefiles <- function(
  h3_res = 9L,
  min_trips = 3L,
  countries = NULL,
  log_threshold = logger::DEBUG,
  package = "coasts"
) {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)
  coasts_opts <- resolve_storage_opts(conf, "coasts")
  cloud_storage_authenticate(conf$storage$google$key, coasts_opts)

  grid_prefix <- paste0(conf$pds$pds_tracks_h3_grid$file_prefix, "_r", h3_res)
  logger::log_info("Loading effort grid ({grid_prefix}) ...")
  effort <- tryCatch(
    download_parquet_from_cloud(
      prefix = grid_prefix,
      provider = conf$storage$google$key,
      options = coasts_opts
    ),
    error = function(e) {
      logger::log_warn(
        "Effort grid not found -- skipping ({conditionMessage(e)})"
      )
      NULL
    }
  )
  if (is.null(effort)) {
    return(invisible(NULL))
  }

  if (!all(c("gear", "country", "active_dates") %in% names(effort))) {
    logger::log_warn(
      "Grid lacks gear/country/active_dates columns -- nothing to export"
    )
    return(invisible(NULL))
  }

  # Countries to export (drop the "unknown" bucket of metadata-less trips).
  if (is.null(countries)) {
    countries <- effort |>
      dplyr::distinct(.data$country) |>
      dplyr::pull(.data$country) |>
      setdiff("unknown")
  }
  countries <- countries[!is.na(countries)]

  if (length(countries) == 0) {
    logger::log_warn("No countries to export")
    return(invisible(NULL))
  }
  logger::log_info(
    "Exporting gear shapefiles for: {paste(countries, collapse = ', ')}"
  )

  public_opts <- resolve_storage_opts(conf, "public", error_if_missing = TRUE)
  link_key <- conf$pds$portal$spatial_zip$link_key
  if (!nzchar(link_key %||% "")) {
    logger::log_warn("No link key set -- skipping the public zips")
  }

  grounds <- tryCatch(
    {
      grounds_file <- cloud_object_name(
        prefix = conf$pds$portal$fishing_grounds$file_prefix,
        extension = "geojson",
        provider = conf$storage$google$key,
        options = coasts_opts
      )
      download_cloud_file(
        name = grounds_file,
        provider = conf$storage$google$key,
        options = coasts_opts,
        file = file.path(tempdir(), basename(grounds_file))
      ) |>
        sf::read_sf()
    },
    error = function(e) {
      logger::log_warn(
        "Fishing grounds not found -- zips will hold effort only ({conditionMessage(e)})"
      )
      NULL
    }
  )

  uploaded <- character(0)

  for (this_country in countries) {
    df <- dplyr::filter(effort, .data$country == this_country)
    if (nrow(df) == 0) {
      logger::log_warn("No rows for {this_country} -- skipping")
      next
    }

    # Collapse years to one row per (h3_index, gear). active_dates is unioned
    # (not summed) so the active-day count -- and therefore hrs_day -- is exact
    # across years.
    by_cell <- df |>
      dplyr::summarise(
        .by = c("h3_index", "gear"),
        fishing_hours = sum(.data$fishing_hours, na.rm = TRUE),
        unique_trips = sum(.data$unique_trips, na.rm = TRUE),
        n_active_days = length(unique(do.call(c, .data$active_dates)))
      ) |>
      dplyr::filter(.data$unique_trips >= min_trips) |>
      dplyr::mutate(
        avg_hours_per_day = dplyr::if_else(
          .data$n_active_days > 0,
          .data$fishing_hours / .data$n_active_days,
          NA_real_
        )
      )

    # Polygonize, then shorten names to the ESRI Shapefile 10-char DBF limit.
    sf_obj <- by_cell |>
      create_spatial_grid() |>
      dplyr::rename(
        h3_id = "h3_index",
        gear_class = "gear",
        fish_hrs = "fishing_hours",
        trips = "unique_trips",
        n_days = "n_active_days",
        hrs_day = "avg_hours_per_day"
      )

    # --- Write shapefile set + data dictionary into an isolated temp dir ---
    slug <- gsub("[^a-z0-9]+", "_", tolower(this_country))
    layer <- paste0(slug, "_effort_gear_h3res", h3_res)
    work_dir <- file.path(tempdir(), layer)
    unlink(work_dir, recursive = TRUE)
    dir.create(work_dir, showWarnings = FALSE, recursive = TRUE)

    sf::st_write(
      sf_obj,
      dsn = file.path(work_dir, paste0(layer, ".shp")),
      delete_dsn = TRUE,
      quiet = TRUE
    )

    country_grounds <- if (!is.null(grounds) && "country" %in% names(grounds)) {
      dplyr::filter(grounds, .data$country == this_country)
    }
    has_grounds <- !is.null(country_grounds) && nrow(country_grounds) > 0
    if (has_grounds) {
      country_grounds |>
        dplyr::select(
          "ground_id",
          "area_km2",
          fish_hrs = "fishing_hours",
          trips = "unique_trips",
          n_days = "n_active_days",
          fidelity = "avg_fidelity",
          "constancy",
          hrs_day = "avg_hours_per_day",
          visits_day = "avg_visits_per_day",
          hrs_trip = "hours_per_trip",
          hrs_km2 = "fishing_hours_per_km2",
          trips_km2 = "unique_trips_per_km2",
          hrsday_km2 = "hours_per_day_per_km2"
        ) |>
        sf::st_write(
          dsn = file.path(work_dir, paste0(slug, "_fishing_grounds.shp")),
          delete_dsn = TRUE,
          quiet = TRUE
        )
    }

    yr <- range(df$year, na.rm = TRUE)
    cell_m2 <- tryCatch(
      as.numeric(mean(sf::st_area(sf_obj))),
      error = function(e) NA_real_
    )
    geom_line <- if (is.finite(cell_m2)) {
      sprintf(
        "Geometry: H3 resolution-%d hexagons (~%.4f km2 / ~%.2f ha per cell), WGS84",
        h3_res,
        cell_m2 / 1e6,
        cell_m2 / 1e4
      )
    } else {
      sprintf("Geometry: H3 resolution-%d hexagons, WGS84", h3_res)
    }
    writeLines(
      c(
        paste0(layer, " - field descriptions"),
        geom_line,
        sprintf(
          "Country: %s. Values aggregated across %d-%d.",
          this_country,
          yr[1],
          yr[2]
        ),
        "",
        sprintf("h3_id     : H3 cell index (resolution %d)", h3_res),
        "gear_class: gear class",
        "fish_hrs  : total fishing hours (sum across years)",
        "trips     : unique trips (sum across years)",
        "n_days    : active days (distinct calendar days, union across years)",
        "hrs_day   : fishing hours per active day (fish_hrs / n_days)",
        sprintf(
          "Rows with fewer than %d trips are left out, so that no single boat can be singled out.",
          min_trips
        ),
        if (has_grounds) {
          c(
            "",
            paste0(slug, "_fishing_grounds - field descriptions"),
            "Geometry: polygons of neighbouring hexagons fished on regular trips, WGS84",
            "",
            "ground_id : ground identifier, as on the Peskas Coasts map",
            "area_km2  : area in km2",
            "fish_hrs  : total fishing hours",
            "trips     : unique trips",
            "n_days    : active days (distinct calendar days fished anywhere in the ground)",
            "fidelity  : mean share of a visiting trip's fishing time spent in a cell (0-1)",
            "constancy : mean share of study days a cell was fished (0-1)",
            "hrs_day   : mean fishing hours per active day of its cells",
            "visits_day: mean trips per active day of its cells",
            "hrs_trip  : mean fishing hours per trip of its cells",
            "hrs_km2   : fishing hours per km2",
            "trips_km2 : trips per km2",
            "hrsday_km2: hrs_day per km2"
          )
        }
      ),
      file.path(work_dir, "README.txt")
    )

    # --- Zip the bundle (flat, no directory entries) and upload it ---
    zip_name <- add_version(layer, extension = "zip")
    zip_path <- file.path(tempdir(), zip_name)
    if (file.exists(zip_path)) {
      file.remove(zip_path)
    }
    utils::zip(
      zipfile = zip_path,
      files = list.files(work_dir, full.names = TRUE),
      flags = "-j9X"
    )

    upload_cloud_file(
      file = zip_path,
      provider = conf$storage$google$key,
      options = coasts_opts,
      name = zip_name
    )
    logger::log_info("Uploaded: {zip_name}")
    uploaded <- c(uploaded, zip_name)

    if (nzchar(link_key %||% "")) {
      code <- substr(as.character(openssl::sha256(slug, key = link_key)), 1, 32)
      upload_cloud_file(
        file = zip_path,
        provider = conf$storage$google$key,
        options = public_opts,
        name = paste0("pds-spatial/", code, "/", slug, "_pds_spatial.zip")
      )
      # The link itself stays out of the logs: they are public on GitHub.
      logger::log_info("Uploaded the public zip for {this_country}")
    }

    unlink(work_dir, recursive = TRUE)
    file.remove(zip_path)
  }

  logger::log_success(
    "Gear shapefiles exported for {length(uploaded)} country(ies)"
  )
  invisible(uploaded)
}


#' Export Fishing Frame Gear Composition as Web-Ready JSON
#'
#' @description
#' Reads the airtable assets snapshot from cloud storage, derives a
#' country / region / gear summary of male and female fishers, and uploads
#' the result as a versioned JSON file for portal consumption.
#'
#' @details
#' The census is the snapshot's `frame_units` table. The output JSON has one
#' record per `(country, gaul1_name, gaul2_name, gear_name)` combination with
#' `fishers_male`, `fishers_female` and `n_boats` totals; foot fishers count as
#' fishers but not as boats. Mozambique's census has no gear, so it has one
#' record per district without `gear_name`. Timor-Leste's census counts boats
#' only, so it is left out.
#' Files follow the package's `add_version()` convention
#' (`prefix__YYYYMMDDHHMMSS_<sha7>__extension`).
#'
#' @param log_threshold Logging threshold. Default is `logger::DEBUG`.
#' @param package Name of the package whose `inst/conf.yml` to read. Defaults
#'   to `"coasts"`. Pass your own package name when calling from a downstream
#'   package with a compatible configuration.
#'
#' @return Invisibly `NULL`. Uploads one JSON file to GCS as a side effect.
#'
#' @seealso [resolve_storage_opts()], [upload_cloud_file()], [add_version()]
#'
#' @keywords workflow export
#' @export
export_frame_data <- function(
  log_threshold = logger::DEBUG,
  package = "coasts"
) {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)
  coasts_opts <- resolve_storage_opts(conf, "coasts")

  logger::log_info("Loading airtable assets snapshot ...")
  frame <- conf$metadata$airtable$name |>
    cloud_object_name(
      provider = conf$storage$google$key,
      version = "latest",
      extension = "rds",
      options = coasts_opts
    ) |>
    download_cloud_file(
      provider = conf$storage$google$key,
      options = coasts_opts
    ) |>
    readr::read_rds() |>
    purrr::pluck("frame_units")

  # Mozambique's census has no gear, so its rows sum to one per district.
  # Timor-Leste's counts boats only, so it is left out.
  gears <- frame |>
    dplyr::filter(!is.na(.data$fishers_male)) |>
    dplyr::summarise(
      fishers_male = sum(.data$fishers_male, na.rm = TRUE),
      fishers_female = sum(.data$fishers_female, na.rm = TRUE),
      # Foot fishers are fishers but not boats.
      n_boats = sum(.data$n_boats[!.data$vessel_standard_name %in% "Feet"]),
      .by = c("country", "gaul_1_name", "gaul_2_name", "gear_standard_name")
    ) |>
    dplyr::rename(
      gaul1_name = "gaul_1_name",
      gaul2_name = "gaul_2_name",
      gear_name = "gear_standard_name"
    )

  logger::log_info("Frame gears: {nrow(gears)} rows")

  gears_filename <- add_version(
    conf$pds$portal$frame_gears$file_prefix,
    extension = "json"
  )
  on.exit(
    if (file.exists(gears_filename)) file.remove(gears_filename),
    add = TRUE
  )
  writeLines(jsonlite::toJSON(gears, auto_unbox = TRUE), gears_filename)
  upload_cloud_file(
    file = gears_filename,
    provider = conf$storage$google$key,
    options = coasts_opts
  )
  logger::log_info("Uploaded: {basename(gears_filename)}")

  invisible(NULL)
}

#' Export Data Collection Statistics to Airtable
#'
#' @description
#' Counts what Peskas has collected in each country and district (survey
#' submissions, enumerators, landing sites, the dates covered and GPS-tracked
#' trips) and writes the numbers as of today to the `collection_stats` table of
#' the Airtable frame base, one row per country and one per district.
#'
#' @details
#' Every number comes from an output that already exists:
#' * Submissions, landing sites and dates: each country's `trips-raw` and
#'   `trips-validated` files in the peskas-api bucket (`api.trips`), so survey
#'   programmes the API does not publish are not counted.
#' * Enumerators: the `surveys_flags-<form id>` collections of the validation
#'   database, for the forms in those files. Kenya's WCS form records no
#'   enumerator, so its submissions add none. Timor-Leste's enumerators share
#'   logins and its flags name the reporting region instead, one enumerator
#'   each, so there regions are counted.
#' * GPS trips: the country's `pds-trips` file for the country row; for a
#'   district row, the trips [generate_fleet_analysis()] places in it
#'   (`<country>-aggregated`), none where a country's model replaces it
#'   (Timor-Leste).
#'
#' Rows are matched on `key` (`kenya`, `kenya-103651`), so each run overwrites
#' the previous numbers; a district that drops out keeps its last ones.
#'
#' @param log_threshold Logging threshold.
#' @param package Name of the package whose `inst/conf.yml` to read.
#'
#' @return Invisibly, the tibble written to Airtable.
#' @seealso [device_sync()]
#' @keywords export
#' @export
export_collection_stats <- function(
  log_threshold = logger::DEBUG,
  package = "coasts"
) {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)
  provider <- conf$storage$google$key
  opts <- conf$storage$google$options
  validation <- conf$storage$mongodb$validation

  geo <- read_latest_rds(conf$metadata$airtable$name, provider, opts)$geo

  stats <- purrr::map(names(conf$storage$google$buckets), function(country) {
    logger::log_info("Collection stats for {country}")
    country_opts <- opts
    country_opts$bucket <- conf$storage$google$buckets[[country]]
    read_api_trips <- function(type) {
      download_parquet_from_cloud(
        prefix = paste0(
          conf$api$trips[[country]][[type]]$cloud_path,
          "/",
          conf$api$trips[[country]][[type]]$file_prefix
        ),
        provider = provider,
        options = opts,
        bucket_name = conf$api$trips$bucket
      )
    }
    raw <- read_api_trips("raw")

    # Only the forms this country publishes: submission ids repeat across
    # KoBo servers, so another country's form could match by chance.
    flags <- paste0(validation$collection$flags, "-", unique(raw$survey_id)) |>
      purrr::map(
        ~ mdb_collection_pull(
          connection_string = validation$connection_string,
          collection_name = .x,
          db_name = validation$database_name
        )
      ) |>
      purrr::keep(~ all(c("submission_id", "submitted_by") %in% names(.x))) |>
      purrr::map(
        ~ dplyr::transmute(
          .x,
          submission_id = as.character(.data$submission_id),
          submitted_by = as.character(.data$submitted_by)
        )
      ) |>
      dplyr::bind_rows(
        dplyr::tibble(submission_id = character(), submitted_by = character())
      )

    summarise_collection(
      country = country,
      raw = raw,
      validated_ids = unique(read_api_trips("validated")$trip_id),
      flags = flags,
      pds_trips = download_parquet_from_cloud(
        prefix = conf$pds$pds_trips$file_prefix,
        provider = provider,
        options = country_opts
      ),
      fleet = read_latest_rds(
        paste0(country, "-aggregated"),
        provider,
        country_opts
      )$fleet_estimates,
      geo = geo
    )
  }) |>
    dplyr::bind_rows()

  countries <- airtable_to_df(
    base_id = conf$airtable$frame$base_id,
    table_name = conf$airtable$frame$tables$countries,
    token = conf$airtable$token
  )
  airtable_names <- c(
    kenya = "Kenya",
    zanzibar = "Zanzibar",
    mozambique = "Mozambique",
    timor = "Timor-Leste"
  )
  country_ids <- rlang::set_names(countries$airtable_id, countries$Country)

  # `districts` holds one row per form and district, so a code can link to
  # several of them.
  # Country rows have no code; a district row without one must not match them.
  district_ids <- geo |>
    dplyr::filter(!is.na(.data$airtable_id), !is.na(.data$gaul_2_code)) |>
    dplyr::group_by(.data$gaul_2_code) |>
    dplyr::summarise(
      districts = list(as.list(unique(.data$airtable_id))),
      .groups = "drop"
    )

  stats <- stats |>
    dplyr::left_join(district_ids, by = "gaul_2_code") |>
    dplyr::mutate(
      country = purrr::map(
        .data$country,
        ~ list(country_ids[[airtable_names[[.x]]]])
      ),
      # An empty link must be an empty list: a NULL would not serialise.
      districts = purrr::map(.data$districts, ~ .x %||% list()),
      updated = Sys.Date()
    )

  logger::log_info("Writing {nrow(stats)} rows to Airtable")
  device_sync(
    boats_df = stats,
    base_id = conf$airtable$frame$base_id,
    table_name = conf$airtable$frame$tables$collection_stats,
    token = conf$airtable$token,
    key_field = "key"
  )

  invisible(stats)
}

# One country's collection numbers, a row for the country and one per district.
summarise_collection <- function(
  country,
  raw,
  validated_ids,
  flags,
  pds_trips,
  fleet,
  geo
) {
  submissions <- raw |>
    dplyr::filter(!duplicated(.data$trip_id)) |>
    dplyr::mutate(landing_date = as.Date(.data$landing_date)) |>
    # A landing with no date or one in the future is a typing error.
    dplyr::filter(
      !is.na(.data$landing_date),
      .data$landing_date <= Sys.Date()
    ) |>
    dplyr::mutate(
      validated = .data$trip_id %in% validated_ids,
      submission_id = sub("^TRIP_", "", .data$trip_id)
    ) |>
    dplyr::left_join(
      dplyr::filter(flags, !duplicated(.data$submission_id)),
      by = "submission_id"
    )

  survey_stats <- function(x) {
    dplyr::summarise(
      x,
      programmes = paste(
        sort(unique(.data$survey_organization)),
        collapse = ", "
      ),
      submissions = dplyr::n(),
      submissions_validated = sum(.data$validated),
      # Zero means no form recorded who collected, not that nobody did.
      enumerators = dplyr::na_if(
        dplyr::n_distinct(.data$submitted_by, na.rm = TRUE),
        0L
      ),
      landing_sites = dplyr::n_distinct(.data$landing_site, na.rm = TRUE),
      first_landing = min(.data$landing_date),
      last_landing = max(.data$landing_date),
      .groups = "drop"
    ) |>
      dplyr::mutate(
        months = 12 *
          (lubridate::year(.data$last_landing) -
            lubridate::year(.data$first_landing)) +
          lubridate::month(.data$last_landing) -
          lubridate::month(.data$first_landing) +
          1,
        submissions_per_month = round(.data$submissions / .data$months, 1)
      ) |>
      dplyr::select(-"months")
  }

  # Monthly trips and boats, as generate_fleet_analysis() stores them.
  gps_stats <- function(x) {
    x |>
      dplyr::filter(.data$sample_total_trips > 0) |>
      # The fleet stores months as date-times.
      dplyr::mutate(date_month = as.Date(.data$date_month)) |>
      dplyr::summarise(
        gps_trips = sum(.data$sample_total_trips),
        trackers_per_month = round(mean(.data$sample_boats_tracked), 1),
        # first()/last() give NA on no rows, where min()/max() warn.
        gps_first_month = dplyr::first(
          .data$date_month,
          order_by = .data$date_month
        ),
        gps_last_month = dplyr::last(
          .data$date_month,
          order_by = .data$date_month
        ),
        .groups = "drop"
      )
  }

  country_gps <- pds_trips |>
    dplyr::mutate(
      date_month = lubridate::floor_date(as.Date(.data$Ended), "month")
    ) |>
    dplyr::group_by(.data$date_month) |>
    dplyr::summarise(
      sample_total_trips = dplyr::n_distinct(.data$Trip),
      sample_boats_tracked = dplyr::n_distinct(.data$Boat),
      .groups = "drop"
    )

  district_names <- geo |>
    dplyr::select("gaul_2_code", "gaul_2_name") |>
    dplyr::filter(!is.na(.data$gaul_2_code), !duplicated(.data$gaul_2_code))

  districts <- dplyr::full_join(
    submissions |>
      dplyr::filter(!is.na(.data$gaul_2_code)) |>
      dplyr::group_by(.data$gaul_2_code) |>
      survey_stats(),
    fleet |>
      dplyr::inner_join(district_names, by = "gaul_2_name") |>
      dplyr::group_by(.data$gaul_2_code) |>
      gps_stats(),
    by = "gaul_2_code"
  ) |>
    dplyr::left_join(district_names, by = "gaul_2_code") |>
    dplyr::mutate(
      key = paste0(country, "-", .data$gaul_2_code),
      level = "district"
    )

  dplyr::bind_cols(survey_stats(submissions), gps_stats(country_gps)) |>
    dplyr::mutate(key = country, level = "country") |>
    dplyr::bind_rows(districts) |>
    dplyr::mutate(country = country) |>
    dplyr::relocate(
      "key",
      "level",
      "country",
      "gaul_2_code",
      "gaul_2_name"
    )
}

# Reads the latest version of an rds file and removes the local copy.
read_latest_rds <- function(prefix, provider, options) {
  file <- cloud_object_name(
    prefix = prefix,
    provider = provider,
    version = "latest",
    extension = "rds",
    options = options
  ) |>
    download_cloud_file(provider = provider, options = options)
  on.exit(unlink(file))
  readr::read_rds(file)
}
