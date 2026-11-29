#' Rank Species by Economic Importance within Each Country
#'
#' Computes a per-country, per-species economic ranking from the landing feed.
#' Revenue is taken from `catch_price` where the country populates it (Kenya);
#' where it is empty (Mozambique, Zanzibar) the function falls back, in order,
#' to trip-level revenue apportioned by weight, then to landed weight as a
#' volume proxy. The basis actually used is logged and returned.
#'
#' @param landings A landing-feed tibble (one row per trip x species-record)
#'   with at least `scientific_name`, `catch_taxon`, `catch_kg`, `catch_price`,
#'   `tot_catch_price`, `trip_id` and a `country` column.
#'
#' @return A tibble with one row per (`country`, `scientific_name`): columns
#'   `catch_taxon`, `revenue`, `catch_kg`, `n_records` (catches: `trip_id` x
#'   `n_catch`, as a catch has a row per length), `n_trips`, `rank` and
#'   `rank_basis` (`"price"`, `"apportioned"` or `"weight"`).
#'
#' @keywords internal
.species_economic_rank <- function(landings) {
  purrr::map_dfr(split(landings, landings$country), function(df) {
    country <- df$country[[1]]
    price_cover <- mean(!is.na(df$catch_price) & df$catch_price > 0)

    scored <- if (price_cover >= 0.5) {
      basis <- "price"
      df |>
        dplyr::mutate(revenue = .data$catch_price)
    } else if (any(!is.na(df$tot_catch_price) & df$tot_catch_price > 0)) {
      basis <- "apportioned"
      df |>
        dplyr::group_by(.data$trip_id) |>
        dplyr::mutate(
          revenue = .data$tot_catch_price *
            .data$catch_kg / sum(.data$catch_kg, na.rm = TRUE)
        ) |>
        dplyr::ungroup()
    } else {
      basis <- "weight"
      df |>
        dplyr::mutate(revenue = .data$catch_kg)
    }

    logger::log_info(
      "Economic ranking for {country}: basis = {basis} ",
      "(price coverage {round(100 * price_cover)}%)."
    )

    scored |>
      dplyr::group_by(.data$scientific_name) |>
      dplyr::summarise(
        catch_taxon = .data$catch_taxon[[1]],
        revenue = sum(.data$revenue, na.rm = TRUE),
        catch_kg = sum(.data$catch_kg, na.rm = TRUE),
        n_records = dplyr::n_distinct(.data$trip_id, .data$n_catch),
        n_trips = dplyr::n_distinct(.data$trip_id),
        .groups = "drop"
      ) |>
      dplyr::filter(!is.na(.data$scientific_name), .data$revenue > 0) |>
      dplyr::arrange(dplyr::desc(.data$revenue)) |>
      dplyr::mutate(
        country = .env$country,
        rank = dplyr::row_number(),
        rank_basis = .env$basis
      )
  })
}

#' Is a Taxon Name Resolved to Species Level?
#'
#' Length-based methods need a species with its own growth parameters, but the
#' landing feed mixes species binomials with coarser family, order or class
#' labels (e.g. `"Clupeidae"`, `"Actinopterygii"`) and genus aggregates
#' (`"Siganus spp"`). This helper flags the true `Genus species` binomials.
#'
#' @param x Character vector of scientific names.
#'
#' @return A logical vector, `TRUE` where `x` is a two-word binomial that is not
#'   a `sp`/`spp` aggregate.
#'
#' @keywords internal
.is_species_level <- function(x) {
  grepl("^[A-Z][a-z]+ [a-z]+$", x) & !grepl(" spp?$", x)
}

#' Which Taxa Can Take Teleost Length-Based Methods?
#'
#' LBB, the Froese indicators and the production layer assume bony-fish
#' (von Bertalanffy) growth. Sharks, rays and chimaeras (FishBase classes in
#' `.NON_TELEOST_CLASSES`) and all SeaLifeBase taxa (cephalopods, crustaceans,
#' molluscs) are screened out. Coarse names are eligible when at least half of
#' their member species are bony fish. Names FishBase cannot resolve are kept
#' (they drop out later for lack of priors), as are all names if FishBase cannot
#' be read.
#'
#' @param scientific_names Character vector of taxon names.
#' @param version FishBase / SeaLifeBase release. See [resolve_db_version()].
#' @param alpha3_codes Optional FAO codes, one per name, so names FishBase files
#'   differently are also searched under [taxa_search_aliases()].
#'
#' @return A tibble: `scientific_name`, `eligible` (logical).
#'
#' @keywords internal
.length_method_eligible <- function(scientific_names, version = "latest",
                                    alpha3_codes = NULL) {
  nms <- unique(stats::na.omit(scientific_names))
  out <- tibble::tibble(scientific_name = nms)
  if (length(nms) == 0) {
    return(dplyr::mutate(out, eligible = logical()))
  }

  shares <- tryCatch(
    {
      mem <- expand_taxonomic_info(
        dplyr::distinct(tibble::tibble(
          alpha3_code = alpha3_codes %||% NA_character_,
          scientific_name = scientific_names
        )) |>
          dplyr::filter(!is.na(.data$scientific_name)),
        strip_parentheticals = TRUE, version = version
      )
      cls <- get_taxa_backbone(version = version) |>
        dplyr::select("SpecCode", "server", "Class") |>
        dplyr::distinct()
      mem |>
        dplyr::left_join(cls, by = c("SpecCode", "server")) |>
        dplyr::mutate(
          bony = .data$server == "fishbase" & !(.data$Class %in% .NON_TELEOST_CLASSES)
        ) |>
        dplyr::group_by(scientific_name = .data$original_name) |>
        dplyr::summarise(eligible = mean(.data$bony, na.rm = TRUE) >= 0.5, .groups = "drop")
    },
    error = function(e) {
      logger::log_warn("Taxon screening failed: {conditionMessage(e)}")
      NULL
    }
  )
  fishbase_ok <- !is.null(shares)
  if (!fishbase_ok) {
    shares <- tibble::tibble(scientific_name = character(), eligible = logical())
  }

  out <- out |>
    dplyr::left_join(shares, by = "scientific_name") |>
    dplyr::mutate(eligible = dplyr::coalesce(.data$eligible, TRUE))
  dropped <- out$scientific_name[!out$eligible]
  if (length(dropped) > 0) {
    logger::log_info(
      "Excluded from length methods (not bony fish): {paste(dropped, collapse = ', ')}."
    )
  }
  attr(out, "fishbase_ok") <- fishbase_ok
  out
}

#' Is FishBase / SeaLifeBase Reachable?
#' @keywords internal
.fishbase_reachable <- function(version = "latest") {
  isTRUE(tryCatch(nrow(get_taxa_backbone(version = version)) > 0, error = function(e) FALSE))
}

#' Fetch from FishBase, Retrying, and Stop Rather Than Continue Half-Empty
#'
#' FishBase is read remotely; a dropped connection mid-run would leave
#' priors or trophic levels silently empty, so whole groups were written as
#' "unknown". This wrapper retries an incomplete fetch
#' and, if FishBase is unreachable, stops with a `fishbase_unavailable` error so
#' no partial results are uploaded. An incomplete result is accepted only when
#' it repeats while FishBase is reachable (a genuine data gap, e.g. a name with
#' no FishBase match).
#'
#' @param fetch A function of no arguments performing the lookup.
#' @param ok A function of the result returning `TRUE` when it is complete.
#' @param what Label for log messages.
#' @param version FishBase release, for the reachability check.
#' @param tries,wait Attempts and seconds between them.
#'
#' @return The result of `fetch()`.
#'
#' @keywords internal
.fb_retry <- function(fetch, ok, what, version = "latest", tries = 3L, wait = 10) {
  for (i in seq_len(tries)) {
    res <- tryCatch(fetch(), error = function(e) {
      logger::log_warn("FishBase lookup for {what} failed: {conditionMessage(e)}")
      NULL
    })
    if (!is.null(res) && isTRUE(ok(res))) {
      return(res)
    }
    if (i > 1 && !is.null(res) && .fishbase_reachable(version)) {
      logger::log_info("FishBase reachable; accepting incomplete {what} as a data gap.")
      return(res)
    }
    if (i < tries) {
      logger::log_warn("FishBase lookup for {what} incomplete (try {i}/{tries}); retrying.")
      Sys.sleep(wait)
    }
  }
  rlang::abort(
    paste0(
      "FishBase unavailable while fetching ", what,
      "; stopping so that no partial results are written."
    ),
    class = "fishbase_unavailable"
  )
}

#' FishBase Classes Outside Teleost Length Methods
#' @keywords internal
.NON_TELEOST_CLASSES <- c(
  "Elasmobranchii", "Holocephali", "Chondrichthyes",
  "Myxini", "Petromyzonti", "Cephalaspidomorphi"
)

#' Select the Top Priority Species per Country
#'
#' Picks the `n_species` most economically important species in each country,
#' subject to a minimum number of records. By default only species-level taxa
#' are eligible, because the coarse family/order labels that dominate the
#' revenue ranking (Clupeidae, Octopodidae, ...) have no species-specific growth
#' parameters and belong to the group-level layer, not per-species LBB. The
#' share of revenue held by those coarse taxa is logged so coverage stays
#' transparent.
#'
#' @param landings A landing-feed tibble with a `country` column (see
#'   [.species_economic_rank()] for the required fields).
#' @param n_species Integer. Number of species to keep per country. Default 5.
#' @param min_records Integer. Minimum landing records a species needs to be
#'   eligible. Default 30.
#' @param species_only Logical. Restrict eligibility to species-level taxa.
#'   Default `TRUE`.
#'
#' @return A tibble of the selected species (the columns of
#'   [.species_economic_rank()]), filtered and re-ranked per country.
#'
#' @keywords workflow modeling
#' @export
select_priority_species <- function(
  landings,
  n_species = 5L,
  min_records = 30L,
  species_only = TRUE
) {
  ranked <- .species_economic_rank(landings) |>
    dplyr::filter(.data$n_records >= .env$min_records)

  if (isTRUE(species_only)) {
    ranked <- ranked |>
      dplyr::mutate(is_species = .is_species_level(.data$scientific_name))

    ranked |>
      dplyr::group_by(.data$country) |>
      dplyr::summarise(
        coarse_share = sum(.data$revenue[!.data$is_species], na.rm = TRUE) /
          sum(.data$revenue, na.rm = TRUE),
        .groups = "drop"
      ) |>
      purrr::pwalk(\(country, coarse_share) {
        logger::log_info(
          "{country}: {round(100 * coarse_share)}% of revenue sits in coarse ",
          "(non-species) taxa, set aside for the group-level layer."
        )
      })

    ranked <- ranked |>
      dplyr::filter(.data$is_species) |>
      dplyr::group_by(.data$country) |>
      dplyr::arrange(dplyr::desc(.data$revenue), .by_group = TRUE) |>
      dplyr::mutate(rank = dplyr::row_number()) |>
      dplyr::ungroup() |>
      dplyr::select(-"is_species")
  }

  selected <- ranked |>
    dplyr::group_by(.data$country) |>
    dplyr::slice_min(.data$rank, n = n_species, with_ties = FALSE) |>
    dplyr::ungroup()

  logger::log_info(
    "Selected {nrow(selected)} priority species across ",
    "{dplyr::n_distinct(selected$country)} countries."
  )
  selected
}

#' Summarise Length-Measurement Coverage for a Species
#'
#' Length-based methods run only on the subset of records that carry a
#' `length_cm` value. This helper reports how much length information exists for
#' one species and returns the length vector for downstream fitting. A record
#' stands for `n_fish` fish of the recorded length (the validated feeds log a
#' length class with its count), so its length is repeated `n_fish` times
#' ([.n_fish()]); `n_measured` therefore counts fish. Fish from one catch are
#' not independent, so the sample size the reads use is `n_trips_measured`,
#' the trips with a length kept. `n_records` and
#' `frac_measured` count catches (`trip_id` x `n_catch`), not rows, since a
#' catch has a row per length. With `linf`, implausible lengths
#' are dropped first ([.clean_lengths()]), so the size checks see only the
#' lengths the read uses.
#'
#' @param landings A landing-feed tibble for a single country.
#' @param scientific_name A single scientific name to summarise.
#' @param linf Optional asymptotic length (cm). Default `NA` (no cut).
#'
#' @return A list with `lengths` (numeric vector of measured lengths) and
#'   `coverage` (a one-row tibble: `n_records`, `n_measured`, `frac_measured`,
#'   `n_trips_measured`, `l_min`, `l_max`, `l_99`, `l_mean`,
#'   `n_length_classes`).
#'
#' @keywords internal
.length_coverage <- function(landings, scientific_name, linf = NA_real_) {
  sp <- landings |>
    dplyr::filter(.data$scientific_name == .env$scientific_name)

  measured <- sp |>
    dplyr::filter(!is.na(.data$length_cm), .data$length_cm > 0)

  lengths <- .clean_lengths(rep(measured$length_cm, .n_fish(measured)), linf)
  n_catches <- dplyr::n_distinct(sp$trip_id, sp$n_catch)

  coverage <- tibble::tibble(
    scientific_name = scientific_name,
    n_records = n_catches,
    n_measured = length(lengths),
    frac_measured = if (n_catches > 0) {
      dplyr::n_distinct(measured$trip_id, measured$n_catch) / n_catches
    } else {
      NA_real_
    },
    n_trips_measured = dplyr::n_distinct(measured$trip_id[measured$length_cm %in% lengths]),
    l_min = if (length(lengths) > 0) min(lengths) else NA_real_,
    l_max = if (length(lengths) > 0) max(lengths) else NA_real_,
    l_99 = if (length(lengths) > 0) {
      as.numeric(stats::quantile(lengths, 0.99, type = 7))
    } else {
      NA_real_
    },
    l_mean = if (length(lengths) > 0) mean(lengths) else NA_real_,
    n_length_classes = dplyr::n_distinct(round(lengths, 1))
  )

  list(lengths = lengths, coverage = coverage)
}

#' Drop Biologically Implausible Lengths
#'
#' Removes non-positive lengths and values above a multiple of the asymptotic
#' length, which are almost always unit or data-entry errors (e.g. a value in
#' millimetres, or a mistyped digit) and would otherwise distort the length
#' indicators and any length-based fit.
#'
#' @param lengths Numeric vector of measured lengths (cm).
#' @param linf Asymptotic length (cm); if `NA` only non-positive values are
#'   dropped.
#' @param max_factor Numeric. Keep lengths up to `max_factor * linf`.
#'   Default 1.2.
#'
#' @return The cleaned numeric vector.
#'
#' @keywords internal
.clean_lengths <- function(lengths, linf, max_factor = 1.2) {
  lengths <- lengths[!is.na(lengths) & lengths > 0]
  if (!is.na(linf) && linf > 0) {
    keep <- lengths <= max_factor * linf
    dropped <- sum(!keep)
    if (dropped > 0) {
      logger::log_info(
        "Dropped {dropped} length(s) above {max_factor} x Linf ",
        "({round(max_factor * linf, 1)} cm) as implausible."
      )
    }
    lengths <- lengths[keep]
  }
  lengths
}

#' Natural Mortality from Growth (Then et al. 2015)
#'
#' The growth-based estimator recommended by Then et al. (2015, ICES J. Mar.
#' Sci. 72: 82-92): `M = 4.118 K^0.73 Linf^-0.33`, Linf in cm, K per year.
#'
#' @param k Von Bertalanffy K (per year).
#' @param linf Asymptotic length (cm).
#'
#' @return Natural mortality M (per year).
#'
#' @keywords internal
.m_then2015 <- function(k, linf) 4.118 * k^0.73 * linf^-0.33

#' Optimum Length
#'
#' The length at which a cohort's biomass peaks, `3 Linf / (3 + M/K)`. The
#' assessment and the dashboards' species table both use it, so they agree.
#'
#' @param linf Asymptotic length (cm).
#' @param mk Natural mortality over the growth rate, M/K.
#'
#' @return Optimum length (cm), one per input.
#'
#' @keywords internal
.optimum_length <- function(linf, mk) 3 * linf / (3 + mk)

#' Fetch Life-History Priors from FishBase / SeaLifeBase
#'
#' Assembles the priors the length-based methods need — asymptotic length
#' `linf`, growth `k`, natural-mortality ratio `mk`, and length-at-maturity
#' `lm` — for a set of species. `linf` and `lm` are the medians of the species'
#' FishBase growth and maturity studies in total length
#' ([get_length_traits_tl()], as on the dashboard). Without a growth study
#' `linf` is FishBase's maximum length; without a maturity study `lm` comes
#' from `linf` (Froese & Binohlan); `linf_source` and `lm_source` record which.
#' `prior_conflict` notes values that contradict each other: `linf` above the
#' maximum length, or the optimum length below `lm`.
#' K and the length-weight `a`, `b` come from `rfishbase::estimate()`. Where
#' FishBase has no M, `mk` comes from the Then et al. (2015)
#' growth-based estimator ([.m_then2015()]) when K is known, and only otherwise
#' defaults to the teleost value of 1.5. `mk_source` records which was used.
#'
#' @param scientific_names Character vector of scientific names.
#' @param default_mk Numeric. Fallback natural-mortality-to-growth ratio when
#'   FishBase has none. Default 1.5.
#' @param version FishBase release. See [resolve_db_version()].
#'
#' @return A tibble with one row per species: `scientific_name`, `linf`,
#'   `linf_source`, `k`, `mk`, `mk_source`, `lm`, `lm_source`, `a`, `b`,
#'   `source`, `prior_conflict`.
#'
#' @keywords workflow modeling
#' @export
get_life_history_priors <- function(scientific_names, default_mk = 1.5,
                                    version = "latest") {
  scientific_names <- unique(scientific_names[!is.na(scientific_names)])
  if (length(scientific_names) == 0) {
    return(tibble::tibble())
  }

  est <- tryCatch(
    rfishbase::estimate(scientific_names, version = version),
    error = function(e) {
      logger::log_warn("rfishbase::estimate() failed: {conditionMessage(e)}")
      tibble::tibble(Species = scientific_names)
    }
  )

  # rfishbase column names drift between versions and servers, so pull each
  # field defensively rather than assuming a fixed schema.
  est_std <- tibble::tibble(
    scientific_name = .col_or(est, "Species"),
    SpecCode = .col_or(est, "SpecCode", NA_real_),
    max_length = .col_or(est, "MaxLengthTL", NA_real_),
    k = .col_or(est, "K", NA_real_),
    m = .col_or(est, "M", NA_real_),
    a = .col_or(est, "a", NA_real_),
    b = .col_or(est, "b", NA_real_)
  )
  # Same study medians as the dashboard's species table (enrich_taxa()).
  studies <- est_std |>
    dplyr::filter(!is.na(.data$SpecCode)) |>
    dplyr::transmute(
      alpha3_code = NA_character_,
      original_name = .data$scientific_name,
      .data$SpecCode,
      species_found = .data$scientific_name,
      server = "fishbase"
    ) |>
    get_length_traits_tl(version = version) |>
    dplyr::filter(.data$server == "fishbase") |>
    dplyr::select("SpecCode", linf_studies = "LengthInfinityTL", lm = "LengthMaturityTL")

  priors <- tibble::tibble(scientific_name = scientific_names) |>
    dplyr::left_join(est_std, by = "scientific_name") |>
    dplyr::left_join(studies, by = "SpecCode") |>
    dplyr::mutate(
      linf_source = dplyr::case_when(
        !is.na(.data$linf_studies) ~ "growth_studies",
        !is.na(.data$max_length) ~ "max_length",
        TRUE ~ NA_character_
      ),
      lm_source = dplyr::if_else(!is.na(.data$lm), "maturity_studies", "from_linf"),
      linf = dplyr::coalesce(.data$linf_studies, .data$max_length),
      lm = dplyr::coalesce(.data$lm, .lm_from_linf(.data$linf)),
      # M/K: FishBase M where present; otherwise Then et al. (2015) growth-based
      # M = 4.118 K^0.73 Linf^-0.33 (their recommended Pauly_nls-T form) when K
      # and Linf exist; the flat teleost default only as a last resort.
      mk_source = dplyr::case_when(
        !is.na(.data$m) & !is.na(.data$k) & .data$k > 0 ~ "fishbase_m",
        !is.na(.data$k) & .data$k > 0 & !is.na(.data$linf) ~ "then2015",
        TRUE ~ "default"
      ),
      mk = dplyr::case_when(
        .data$mk_source == "fishbase_m" ~ .data$m / .data$k,
        .data$mk_source == "then2015" ~ .m_then2015(.data$k, .data$linf) / .data$k,
        TRUE ~ .env$default_mk
      ),
      source = dplyr::if_else(is.na(.data$linf), "missing", "fishbase"),
      above_max = .data$linf > .data$max_length,
      below_lm = .optimum_length(.data$linf, .data$mk) < .data$lm,
      prior_conflict = dplyr::case_when(
        .data$above_max & .data$below_lm ~
          "Linf above the largest fish recorded; best size below size at maturity",
        .data$above_max ~ "Linf above the largest fish recorded",
        .data$below_lm ~ "best size below size at maturity",
        TRUE ~ NA_character_
      )
    ) |>
    dplyr::select(
      "scientific_name", "linf", "linf_source", "k", "mk", "mk_source",
      "lm", "lm_source", "a", "b", "source", "prior_conflict"
    )

  missing_linf <- priors |> dplyr::filter(is.na(.data$linf))
  if (nrow(missing_linf) > 0) {
    logger::log_warn(
      "No Linf for {nrow(missing_linf)} species; ",
      "length-based methods will be skipped for them."
    )
  }
  priors
}

#' Compute Froese Length-Based Sustainability Indicators
#'
#' The three "keep it simple" indicators (Froese 2004): the share of the catch
#' that is mature, that sits around the optimal length, and that consists of
#' large "mega-spawners", plus the mean-length-to-optimal ratio. These are
#' descriptive proxies, not estimates of biomass or fishing mortality.
#'
#' @param lengths Numeric vector of measured lengths (cm).
#' @param priors A one-row life-history tibble (`linf`, `mk`, `lm`).
#'
#' @return A one-row tibble: `lopt`, `lm`, `p_mature`, `p_opt`, `p_mega`,
#'   `lmean_lopt`, `n`.
#'
#' @keywords workflow modeling
#' @export
assess_length_indicators <- function(lengths, priors) {
  lopt <- .optimum_length(priors$linf, priors$mk)
  lm <- priors$lm

  tibble::tibble(
    method = "lbi",
    lopt = lopt,
    lm = lm,
    p_mature = mean(lengths >= lm, na.rm = TRUE),
    p_opt = mean(lengths >= 0.9 * lopt & lengths <= 1.1 * lopt, na.rm = TRUE),
    p_mega = mean(lengths > 1.1 * lopt, na.rm = TRUE),
    lmean_lopt = mean(lengths, na.rm = TRUE) / lopt,
    n = length(lengths)
  )
}

#' Estimate Spawning Potential Ratio with LBSPR
#'
#' Wraps [LBSPR::LBSPRfit()] to estimate the spawning potential ratio (SPR),
#' relative fishing pressure `f_m`, and selectivity from a length sample and
#' life-history priors. Returns an `unknown`-flagged empty row (rather than
#' erroring) when the `LBSPR` package is unavailable or the fit fails, so the
#' orchestrator stays robust.
#'
#' @param lengths Numeric vector of measured lengths (cm).
#' @param priors A one-row life-history tibble (`linf`, `mk`, `lm`).
#' @param bin_width Numeric length-bin width (cm). Default `NULL` picks a bin
#'   from the observed range.
#'
#' @return A one-row tibble: `method`, `spr`, `f_m`, `sl50`, `sl95`, `n`.
#'
#' @keywords workflow modeling
#' @export
assess_lbspr <- function(lengths, priors, bin_width = NULL) {
  na_row <- tibble::tibble(
    method = "lbspr", spr = NA_real_, f_m = NA_real_,
    sl50 = NA_real_, sl95 = NA_real_, n = length(lengths)
  )

  if (!requireNamespace("LBSPR", quietly = TRUE)) {
    logger::log_warn("LBSPR not installed; skipping SPR estimation.")
    return(na_row)
  }
  if (is.na(priors$linf) || is.na(priors$lm) || length(lengths) < 20) {
    return(na_row)
  }

  if (is.null(bin_width)) {
    bin_width <- max(1, round(diff(range(lengths)) / 40))
  }

  fit <- tryCatch(
    {
      pars <- methods::new("LB_pars")
      pars@Species <- as.character(priors$scientific_name)
      pars@Linf <- priors$linf
      pars@L50 <- priors$lm
      pars@L95 <- priors$lm * 1.1
      pars@MK <- priors$mk
      pars@BinWidth <- bin_width

      # Let LBSPR bin the raw data against LB_pars, rather than hand-building
      # LMids/LData — the manual route silently mis-aligns the bins and the
      # fit returns NA.
      tmp <- tempfile(fileext = ".csv")
      on.exit(unlink(tmp), add = TRUE)
      utils::write.csv(
        data.frame(Length = lengths), tmp, row.names = FALSE
      )
      lenobj <- methods::new(
        "LB_lengths",
        LB_pars = pars,
        file = tmp,
        dataType = "raw",
        header = TRUE
      )

      LBSPR::LBSPRfit(pars, lenobj, verbose = FALSE)
    },
    error = function(e) {
      logger::log_warn("LBSPR fit failed: {conditionMessage(e)}")
      NULL
    }
  )

  if (is.null(fit)) {
    return(na_row)
  }

  slot1 <- function(s) {
    tryCatch(as.numeric(methods::slot(fit, s))[[1]], error = \(e) NA_real_)
  }
  tibble::tibble(
    method = "lbspr",
    spr = slot1("SPR"),
    f_m = slot1("FM"),
    sl50 = slot1("SL50"),
    sl95 = slot1("SL95"),
    n = length(lengths)
  )
}

#' Estimate Relative Stock Size with LBB (Length-Based Bayesian Biomass)
#'
#' Runs the anchor method, Froese et al. (2018) LBB, through a pluggable engine.
#' LBB depends on JAGS, which is a system library rather than a CRAN package, so
#' the estimator is not bundled: pass the fitting routine via `lbb_engine` (for
#' example the SISTA16 reference model or the Monte-Carlo variant). When no
#' engine is supplied the function returns an `unknown`-flagged row so the rest
#' of the framework still runs on the indicator and SPR methods.
#'
#' @param lengths Numeric vector of measured lengths (cm).
#' @param priors A one-row life-history tibble (`linf`, `mk`, `lm`).
#' @param lbb_engine A function of `(lengths, priors)` returning a list with at
#'   least `bb0` (B/B0), `bbmsy` (B/Bmsy), `fm` (F/M), `lc_lopt` and their
#'   credible-interval widths. Default `NULL`. An engine passed to
#'   [assess_species_stock()] or [run_stock_assessment()] is also called with
#'   `n_eff` (the trips measured), so it must accept that argument, as
#'   [lbb_engine_jags()] does.
#'
#' @return A one-row tibble: `method`, `bb0`, `bbmsy`, `f_m`, `lc_lopt`,
#'   `ci_width`, `n`.
#'
#' @keywords workflow modeling
#' @export
assess_stock_lbb <- function(lengths, priors, lbb_engine = NULL) {
  na_row <- tibble::tibble(
    method = "lbb", bb0 = NA_real_, bbmsy = NA_real_, f_m = NA_real_,
    lc_lopt = NA_real_, ci_width = NA_real_, n = length(lengths)
  )

  if (is.null(lbb_engine)) {
    logger::log_debug("No LBB engine supplied; returning unknown LBB row.")
    return(na_row)
  }
  if (is.na(priors$linf) || length(lengths) < 20) {
    return(na_row)
  }

  fit <- tryCatch(
    lbb_engine(lengths, priors),
    error = function(e) {
      logger::log_warn("LBB engine failed: {conditionMessage(e)}")
      NULL
    }
  )
  if (is.null(fit)) {
    return(na_row)
  }

  tibble::tibble(
    method = "lbb",
    bb0 = fit$bb0 %||% NA_real_,
    bbmsy = fit$bbmsy %||% NA_real_,
    f_m = fit$fm %||% NA_real_,
    lc_lopt = fit$lc_lopt %||% NA_real_,
    ci_width = fit$ci_width %||% NA_real_,
    n = length(lengths)
  )
}

#' Assign a Data-Quality Flag to an Assessment
#'
#' Mirrors the FAO estimator's vocabulary (`pass`, `warn`, `fail`, `unknown`)
#' so the assessment layer reads consistently with the catch estimates. The
#' flag combines length-sample size (trips with a length), how representative the sampled records are,
#' whether the sample reaches near-asymptotic sizes, and — when present — the
#' width of the method's own uncertainty.
#'
#' @param coverage A one-row coverage tibble from [.length_coverage()].
#' @param priors A one-row life-history tibble (for `linf`).
#' @param ci_width Optional numeric relative uncertainty of the estimate
#'   (e.g. LBB credible-interval width or LBSPR CV). Default `NA`.
#'
#' @return A single character flag: `"pass"`, `"warn"`, `"fail"` or
#'   `"unknown"`.
#'
#' @keywords internal
.flag_assessment_quality <- function(coverage, priors, ci_width = NA_real_) {
  n_trips <- coverage$n_trips_measured
  if (is.na(n_trips) || n_trips == 0) {
    return("unknown")
  }

  # Size reach uses the 99th percentile, not the maximum: one stray large fish
  # (or a typo) must not make a truncated sample look complete.
  l_top <- .col_or(coverage, "l_99", .col_or(coverage, "l_max"))
  reach <- if (!is.na(priors$linf) && priors$linf > 0) {
    l_top / priors$linf
  } else {
    NA_real_
  }

  score <- 0L
  score <- score + (n_trips >= 200) + (n_trips >= 100)
  score <- score + (isTRUE(coverage$frac_measured >= 0.3)) +
    (isTRUE(coverage$frac_measured >= 0.1))
  score <- score + (isTRUE(reach >= 0.8))
  score <- score - (isTRUE(ci_width > 0.5))
  score <- score - (isTRUE(.col_or(coverage, "n_length_classes") < 6))

  if (score >= 4) {
    "pass"
  } else if (score >= 2) {
    "warn"
  } else {
    "fail"
  }
}

#' Assess One Species with the Requested Methods
#'
#' Runs the length coverage summary, life-history priors and the chosen
#' assessment methods for a single species, and attaches the quality flag. This
#' is the per-species unit the orchestrator maps over.
#'
#' @param landings A landing-feed tibble for a single country.
#' @param scientific_name A single scientific name.
#' @param priors A one-row life-history tibble for that species.
#' @param methods Character vector of methods to run; any of `"lbi"`,
#'   `"lbspr"`, `"lbb"`. Default `c("lbi", "lbb")`: LBSPR is opt-in until its
#'   fit stops failing on the Peskas length data.
#' @param lbb_engine Optional LBB fitting routine, a function of
#'   `(lengths, priors, n_eff)` with `n_eff` the trips measured (see
#'   [assess_stock_lbb()] and [lbb_engine_jags()]).
#' @param robustness Logical. Attach the LBB prior-robustness band. Default
#'   `FALSE`. See [lbb_robustness()].
#' @param production Logical. Add a `"production"` method row (exploitation
#'   rate E = F/Z against the sustainable share of production). Default `TRUE`.
#'   See [assess_production()].
#' @param trophic_level FishBase trophic level of the species, which sets the
#'   harvestable share `x`. Default `NA` (conservative `x`).
#'
#' @return A tibble with one row per method, carrying the estimate columns of
#'   each method plus `scientific_name`, `n_measured`, `n_trips_measured`,
#'   `frac_measured` and `quality`.
#'
#' @keywords workflow modeling
#' @export
assess_species_stock <- function(
  landings,
  scientific_name,
  priors,
  methods = c("lbi", "lbb"),
  lbb_engine = NULL,
  robustness = FALSE,
  production = TRUE,
  trophic_level = NA_real_
) {
  linf <- if (nrow(priors) > 0) priors$linf else NA_real_
  cov <- .length_coverage(landings, scientific_name, linf)
  lengths <- cov$lengths
  n_trips <- cov$coverage$n_trips_measured
  logger::log_info(
    "Assessing {scientific_name}: {length(lengths)} measured fish on {n_trips} trips ",
    "({round(100 * (cov$coverage$frac_measured %||% 0))}% of records)."
  )

  if (nrow(priors) == 0 || is.na(priors$linf) || n_trips < 20) {
    logger::log_warn(
      "Insufficient length data or priors for {scientific_name}; ",
      "flagging unknown."
    )
    return(tibble::tibble(
      scientific_name = scientific_name,
      method = methods,
      n_measured = length(lengths),
      n_trips_measured = n_trips,
      frac_measured = cov$coverage$frac_measured,
      quality = "unknown",
      advice = .stock_advice(n_trips)
    ))
  }
  engine <- if (!is.null(lbb_engine)) {
    function(lengths, priors) lbb_engine(lengths, priors, n_eff = n_trips)
  }

  runs <- list()
  if ("lbi" %in% methods) {
    runs$lbi <- assess_length_indicators(lengths, priors)
  }
  if ("lbspr" %in% methods) {
    runs$lbspr <- assess_lbspr(lengths, priors)
  }
  if ("lbb" %in% methods) {
    runs$lbb <- assess_stock_lbb(lengths, priors, lbb_engine = engine)
  }

  ci_width <- runs$lbb$ci_width %||% NA_real_
  flag <- .flag_assessment_quality(cov$coverage, priors, ci_width)

  # Data-quality: does this "single species" length sample actually look like a
  # mixture (a larger second species lumped under the name)? Attached to every
  # method row for the species.
  mix <- flag_length_mixture(lengths, priors)

  # Optional prior-robustness band on the LBB estimate (9x JAGS per species).
  rb <- if (isTRUE(robustness) && !is.na(runs$lbb$bb0 %||% NA)) {
    lbb_robustness(lengths, priors, engine)
  } else {
    NULL
  }

  # Production-based exploitation (Kolding's modified Cadima): E = F/Z vs the
  # sustainable share x of production. Cheap; uses the LBB F/M when available.
  if (isTRUE(production)) {
    runs$production <- assess_production(
      lengths, priors,
      trophic_level = trophic_level,
      fm = runs$lbb$f_m %||% NA_real_,
      fm_lo = rb$fm_lo %||% NA_real_,
      fm_hi = rb$fm_hi %||% NA_real_
    )
  }

  # Ensemble consensus across LBB (biomass/pressure), the Froese indicators
  # (size structure) and the production layer (share of production taken).
  cons <- .ensemble_consensus(
    runs$lbb$bb0 %||% NA_real_, runs$lbb$f_m %||% NA_real_,
    runs$lbi$p_mature %||% NA_real_, runs$lbi$lmean_lopt %||% NA_real_,
    e_x = runs$production$e_x %||% NA_real_
  )

  # Which gears produced the sample (dome-selective traps / gill nets truncate
  # the large fish), why the quality flag is what it is, and the single most
  # useful next step.
  gear_prof <- .gear_profile(landings, scientific_name)
  reasons <- .quality_reasons(cov$coverage, priors$linf, ci_width, priors = priors)
  advice <- .stock_advice(
    n_trips,
    reasons = reasons,
    gear_profile = gear_prof,
    n_classes = cov$coverage$n_length_classes,
    consensus = cons$consensus,
    misid = mix$misid_flag,
    robust_flag = rb$robust_flag %||% NA_character_,
    production_band = runs$production$production_band %||% NA_character_
  )

  purrr::list_rbind(runs) |>
    dplyr::mutate(
      scientific_name = .env$scientific_name,
      n_measured = length(lengths),
      n_trips_measured = .env$n_trips,
      frac_measured = cov$coverage$frac_measured,
      quality = .env$flag,
      quality_reasons = .env$reasons,
      linf_source = .col_or(priors, "linf_source"),
      lm_source = .col_or(priors, "lm_source"),
      prior_conflict = .col_or(priors, "prior_conflict"),
      advice = .env$advice,
      size_reach = cov$coverage$l_99 / priors$linf,
      n_length_classes = cov$coverage$n_length_classes,
      main_gear = gear_prof$main_gear,
      main_gear_share = gear_prof$main_gear_share,
      selective_gear_share = gear_prof$selective_gear_share,
      selectivity_flag = gear_prof$selectivity_flag,
      consensus = cons$consensus,
      methods_agree = cons$agree,
      n_concern = cons$n_concern,
      n_methods = cons$n_methods,
      bb0_lo = if (!is.null(rb)) rb$bb0_lo else NA_real_,
      bb0_hi = if (!is.null(rb)) rb$bb0_hi else NA_real_,
      fm_lo = if (!is.null(rb)) rb$fm_lo else NA_real_,
      fm_hi = if (!is.null(rb)) rb$fm_hi else NA_real_,
      robust_flag = if (!is.null(rb)) rb$robust_flag else NA_character_,
      linf_catch = if (!is.null(rb)) rb$linf_catch else NA_real_,
      linf_ratio = if (!is.null(rb)) rb$linf_ratio else NA_real_,
      misid_flag = mix$misid_flag,
      n_modes = mix$n_modes,
      separation = mix$separation,
      upper_linf = mix$upper_linf,
      frac_oversize = mix$frac_oversize,
      mixture_note = mix$mixture_note,
      .before = 1
    )
}

#' Run the Stock-Assessment Framework
#'
#' Workflow orchestrator. For each country it downloads the validated landing
#' feed, selects the top economically important species, pulls life-history
#' priors, runs the length-based assessment methods with a data-quality flag on
#' each, and uploads a versioned parquet of the results.
#'
#' @param n_species Integer. Priority species per country. Default 5.
#' @param countries Character vector of country keys under `conf$api$trips`.
#'   Default Kenya, Mozambique, Zanzibar, Timor-Leste.
#' @param methods Character vector of methods (`"lbi"`, `"lbspr"`, `"lbb"`).
#'   Default `c("lbi", "lbb")` (LBSPR opt-in).
#' @param start_date Earliest landing date to include, aligning with the
#'   PDS-covered window. Default `"2024-01-01"`.
#' @param lbb_engine Optional LBB fitting routine, a function of
#'   `(lengths, priors, n_eff)` with `n_eff` the trips measured (see
#'   [assess_stock_lbb()]). `NULL` uses [lbb_engine_jags()] when `"lbb"` is in
#'   `methods`.
#' @param robustness Logical. Also compute the LBB prior-robustness band
#'   (`bb0_lo/hi`, `fm_lo/hi`, `robust_flag`) per fitted species. Costs ~9x the
#'   JAGS time, so it is off by default. See [lbb_robustness()].
#' @param production Logical. Add the production-based exploitation read
#'   (Kolding's modified Cadima estimator: E = F/Z against the sustainable share
#'   of production by trophic level) to species and group rows, plus each
#'   taxon's `catch_share` of sampled catch. See [assess_production()].
#'   Default `TRUE`.
#' @param by_gear Logical. Also assess each taxon separately for every gear
#'   with measured fish on at least `min_gear_trips` trips (when two or more gears
#'   qualify), and mark the `reference_gear`: the gear whose catch reaches
#'   closest to Linf, least distorted by gear selectivity. Robustness runs on
#'   the pooled read only. Pooled rows carry `gear = "all"`. Default `FALSE`.
#' @param min_gear_trips Minimum trips with measured fish for a per-gear read.
#'   Default 100.
#' @param group_layer Logical. Also assess coarse (genus/family) taxa with the
#'   group-level layer and append them to the output. Default `TRUE`.
#' @param n_groups Integer. Coarse taxa to assess per country. Default 15.
#' @param fao_areas Named list mapping country key to FAO area codes for the
#'   regional group priors (e.g. `list(kenya = c(51, 57), timor = c(57, 71))`). `NULL`
#'   reads `stock_assessment$fao_areas` from the configuration.
#' @param upload Logical. Upload the versioned parquet to cloud storage.
#'   Default `TRUE` (the pipeline); set `FALSE` for local analysis runs so a
#'   network or credentials hiccup at the end cannot discard the results.
#' @param log_threshold The logging threshold. Default `logger::DEBUG`.
#' @param package Name of the package whose `inst/conf.yml` to read. Default
#'   `"coasts"`.
#'
#' @return Invisibly, the long tibble of per-taxon, per-method (and per-gear)
#'   assessments with quality flags; its `"summary"` attribute holds the
#'   one-row-per-stock table from [summarise_stock_status()]. With
#'   `upload = TRUE` both are written as versioned parquets, named by
#'   `stock_assessment$results` and `stock_assessment$summary` in
#'   `inst/conf.yml`. Stops with a `fishbase_unavailable`
#'   error, uploading nothing, when FishBase cannot be read.
#'
#' @keywords workflow modeling
#' @export
run_stock_assessment <- function(
  n_species = 5L,
  countries = c("kenya", "mozambique", "zanzibar", "timor"),
  methods = c("lbi", "lbb"),
  start_date = "2024-01-01",
  lbb_engine = NULL,
  robustness = FALSE,
  production = TRUE,
  by_gear = FALSE,
  min_gear_trips = 100L,
  group_layer = TRUE,
  n_groups = 15L,
  fao_areas = NULL,
  upload = TRUE,
  log_threshold = logger::DEBUG,
  package = "coasts"
) {
  logger::log_threshold(log_threshold)
  conf <- read_config(package = package)

  # Default to the JAGS LBB engine when one is not supplied; it returns NULL
  # gracefully if JAGS/rjags is unavailable, so the framework still runs on
  # the indicator and SPR methods.
  if (is.null(lbb_engine) && "lbb" %in% methods) {
    lbb_engine <- lbb_engine_jags
  }

  logger::log_info(
    "=== Stock assessment | {paste(countries, collapse = ', ')} ",
    "| top {n_species} species ==="
  )

  landings <- purrr::map_dfr(countries, function(country) {
    logger::log_info("Downloading validated landings for {country} ...")
    download_parquet_from_cloud(
      prefix = paste0(
        conf$api$trips[[country]]$validated$cloud_path,
        "/",
        conf$api$trips[[country]]$validated$file_prefix
      ),
      provider = conf$storage$google$key,
      options = conf$storage$google$options,
      bucket_name = conf$api$trips$bucket
    ) |>
      dplyr::filter(
        !is.na(.data$gaul_2_name),
        .data$landing_date >= as.Date(.env$start_date)
      ) |>
      # Feeds disagree on column types (Kenya's catch_outcome is character,
      # Zanzibar's integer), which breaks the row-bind across countries.
      dplyr::mutate(
        dplyr::across(dplyr::any_of("catch_outcome"), as.character),
        dplyr::across(dplyr::any_of("n_catch"), as.integer),
        country = .env$country
      )
  })

  if (nrow(landings) == 0) {
    logger::log_warn("Pipeline stopped: no landings after filtering.")
    return(invisible(NULL))
  }

  # Rank a generous species-level pool, then keep only finfish — species with a
  # FishBase growth estimate — so the length-based track excludes invertebrates
  # (crabs, lobsters, octopus) that need molt/carapace methods, not VBGF LBB.
  candidates <- select_priority_species(landings, n_species = n_species * 5L)
  # Teleost growth/length methods are not valid for sharks, rays or
  # invertebrates: screen them out before ranking.
  fb_version <- resolve_db_version(conf)
  eligible <- .fb_retry(
    function() .length_method_eligible(candidates$scientific_name, version = fb_version, alpha3_codes = candidates$catch_taxon),
    ok = function(x) isTRUE(attr(x, "fishbase_ok")),
    what = "taxon screening", version = fb_version
  )
  candidates <- candidates |>
    dplyr::semi_join(dplyr::filter(eligible, .data$eligible), by = "scientific_name")
  priors <- .fb_retry(
    function() get_life_history_priors(candidates$scientific_name, version = fb_version),
    ok = function(x) any(!is.na(x$linf)),
    what = "species priors", version = fb_version
  )

  priority <- candidates |>
    dplyr::left_join(
      priors |> dplyr::select("scientific_name", "linf"),
      by = "scientific_name"
    ) |>
    dplyr::filter(!is.na(.data$linf)) |>
    dplyr::group_by(.data$country) |>
    dplyr::slice_min(.data$rank, n = n_species, with_ties = FALSE) |>
    dplyr::ungroup() |>
    dplyr::select(-"linf")

  logger::log_info(
    "Finfish retained for length-based assessment: {nrow(priority)} ",
    "(from {nrow(candidates)} species-level candidates)."
  )

  # Trophic levels set the harvestable share x of production.
  trophic <- if (isTRUE(production)) {
    .fb_retry(
      function() get_trophic_levels(priority$scientific_name, version = fb_version, alpha3_codes = priority$catch_taxon),
      ok = function(x) nrow(x) > 0,
      what = "species trophic levels", version = fb_version
    )
  } else {
    tibble::tibble(scientific_name = character(), trophic_level = numeric())
  }
  tl_of <- function(sci) {
    v <- trophic$trophic_level[trophic$scientific_name == sci]
    if (length(v) > 0) v[[1]] else NA_real_
  }

  assessments <- purrr::pmap_dfr(
    list(priority$country, priority$scientific_name),
    function(country, sci) {
      assess_species_stock(
        landings = dplyr::filter(landings, .data$country == .env$country),
        scientific_name = sci,
        priors = dplyr::filter(priors, .data$scientific_name == .env$sci),
        methods = methods,
        lbb_engine = lbb_engine,
        robustness = robustness,
        production = production,
        trophic_level = tl_of(sci)
      ) |>
        dplyr::mutate(country = .env$country, .before = 1)
    }
  ) |>
    dplyr::mutate(gear = "all", .after = "country")

  # Per-gear reads where at least two gears each have enough trips measured.
  if (isTRUE(by_gear)) {
    gear_rows <- purrr::pmap_dfr(
      list(priority$country, priority$scientific_name),
      function(country, sci) {
        land_c <- dplyr::filter(landings, .data$country == .env$country)
        gears <- .gears_with_trips(land_c, sci, min_trips = min_gear_trips)
        purrr::map_dfr(gears, function(g) {
          logger::log_info("Per-gear read: {sci} | {g}")
          assess_species_stock(
            landings = dplyr::filter(land_c, .data$gear == .env$g),
            scientific_name = sci,
            priors = dplyr::filter(priors, .data$scientific_name == .env$sci),
            methods = methods,
            lbb_engine = lbb_engine,
            robustness = FALSE,
            production = production,
            trophic_level = tl_of(sci)
          ) |>
            dplyr::mutate(country = .env$country, gear = .env$g, .before = 1)
        })
      }
    )
    assessments <- dplyr::bind_rows(assessments, gear_rows)
  }

  assessments <- assessments |>
    dplyr::left_join(
      priority |>
        dplyr::select("country", "scientific_name", "catch_taxon", "rank",
          "rank_basis"),
      by = c("country", "scientific_name")
    )

  qual_summary <- assessments$quality |>
    table() |>
    (\(x) paste(names(x), x, sep = ":", collapse = " "))()
  logger::log_info(
    "Assessment complete: {nrow(assessments)} rows | quality {qual_summary}."
  )

  # Per-species rows get a scale discriminator so the group-level rows stack
  # into one long table; differing method columns fill with NA under bind_rows.
  results <- dplyr::mutate(assessments, scale = "species")

  if (isTRUE(group_layer)) {
    fao_areas <- fao_areas %||% conf$stock_assessment$fao_areas
    group_assessments <- tryCatch(
      assess_group_layer(
        landings,
        n_groups = n_groups,
        fao_areas = fao_areas,
        version = resolve_db_version(conf),
        production = production,
        by_gear = by_gear,
        min_gear_trips = min_gear_trips
      ),
      error = function(e) {
        # A FishBase outage must stop the run, not quietly drop the groups.
        if (inherits(e, "fishbase_unavailable")) {
          stop(e)
        }
        logger::log_warn("Group layer failed: {conditionMessage(e)}")
        tibble::tibble()
      }
    )
    if (nrow(group_assessments) > 0) {
      results <- dplyr::bind_rows(results, group_assessments)
      g_status <- group_assessments$group_status |>
        table() |>
        (\(x) paste(names(x), x, sep = ":", collapse = " "))()
      logger::log_info(
        "Group layer: {nrow(group_assessments)} coarse-taxon rows | ",
        "status {g_status}."
      )
    }
  }

  if (isTRUE(production)) {
    results <- dplyr::left_join(
      results, .catch_share(landings),
      by = c("country", "scientific_name")
    )
  }
  if (isTRUE(by_gear)) {
    results <- .mark_reference_gear(results)
  }

  # One row per stock, for dashboards and reports.
  summary <- summarise_stock_status(results)
  logger::log_info(
    "Stock summary: {nrow(summary)} stocks | reliability ",
    "{paste(names(table(summary$reliability)), table(summary$reliability), sep = ':', collapse = ' ')}."
  )

  if (isTRUE(upload)) {
    upload_parquet_to_cloud(
      data = results,
      prefix = conf$stock_assessment$results$file_prefix,
      provider = conf$storage$google$key,
      options = conf$storage$google$options
    )
    upload_parquet_to_cloud(
      data = summary,
      prefix = conf$stock_assessment$summary$file_prefix,
      provider = conf$storage$google$key,
      options = conf$storage$google$options
    )
  }
  attr(results, "summary") <- summary

  logger::log_info("=== Stock assessment pipeline complete ===")
  invisible(results)
}
