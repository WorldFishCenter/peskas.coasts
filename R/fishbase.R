#' Pull a Table from Both FishBase and SeaLifeBase
#'
#' Downloads the same table from both the FishBase and SeaLifeBase servers and
#' row-binds the results, adding a `server` column to identify the source.
#'
#' @param tbl_name A character string naming the rfishbase table to retrieve
#'   (e.g. `"species"`, `"families"`, `"ecology"`, `"estimate"`,
#'   `"faoareas"`).
#' @param version The FishBase / SeaLifeBase data release to read, e.g.
#'   `"25.04"`. Defaults to `"latest"`, which follows whatever release the
#'   installed `rfishbase` points at and therefore changes underneath a
#'   pipeline without warning. See [resolve_db_version()].
#'
#' @return A tibble combining rows from both servers with an additional
#'   `server` column (`"fishbase"` or `"sealifebase"`).
#'
#' @keywords internal
get_combined_tbl <- function(tbl_name, version = "latest") {
  key <- paste(tbl_name, version)
  if (!is.null(fb_cache[[key]])) {
    return(fb_cache[[key]])
  }
  tbl <- dplyr::bind_rows(
    rfishbase::fb_tbl(tbl_name, server = "fishbase", version = version) |>
      dplyr::mutate(server = "fishbase"),
    rfishbase::fb_tbl(tbl_name, server = "sealifebase", version = version) |>
      dplyr::mutate(server = "sealifebase")
  )
  if (isTRUE(fb_cache$active)) {
    fb_cache[[key]] <- tbl
  }
  tbl
}

# Tables read during one enrich_taxa() run: rfishbase downloads the whole
# table on every call.
fb_cache <- new.env(parent = emptyenv())

#' Resolve the FishBase / SeaLifeBase Data Release
#'
#' Determines which FishBase / SeaLifeBase data release the taxa functions
#' read. Resolution order is: the explicit `version` argument, then the
#' `metadata.fishbase.db_version` configuration key, then `"latest"`.
#'
#' @param conf A configuration list as returned by [read_config()].
#' @param version Optional release string, e.g. `"25.04"`. If `NULL` (default)
#'   the value is taken from configuration.
#'
#' @return A length-one character vector: either `"latest"` or a release
#'   string that exists on **both** servers.
#'
#' @details
#' `rfishbase::fb_tbl()` defaults to `"latest"`, which is not a fixed dataset:
#' it follows whatever release the installed `rfishbase` points at, so a
#' container rebuild silently moves the reference data underneath a pipeline.
#' That is not hypothetical. Releases 26.06 / 26.07 still carry `Caesionidae`
#' and `Scaridae` as family names but with no species attached, so any taxon
#' whose reference name is one of those expands to nothing, receives no
#' coefficients, and weighs `NA` — which sums to zero without raising an
#' error. That is what removed `CJX` and `PWT` from Timor-Leste's portal.
#'
#' The release is validated against [rfishbase::available_releases()] for each
#' server separately, because the two do not publish in lockstep: FishBase has
#' `21.06` and SeaLifeBase does not. A single release is passed to both
#' servers, so a release only one of them publishes is rejected here rather
#' than failing halfway through a run.
#'
#' The default is `"latest"` so that nothing changes for a country that has
#' not opted in. Pin the release in configuration — `"latest"` is the drift.
#'
#' @keywords internal
resolve_db_version <- function(conf, version = NULL) {
  version <- version %||% conf$metadata$fishbase$db_version %||% "latest"

  version <- as.character(version)
  if (length(version) != 1 || is.na(version) || !nzchar(version)) {
    stop(
      "`db_version` must be a single release string, e.g. \"25.04\", or ",
      "\"latest\"."
    )
  }

  if (identical(version, "latest")) {
    return(version)
  }

  for (server in c("fishbase", "sealifebase")) {
    releases <- suppressMessages(rfishbase::available_releases(server))
    if (!version %in% releases) {
      stop(
        "FishBase release \"",
        version,
        "\" is not published by ",
        server,
        ". Available: ",
        paste(releases, collapse = ", "),
        ". Both servers are read at the same release, so it must exist on ",
        "both."
      )
    }
  }

  version
}

#' Build a Unified Taxonomy Backbone from FishBase and SeaLifeBase
#'
#' Joins the `species` and `families` tables from both FishBase and
#' SeaLifeBase into a single reference table with scientific names and
#' higher-level taxonomy.
#'
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return A tibble with columns: `SpecCode`, `sci_name`, `Genus`, `Species`,
#'   `Family`, `Order`, `Class`, `server`.
#'
#' @keywords internal
get_taxa_backbone <- function(version = "latest") {
  spp <- get_combined_tbl("species", version = version)
  fam <- get_combined_tbl("families", version = version)

  spp |>
    dplyr::select("SpecCode", "Genus", "Species", "FamCode", "server") |>
    tidyr::unite("sci_name", "Genus", "Species", sep = " ", remove = FALSE) |>
    dplyr::left_join(
      fam |> dplyr::select("FamCode", "Family", "Order", "Class", "server"),
      by = c("FamCode", "server")
    ) |>
    dplyr::select(-"FamCode")
}

#' Resolve the FAO Major Fishing Area Filter
#'
#' Determines which FAO major fishing area codes to restrict species to.
#' Resolution order is: the explicit `fao_areas` argument, then the
#' `metadata.fishbase.fao_areas` configuration key, then a default of
#' `c(51, 57)` — the Western and Eastern Indian Ocean.
#'
#' @param conf A configuration list as returned by [read_config()].
#' @param fao_areas Optional numeric vector of FAO major fishing area codes. If
#'   `NULL` (default) the value is taken from configuration.
#'
#' @return An integer vector of FAO area codes.
#'
#' @details
#' Releases up to 4.5.0 hardcoded the area as `57`, annotated "Western Indian
#' Ocean". That annotation was wrong. FAO Area 57 is the **Eastern** Indian
#' Ocean; the Western Indian Ocean — the water Kenya, Mozambique and Zanzibar
#' actually fish — is Area **51**.
#'
#' The default from 4.6.0 is `c(51, 57)` rather than 51 alone, because
#' FishBase's area assignments are incomplete at family level. Restricting to 51
#' by itself drops 19 taxon codes entirely, among them `CLP` — Clupeidae,
#' "Herrings, sardines nei" — whose 15 backbone species all carry area
#' assignments, 2 of which include 57 and none of which include 51. Dropping a
#' major Kenyan and Zanzibari fishery to a gap in reference metadata is the
#' wrong trade.
#'
#' Because the filter is a disjunction, `c(51, 57)` is a strict superset of
#' pre-4.6.0 output: every species that resolved before still resolves. Pass
#' `fao_areas = 57` to reproduce pre-4.6.0 output exactly.
#'
#' Countries outside the Indian Ocean must set the key — Timor-Leste, for
#' example, straddles Areas 57 and 71 (Indian Ocean, Eastern; Pacific, Western Central).
#'
#' @keywords internal
resolve_fao_areas <- function(conf, fao_areas = NULL) {
  fao_areas <- fao_areas %||% conf$metadata$fishbase$fao_areas %||% c(51, 57)

  fao_areas <- as.integer(fao_areas)
  fao_areas <- fao_areas[!is.na(fao_areas)]

  if (length(fao_areas) == 0) {
    stop(
      "`fao_areas` resolved to no usable FAO area codes. Provide at least one ",
      "integer code, e.g. 51 (Indian Ocean, Western) or 71 (Pacific, Western ",
      "Central)."
    )
  }

  fao_areas
}

#' Restrict Expanded Taxa to One or More FAO Major Fishing Areas
#'
#' Joins the `faoareas` table from both servers onto an expanded taxa table and
#' keeps only species recorded in the requested FAO major fishing areas.
#' Species with no area assignment at all are always retained.
#'
#' @param expanded A table as returned by [expand_taxonomic_info()].
#' @param fao_areas An integer vector of FAO major fishing area codes.
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return `expanded`, filtered, with the `AreaCode` column dropped.
#'
#' @keywords internal
filter_by_fao_area <- function(expanded, fao_areas, version = "latest") {
  faoareas <- get_combined_tbl("faoareas", version = version) |>
    dplyr::filter(.data$SpecCode %in% expanded$SpecCode) |>
    dplyr::select("SpecCode", "AreaCode", "server")

  expanded |>
    dplyr::left_join(faoareas, by = c("SpecCode", "server")) |>
    dplyr::filter(.data$AreaCode %in% c(NA_integer_, fao_areas)) |>
    dplyr::select(-"AreaCode")
}

#' Expand Taxa to FishBase / SeaLifeBase Species Matches
#'
#' Given a data frame of taxa names, searches FishBase and SeaLifeBase for
#' matching species. Matching is attempted at multiple taxonomic ranks: species
#' (binomial), genus, family, order, and class. This allows coarser records
#' (e.g. `"Lutjanidae spp"`) to expand to all species in that family.
#'
#' @param data A data frame with at minimum the following columns:
#'   - `alpha3_code`: FAO 3-alpha (interagency) code identifying the taxon
#'     group, e.g. `"EMP"` for emperors. Passed through untouched.
#'   - `scientific_name`: Scientific name at any taxonomic rank; trailing
#'     ` spp` is stripped before matching.
#' @param strip_parentheticals Logical. If `TRUE`, a trailing parenthetical is
#'   removed from `scientific_name` before matching, so that
#'   `"Haemulidae (=Pomadasyidae)"` matches the family `Haemulidae`. Defaults to
#'   `FALSE`, which preserves the historical behaviour of leaving such names
#'   unmatched. See Details.
#' @param version FishBase / SeaLifeBase release to read. Defaults to
#'   `"latest"`, which is not a fixed dataset — see [resolve_db_version()].
#' @param aliases Extra names to search per `alpha3_code`, from
#'   [taxa_search_aliases()]. They are added to `scientific_name`, never
#'   replace it. `NULL` searches `scientific_name` only.
#'
#' @return A tibble with columns:
#'   - `alpha3_code`: Passed through from input.
#'   - `original_name`: The original `scientific_name` value, also for species
#'     found through an alias.
#'   - `SpecCode`: FishBase / SeaLifeBase species identifier.
#'   - `species_found`: Matched binomial species name.
#'   - `server`: Source database (`"fishbase"` or `"sealifebase"`).
#'
#' @details
#' The function builds a lookup dictionary by pivoting the taxonomy backbone
#' wide-to-long across ranks, so a single join resolves names at any level.
#' Records that do not match any rank are dropped (inner join) and the names
#' that were dropped are logged at WARN. A name can go from matching to
#' unmatched purely because the underlying release changed: 26.06 / 26.07 keep
#' `Caesionidae` and `Scaridae` as family names but attach no species to
#' either, so both silently expand to nothing. Pin `version` and read the
#' warning.
#'
#' Matching is against the FishBase / SeaLifeBase backbone only. It therefore
#' resolves nothing for names that are not ranks those databases carry —
#' tribes (`"Thunnini"`), infraorders (`"Reptantia"`, `"Brachyura"`), informal
#' groupings (`"Osteichthyes"`, `"Algae"`, `"Selachimorpha"`) — nor for
#' superseded binomials (`"Leiognathus equulus"`, which FishBase now lists as
#' *Leiognathus equula*). Codes listed in [taxa_search_aliases()] are also
#' searched under the names given there.
#'
#' `strip_parentheticals` exists because some FAO names carry an alternative
#' name in brackets. Three appear in the Peskas frame:
#' `"Haemulidae (=Pomadasyidae)"`, `"Selachimorpha (Pleurotremata)"` and
#' `"Labridae (ex Scaridae)"`. It is off by default because turning it on
#' changes results for taxa that existing pipelines already publish: with it on,
#' `Labridae` gains 569 species where today it matches nothing. `GRX`
#' (*Haemulidae*) and `SKH` resolve through [taxa_search_aliases()] either way.
#' Enable it deliberately, per pipeline, and re-baseline when you do.
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' taxa <- data.frame(
#'   alpha3_code = c("LEN", "SNA"),
#'   scientific_name = c("Lethrinus nebulosus", "Lutjanidae")
#' )
#' expand_taxonomic_info(taxa)
#'
#' # Resolve names that carry a bracketed synonym
#' expand_taxonomic_info(
#'   data.frame(alpha3_code = "GRX", scientific_name = "Haemulidae (=Pomadasyidae)"),
#'   strip_parentheticals = TRUE
#' )
#' }
expand_taxonomic_info <- function(
  data,
  strip_parentheticals = FALSE,
  version = "latest",
  aliases = taxa_search_aliases()
) {
  master_taxa <- get_taxa_backbone(version = version)

  taxa_dictionary <- master_taxa |>
    dplyr::mutate(species_found = .data$sci_name) |>
    tidyr::pivot_longer(
      cols = c("sci_name", "Genus", "Family", "Order", "Class"),
      names_to = "rank_level",
      values_to = "search_name"
    ) |>
    dplyr::select("SpecCode", "species_found", "search_name", "server") |>
    dplyr::filter(!is.na(.data$search_name)) |>
    dplyr::distinct()

  searched <- data |>
    dplyr::mutate(
      search_name = stringr::str_replace(.data$scientific_name, " spp$", ""),
      search_name = if (isTRUE(strip_parentheticals)) {
        stringr::str_squish(
          stringr::str_remove(.data$search_name, "\\s*\\([^)]*\\)")
        )
      } else {
        .data$search_name
      }
    )
  if (!is.null(aliases)) {
    searched <- dplyr::bind_rows(
      searched,
      dplyr::inner_join(
        dplyr::distinct(data, .data$alpha3_code, .data$scientific_name),
        dplyr::select(aliases, "alpha3_code", search_name = "scientific_name"),
        by = "alpha3_code",
        relationship = "many-to-many"
      ) |>
        # A name the caller already searches for that code would count its
        # species twice.
        dplyr::anti_join(searched, by = c("alpha3_code", "search_name"))
    )
  }

  matched <- searched |>
    dplyr::inner_join(taxa_dictionary, by = "search_name") |>
    dplyr::select(
      "alpha3_code",
      original_name = "scientific_name",
      "SpecCode",
      "species_found",
      "server"
    ) |>
    dplyr::distinct() |>
    dplyr::as_tibble()

  dropped <- setdiff(unique(data$scientific_name), matched$original_name)
  if (length(dropped) > 0) {
    logger::log_warn(glue::glue(
      "{length(dropped)} of {dplyr::n_distinct(data$scientific_name)} taxa \\
       names matched no FishBase/SeaLifeBase species and were dropped: \\
       {paste(dropped, collapse = ', ')}"
    ))
  }

  matched
}

#' Extra names to search for taxa FishBase files under another name
#'
#' @description
#' Some FAO (ASFIS) reference names match no species in the FishBase /
#' SeaLifeBase backbone: a genus has moved, an ending is spelt differently, or
#' the name is a rank the backbone does not carry. Such a code gets no species,
#' so no traits, no length limits and no length-weight coefficients. This table
#' gives the names to search for it instead, one row per name, and is the one
#' list every Peskas pipeline uses.
#'
#' [expand_taxonomic_info()] searches these names **in addition** to the name it
#' is given, so nothing that already matches can lose species. The Mozambique
#' and Zanzibar pipelines replace the reference name with them, which gives the
#' same result because of the rule below.
#'
#' @details
#' Add a row only where the code's reference name matches nothing in the
#' backbone at the pinned release. Take the name the FishBase or SeaLifeBase
#' synonyms table points to, and confirm it is the same fish: species code,
#' common name and author. `CLP` is the one exception: *Clupeidae* still
#' matches, but none of its species is recorded in FAO 51, so replacing it
#' there gives the same result as adding to it. Four groups:
#'
#' \describe{
#'   \item{Synonyms}{Names valid when ASFIS was written and since moved to
#'     another genus. Most are carangids, *Carangoides* having been split across
#'     *Ferdauia*, *Platycaranx*, *Atropus*, *Turrum* and *Kaiwarinus*; then
#'     cuttlefish (*Sepia* split across *Rhombosepion*, *Ascarosepion* and
#'     *Acanthosepion*), mullets and ponyfish. `VMX` is *Valamugil*, a genus the
#'     backbone no longer carries; its species went to *Osteomugil* and
#'     *Moolgarda*, so both are searched. `GQV` (*Plectorhinchus orientalis*) is
#'     a synonym of *P. vittatus* and a misapplied name for *P. picus*; only the
#'     former is used.}
#'   \item{Spellings}{`CEJ`, `ESR`, `KHF`, `LGE`, `PKT`, `RPO`, `RQF`, `SYQ`,
#'     `YDZ` and `ZEV` differ from FishBase by an epithet ending or a doubled
#'     consonant. `CEJ`'s author differs between ASFIS and FishBase, but the
#'     synonym record and the common name agree.}
#'   \item{Ranks the backbone does not carry}{`TUN` is the tribe *Thunnini*, so
#'     its five genera are searched. `SKH` is the superorder *Selachimorpha*,
#'     searched as *Carcharhiniformes*. FishBase moved the tropical sardines out
#'     of `CLP`'s *Clupeidae* into *Dorosomatidae*, which is searched too.}
#'   \item{Broken ASFIS strings}{`HES` is truncated
#'     (`Herklotsichthys quadrimaculat.`) and `GRX` carries a parenthetical,
#'     `Haemulidae (=Pomadasyidae)`.}
#' }
#'
#' `CRA` (*Brachyura*) and `CUX` (*Holothuroidea*) are deliberately absent:
#' choosing a target would mean deciding which crab or sea cucumber families a
#' country lands, not reading a synonym off a table.
#'
#' @return A tibble with `alpha3_code`, `scientific_name` and `rank`
#'   (`"Species"`, `"Genus"`, `"Family"` or `"Order"`). Several rows may share an
#'   `alpha3_code`; all of them are searched.
#' @keywords taxa
#' @export
taxa_search_aliases <- function() {
  dplyr::tribble(
    ~alpha3_code, ~scientific_name, ~rank,
    "CEJ", "Cociella crocodilus",             "Species",
    "CLP", "Dorosomatidae",                   "Family",
    "CRF", "Ferdauia ferdau",                 "Species",
    "EJH", "Rhombosepion prashadi",           "Species",
    "EJX", "Ascarosepion latimanus",          "Species",
    "ESR", "Stolephorus commersonnii",        "Species",
    "EYV", "Thrissina vitrirostris",          "Species",
    "GQV", "Plectorhinchus vittatus",         "Species",
    "GRX", "Haemulidae",                      "Family",
    "HES", "Herklotsichthys quadrimaculatus", "Species",
    "IAH", "Acanthosepion pharaonis",         "Species",
    "IDY", "Planiliza alata",                 "Species",
    "KHF", "Charybdis feriata",               "Species",
    "LCZ", "Equulites leuciscus",             "Species",
    "LGE", "Leiognathus equula",              "Species",
    "LGU", "Karalla dussumieri",              "Species",
    "LTD", "Scyris indica",                   "Species",
    "LZD", "Chelon dumerili",                 "Species",
    "LZM", "Planiliza macrolepis",            "Species",
    "LZV", "Ellochelon vaigiensis",           "Species",
    "NAP", "Mierspenaeopsis sculptilis",      "Species",
    "NGC", "Turrum coeruleopinnatum",         "Species",
    "NGH", "Platycaranx chrysophrys",         "Species",
    "NGQ", "Kaiwarinus equula",               "Species",
    "NGR", "Atropus armatus",                 "Species",
    "NGS", "Platycaranx malabaricus",         "Species",
    "NGU", "Turrum fulvoguttatum",            "Species",
    "NGY", "Turrum gymnostethus",             "Species",
    "OJD", "Uroteuthis duvaucelii",           "Species",
    "OQC", "Octopus cyanea",                  "Species",
    "PKT", "Pomadasys multimaculatus",        "Species",
    "RPO", "Parupeneus macronemus",           "Species",
    "RQF", "Parupeneus heptacantha",          "Species",
    "SKH", "Carcharhiniformes",               "Order",
    "SRQ", "Ratabulus prionotus",             "Species",
    "SYQ", "Strongylura leiurus",             "Species",
    "TUN", "Allothunnus",                     "Genus",
    "TUN", "Auxis",                           "Genus",
    "TUN", "Euthynnus",                       "Genus",
    "TUN", "Katsuwonus",                      "Genus",
    "TUN", "Thunnus",                         "Genus",
    "ULE", "Atropus mentalis",                "Species",
    "UPG", "Upeneus taeniopterus",            "Species",
    "UTI", "Deveximentum insidiator",         "Species",
    "VCC", "Moolgarda crenilabis",            "Species",
    "VMC", "Osteomugil cunnesius",            "Species",
    "VMH", "Moolgarda seheli",                "Species",
    "VMX", "Osteomugil",                      "Genus",
    "VMX", "Moolgarda",                       "Genus",
    "YDZ", "Synodontis zambezensis",          "Species",
    "ZEV", "Zebrasoma velifer",               "Species"
  )
}

#' Length-Weight Coefficients for Expanded Taxa
#'
#' Attaches length-weight relationship coefficients (`a`, `b`) from the
#' FishBase / SeaLifeBase `poplw` table to an expanded taxa table, keyed
#' `alpha3_code` -> species -> coefficients.
#'
#' @param expanded A table as returned by [expand_taxonomic_info()], optionally
#'   already restricted to an FAO area. Must contain `alpha3_code`,
#'   `original_name`, `SpecCode`, `species_found` and `server`.
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return A tibble with one row per taxon code and published coefficient
#'   record:
#'   - `alpha3_code`, `original_name`, `SpecCode`, `species_found`, `server`:
#'     carried through from `expanded`.
#'   - `Type`: the length measurement the coefficients are expressed in
#'     (`"TL"`, `"FL"`, `"SL"`, `"WD"`, `"NG"`, `"OT"`, `"PC"`, ...).
#'   - `EsQ`: FishBase's "questionable estimate" flag.
#'   - `a`, `b`: the coefficients of `W = a * L^b`.
#'   - `aTL`: `a` converted to total length, where FishBase provides it.
#'   - `LengthMin`, `LengthMax`: length range the relationship was fitted over.
#'   - `Number`, `Sex`, `Locality`, `C_Code`: study metadata, retained so that
#'     separate published studies stay distinct rows.
#'
#' @details
#' **No filtering on `Type` or `EsQ` is applied.** All measurement types are
#' returned, and it is the caller's job to decide which to keep. This is
#' deliberate: restricting to `Type == "TL"` was measured to discard more than
#' half the matched species for several taxon codes (for Timor-Leste's taxa:
#' `CJX` 10 -> 3 species, `EMP` 25 -> 12, `MOB` 9 -> 4, `YDX` 11 -> 4), which
#' shifts any estimate that aggregates coefficients across a taxon code. Use
#' `EsQ` to drop questionable estimates if wanted, e.g.
#' `dplyr::filter(is.na(EsQ) | tolower(EsQ) != "yes")`.
#'
#' Both servers are queried, so invertebrates and algae — which are absent from
#' FishBase and only present in SeaLifeBase — receive coefficients too.
#'
#' @seealso [get_length_length_coeffs()], [get_taxa_morphometrics()]
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' taxa <- data.frame(
#'   alpha3_code = c("EMP", "OCZ"),
#'   scientific_name = c("Lethrinidae", "Octopus spp")
#' )
#' lw <- taxa |>
#'   expand_taxonomic_info() |>
#'   get_length_weight_coeffs()
#' }
get_length_weight_coeffs <- function(expanded, version = "latest") {
  target_codes <- unique(expanded$SpecCode)

  get_combined_tbl("poplw", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes) |>
    dplyr::select(
      "SpecCode",
      "server",
      "Type",
      "EsQ",
      "a",
      "b",
      "aTL",
      "LengthMin",
      "LengthMax",
      "Number",
      "Sex",
      "Locality",
      "C_Code"
    ) |>
    dplyr::inner_join(
      expanded |>
        dplyr::select(
          "alpha3_code",
          "original_name",
          "SpecCode",
          "species_found",
          "server"
        ) |>
        dplyr::distinct(),
      by = c("SpecCode", "server"),
      relationship = "many-to-many"
    ) |>
    dplyr::select(
      "alpha3_code",
      "original_name",
      "SpecCode",
      "species_found",
      "server",
      "Type",
      "EsQ",
      "a",
      "b",
      "aTL",
      "LengthMin",
      "LengthMax",
      "Number",
      "Sex",
      "Locality",
      "C_Code"
    ) |>
    dplyr::distinct() |>
    dplyr::as_tibble()
}

#' Length-Length Conversion Coefficients for Expanded Taxa
#'
#' Attaches length-length conversion coefficients from the FishBase /
#' SeaLifeBase `popll` table to an expanded taxa table. These convert one length
#' measurement into another via `Length1 = aL + bL * Length2` — note the
#' direction: **`Length2` is the predictor** — which is required whenever a
#' survey records a different length type from the one the length-weight
#' coefficients are expressed in.
#'
#' @param expanded A table as returned by [expand_taxonomic_info()], optionally
#'   already restricted to an FAO area.
#' @param length_types Character vector of length measurement codes to keep.
#'   Both `Length1` and `Length2` must be in this set. Defaults to
#'   `c("TL", "FL")` — total and fork length. Pass `NULL` to apply no filter.
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return A tibble with:
#'   - `alpha3_code`, `original_name`, `SpecCode`, `species_found`, `server`:
#'     carried through from `expanded`.
#'   - `Length1`, `Length2`: the measurement types converted from and to.
#'   - `aL`, `bL`: intercept and slope of the conversion.
#'   - `LengthMin`, `LengthMax`, `Number`, `Sex`, `r2`: study metadata.
#'
#' @details
#' Note the naming: the `popll` table calls the conversion coefficients `a` and
#' `b`, the same names the length-*weight* table uses for entirely different
#' quantities. They are renamed to `aL` / `bL` here so that the two tables can
#' be joined without collision.
#'
#' **The direction is `Length1 = aL + bL * Length2`, not the reverse.**
#' Releases up to 4.9.0 documented it backwards. Reading it the wrong way round
#' inverts every ratio, which is worse than not converting at all. The data
#' settles it: over FishBase 25.04, rows with `Length1 = "TL"`,
#' `Length2 = "FL"` have a median `bL` of 1.052 (n = 6,641) and
#' `Length1 = "TL"`, `Length2 = "SL"` a median of 1.204 (n = 8,848). Total
#' length exceeds both fork and standard length, and standard length by more,
#' so `bL` can only be the multiplier *onto* `Length2`.
#'
#' This is load-bearing wherever a survey's recorded length type differs from
#' the coefficient type. Timor-Leste's v1 survey form records fork length while
#' its coefficients are predominantly total length, so without this conversion
#' every v1 catch record carrying a measured length yields no weight at all.
#'
#' @seealso [get_length_weight_coeffs()], [get_taxa_morphometrics()]
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' taxa <- data.frame(
#'   alpha3_code = "EMP",
#'   scientific_name = "Lethrinidae"
#' )
#' ll <- taxa |>
#'   expand_taxonomic_info() |>
#'   get_length_length_coeffs()
#' }
get_length_length_coeffs <- function(
  expanded,
  length_types = c("TL", "FL"),
  version = "latest"
) {
  target_codes <- unique(expanded$SpecCode)

  ll <- get_combined_tbl("popll", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes)

  if (!is.null(length_types)) {
    ll <- ll |>
      dplyr::filter(
        .data$Length1 %in% length_types,
        .data$Length2 %in% length_types
      )
  }

  ll |>
    dplyr::select(
      "SpecCode",
      "server",
      "Length1",
      "Length2",
      aL = "a",
      bL = "b",
      "LengthMin",
      "LengthMax",
      "Number",
      "Sex",
      "r2"
    ) |>
    dplyr::inner_join(
      expanded |>
        dplyr::select(
          "alpha3_code",
          "original_name",
          "SpecCode",
          "species_found",
          "server"
        ) |>
        dplyr::distinct(),
      by = c("SpecCode", "server"),
      relationship = "many-to-many"
    ) |>
    dplyr::select(
      "alpha3_code",
      "original_name",
      "SpecCode",
      "species_found",
      "server",
      "Length1",
      "Length2",
      "aL",
      "bL",
      "LengthMin",
      "LengthMax",
      "Number",
      "Sex",
      "r2"
    ) |>
    dplyr::distinct() |>
    dplyr::as_tibble()
}

#' Restate Length-Weight Coefficients on a Total-Length Basis
#'
#' Rescales `a` so that a length-weight pair published against fork, standard or
#' another length type reads as a pair against total length, using the
#' length-length conversions from the same expansion.
#'
#' @param length_weight Length-weight rows as returned by
#'   [get_length_weight_coeffs()]. Must carry `species_found`, `server`, `Type`,
#'   `a` and `b`.
#' @param length_length Length-length rows as returned by
#'   [get_length_length_coeffs()], from the **same** expansion so that
#'   `species_found` and `server` are keyed consistently. Build them with
#'   `length_types = NULL`: the default `c("TL", "FL")` keeps no standard-length
#'   pair, and `SL` is where the correction is largest.
#' @param max_intercept Numeric. Conversions whose intercept `aL` exceeds this
#'   in absolute value are discarded before the median is taken. Defaults to
#'   `1` (cm); a large intercept means the fit is not well approximated by the
#'   pure ratio applied here.
#'
#' @return `length_weight` with `a` restated and `Type` set to `"TL"` for every
#'   row that had a usable conversion. Rows with no conversion are returned
#'   **unchanged**, still carrying their original `Type`, so nothing is silently
#'   dropped. Filter on `Type == "TL"` afterwards if only restated pairs are
#'   wanted.
#'
#' @details
#' Given `W = a * L_type^b` and `L_type ~= ratio * TL`, substitution gives
#' `W = a * ratio^b * TL^b`. So `b` is unchanged and only `a` moves.
#'
#' The ratio comes from the POPLL table, which fits
#' `Length1 = aL + bL * Length2` — the **second** column is the predictor. A row
#' with `Length2 == "TL"` therefore gives `ratio = bL` for `Length1`, and a row
#' with `Length1 == "TL"` gives `ratio = 1 / bL` for `Length2`. Reading that fit
#' backwards inverts every ratio and moves weight by roughly `(1/r)^b / r^b` —
#' about 1.1x for fork length and 1.8x for standard length — so the direction is
#' asserted in the tests rather than left to the reader. Where several published
#' conversions exist for a species and type, the median is taken.
#'
#' Restating rather than filtering matters for coverage: keeping only
#' `Type == "TL"` was measured to discard more than half the matched species for
#' several taxon codes. Which rows to feed in is the caller's decision — pass
#' everything to restate every convertible pair, or pass only the taxa that have
#' no native total-length pair to leave the rest untouched.
#'
#' @seealso [get_length_weight_coeffs()], [get_length_length_coeffs()],
#'   [get_taxa_morphometrics()]
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' m <- get_taxa_morphometrics(taxa, length_types = NULL)
#' lw_tl <- convert_lw_to_tl(m$length_weight, m$length_length)
#'
#' # Restate only the taxa that have no native total-length pair
#' covered <- unique(m$length_weight$alpha3_code[m$length_weight$Type == "TL"])
#' lw_tl <- convert_lw_to_tl(
#'   dplyr::filter(m$length_weight, !alpha3_code %in% covered),
#'   m$length_length
#' )
#' }
convert_lw_to_tl <- function(length_weight, length_length, max_intercept = 1) {
  # `L_type ~= ratio * TL`, the fit's intercept set aside.
  ratios <- tl_conversions(length_length, max_intercept) |>
    dplyr::mutate(ratio = 1 / .data$slope) |>
    dplyr::group_by(.data$species_found, .data$server, .data$Type) |>
    dplyr::summarise(ratio = stats::median(.data$ratio), .groups = "drop")

  restated <- length_weight |>
    dplyr::left_join(ratios, by = c("species_found", "server", "Type")) |>
    dplyr::mutate(
      a = dplyr::if_else(
        is.na(.data$ratio),
        .data$a,
        .data$a * .data$ratio^.data$b
      ),
      Type = dplyr::if_else(is.na(.data$ratio), .data$Type, "TL")
    )

  n_restated <- sum(!is.na(restated$ratio))
  logger::log_info(
    "Restated {n_restated} of {nrow(length_weight)} length-weight pairs on a \\
     total-length basis"
  )

  dplyr::select(restated, -"ratio")
}

#' Total-length conversions from POPLL fits
#'
#' POPLL fits `Length1 = aL + bL * Length2`, the second column being the
#' predictor. Each fit between total length and one other length type becomes
#' `TL = intercept + slope * <Type>`, inverted when total length is the predictor.
#'
#' @param length_length Rows from [get_length_length_coeffs()].
#' @param max_intercept Fits whose `aL` exceeds this in absolute value are dropped.
#' @return `length_length` rows with `Type`, `intercept` and `slope` added.
#' @noRd
tl_conversions <- function(length_length, max_intercept = Inf) {
  length_length |>
    dplyr::filter(
      !is.na(.data$bL),
      .data$bL > 0,
      !is.na(.data$aL),
      abs(.data$aL) <= max_intercept,
      xor(.data$Length1 == "TL", .data$Length2 == "TL")
    ) |>
    dplyr::mutate(
      tl_predicts = .data$Length2 == "TL",
      Type = dplyr::if_else(.data$tl_predicts, .data$Length1, .data$Length2),
      intercept = dplyr::if_else(.data$tl_predicts, -.data$aL / .data$bL, .data$aL),
      slope = dplyr::if_else(.data$tl_predicts, 1 / .data$bL, .data$bL)
    ) |>
    dplyr::select(-"tl_predicts")
}

#' Total-Length Conversions for Expanded Taxa
#'
#' One line `TL = intercept + slope * <Type>` per species and length type, for
#' restating a length measured on fork, standard or another length type as total
#' length. [enrich_taxa()] restates the FishBase lengths at maturity and optimum
#' with it, so a survey that converts its own lengths with the same table puts
#' both sides of the size-at-maturity comparison on one basis.
#'
#' @param expanded A table as returned by [expand_taxonomic_info()].
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return A tibble with one row per `SpecCode`, `server` and `Type` (the length
#'   type converted from, e.g. `"FL"`), carrying the `intercept` and `slope` of
#'   the conversion. Species or types with no published fit are absent.
#'
#' @details
#' Every length type is read from the POPLL table, and each fit is oriented so
#' that total length is the response (see [get_length_length_coeffs()] for the
#' direction of the table). Where a species has several fits for one type, the
#' median intercept and the median slope are kept; identical fits published
#' twice count once.
#'
#' @seealso [get_length_length_coeffs()], [convert_lw_to_tl()]
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' taxa <- data.frame(alpha3_code = "YFT", scientific_name = "Thunnus albacares")
#' taxa |>
#'   expand_taxonomic_info() |>
#'   get_tl_conversions()
#' }
get_tl_conversions <- function(expanded, version = "latest") {
  get_length_length_coeffs(expanded, length_types = NULL, version = version) |>
    tl_conversions() |>
    dplyr::distinct(.data$SpecCode, .data$server, .data$Type, .data$intercept, .data$slope) |>
    dplyr::group_by(.data$SpecCode, .data$server, .data$Type) |>
    dplyr::summarise(
      intercept = stats::median(.data$intercept),
      slope = stats::median(.data$slope),
      .groups = "drop"
    )
}

#' Median Asymptotic Length and Length at Maturity in Total Length
#'
#' The median asymptotic length (`popgrowth`) and length at first maturity
#' (`maturity`) across a species' FishBase / SeaLifeBase studies, on a
#' total-length basis, which is what the landing surveys measure: a study on
#' fork or standard length is restated with the species' POPLL fits
#' ([get_tl_conversions()]), and left out when no fit converts it.
#'
#' @param expanded A table as returned by [expand_taxonomic_info()].
#' @param version FishBase / SeaLifeBase release to read. See
#'   [resolve_db_version()].
#'
#' @return A tibble with one row per `SpecCode` and `server` that has any
#'   value: `LengthMaturityTL`, `LengthInfinityTL` and `LengthCommonTL` (common
#'   length from `species`), in cm.
#'
#' @keywords internal
get_length_traits_tl <- function(expanded, version = "latest") {
  codes <- unique(expanded$SpecCode)
  to_tl <- get_tl_conversions(expanded, version = version)
  median_tl <- function(data, length, type, name) {
    data |>
      dplyr::select("SpecCode", "server", value = dplyr::all_of(length), Type = dplyr::all_of(type)) |>
      dplyr::filter(!is.na(.data$value), !is.na(.data$Type)) |>
      dplyr::left_join(to_tl, by = c("SpecCode", "server", "Type")) |>
      dplyr::mutate(
        tl = dplyr::if_else(
          .data$Type == "TL",
          .data$value,
          .data$intercept + .data$slope * .data$value
        )
      ) |>
      dplyr::filter(!is.na(.data$tl)) |>
      dplyr::group_by(.data$SpecCode, .data$server) |>
      dplyr::summarise({{ name }} := stats::median(.data$tl), .groups = "drop")
  }

  # Maturity studies are recorded per stock.
  stocks <- get_combined_tbl("stocks", version = version) |>
    dplyr::filter(.data$SpecCode %in% codes) |>
    dplyr::select("SpecCode", "StockCode", "server")
  maturity <- get_combined_tbl("maturity", version = version) |>
    dplyr::inner_join(stocks, by = c("StockCode", "server")) |>
    median_tl("Lm", "Type1", LengthMaturityTL)
  growth <- get_combined_tbl("popgrowth", version = version) |>
    dplyr::filter(.data$SpecCode %in% codes) |>
    median_tl("Loo", "Type", LengthInfinityTL)
  common <- get_combined_tbl("species", version = version) |>
    dplyr::filter(.data$SpecCode %in% codes) |>
    median_tl("CommonLength", "LTypeComM", LengthCommonTL)
  list(maturity, growth, common) |>
    purrr::reduce(dplyr::full_join, by = c("SpecCode", "server"))
}

#' Build Length-Weight and Length-Length Tables for a Set of Taxa
#'
#' Single entry point for the morphometric half of the taxa pipeline: expands a
#' taxa table against the FishBase / SeaLifeBase backbone, restricts it to the
#' configured FAO major fishing area(s), and returns both the length-weight and
#' the length-length coefficient tables from that one expansion.
#'
#' @param data A data frame with `alpha3_code` and `scientific_name` columns,
#'   as accepted by [expand_taxonomic_info()].
#' @param fao_areas Numeric vector of FAO major fishing area codes to restrict
#'   species to. If `NULL` (default) the value is resolved from `conf` via
#'   [resolve_fao_areas()], which falls back to `c(51, 57)`. Pass
#'   `filter_by_area = FALSE` to apply no restriction at all.
#' @param filter_by_area Logical. If `FALSE`, species are **not** restricted by
#'   FAO area and `fao_areas` is ignored. Default `TRUE`. See Details for the
#'   coverage trade-off, which is substantial.
#' @param length_types Character vector of length measurement codes for the
#'   length-length table. See [get_length_length_coeffs()].
#' @param strip_parentheticals Logical, passed to [expand_taxonomic_info()].
#'   Default `FALSE`.
#' @param version FishBase / SeaLifeBase release to read. If `NULL` (default)
#'   it is resolved once, from the `metadata.fishbase.db_version` configuration
#'   key, and the same release is used for every read this call makes. Falls
#'   back to `"latest"`. See [resolve_db_version()].
#' @param conf Optional configuration list. If `NULL` (default) and the area or
#'   the release is being resolved from configuration, [read_config()] is
#'   called.
#'
#' @return A named list of three tibbles:
#'   - `expanded`: the species expansion actually used.
#'   - `length_weight`: see [get_length_weight_coeffs()].
#'   - `length_length`: see [get_length_length_coeffs()].
#'
#' @details
#' Because both coefficient tables are derived from a single expansion, the two
#' are guaranteed to be keyed consistently and can be joined on `species_found`
#' and `server` without re-resolving names.
#'
#' No `Type` or `EsQ` filtering is applied to `length_weight` — see
#' [get_length_weight_coeffs()] for why.
#'
#' The release is resolved once, at the top, and threaded through all five
#' table reads, so a single call cannot mix two snapshots of FishBase.
#'
#' ## Whether to filter by FAO area
#'
#' Restricting to an area is right for distributional traits, and it is what
#' [enrich_taxa()] does. For length-weight coefficients it is a coverage
#' decision rather than a correctness one: `a` and `b` describe body form, which
#' does not stop applying at an FAO boundary, and FishBase's area assignments are
#' incomplete. Measured over Timor-Leste's 57 taxa:
#'
#' | | area 71 | unrestricted |
#' |---|---|---|
#' | species expanded | 2,469 | 5,150 |
#' | species with `a`/`b` | 764 | 1,283 |
#' | length-weight rows | 2,970 | 5,225 |
#' | taxon codes with length-length | 38 | 39 |
#'
#' Filtering here costs 40% of the species that have usable coefficients. Set
#' `filter_by_area = FALSE` when maximum coefficient coverage matters more than
#' regional specificity, which is generally the case when the coefficients feed
#' a weight estimate aggregated across a whole taxon code.
#'
#' @seealso [expand_taxonomic_info()], [enrich_taxa()]
#'
#' @keywords taxa
#' @export
#'
#' @examples
#' \dontrun{
#' taxa <- data.frame(
#'   alpha3_code = c("EMP", "SNA"),
#'   scientific_name = c("Lethrinidae", "Lutjanus spp")
#' )
#'
#' # Indian Ocean, Western + Eastern (the configured default)
#' m <- get_taxa_morphometrics(taxa)
#'
#' # Western Central Pacific, e.g. Timor-Leste
#' m <- get_taxa_morphometrics(taxa, fao_areas = 71)
#'
#' # Maximum coefficient coverage, no area restriction
#' m <- get_taxa_morphometrics(taxa, filter_by_area = FALSE)
#'
#' # Pinned to a fixed FishBase release
#' m <- get_taxa_morphometrics(taxa, version = "25.04")
#' }
get_taxa_morphometrics <- function(
  data,
  fao_areas = NULL,
  filter_by_area = TRUE,
  length_types = c("TL", "FL"),
  strip_parentheticals = FALSE,
  version = NULL,
  conf = NULL
) {
  if (isTRUE(filter_by_area) && is.null(fao_areas)) {
    conf <- conf %||% read_config()
    fao_areas <- resolve_fao_areas(conf, fao_areas)
  }

  if (is.null(version)) {
    conf <- conf %||% read_config()
  }
  version <- resolve_db_version(conf, version)

  logger::log_info(
    "Expanding {nrow(data)} taxa against FishBase / SeaLifeBase {version}"
  )
  expanded <- expand_taxonomic_info(
    data,
    strip_parentheticals = strip_parentheticals,
    version = version
  ) |>
    dplyr::distinct()

  if (isTRUE(filter_by_area)) {
    logger::log_info(
      "Filtering to FAO area(s) {paste(fao_areas, collapse = ', ')}"
    )
    expanded <- filter_by_fao_area(expanded, fao_areas, version = version) |>
      dplyr::distinct()
  } else {
    logger::log_info("No FAO area restriction applied")
  }

  logger::log_info("Fetching length-weight coefficients")
  length_weight <- get_length_weight_coeffs(expanded, version = version)

  logger::log_info("Fetching length-length conversion coefficients")
  length_length <- get_length_length_coeffs(
    expanded,
    length_types = length_types,
    version = version
  )

  logger::log_info(
    "Built {nrow(length_weight)} length-weight and {nrow(length_length)} \\
     length-length rows for {dplyr::n_distinct(expanded$species_found)} \\
     species from FishBase / SeaLifeBase {version}"
  )

  list(
    expanded = expanded,
    length_weight = length_weight,
    length_length = length_length
  )
}

#' Enrich Taxa with FishBase and SeaLifeBase Biological Data
#'
#' Main pipeline function that downloads the taxa metadata from cloud storage,
#' expands each record to matching FishBase / SeaLifeBase species (restricted to
#' the configured FAO major fishing areas — 51 and 57, the Western and Eastern
#' Indian Ocean, by default), and joins biological attributes including
#' vulnerability, trophic level, feeding guild, and nutrient composition. The
#' final dataset is uploaded as a versioned Parquet file to the shared coasts
#' bucket.
#'
#' @param log_threshold Logging threshold passed to [logger::log_threshold()].
#'   Defaults to [logger::DEBUG].
#' @param fao_areas Optional numeric vector of FAO major fishing area codes to
#'   restrict species to. If `NULL` (default) the value is resolved from the
#'   `metadata.fishbase.fao_areas` configuration key, falling back to
#'   `c(51, 57)` (Western and Eastern Indian Ocean). It sets the main table
#'   only; the `other_areas` tables keep their own areas.
#'   Pass `57` to reproduce pre-4.6.0 output — see [resolve_fao_areas()] for
#'   why 57 alone was never right for the Western Indian Ocean.
#' @param version FishBase / SeaLifeBase release to read. If `NULL` (default)
#'   it is resolved from the `metadata.fishbase.db_version` configuration key,
#'   falling back to `"latest"`. Resolved once and used for every read, so one
#'   run cannot mix snapshots. See [resolve_db_version()].
#'
#' @return Invisible NULL. Called for its side effect of uploading the enriched
#'   taxa Parquet file to cloud storage.
#'
#' @details
#' The function performs the following steps:
#' 1. Downloads the latest metadata RDS file (Airtable assets) from GCS.
#' 2. Extracts the `taxa` table and calls [expand_taxonomic_info()].
#' 3. Restricts species to the resolved FAO area(s) via [filter_by_fao_area()],
#'    always keeping species with no area assignment.
#' 4. Joins species-level data from the `species`, `ecology`, and `estimate`
#'    tables, the family, order and class, the IUCN and CITES codes from
#'    `stocks`, the median length at first maturity from `maturity` and the
#'    optimum length from the asymptotic length in `popgrowth`, both restated
#'    to total length with the `popll` fits where a study used another length.
#'    The optimum length is `3 Linf / (3 + M/K)`, as in [run_stock_assessment()],
#'    with K from `estimate` and M from [.m_then2015()], or M/K = 1.5 without K.
#'    The maximum length is FishBase's own total-length estimate in `estimate`
#'    (`length_max_tl`); the common length from `species` is restated like the
#'    two above (`length_common_tl`). For crabs, lobsters and cephalopods
#'    SeaLifeBase's maximum is not comparable with a carapace or mantle length:
#'    it gives the mud crab 9 cm.
#' 5. Deduplicates by taking the first non-`NA` value per group.
#' 6. Cleans column names with [janitor::clean_names()].
#' 7. Uploads the result via [upload_parquet_to_cloud()] using the
#'    `metadata.fishbase.taxa_enriched.file_prefix` configuration key.
#'
#' Steps 3 to 7 then run again for each entry of
#' `metadata.fishbase.taxa_enriched.other_areas`, a `fao_areas` and a
#' `file_prefix` for a country that fishes beyond the default areas
#' (Timor-Leste, 57 and 71), which reads that table instead.
#'
#' Both the assets snapshot it reads and the enriched table it writes resolve
#' through `resolve_storage_opts(conf, "coasts")` — the shared hub bucket, which
#' is where [ingest_pds_trips()] and the other readers of these objects look.
#' Within the `coasts` package itself the hub and country buckets are the same,
#' so this is a no-op; in a downstream package that defines
#' `storage.google.options_coasts` it directs both ends at the hub rather than
#' scattering per-country copies.
#'
#' This function emits traits and nutrients only. For length-weight and
#' length-length coefficients see [get_taxa_morphometrics()].
#'
#' The nutrients are the seven `rfishbase::estimate()` models: calcium, iron,
#' omega-3, protein, **selenium**, vitamin A and zinc, per 100 g of raw
#' portion, in the units FishBase and SeaLifeBase publish them — calcium, iron
#' and zinc in mg, selenium and vitamin A in μg, omega-3 and protein in g. They
#' are passed through unconverted, and no substitute is supplied here for
#' species the models cannot estimate. [summarize_data()]'s taxa traits fill
#' those: invertebrates from FAO's food-composition table, other species from
#' their family.
#'
#' @seealso [get_taxa_morphometrics()], [resolve_fao_areas()],
#'   [resolve_storage_opts()]
#'
#' @keywords workflow
#' @export
#'
#' @examples
#' \dontrun{
#' # Indian Ocean, Western + Eastern (the default)
#' coasts::enrich_taxa()
#'
#' # Western Central Pacific
#' coasts::enrich_taxa(fao_areas = 71)
#'
#' # Pinned to a fixed FishBase release
#' coasts::enrich_taxa(version = "25.04")
#' }
enrich_taxa <- function(
  log_threshold = logger::DEBUG,
  fao_areas = NULL,
  version = NULL
) {
  logger::log_threshold(log_threshold)
  conf <- read_config()

  version <- resolve_db_version(conf, version)
  coasts_opts <- resolve_storage_opts(conf, "coasts")
  enriched <- conf$metadata$fishbase$taxa_enriched
  tables <- c(
    list(list(fao_areas = fao_areas, file_prefix = enriched$file_prefix)),
    enriched$other_areas
  )
  fb_cache$active <- TRUE
  on.exit(rm(list = ls(fb_cache), envir = fb_cache), add = TRUE)

  # ── 1. Load taxa from cloud ───────────────────────────────────────────────────
  logger::log_info("Downloading taxa metadata from cloud storage")
  taxa <- cloud_object_name(
    prefix = conf$metadata$airtable$name,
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
    purrr::keep_at("taxa") |>
    purrr::pluck("taxa") |>
    dplyr::select("alpha3_code", "scientific_name") |>
    dplyr::distinct()

  # ── 2. Expand to FishBase / SeaLifeBase species ───────────────────────────────
  logger::log_info(
    "Expanding {nrow(taxa)} taxa against FishBase / SeaLifeBase {version}"
  )
  expanded_assets <- taxa |>
    expand_taxonomic_info(version = version)

  # ── 3-6. One table per set of FAO areas ─────────────────────────────────────
  for (table in tables) {
    areas <- resolve_fao_areas(conf, table$fao_areas)
    all_dat <- enrich_species(expanded_assets, areas, version)
    logger::log_info(
      "Uploading enriched taxa data for FAO area(s) \\
       {paste(areas, collapse = ', ')} ({nrow(all_dat)} rows, \\
       {dplyr::n_distinct(all_dat$species_found)} species, \\
       FishBase / SeaLifeBase {version}) to cloud storage"
    )
    upload_parquet_to_cloud(
      data = all_dat,
      prefix = table$file_prefix,
      provider = conf$storage$google$key,
      options = coasts_opts
    )
  }

  invisible(NULL)
}

#' The enriched species table for one set of FAO areas (steps 3-5 of
#' [enrich_taxa()])
#'
#' @param expanded The taxa expanded by [expand_taxonomic_info()].
#' @param fao_areas FAO major fishing areas to keep species of.
#' @param version FishBase / SeaLifeBase release.
#' @return One row per taxon code and species, as [enrich_taxa()] uploads it.
#' @noRd
enrich_species <- function(expanded, fao_areas, version) {
  # ── 3. Restrict to the configured FAO major fishing area(s) ──────────────────
  logger::log_info(
    "Filtering to FAO area(s) {paste(fao_areas, collapse = ', ')}"
  )
  expanded_assets_filtered <- filter_by_fao_area(
    expanded,
    fao_areas,
    version = version
  )

  # ── 4. Pull biological tables ─────────────────────────────────────────────────
  logger::log_info("Fetching biological data from FishBase / SeaLifeBase")
  target_codes <- expanded_assets_filtered$SpecCode

  species_tab <- get_combined_tbl("species", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes) |>
    dplyr::select(
      "SpecCode",
      "server",
      "Vulnerability",
      "VulnerabilityClimate",
      "Dangerous",
      "MainCatchingMethod",
      "Importance",
      "DemersPelag",
      "FamCode"
    ) |>
    dplyr::distinct() |>
    dplyr::left_join(
      get_combined_tbl("families", version = version) |>
        dplyr::select("FamCode", "Family", "Order", "Class", "server"),
      by = c("FamCode", "server")
    ) |>
    dplyr::select(-"FamCode")

  trophic_tab <- get_combined_tbl("ecology", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes) |>
    dplyr::select(
      "SpecCode",
      "server",
      "FoodTroph",
      "DietTroph",
      "FeedingType"
    ) |>
    dplyr::mutate(
      feeding_guild = dplyr::case_when(
        .data$FeedingType %in% c("grazing on aquatic plants") ~ "herbivore",
        .data$FeedingType %in%
          c("filtering plankton", "selective plankton feeding") ~ "planktivore",
        .data$FeedingType %in%
          c(
            "plants/detritus+animals (troph. 2.2-2.79)",
            "variable"
          ) ~ "omnivore",
        .data$FeedingType %in% c("hunting macrofauna (predator)") ~ "carnivore",
        .data$FeedingType %in%
          c(
            "browsing on substrate",
            "sucking food-containing material"
          ) ~ "detritivore",
        .data$FeedingType %in%
          c(
            "feeding on dead animals (scavenger)",
            "feeding on the prey of a host (commensal)",
            "picking parasites off a host (cleaner)",
            "feeding on a host (parasite)"
          ) ~ "specialist",
        TRUE ~ "uncertain"
      )
    )

  nutrients_tab <- get_combined_tbl("estimate", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes) |>
    dplyr::select(
      "SpecCode",
      "server",
      "Calcium",
      "Iron",
      "Omega3",
      "Protein",
      "Selenium",
      "VitaminA",
      "Zinc",
      LengthMaxTL = "MaxLengthTL"
    ) |>
    dplyr::distinct()

  # Conservation status lives per stock; step 5 keeps a species' first
  # recorded status.
  stocks_tab <- get_combined_tbl("stocks", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes) |>
    dplyr::select("SpecCode", "StockCode", "server", "IUCN_Code", "CITES_Code")

  # Optimum length, where a cohort's biomass peaks: 3 Linf / (3 + M/K), the
  # stock assessment's formula, so the dashboard and the assessment agree.
  growth_k <- get_combined_tbl("estimate", version = version) |>
    dplyr::filter(.data$SpecCode %in% target_codes, .data$K > 0) |>
    dplyr::distinct(.data$SpecCode, .data$server, .keep_all = TRUE) |>
    dplyr::select("SpecCode", "server", "K")
  length_tab <- expanded_assets_filtered |>
    get_length_traits_tl(version = version) |>
    dplyr::left_join(growth_k, by = c("SpecCode", "server")) |>
    dplyr::mutate(
      mk = dplyr::coalesce(
        .m_then2015(.data$K, .data$LengthInfinityTL) / .data$K, 1.5
      ),
      LengthOptimumTL = .optimum_length(.data$LengthInfinityTL, .data$mk)
    ) |>
    dplyr::select("SpecCode", "server", "LengthMaturityTL", "LengthOptimumTL", "LengthCommonTL")

  # ── 5. Join and deduplicate ───────────────────────────────────────────────────
  logger::log_info("Joining and deduplicating biological data")
  list(
    expanded_assets_filtered,
    species_tab,
    trophic_tab,
    nutrients_tab,
    dplyr::select(stocks_tab, -"StockCode"),
    length_tab
  ) |>
    purrr::reduce(dplyr::left_join, by = c("SpecCode", "server")) |>
    dplyr::group_by(
      .data$alpha3_code,
      .data$original_name,
      .data$SpecCode,
      .data$species_found,
      .data$server
    ) |>
    dplyr::summarise(
      dplyr::across(dplyr::everything(), ~ dplyr::first(stats::na.omit(.x))),
      .groups = "drop"
    ) |>
    dplyr::mutate(
      MainCatchingMethod = dplyr::if_else(
        .data$MainCatchingMethod == " ",
        NA_character_,
        .data$MainCatchingMethod
      )
    ) |>
    dplyr::rename(vulnerability_fishing = "Vulnerability") |>
    janitor::clean_names()
}

#' Length limits per taxon for validation
#'
#' The bounds the country pipelines check landed fish lengths against: a fish
#' is too long above 1.2 times the 95th percentile of the maximum length of its
#' taxon's species, and too short below a quarter of their smallest common
#' length. The margin lets through fish at record size and size classes whose
#' middle sits just above it.
#' Zanzibar and Mozambique use the same rule for their alerts 4 and 3, from
#' their own FishBase reads; Kenya uses this one for KEFS alerts 5.3 and 5.4.
#'
#' @param taxa_lengths The hub table [enrich_taxa()] writes, with
#'   `alpha3_code`, `original_name`, `server`, `order`, `length_max_tl` and
#'   `length_common_tl`.
#'
#' @return A tibble with one row per `alpha3_code` and `original_name`, and
#'   `max_length` and `min_length` in cm of total length. A taxon whose
#'   species have no length in FishBase has no row.
#'
#' @details
#' Where FishBase gives no common length, it is estimated as
#' [common_length_ratio()] times the maximum. Only FishBase species count:
#' SeaLifeBase's maximum lengths for crabs, lobsters and cephalopods are not on
#' the carapace or mantle length the surveys measure (it gives the mud crab
#' 9 cm), so those taxa have no limits. Rays have none either: FishBase gives
#' their maximum as disc width, and its total-length estimate for them is not
#' usable (140 cm for the manta).
#'
#' @keywords taxa
#' @export
get_length_limits <- function(taxa_lengths) {
  taxa_lengths |>
    dplyr::filter(
      .data$server == "fishbase",
      !.data$order %in% c(
        "Myliobatiformes",
        "Rajiformes",
        "Rhinopristiformes",
        "Torpediniformes"
      )
    ) |>
    dplyr::mutate(
      length_common_tl = dplyr::coalesce(
        .data$length_common_tl,
        common_length_ratio() * .data$length_max_tl
      )
    ) |>
    dplyr::filter(!is.na(.data$length_common_tl)) |>
    dplyr::group_by(.data$alpha3_code, .data$original_name) |>
    dplyr::summarise(
      max_length = 1.2 *
        stats::quantile(
          .data$length_max_tl,
          0.95,
          na.rm = TRUE,
          names = FALSE
        ),
      min_length = 0.25 * min(.data$length_common_tl),
      .groups = "drop"
    )
}

#' Median ratio of common length to maximum length in FishBase
#'
#' Measured over the 3,748 species in release 25.04 that carry both fields:
#' median 0.625, IQR 0.50-0.72, 5-95% 0.341-0.857. Used by
#' [get_length_limits()] to estimate a common length for the species FishBase
#' leaves without one.
#'
#' @return A single numeric.
#' @keywords internal
common_length_ratio <- function() 0.625
