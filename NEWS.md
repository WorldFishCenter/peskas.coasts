# coasts 4.31.1

* **CHANGED** Each country's link to its GPS fishing maps carries its own code, so one country's link no longer leads to another's files. The links without a code stop being updated.

# coasts 4.31.0

## GPS fishing maps for partners at a fixed link

* **NEW** Each country's GPS fishing effort by gear and its fishing grounds can be downloaded as GIS files (shapefiles) from a public link that never changes and is refreshed every night.
* **CHANGED** The effort-by-gear files leave out places fished on fewer than 3 trips, so that no single boat can be singled out.

# coasts 4.30.0

## Nutrients and fishing habitats for every country

* **NEW** Species traits carry seven nutrients per 100 g, with FAO values for shellfish and family or country averages where a species has none.
* **NEW** Dashboards receive catch and earnings per fisher per hour by fishing habitat and gear, and each species' catch by habitat; Kenya's come from KEFS surveys only.
* **NEW** A country can show its municipalities on its dashboard instead of its districts, as Timor-Leste will.
* **FIXED** A district's monthly average of fishers and trip hours no longer goes blank when one trip left them out.
* **CHANGED** Timor-Leste's monthly district figures in the data API come from its own pipeline only, so a failed run keeps the last good ones.
* **CHANGED** Timor-Leste's species traits come from the species of its own seas, the eastern Indian Ocean and the western Pacific, instead of the western Indian Ocean.

# coasts 4.29.0

## One list of FishBase names for every country

* **FIXED** 36 species groups whose names FishBase spells or files differently, among them cinnabar goatfish, fringelip mullet, most trevallies, cuttlefish, big blue octopus and tunas not identified to species, get their species traits and length limits. On the dashboards, the share of catch with no vulnerability score falls, most in Timor-Leste, from 9% to none.
* **CHANGED** Herrings and sardines not identified to species also count the tropical sardines FishBase has moved to a family of their own, which raises their upper length limit from 20 to 73 cm. The stock assessment's herring and sardine groups take their reference values from both families too; no stock changes status.

## Parrotfish and fusiliers are back in the species traits

* **FIXED** The species traits behind the dashboards' vulnerability and size views, and the length limits that check measured fish in Kenya, Zanzibar and Mozambique, include parrotfish and fusiliers again. A newer FishBase release had left both groups without any species. FishBase is now read at release 25.04, the one the country pipelines use, for these traits and for the stock assessment.
* **CHANGED** Other species' vulnerability scores follow release 25.04 too, which moves the dashboards' shares of catch by vulnerability band by up to 3 points.

# coasts 4.28.1

## Timor-Leste fish groups compared with both of its seas

* **FIXED** The stock assessment of Timor-Leste's fish groups now draws its reference species from both the Indian Ocean and the Pacific, the two seas Timor-Leste fishes. Before, it used the Pacific only, which left out species found on the south coast.

# coasts 4.28.0

## Stock assessment from catch lengths

* **NEW** Every day the pipeline reads the state of the main stocks in each country from the fish lengths measured at landing: the five most valuable species and the main fish groups. It writes two tables, one with each method's result and one with a single line per stock: its status, how far to trust it, and what to collect next.
* **NEW** The assessment counts the real number of fish behind each length, and takes the number of trips with measured fish as its sample size, because fish from the same catch are not independent.
* **CHANGED** The best size to catch shown on the dashboards uses the stock assessment's formula, which accounts for each species' growth and natural mortality. It is about 6% larger at the median.

# coasts 4.27.0

## Reviewers' decisions saved during a run are kept

* **FIXED** A decision a reviewer saves in the management platform while a country's validation step is running is no longer undone when the step finishes: the step reads the reviewers' decisions again just before it writes the flags.

# coasts 4.26.1

## A broken survey download stops the run

* **FIXED** If KoboToolbox fails partway through a survey download, the run now stops with an error. Before, it kept the surveys downloaded so far and saved them as if complete: on 19 November 2026 Kenya's WCS catch surveys came through with 19,000 of about 60,600 submissions.

# coasts 4.26.0

## Length limits leave room above the species' maximum

* **CHANGED** A fish is flagged as too long only above 1.2 times the longest its species is known to grow, so fish at record size, and size classes whose middle sits just above it, are no longer flagged. On the data of 11 November 2026, about 120 Kenya, 110 Zanzibar and 440 Mozambique surveys come back into the validated data.

# coasts 4.25.1

## Rays have no species length limits

* **FIXED** Rays get no longest or shortest plausible length from the shared rule, like crabs and lobsters: FishBase gives their size as disc width, and its total-length estimate for them is not usable (140 cm for a manta, which spans up to 7 m).

# coasts 4.25.0

## Species length limits for validation

* **NEW** The shared species table now carries each species' maximum length and common length from FishBase, as total length, so a pipeline can flag fish too long or too short for their species.
* **NEW** One shared rule turns those lengths into the longest and shortest plausible fish of each species, the rule Zanzibar and Mozambique already use, so every country can flag lengths the same way.

# coasts 4.24.1

## The tracks app keeps its own users

* **FIXED** The device users sync, every 3 days, no longer empties the tracks app's `users` collection before writing the device users back. It deleted every administrator account and every fisher who registered in the app, and undid passwords changed in the app. Device users are now updated in place, matched by IMEI: each keeps its id, which the app's waypoints and feedback point to, and its password is written only when it is first created. Devices that leave the list still lose their login, as before.
* **FIXED** The sync now matches a device to its row in the tracks app's Airtable `users` table by IMEI alone. Five devices whose region or community differs between PDS and that table were split in two and given a new password on every run.

# coasts 4.24.0

## Monthly district figures for the Peskas Fishery Data API

* **NEW** Each country's pipeline now writes one row per district and month to the API bucket (`<country>/aggregated/district-months`), for the API's planned `/data/district-months` endpoint: the dashboard's district figures, both methods' estimates of the whole fleet, and the GAUL codes of each district. Months a district recorded nothing in are kept, and landings with no district are left out. The dashboard collections do not change.
* **NEW** The FAO ARTFISH estimates get a relative error per district and month, for catch and for revenue, in the API rows only. The Toolkit gives an error for each kind of boat and gear but none for a district total, so the district's error adds up theirs, the cautious way. In October 2026 most district-months are well above the Toolkit's 15 to 20%, because a kind of boat and gear gets 3 to 5 surveyed trips a month where the Toolkit asks for 50 to 75.
* **CHANGED** `summarize_data()` stops if two districts share a name, or one district has two names: the summaries and the GPS tracker method join districts by name, so their numbers would be merged. No country has such a district.

# coasts 4.23.0

## FAO ARTFISH catch by species reaches the portal data

* **NEW** In Kenya, Zanzibar and Mozambique, the portal data now holds the FAO ARTFISH estimate of the total catch of each species, by district and month. The dashboards do not show it yet.

# coasts 4.22.0

## FAO ARTFISH estimates of catch by species

* **NEW** In Kenya, Zanzibar and Mozambique, the FAO ARTFISH method now also estimates the total catch of each species, as FAO's Toolkit sets out: each kind of boat and gear's catch is split by the species its sampled trips landed. The estimates are stored with the other totals and are not on the dashboards yet.
* **NEW** In Kenya, where enumerators identify the species in a sample of each catch, the sample's mix is applied to the whole catch of the trip.

# coasts 4.21.1

## Boat counts come only from the census

* **FIXED** The daily Airtable snapshot no longer asks the `districts` table for `total_boats`, which has been removed from Airtable. Without this, `ingest_assets()` stopped and the snapshot stayed at 10 October 2026. Boat counts come from `frame_units`, as they already did for the GPS tracker method.

# coasts 4.21.0

## Data collection numbers in Airtable

* **NEW** Airtable now shows, for each country and district, the surveys submitted and validated, enumerators, landing sites, dates covered and GPS-tracked trips, refreshed daily.

# coasts 4.20.2

## The tracks backup runs again

* **FIXED** The nightly tracks backup no longer stops on a trip PDS lists but holds no points for. Two such trips of one boat had stopped it every night since 10 September, so the backup held no track after 9 September.

# coasts 4.20.1

## Tracker timezones come from the country

* **FIXED** The tracker sync to Airtable no longer stops when PDS reports a timezone the Airtable `device_timezone` field does not have. Each tracker's timezone now comes from its country, not from PDS, which had reset four trackers in Timor-Leste and Malawi to `America/Los_Angeles`.

# coasts 4.20.0

## FAO ARTFISH estimates by boat and gear together in Kenya and Zanzibar

* **NEW** In Kenya and Zanzibar, the FAO ARTFISH method now raises catch and revenue for each kind of boat and main gear together, as FAO defines a fishing unit, using a new census that counts boats by both.
* **FIXED** The boat census behind the Peskas Coasts portal counts foot fishers as fishers rather than boats, and no longer counts Kenya's boats twice.

## The GPS tracker method uses the census as the FAO ARTFISH method does

* **CHANGED** The GPS tracker method now takes each district's boats from the census the FAO ARTFISH method uses, no longer from the Airtable `districts` table, so both raise the same fleet. Only Mozambique's estimates change: Pemba gets estimates for the first time, and Cidade de Maputo and Xai-Xai rise with their census counts.
* **CHANGED** In Kenya, Zanzibar and Mozambique the GPS tracker method now averages catch and revenue per trip as the FAO ARTFISH method does: each kind of boat and gear counts for its share of the boats in the census, not for how often it is surveyed. Estimates fall where the large boats are surveyed far more often than the canoes that make up most of the fleet (Kaskazini B and Beira roughly halve) and rise where it is the other way round. The two methods now differ mainly in how often boats fish: as the trackers record it, or as fishers report it.
* **REMOVED** `prepare_boat_registry()` - Nothing called it: the boats come from the census.

# coasts 4.19.0

## A second estimate of total catch and revenue, by FAO's ARTFISH method

* **NEW** Kenya, Zanzibar and Mozambique get a second monthly estimate of total catch and revenue for each district, made with the FAO ARTFISH method and split by gear or boat type, beside the GPS tracker method's estimate so the two can be compared.
* **FIXED** Estimated catch and revenue are no longer shown for a district and month with fewer than ten surveyed trips, where a single trip stood for the whole fleet: in Zanzibar's Mjini, one large ring-net catch had turned December 2025 into 5,400 tonnes.

# coasts 4.18.0

## Kenya, Zanzibar and Mozambique boats are placed by where they land

* **NEW** Fleet activity estimates in Kenya, Zanzibar and Mozambique place each tracked boat in the district where its trips land, read from its GPS track, instead of a district entered by hand for every tracker. New, moved and reassigned trackers count without anyone linking them. Timor-Leste is unchanged.
* **NEW** Fishing trips longer than two days now count in these three countries, where multi-day trips are real.
* **FIXED** Mozambique's TotalEnergies trackers (formerly Syberintel) are included again after the customer was renamed.
* **NEW** The pipelines warn when a tracker customer in their settings is unknown, for example after it is renamed, instead of silently leaving its boats out.

# coasts 4.17.1

## Timor-Leste fleet estimates use the right boats

* **FIXED** Timor-Leste's fleet activity estimates count the right boats again. They return to the regional portal once each tracker is linked to its district.
* **FIXED** Zanzibar's and Kenya's revenue and prices on the regional portal are converted to US dollars at one rate per currency.

# coasts 4.17.0

## Reviewers' decisions are kept between runs

* **NEW** Reviewers' approvals and rejections are no longer undone by the next pipeline run, in all four countries.
* **FIXED** Reviewers' decisions on Kenya's KEFS surveys can be read.
* **FIXED** Help pages show their links and formatting instead of raw markup.

# coasts 4.16.0

## Survey lengths can be put on the same basis as lengths at maturity

* **NEW** `get_tl_conversions()` gives, for each species and length type, the FishBase / SeaLifeBase line that restates a length as total length. `enrich_taxa()` already restated lengths at maturity and optimum this way and now calls the same function, so a country pipeline that converts its survey lengths with it compares like with like. Kenya uses it for the fish KEFS measures on fork length. `taxa_enriched` is unchanged.
* **FIXED** Fishing grounds could miss effort cells at their edges: after the cells are merged into a ground, a cell's outline can fall slightly outside it, and the cell was dropped from the ground's totals. Cells are now matched by their centre.

# coasts 4.15.1

## One figure per district and month

* **FIXED** Districts with several landing sites in Airtable appeared once per landing site in the country dashboards, each copy scaled by that site's boat count alone: Cidade De Maputo four times (207, 120, 94 and 76 boats), Lamu West twice. Their boats are now summed, so each district-month appears once and Cidade De Maputo's estimated trips, catch and revenue are based on its 497 boats.
* **FIXED** The annual summary in the fleet analysis output reported total catch in kg as total revenue. Nothing reads it yet.

* **NEW** Pushes predicted fishing and fishing areas in country dashbaords besides the regional portal

# coasts 4.15.0

## Species traits, fish sizes and corrected species prices for the country dashboards

* **NEW** For every species landed, the country dashboards get its vulnerability to fishing, its place in the food web, its IUCN Red List and CITES status, the length at which it first reproduces and its optimum length, from FishBase and SeaLifeBase.
* **NEW** Recorded catch by length class, species and gear, to compare the size of the fish landed with the size at which they first reproduce.
* **NEW** Recorded catch by gear and species, to show what each gear lands.
* **NEW** District figures include catch and revenue per trip, the estimated number of fishing trips, and the share of the district's boats tracked behind each estimate.
* **FIXED** Species prices divided a whole trip's value by the weight of one species. Kenya now uses the price recorded for each species; Zanzibar and Mozambique, which record one value per trip, price a species only from trips that landed it alone. Median species prices fall by 30% to 80%.
* **FIXED** A species' catch on a trip counted only its first catch row, so where a species was split across length classes the rest was lost (recorded catch by species rises 6% in Zanzibar and 2% in Mozambique). Mean length is now weighted by catch.

# coasts 4.14.0

## Airtable asset text is trimmed on ingest

* **FIXED**

`fetch_asset()` now strips leading and trailing whitespace from every character
column, so the assets snapshot the country pipelines read can no longer carry a
padded join key.

# coasts 4.13.0

## Restating length-weight coefficients on a total-length basis

FishBase publishes `a` and `b` against whatever length the study measured — fork, standard, mantle, carapace. Keeping only the total-length pairs discards more than half the matched species for several taxon codes; keeping them all and pooling them mixes measurement bases, which inflates `a` by a median 15% and up to 2.8x. The answer is to restate rather than filter, and every pipeline that needed it had written its own: Zanzibar `R/model-taxa.R:876`/`:935`, Mozambique `:990`/`:1049`, Timor inline in `get_morphometric_tables()`. Three copies, three sets of semantics, and nothing comparing them.

* **NEW** `convert_lw_to_tl()`, exported. Rescales `a` by `ratio^b` using the POPLL conversions from the same expansion, leaves `b` untouched, and sets `Type` to `"TL"`. Rows with no usable conversion pass through **unchanged** rather than being dropped — a caller wanting only restated pairs filters for them, and a caller wanting everything does not silently lose data. Which rows to feed in stays the caller's decision, which is the one place the three implementations genuinely disagreed.
* Verified against Zanzibar's live pipeline at FishBase 25.04 / SeaLifeBase 24.07, area 51: the same 7 taxa with no native total-length pair (`BET`, `BLM`, `BUM`, `MLS`, `NXT`, `QJR`, `SWO` — bigeye tuna, the marlins, swordfish), the same 16 rows restated, coefficients identical. Rebuilding Zanzibar's whole coefficient table out of coasts functions alone lands within **1.19%** at worst across all 42 comparable codes, and at the median exactly on it.
* The POPLL direction — `Length1 = aL + bL * Length2`, where the **second** column is the predictor — is now asserted in the tests rather than only described in prose. Reading that fit backwards inverts every ratio and moves weight by roughly 1.1x for fork length and 1.8x for standard length.
* **CHANGED** `stats` is declared in `Imports`. `stats::median()` was already used by `export.R` and had never been listed.

# coasts 4.12.4

## Timor-Leste on the portal

* **CHANGED** `export_geos()` reads `timor_monthly_summaries_map` alongside the
  other three. Its map list already carried the TLS boundaries, so Timor drew as
  polygons with no data behind them.

Must not ship before Timor has published that parquet: a missing prefix returns
`character(0)` and fails the read for all four countries.

# coasts 4.12.3

## Two guards Timor's data trips over

Timor-Leste is being wired into the coasts portal and is the first country whose
survey data hits either of these. Both are in `summarize_data()`, and neither
changes anything for Kenya, Zanzibar or Mozambique.

* **FIXED** One landing with no date aborted every summary. `tidyr::complete()`
  builds its month sequence with `seq(min(date), max(date))`, so a single `NA`
  makes `min()` non-finite and `summarize_data()` dies with
  `'from' must be a finite number` before writing anything. Undated rows are
  dropped once, up front, with a warning — a landing with no date belongs to no
  month. Timor's frozen v1 form carries exactly one such trip; the others have
  none.
* **FIXED** A trip recorded with zero fishers put `Inf` in the published
  metrics. `cpue_day` is `tot_catch_kg / n_fishers`, and `Inf` survives both
  `mean()` and `median()` into the portal, where no axis can plot it. The five
  derived indicators now map non-finite to `NA`, which is what an undefined
  catch-per-fisher is. Timor has 343 such trips in production; the other three
  have none, so their parquets are unchanged.

`export_geos()` is deliberately **not** changed here. Adding
`timor_monthly_summaries_map` to its list is a separate release, and it must not
ship until Timor has actually published that parquet to the coasts bucket:
`cloud_object_name()` returns `character(0)` for a missing prefix, so the read
fails and takes all four countries' portal update down with it. This release is
what lets Timor's pipeline produce it in the first place.

# coasts 4.12.2

## One empty trip took down the whole track preprocessing run

A trip PDS holds no GPS points for is served as a header-only CSV, which `readr` types as all-character. `preprocess_track_data()` then divided a character `Lat` by the grid size and died with `non-numeric argument to binary operator`. Because `preprocess_pds_tracks()` maps it over every new track in a single `furrr::future_map_dfr()` pass, that one trip aborted the entire batch: no preprocessed parquet, no grid summaries, nothing uploaded, however many thousands of good tracks were in the same run.

* **FIXED** An empty track is retyped and sent through the same gridding pipeline, returning zero rows with exactly the columns and types a real track returns. The batch keeps going and the empty trip contributes nothing, which is the correct answer for a track with no points.
* **CHANGED** The gridding pipeline moved to an internal `grid_track_points()`, so the empty and normal paths cannot drift apart. Matching output types matter here beyond tidiness: `future_map_dfr()` binds the per-track results, and a character column meeting a double one is its own error.
* **NEW** `tests/testthat/test-preprocess-track-data.R`, 3 cases, 7 assertions. It pins the empty-track behaviour, the column-type match between an empty and a real track, and that a normal track still grids.

Nothing else changes. Non-empty tracks take the identical code path and produce identical output.

# coasts 4.12.1

## `get_pelagic_boats()` answered an opaque HTTP 400

Called with neither `customers` nor `customer_id`, the function still built a customer filter with a `NULL` id and the server rejected it as a bare HTTP 400. Three of the four documented examples used exactly that form, including one labelled "get all boats" — so the documentation invited the failure.

* **FIXED** A missing customer filter now errors up front, saying a customer filter is required. There is no way to query the endpoint without one.
* **CHANGED** The examples now show only forms that work. The broken three are gone.
* **CHANGED** The second fault is documented on the function itself rather than only in a changelog: supplying `imeis` appears to override `customers` server-side, so a request scoped to one customer can return another's boats. That is the server's behaviour and cannot be fixed here.

Nothing changes for the pipeline. `ingest_pelagic_boats()` is the only caller and always passes `customer_id`, so it never took either path.

# coasts 4.12.0

## Selecting trips by where they happened, not by who owns the tracker today

4.11.0 shipped `exclude_customers`, which fixes the redeployment defect only on a token scoped to one country. Timor-Leste has such a token. Kenya, Mozambique and Zanzibar hold the *same* token, returning 138,235 trips across **182 communities in six countries**, so for them the customer allowlist is the only thing separating the countries and the denylist is not an option. That left the four repos aligned on code but split on configuration.

* **NEW** `pds.select_by: community`. Keeps a trip if it *happened* at one of the country's communities, falling back to current device ownership only where the trip carries no community. A trip's community does not change when hardware is reassigned, so this keeps redeployed devices' history **and** works on a shared token. `pds_devices.community` is unambiguous: 174 communities, **0** under more than one customer.
* **NEW** `select_country_trips()`, exported. The rule lifted out of `ingest_pds_trips()` and made pure, which is what lets you compare rules before switching a config — and what finally made this filter testable.
* **NEW** `tests/testthat/test-select-country-trips.R`, 11 cases, 19 assertions. There was no test for any branch of this filter, and its failure mode is a silently empty parquet.
* **CHANGED** Keeping zero trips is now an error, as is a `trips` table missing `IMEI` or `Community`. Both previously produced an empty parquet, which becomes `version: latest` and empties the portal without anything failing.

Coverage on Timor-Leste's 98,477 trips: **94,554** match a Timor community, **3,923** carry none (5.6%, the fallback), **0** belong to another country.

### Nothing changes until a country sets the key

`select_by` defaults to `device`, so a pipeline that does not set it keeps today's behaviour through a container rebuild. That is deliberate: **the community rule is not a strict superset of the allowlist.** A landing site whose devices have all been redeployed is missing from the community list and its trips drop out — 0 trips for Timor-Leste, unmeasured elsewhere.

**Retiring a device is not one of the ways this loses data.** The boats request has no status filter, `device_sync()` never deletes, and the snapshot ignores `active`, so a retired tracker keeps its row, its `imei` and its community. The narrower risk is a device retired *before* the `pds_devices` table was first populated: it was never written, and if it was the only device at a site, that site is invisible. Zanzibar retired much of its fleet, so that is the case to measure there.

The rule reports both losses itself — it warns when it drops a trip from a device the country still owns, and warns separately when a dropped trip's community belongs to no device at all. Before switching a config, run both rules over one trip table and compare:

```r
trips <- coasts::get_trips(token = conf$pds$token, secret = conf$pds$secret,
                           dateFrom = "2018-01-01", dateTo = Sys.Date(),
                           deviceInfo = TRUE)
now <- coasts::select_country_trips(trips, devices, conf$pds$customers)
new <- coasts::select_country_trips(trips, devices, conf$pds$customers,
                                    select_by = "community")
```

Expect the count to **rise** wherever a device was redeployed. That is real effort that was being discarded, and it will raise catch estimates.

### Still open

* `exclude_customers` is correct only on a country-scoped token. Timor-Leste has one and uses it; Kenya, Mozambique and Zanzibar share a single token covering six countries, so `select_by: community` is the only rule available to them.
* The 5.6% of trips with no community still fall back to device ownership, so they keep the original exposure.
* A community claimed by no device row is dropped, since it cannot be attributed to a customer. On a country-scoped token such a community is in fact the country's own, so dropping it is a pure loss there.
* `get_pelagic_boats()`'s two filter faults, reported in 4.11.0, are unfixed.

# coasts 4.11.0

## A device leaving the country deleted its whole trip history

`ingest_pds_trips()` kept the trips whose `IMEI` appears in `pds_devices`, narrowed to `pds.customers`. That list records who owns a device **now**; the trips it selects are **historical**. So when a tracker is transferred to another customer — sold on, or physically shipped abroad — every trip it ever made for the original country stops being ingested, and the parquet silently shrinks.

Measured in Timor-Leste, the oldest fleet: **27 devices, 2,791 trips, 2018-2022**. Their trip records name Timorese fishers and Timorese landing sites (Com, Beacou, Beto Tasi); their *current* `pds_devices` rows put them under individual boat owners in Barbados, with communities Oistins, Six Men's Bay and Pile Bay. Real effort, dropped because the hardware moved on years later. Nothing warned.

This is not specific to Timor-Leste. It is the same code for every country, and the exposure is simply fleet age: Timor's devices go back to **2018-03**, Mozambique's to 2025-06, Kenya's to 2025-04, Zanzibar's to 2024-09. As that kit ages the same loss begins.

* **NEW** `pds.exclude_customers`, a **denylist**: keep every trip the token returns except those from devices under the named customers. Redeployed hardware keeps its history, because the rule no longer asks who owns the device today.
* **CHANGED** `ingest_pds_trips()` accepts either `pds.customers` (the existing allowlist) or `pds.exclude_customers`, never both, and errors if neither is set. Setting neither previously matched zero devices and wrote an empty parquet without complaint.
* **CHANGED** The device table is no longer filtered before the trips are fetched, so the denylist branch can see every device. Both branches log how many trips survived and why.

`exclude_customers: []` is valid and means *exclude nothing*. An empty list and an absent key are told apart by `is.null()`, not by length, so a country with no non-fishing project to exclude can still adopt the denylist.

**The denylist is only correct on a country-scoped token.** It relies on the API returning that country's trips and no others. Verified for Timor-Leste against all 98,476 trips its token returns: every `Community` is a Timorese landing site, including on the 27 redeployed devices, which return their Timor-era trips and nothing from Barbados. **This has not been verified for Kenya, Mozambique or Zanzibar.** Check before switching, or trips from elsewhere will be ingested.

**Nothing changes for a pipeline that does not set the new key.** All four countries currently set `pds.customers` and take the identical path with identical output. Timor-Leste's own switch is worth +2,791 trips (95,685 -> 97,064 after also dropping 1,412 bicycle-tracking trips that were being counted as fishing).

## Known, unfixed: `get_pelagic_boats()` filters

Two faults found while diagnosing the above, both still present:

* Called with `customers = NULL` it still builds one entry from `customer_id`, which may also be `NULL`, and the server answers **HTTP 400**. There is no way to query without a customer filter.
* Supplying `imeis` appears to **override** `customers` server-side: a request scoped to one customer id returned boats belonging to entirely different customers. Any diagnosis that trusts the customer filter alongside `imeis` will be wrong.

# coasts 4.10.0

## `"latest"` was letting FishBase move underneath the pipeline

`get_combined_tbl()` called `rfishbase::fb_tbl()` with no `version`, so every taxa read followed whatever release the container's `rfishbase` happened to point at. That is not a fixed dataset, and it has already drifted: in releases 26.06 / 26.07 `Caesionidae` and `Scaridae` still exist as family names but carry **zero species**. A taxon whose reference name is one of them expands to nothing, receives no length-weight coefficients, and weighs `NA` — which sums to zero without raising anything. That is what removed `CJX` and `PWT` from Timor-Leste's portal.

* **NEW** `resolve_db_version()`, shaped like the existing `resolve_fao_areas()`: explicit argument, then `metadata.fishbase.db_version`, then `"latest"`. The release is validated against `rfishbase::available_releases()` **per server**, because the two do not publish in lockstep — FishBase has `21.06`, SeaLifeBase does not. One release is passed to both servers, so a release only one of them publishes is rejected up front instead of failing partway through a run.
* **CHANGED** `get_combined_tbl()` takes `version` and passes it to `fb_tbl()`. Every function above it takes it too — `get_taxa_backbone()`, `filter_by_fao_area()`, `expand_taxonomic_info()`, `get_length_weight_coeffs()`, `get_length_length_coeffs()`.
* **CHANGED** `get_taxa_morphometrics()` and `enrich_taxa()` resolve the release **once**, at the top, and thread that one value through all their reads. A single run therefore cannot mix two snapshots of FishBase — which is the failure a per-call default would still allow.
* **CHANGED** `expand_taxonomic_info()` inner-joins the backbone, so a name that matches nothing simply disappears. It now logs the dropped names at WARN, with a count. This is the signal that was missing when `Caesionidae` went empty.
* **CHANGED** The resolved release is logged next to the row counts already emitted by `get_taxa_morphometrics()` and `enrich_taxa()`, so a run's output says which snapshot produced it.
* **NEW** `metadata.fishbase.db_version` in `inst/conf.yml`, set to `"latest"`.

**Nothing changes for a pipeline that does not set the key.** The default stays `"latest"`, so output is byte-identical until a country opts in — verified live: `get_combined_tbl("popll")` returns 28,062 rows at `25.04` and 28,016 at `24.07`, and the unpinned path is unchanged. Pinning is the point, though: `"latest"` *is* the drift.

**This unblocks Timor-Leste.** It reads FishBase only through this package, and `rfishbase` has no global version option, so the release had to become a function argument here before Timor could pin anything at all. `peskas.zanzibar.data.pipeline` and `peskas.mozambique.data.pipeline` still carry their own copies of this logic (`getLWCoeffs()`, with separate `fishbase_version` / `sealifebase_version` keys); those are temporary and fold into this package later, so do not treat them as the target shape.

Covered by `tests/testthat/test-fishbase-version.R`, which mocks `available_releases()` for the per-server validation and the backbone for the dropped-name log.

## `get_length_length_coeffs()` documented the conversion backwards

* **FIXED (docs only)** The POPLL fit is `Length1 = aL + bL * Length2` — the *second* column is the predictor. Releases up to 4.9.0 documented it as `Length2 = aL + bL * Length1`. Nothing in the returned columns changes; the risk was to callers following the doc, since reading it backwards inverts every ratio, which is worse than not converting. The data settles it: over FishBase 25.04, `TL ~ FL` rows have a median `bL` of 1.052 (n = 6,641) and `TL ~ SL` a median of 1.204 (n = 8,848). Total length exceeds fork length, and standard length by more, so `bL` is the multiplier onto `Length2`.

# coasts 4.9.0

## `get_assets()`: one place that knows how to read the assets snapshot

The snapshot stores every country's assets in one object, with `form_id` as a comma-separated list of the forms each record belongs to — a shape created here, by `airtable_to_df(list_handler = "collapse")`. Until now every country pipeline decoded that shape itself, in hand-copied blocks. One bad edit to two of those copies took down the Zanzibar and Mozambique pipelines; a third copy carried the same latent faults.

`get_assets()` is the read-side counterpart to `ingest_assets()`: download, filter to the requested form(s), drop the columns that are useful for partitioning but harmful to join on, de-duplicate. `form_id_pattern()` is exported alongside it for callers that need the regex directly.

Both reject the two inputs that previously failed *silently*: an empty form id, which recycled into a pattern matching only empty strings so every asset table came back empty and every join yielded `NA`; and a multi-element id, which made `str_detect()` recycle element-wise against the data rather than test alternatives. An asset table that filters to zero rows now warns, since that means the form id is valid but wrong.

# coasts 4.8.0

## `exclude_dashboard_ids` was silently emptying the multi-country portal

The option exists to keep legacy forms off a *country's own* dashboard. It was applied once, to the frame every summary descends from, so it also stripped the two artifacts written to the coasts bucket — `<country>_fishery_metrics` and, via `export_portal()`, `<country>_monthly_summaries_map`. Those are what `export_geos()` binds across Kenya, Zanzibar and Mozambique for coasts.peskas.org, so a country hiding its legacy sources from its own dashboard was also deleting them from the regional portal.

Kenya paid for it: of 340,008 rows in the validated export, the exclusion dropped **295,678 (87%)** — every WCS legacy/v1/v2 row — leaving KEFS from 2024-01 onward. `kenya_monthly_summaries_map` had fallen from 765 rows across 17 districts to 512 across 16, and its history from 2022-12 to 2024-01.

* **CHANGED** `summarize_data()` now derives two frames from the same input. `all_data` keeps every form; `dash_data` is `all_data` minus `exclude_dashboard_ids`. `calculate_fishery_metrics()` reads the unfiltered one; the taxa, districts, gear and monthly dashboard summaries read the filtered one. The filter expression itself is unchanged, only moved.
* **NEW** `all_monthly_summaries`, a fifth uploaded table built by the same recipe as `monthly_summaries` but from `all_data`. Both come from one shared local function, so the two cannot drift apart in schema.
* **CHANGED** `export_portal()` reads `all_monthly_summaries` to build `<country>_monthly_summaries_map`, and keeps pushing the filtered `monthly_summaries` to the MongoDB `dashboard` database. The map artifact's columns are untouched — `country, gaul1_name, gaul_2_name, date, mean_cpue, mean_rpue, mean_price_kg` — because `export_geos()` groups three countries on that key and a different one drops a country from the portal without erroring.

**Named `all_monthly_summaries`, not `monthly_summaries_all`.** `cloud_object_name()` matches by string prefix and then takes `max(updated)`, so the suffixed form would also match the `<prefix>_monthly_summaries` read in `model_fishery_metrics()` and could hand it the wrong file.

**Nothing changes for a pipeline that does not set the option.** Neither `peskas.mozambique.data.pipeline` nor `peskas.zanzibar.data.pipeline` sets `exclude_dashboard_ids`, so `dash_data` and `all_data` are the same frame and every output they already produce is unchanged; the only difference is one additional table in their bucket. The four dashboard summaries and the MongoDB push are unchanged for *every* country, exclusions or not — they were already reading the filtered frame. Covered by `tests/testthat/test-summarize-data.R`, which runs `summarize_data()` with the cloud boundary mocked and asserts both the split and the no-exclusions equivalence.

**Ordering on upgrade.** `export_portal()` now requires `<prefix>_all_monthly_summaries` in the bucket, which `summarize_data()` writes. The country pipelines run them in that order, but the first `export_portal()` run against a bucket predating this release will fail to resolve the object. Nothing in this package's own pipeline runs either function — only `export_geos()` — so coasts.peskas.org keeps serving the truncated Kenya series until Kenya's pipeline rebuilds against 4.8.0 and rewrites `kenya_monthly_summaries_map`.

Commit-level detail is in the commit behind this section.

# coasts 4.7.0

Brings into the hub what Timor-Leste's pipeline had that every country needs — reading KoBoToolbox validation status, and telling the cross-country assets snapshot apart by country — and fixes three upstream defects found while getting there, one of which silently re-downloads a country's entire GPS history.

**Nothing in this release changes what an existing pipeline computes.** Every item is additive or verified byte-identical against live data, and each was measured before it was written. Two things to know before upgrading are at the bottom.

## KoBoToolbox validation status was in one country's repo, with two live bugs

Any pipeline writing validation flags to the shared database has to read KoBoToolbox's current status first, or it overwrites approvals enumerators entered by hand. The functions existed only in `peskas.mozambique.data.pipeline`, so Timor-Leste had to port them — and fixed three things doing so.

* **NEW** `list_validation_statuses()` — the bulk read. The data endpoint returns `_validation_status` alongside `_id` for 1,000 submissions per request, so an asset costs `ceiling(n / 1000)` requests instead of `n`. Measured on Timor's v2 form: **65 requests and ~70 seconds**, against more than twenty minutes for a per-submission loop spread over ten `furrr` workers. It also covers *every* submission rather than only those a previous run flagged, so an approval entered by hand on a never-flagged submission is seen.
* **NEW** `get_validation_status()` / `update_validation_status()` — the single-submission read and the write-back. The latter **mutates the live form**; there is no development KoBoToolbox instance, so `R_CONFIG_ACTIVE` does not isolate it.
* **404 is the normal case, and it must not throw.** KoBoToolbox answers 404 for a submission that has never been validated. With `httr2`'s default the `"not_validated"` branch is unreachable and every unvalidated submission is recorded as `fetch_error = TRUE`. `kobo_request()` sets `req_error(is_error = ~ FALSE)` so the branch works and `fetch_error` keeps meaning a real transport failure.
* **Either credential.** A token or a username and password. Timor's `KOBO_TOKEN` belongs to a user with no data access to its own assets — 200 on `/assets/<id>/`, 404 on `/assets/<id>/data/` — while the pair ingestion already uses works on both. A country should not need a second credential for this.

Verified live against Timor's v3 asset: 22,250 rows in 22.3 s over 23 requests, `all.equal()` TRUE against the implementation it was ported from, and the never-validated path returning `not_validated` with `fetch_error = FALSE`.

## The assets snapshot could not tell you which rows were yours

`ingest_assets()` writes a **cross-country** snapshot — 1,609 taxa rows, 96 gears, 49 vessels, 736 landing sites over four countries — and dropped the `country` column the frame carries. Alpha-3 codes cannot substitute for it: every one of Timor-Leste's 56 codes is also used by Kenya, Mozambique or Zanzibar, two of them (`MZZ`, `PWT`) against a *different* `scientific_name`, so filtering by code alone mixes another country's taxonomy into a coefficient fetch. The workaround was hardcoded Airtable record ids in a config file.

* **NEW** `country` on `taxa`, `gear` and `vessels`. Measured against the live frame, adding it changes **no** row counts — taxa 1,609 → 1,609, gear 96 → 96, vessels 49 → 49, sites 736 → 736 — so `distinct()` does not fan out.
* Values are **trimmed**. `country` is free text in the frame and the taxa table's Timor rows carry a trailing newline (`"Timor-Leste\n"`). Untrimmed, the whole point of the column fails silently: `country == "Timor-Leste"` matches nothing.
* **NEW** `latitude` / `longitude` on `sites`, populated for 343 of 736. `landing_sites.Country` is deliberately *not* added — it is a linked record, so it arrives as an Airtable record id (`rec8G5G9FZCFZBFyc`), useless as a filter key. Sites stay keyed by `form_id`.
* **FIXED** the snapshot is now uploaded through `resolve_storage_opts(conf, "coasts")`. 4.6.0 fixed `enrich_taxa()` to read and write the hub; `ingest_assets()` was missed and still wrote the country bucket, while both readers — `ingest_pds_trips()` and `enrich_taxa()` — resolve the hub. Invisible inside this package, where the two are the same bucket; from a downstream package that defines `storage.google.options_coasts` it meant the snapshot landed where nothing read it.

Verified end to end with `ingest_assets(package = "peskas.timor.data.pipeline")`: the row counts above, `country` values `Kenya | Mozambique | Timor-Leste | Zanzibar` with no stray whitespace, 60 taxa / 9 gears / 2 vessels selectable for Timor-Leste — identical to what the record-id workaround returns.

## "No tracks stored" was indistinguishable from a bucket in another layout

`extract_trip_ids_from_filenames()` was `gsub(".*_([0-9]+)\\.parquet$", "\\1", filenames)`, and `gsub()` returns a **non-matching name unchanged**. A tracks bucket written under any other convention therefore yielded full object names where trip ids were expected, the `setdiff()` above reported every trip as new, and `ingest_pds_tracks()` re-fetched the entire history from the PDS API. Measured against a real bucket: **0 of 99,219 stored tracks recognised**, and a first run that would have re-downloaded 98,472 of them. Silent, expensive, and it looks exactly like a fresh bucket in the log.

* The id is derived from the configured prefix, so an unexpected layout yields the whole name — visibly not an id — instead of passing for one. `prefix` is a required argument: a default would be a guess, and a wrong guess is the failure this removes.
* A non-empty bucket in which **no** object yields an id now stops, naming the prefix and the first object.
* `backup_tracks()` was calling the same helper on `unique(latest_df$Trip)` — trip ids from a bound parquet, not filenames, where the regex was a no-op. That call is dropped, so the helper has one meaning.
* `?ingest_pds_tracks` now records that track objects are the **one unversioned Peskas artefact**: re-ingesting overwrites in place, `cloud_object_name(version = "latest")` cannot be used on that bucket, and existence is therefore decided entirely by object name.

No behaviour change for anyone running today, checked rather than assumed: `pds-peskas-coasts`, `pds-peskas-coasts-dev`, `pds-mozambique-dev`, `pds-mozambique-prod`, `pds-kenya-dev`, `pds-kenya-prod`, `pds-zanzibar-dev` and `pds-timor-dev` all store `pds-tracks_<id>.parquet`, and the new derivation returns the ids the regex did for every one.

**Known limit:** the guard covers "objects exist but none parse", not "the prefix matches nothing". An empty listing is still treated as an empty bucket, because after the prefix filter it is one.

## `resolve_storage_opts()` knows the API bucket

* **NEW** `type = "api"`, resolving `storage.google.options_api`. Optional, like `"public"` — `coasts` itself configures no API bucket. `summarize_data()` was reaching into the config by hand, the one thing every downstream call site is told not to do.
* `summarize_data()` now resolves all five of its storage targets through the helper. **No bucket moves for anyone**, verified by resolving every type against `coasts`', Mozambique's and Timor's configuration in both environments. Its API read now fails with `No storage options configured for type 'api'` instead of an obscure authentication error inside the download, and its fishery-metrics upload gained the `options_coasts` → `options` fallback it lacked, which was `NULL` for `coasts` itself.
* The `asfis` and grid-summary reads deliberately **keep** the country bucket, and now say why. Worth checking rather than assuming: `asfis` is held per country — one object each in `mozambique-dev`, `mozambique-prod`, `kenya-dev` and `zanzibar-dev`, **none** in `peskas-coasts` or `peskas-coasts-dev` — and the grid summaries are written to the country bucket by `preprocess_pds_tracks()`. Both reads already agreed with their writers; moving either to the hub would have broken all three countries on their next run.

## Selenium

`rfishbase::estimate()` models seven nutrients and `enrich_taxa()` selected six. A country publishing nutrition figures against this table could not source all of them from it.

* **NEW** `selenium` in `taxa-fishbase-enriched`. Both servers carry it with data — 5,696 non-NA rows in FishBase's `estimate` table, 359 in SeaLifeBase's.

Verified by regenerating the table against the live production assets snapshot: **5,318 rows before and after, 21 → 22 columns, none lost, all 21 pre-existing columns `all.equal()` TRUE**, 2,540 rows carrying a selenium value.

Two things are deliberately **not** upstreamed, now recorded in `?enrich_taxa` with the units the table is actually in: unit normalisation (the seven nutrients arrive in mg, μg and g per 100 g) and a food-composition override for the invertebrates the models cannot estimate. Either applied here would silently rescale or substitute figures three countries already publish. Both belong to the country that wants them.

## Before you upgrade

* **The assets snapshot changes independently of this release.** Kenya, Mozambique and Zanzibar read `assets__*` at `version = "latest"` from the hub *at runtime*, so the three new columns reach them on their next scheduled run whether or not they have rebuilt against 4.7.0. Each feeds `taxa`, `gear`, `vessels`, `sites` and `geo` into a chained join, where a second mapping table carrying `country` collides with the first and dplyr suffixes it to `country.x` / `country.y`. The effect is cosmetic — no error, no row-count change, and an explicit positive `select()` keeps it out of the cross-country API parquet — but the clean fix is to drop the columns where the snapshot is read: `dplyr::select(-dplyr::any_of(c("country", "latitude", "longitude")))`. All three country pipelines landed this on 2026-08-13, before the hub wrote its first snapshot carrying the columns.
* **First tests in the package.** `tests/testthat/` arrives with three assertions over the track-id parser, including the retired `pds-track-<id>__*__.csv.gz` family as the negative case. Note that `R CMD check` could not have caught the one defect found during this work — `codetools` does not report a call that omits a required argument, so adding one is a source-wide change with no static verification.

Commit-level detail, with the measurement behind every claim above, is in the five commits of #17.

# coasts 4.6.0

Opens the taxa pipeline to countries outside the Indian Ocean, gives it the length-weight and length-length coefficients that country pipelines were each fetching themselves, and corrects the FAO area the Western Indian Ocean countries were being filtered against.

**This release changes the enriched taxa table for Kenya, Mozambique and Zanzibar.** It does so only by *adding*: the new default is a strict superset of 4.5.0's output — 1,265 rows gained, **zero lost** — because the wrong area was being used, not because anything was reinterpreted. Set `fao_areas = 57` to reproduce 4.5.0 byte-for-byte, which is verified `identical()`.

## The taxa pipeline was filtering against the wrong ocean

`enrich_taxa()` filtered species with `AreaCode %in% c(NA_integer_, 57)`, annotated "Western Indian Ocean". **FAO Area 57 is the Eastern Indian Ocean.** The Western Indian Ocean — the water Kenya, Mozambique and Zanzibar actually fish — is Area **51**. Separately, for any country outside the Indian Ocean altogether the hardcoded filter removes precisely the species the function exists to enrich: Timor-Leste is Area 71, so calling it there enriched almost nothing.

* **NEW** `metadata.fishbase.fao_areas` configuration key and a matching `fao_areas` argument on `enrich_taxa()`. Resolution order is argument, then config, then `c(51, 57)`.
* **CHANGED** the default is now `c(51, 57)`, not `57`. Measured over the production assets snapshot:

  | | 57 (4.5.0) | 51 alone | **51 + 57 (4.6.0)** |
  |---|---|---|---|
  | rows | 4,053 | 4,092 | **5,318** |
  | distinct species | 2,924 | 2,886 | **3,898** |
  | taxon codes covered | 695 | 754 | **773** |
  | rows lost vs 4.5.0 | — | 1,226 | **0** |

  Both areas are kept rather than 51 alone because FishBase's area assignments are incomplete at family level. Restricting to 51 by itself drops 19 taxon codes *entirely*, among them `CLP` — Clupeidae, "Herrings, sardines nei" — whose 15 backbone species all carry area assignments, 2 of which include 57 and none of which include 51. Losing a major Kenyan and Zanzibari fishery to a gap in reference metadata is the wrong trade. `c(51, 57)` keeps all 19.

  Column set and types are unchanged. Trait and nutrient column means move by under 4% (`omega3` +3.5%, `vulnerability_fishing` −3.7%, the rest smaller) — the arithmetic of averaging over 33% more species, not a change in any species' values.
* **NEW** `resolve_fao_areas()` / `filter_by_fao_area()` - the resolution and filtering steps, factored out so the new coefficient functions apply the same rule.

## There were no length-weight or length-length coefficients at all

`enrich_taxa()` emitted traits and nutrients only. Every pipeline that needed to turn a measured length into a weight fetched `a` and `b` itself, and length-length conversion existed in exactly one place, unshared.

* **NEW** `get_length_weight_coeffs()` - `a`, `b`, `aTL`, `Type`, `EsQ`, `LengthMin`/`LengthMax` and study metadata, keyed `alpha3_code` → species → coefficients, from **both** FishBase and SeaLifeBase. Dual-server matters more than it sounds: `rfishbase::species()` is FishBase-only, which is why Timor-Leste had no coefficients whatsoever for 11 of its 56 taxon codes. SeaLifeBase supplies 7 of them — cockles, sea cucumbers, cuttlefish, octopus, penaeid shrimps, spiny lobster and flyingfish now have coefficients where before they had none.
* **NEW** `get_length_length_coeffs()` - `aL`, `bL`, `Length1`, `Length2`, filtered by default to `TL`/`FL`. Required, not decorative: where a survey records fork length and the coefficients are expressed in total length, every catch record carrying a measured length otherwise yields no weight at all.
* **NEW** `get_taxa_morphometrics()` - one call, one expansion, both tables back, guaranteed consistently keyed.
* **No filtering on `Type` or `EsQ` is applied**, deliberately. Restricting to `Type == "TL"` — the obvious simplification, and what one existing pipeline does — was measured to discard more than half the matched species for four of Timor's taxon codes (`CJX` 10 → 3, `EMP` 25 → 12, `MOB` 9 → 4, `YDX` 11 → 4). Since a weight estimate aggregates coefficients across the species in a code, that silently shifts the estimate. The caller filters.

## Filtering coefficients by FAO area costs 40% of them

Restricting by area is right for distributional traits. For `a` and `b` it is a coverage decision, not a correctness one — body form does not stop applying at an FAO boundary, and FishBase's area assignments are incomplete. Over Timor's 57 taxa, area 71 yields 764 species with usable coefficients against 1,283 unrestricted.

* **NEW** `filter_by_area` argument on `get_taxa_morphometrics()` (default `TRUE`, i.e. filter). The measured trade-off is tabulated in `?get_taxa_morphometrics`.
* **NEW** `strip_parentheticals` argument on `expand_taxonomic_info()` (default `FALSE`). Some FAO names carry a bracketed synonym — `"Haemulidae (=Pomadasyidae)"`, `"Labridae (ex Scaridae)"`, `"Selachimorpha (Pleurotremata)"` — and match nothing as written. It is off by default because switching it on changes results for taxa existing pipelines already publish: `Haemulidae` gains 138 species and `Labridae` 569. Enable it per pipeline, and re-baseline when you do.
* Documented, not fixed: `expand_taxonomic_info()` matches the FishBase/SeaLifeBase backbone, so it resolves nothing for tribes (`Thunnini`), infraorders (`Reptantia`, `Brachyura`), informal groupings (`Osteichthyes`, `Algae`) or superseded binomials (`Leiognathus equulus`, now *L. equula*). These need a synonym or common-name route.

## The enriched snapshot was written where nothing reads it

`enrich_taxa()` wrote to the country bucket while every reader — `ingest_pds_trips()` among them — looks in the shared hub via `resolve_storage_opts(conf, "coasts")`. The hub holds 118 production copies of the object, so the hub was already the de-facto home and the writer was simply pointing elsewhere.

* **CHANGED** `enrich_taxa()` resolves both the assets snapshot it reads and the enriched table it writes through `resolve_storage_opts(conf, "coasts")`. Inside `coasts` the hub and country buckets are the same object, so this is a no-op; from a downstream package defining `storage.google.options_coasts` it stops scattering per-country copies.

## Nothing retried anything

There was no retry logic anywhere in the package — not in the API layer, not in storage. The largest request in the pipeline, the PDS trip fetch, streams the entire trip history in one response, and a `Recv failure: Connection reset by peer` on it failed a production run on 2026-07-31.

* **ENHANCED** `get_trips()` and `get_trip_points()` gain `max_tries` (default 5) and wrap the request in `httr2::req_retry(retry_on_failure = TRUE)`, so low-level transport failures — not just HTTP status codes — are retried with exponential backoff. HTTP 429 and 5xx are treated as transient.
* **FIX** `get_trips()` sends `imeis` as a comma-separated query parameter, so a long device list built a URL past the 8192-byte limit that nginx, Apache and most CDNs enforce, and the server answered **HTTP 400 Bad Request** — an error that gives no hint the URL was the problem. At ~16 characters per IMEI only about 500 devices fit. Registering Timor-Leste in this release took the device list from 408 to 850 and the URL from 6,639 to 13,711 characters, which broke `predict_pds_tracks()`, the one caller that filtered server-side rather than locally. Fixed at both ends:
  - `get_trips()` now splits an oversized `imeis` list across as many requests as needed and row-binds the results, so no caller can build an over-long URL. New `max_url_chars` argument, default `7000`.
  - **CHANGED** `predict_pds_tracks()` no longer passes `imeis` at all; it fetches the window once and filters locally, the same way `ingest_pds_trips()` always has. This is also the faster route, because the `imeis` parameter forces the server to re-scan the whole date window once per chunk: measured over 90 days with 850 devices, three chunked requests took 11.5s against 2.8s for one unfiltered request, for a 2% overfetch. The gap widens with the window — three scans of the 2018-onward history did not finish in ten minutes.

  Verified against the live API: the two routes return identical trip sets.
* **NEW** `with_storage_retry()`, `insistent_upload_cloud_file()`, `insistent_download_cloud_file()` - `purrr::insistently()` plus `purrr::rate_backoff(pause_cap = 300, max_times = 10)`, the policy country pipelines were each maintaining by hand. The existing `upload_cloud_file()` / `download_cloud_file()` are untouched, so nothing changes for current callers until they opt in.
* **FIX** `ingest_pds_tracks(batch_size = n)` sliced with `new_trip_ids[1:n]`, which pads with `NA` once `n` exceeds the number of trips remaining — so the final batch of a run sent trip id `NA` to the API once per slot in the overshoot. Now `utils::head()`, which returns what is left instead. Unreachable from the pipeline, which never passes `batch_size`, but it hit interactive backfills, and the retry logic above had just multiplied its cost: a malformed id answered with a 5xx would be retried five times with backoff rather than failing once.

## `aggregate_pds_effort()` could not absorb a region's history in one run

Registering Timor made the unaggregated delta the entire store at once — 25.2M points across 101,246 trips, against the 99,078 points and 266 trips of a normal daily run, **254x**. The run was killed by the operating system rather than failing in R, and because state is written only at the end, nothing was saved and every retry met the same wall. A GitHub-hosted runner has 7 GB, so this would have failed in production the same way.

Two independent causes, both fixed, and neither sufficient alone:

* **FIX** `prepare_tracks_for_effort()` passed every point to `h3jsr::point_to_cell()` in a single call. That function is a bridge to a JavaScript H3 build, not compiled code — it materialises one object per point in a V8 heap that grows with the input and is never returned to the OS. Now blocked through `h3_index_chunked()` at 100,000 points per call. Measured at resolution 9, peak resident memory scales at **0.22 GB per million points instead of 1.6**, while wall time is unchanged (at 4M points, 1.75 GB / 21.3s blocked against 2.69 GB / 21.7s in one call). Output is byte-identical, verified to 4M points and across block boundaries.
* **NEW** `batch_size` argument on `aggregate_pds_effort()`, default `8000`. Blocking the H3 call alone does not rescue the backfill — measured end to end, the post-download work costs **0.95 GB per million points**, so 25.2M needs roughly 25 GB — and no single machine in this pipeline has that. The backlog is therefore read a batch at a time.

  **The loop is inside the function.** `aggregate_pds_effort()` is still called exactly as before, with no arguments, and still does the whole backlog; `batch_size` only sets how much is in flight at once. A normal delta (~307 files) is well under one batch and runs precisely as it always has, so the GitHub Actions step is unchanged.

  Each batch checkpoints the aggregation state before the next begins, so an interrupted backlog resumes from the last completed batch rather than starting over — the failure that motivated this, where hours of reading were lost to a crash at the end. The grid is derived once after the last batch instead of per batch, since it is rebuilt from the whole store either way.

  Batching does not change the result: trips that might share pings are recalled whatever batch they fall in, and the grid is derived from the entire store. Verified — a store accumulated over 11 batches and one built in a single pass agree on cell count, row count, `unique_trips` and per-cell effort, differing only by floating-point summation order (max 5.6e-17 hours on 4 of 49,139 rows).

  Files are taken in trip **start-time** order rather than by object name. Both are deterministic, but `recall_overlapping_trips()` pre-filters the registry on the batch's own minimum and maximum span before its many-to-many join on device; a name-ordered batch is scattered across every year in the store, which makes that span the whole store and leaves the pre-filter doing nothing. A batch also leaves the queue whether or not it could be read — files that fail stay out of the *manifest* so a later run retries them, but selection is deterministic, so re-offering them to the same loop would never terminate.

* **FIX** `download_predicted_files()` held the per-file frames and the bound result live at the same time, roughly doubling peak memory at the worst moment. The wrapper list is now dropped before `bind_rows()`, so the parts are freed as they are consumed.
* **FIX** `drop_overlapping_pings()` tested for shared pings with `duplicated(ping) | duplicated(ping, fromLast = TRUE)`. `duplicated()` on a *data frame* first rebuilds it as one list element per row — `do.call(Map, ...)` inside `duplicated.data.frame` — and that version pays for it twice. Measured on the `(timestamp, latitude, longitude)` triple, the cost is **705 MB and 8.2s per million rows against 50 MB and 0.04s** for `vctrs::vec_duplicate_detect()`, which expresses the same "duplicated anywhere" flag in a single C-level pass. Unnoticeable on a daily delta; ~18 GB and an out-of-memory kill on a full backfill, *after* the tracks have been downloaded. Output is `identical()` to the previous implementation, verified including the `NA`/`NaN`/`-0` cases. `vctrs` added to `Imports` (already a transitive dependency via dplyr).

## A bad coordinate could abort a run, or quietly move fishing to the Arctic

Nothing between the PDS API and the effort grid checked that a position was a position. `h3jsr::point_to_cell()` fails in opposite directions on the two ways it can be wrong, and the quiet one was doing the real damage. Neither is a regression — both were reachable before — but a backfill reading 101,246 files across eight years is far likelier to meet them than a 300-file daily run.

* **FIX** a non-finite coordinate (`NA`, `NaN`, `Inf`) raised *Latitude or longitude arguments were outside of acceptable range* and **aborted the entire run**. One bad ping among millions was enough, and because the aggregation state is only uploaded at the end, nothing was saved and the retry met the same ping again.
* **FIX** an out-of-range *finite* coordinate raised nothing whatsoever. Despite that error's wording, H3 does not reject these — it wraps them and returns an ordinary-looking cell. Latitude is where it does harm, because the wrap reflects over the pole and swings longitude by 180°: measured at resolution 9, a point off the Tanzanian coast with a corrupt latitude of 91 returns a cell at **89°N, 141°W — the Arctic Ocean, some 10,000 km away**, and a latitude of 900 lands in the mid-Pacific. Either entered the grid as a real hexagon carrying real fishing hours, with no error and no log line.
* **NEW** `valid_coordinates()` — the shared test for both. `prepare_tracks_for_effort()` now drops unusable points and warns with the count; `assign_h3_indices()` used it to replace an `is.na()` filter that caught neither case.

  Points are dropped **before** intervals are measured, not after the H3 column is added. An unusable ping still carries a good timestamp but has no cell to credit its interval to, so removing it first hands that time to the next ping that does have a position, where `max_gap_hours` limits it like any other silence. Removing it afterwards would have measured an interval into a row about to be discarded and silently lost that stretch of the trip. Verified: a track with points poisoned three different ways yields exactly the same total hours as the same track cleaned beforehand.

  Out-of-range *longitude* is rejected too, though it is the harmless case — longitude is cyclic, so 181° resolves correctly to 179°W. A device reporting outside ±180 is reporting something wrong, and the value being recoverable is no reason to trust the rest of that ping.

* **FIX** `h3_index_chunked()` and `assign_h3_indices()` return an empty result for empty input instead of failing. `point_to_cell()` errors on zero rows (*arguments imply differing number of rows: 2, 0*), which the new filtering makes reachable whenever every position on a trip is unusable.

On clean data all of this is a no-op: output is `identical()` to the previous behaviour, so no existing effort figure moves.

## Smaller things

* **NEW** `cloud_object_names()` - enumerates every object matching a prefix. `cloud_object_name()` returns `selected_rows$name[1]`, a *single* name, despite grouping internally by base name and extension; pointed at a prefix covering many distinct base names — one object per GPS trip, say — it silently hands back an arbitrary one of tens of thousands rather than erroring. That behaviour is now documented prominently and left exactly as it is, since downstream code depends on it; use the plural form to enumerate.
* **ENHANCED** `resolve_storage_opts()` accepts `type = "public"`, resolving `public_storage.google.options` or `storage.google.options_public`, and a `error_if_missing` argument (default `FALSE`, preserving the previous return-`NULL` behaviour) for callers that would rather fail fast with a message naming the expected key.
* **NEW** `timor` block under `api.trips`, and `"MAF / WorldFish"` added to `pds.customers` — read off the live PDS API, not guessed: 844 devices, timezone `Asia/Dili`, spanning every Timorese municipality. The two other `Asia/Dili` customers, `"Traders"` (17 devices) and `"FSSP2: Traders"` (8), are deliberately excluded — they are trader rather than vessel devices, and `"Traders"` also carries `Asia/Kuala_Lumpur` devices, which would widen the shared device filter for every country.
* **FIX** `expand_taxonomic_info()`'s `alpha3_code` was documented as a "three-letter country/region code". It is the FAO 3-alpha code identifying the *taxon* group.

# coasts 4.5.0

## The same fishing trip was counted many times over

A trip in PDS is not a fixed record. PDS decides where one trip ends and the next begins as data arrives, and revisits that decision later: trip IDs are retired when their points are merged into another trip, and an ID we have already read can end up describing a different stretch of time than it did when we read it. Two examples from the store: 92 different trip IDs fetched on 2026-05-27 all returned the same 304 GPS points (one boat, one night off Vanga) and 91 of those IDs no longer exist today; and our file for trip 14576327 holds the track PDS now files under trip 15040695, while trip 14576327 itself now describes a different day.

`predict_pds_tracks()` read each trip once and never looked at it again, so the predicted-track store filled up with several IDs holding the same GPS points. `aggregate_pds_effort()` counts one file as one vessel, so one boat was counted as many.

Measured on the production grid: 570 of 29,021 predicted files (2.0%) belonged to trips PDS no longer lists, contributing 3,105 duplicated fishing hours (2.2% of the grid) across 892 cell-years. One cell off Vanga held 124 copies of a single 8-hour track and reported 1,001 fishing hours over 2 active days — an `avg_hours_per_day` of 501, meaning roughly 21 boats fishing a 0.12 km² hexagon around the clock.

Copies multiply `fishing_hours`, `unique_trips`, `fishing_pings` and `avg_fidelity_sum`, but not `n_active_days`, which is a union of dates and so stays put. That is why the per-day rates blew up while the per-trip ratios (`hours_per_trip`, `avg_fidelity`) stayed plausible and hid the problem.

* **NEW** `index_trip_duplicates()` - Fingerprints each trip's `(timestamp, latitude, longitude)` set and collapses trips sharing a fingerprint to one survivor, preferring the trip PDS still lists so the surviving cell keeps its `gear`/`country` instead of falling into the `"unknown"` bucket. Duplicates are recognised across runs too, via the new trip registry.
* **NEW** `drop_overlapping_pings()` - Removes pings carried by more than one trip, for the partial overlaps left when PDS moves only part of a track. Runs after `dt_hours` is computed within each trip, so removing a ping cannot turn into an artificial gap that inflates the survivors.
* **NEW** `recall_overlapping_trips()` - Exact copies are caught by fingerprint, but when PDS moves only *part* of a track the two copies overlap without being identical, and they can arrive in different runs — where nothing would ever set them side by side. Before reading a batch, the trips already stored that could share pings with it (same device, overlapping window) are withdrawn and read again alongside it, so the shared pings are deduplicated rather than counted twice for good.
* **NEW** `aggregated_trips.rds` - Registry of every trip seen: its device, window, fingerprint, source object and the trip it duplicates if it was dropped. This is what lets a later run recognise a duplicate, and what lets a withdrawal take the trips discarded in that trip's favour with it.
* **ENHANCED** `predict_pds_tracks()` - Re-predicts trips whose PDS `Updated` timestamp is newer than the file we wrote (`refresh_updated`, on by default, capped per run with `max_refresh`), and deletes files for trips the API no longer lists. 24% of live trips currently carry a PDS revision newer than our snapshot, so the first run works through a backlog. Three things bound the damage this can do:
  - a trip listed twice is judged on its **latest** revision, not on whichever row the API happened to return first, which would otherwise hide a revision behind an older timestamp and leave the trip permanently unrefreshed;
  - only files whose identifier falls inside the range the listing covered can be judged retired. Identifiers rise over time, so a file from before `date_from` is missing from the listing for a reason that has nothing to do with retirement, and running with a later `date_from` no longer deletes the earlier years;
  - a refresh whose fetch fails or comes back empty deletes the stale file rather than leaving it: PDS has said the trip changed, so the snapshot from before it did is the duplicate this pass exists to remove, and keeping it would queue the trip again on every future run. The trip is still listed, so a later run reads it as new. Trips skipped for length are left alone, since they can never be re-predicted.
  
  Both deletions are skipped with a warning above `max_delete_frac` (default 10%), so a truncated listing or an API outage cannot empty the store.
* **ENHANCED** `aggregate_pds_effort()` - The manifest now records the modification time each object was aggregated at, so files deleted or replaced by `predict_pds_tracks()` are detected. Manifest, registry and effort store are loaded as a unit: previously a manifest that downloaded while the grid did not left the pipeline skipping files whose effort was in no grid at all.

## The effort grid is now derived, not accumulated

The grid used to be a running total that each run added to, which meant effort could never be taken back out — the only way to remove anything was to re-read all 29,021 predicted tracks. With PDS revising trips every single day (revisions landed on 180 of the last 180 days, about 29 trips a day), keeping the store in step with the API would have meant a full rebuild every day, hours per run.

* **NEW** `build_trip_effort()` / `derive_effort_grid()` - `aggregate_pds_effort()` now keeps `aggregated_trip_effort.parquet`, one row per trip, cell, year, gear, country and day, and derives the published grid from it in full on every run. Revised trips are withdrawn from the store row by row — along with any trip dropped as a duplicate of them — and only the files that actually changed are re-read; a rebuild is seconds rather than hours. The published grid keeps its columns and values unchanged.
* **FIX** `unique_trips` is now a distinct count over the whole store rather than a sum of per-batch counts, so it no longer depends on how trips were spread across runs, and a trip fishing across midnight on New Year is no longer counted twice.

## Silent devices no longer read as hours of fishing

`dt_hours` is the time since the previous ping, credited in full to the cell holding the *later* one — so a gap does not just inflate the total, it puts unobserved time in one particular hexagon, wherever the vessel resurfaced. The 4-hour limit on that was far too generous. Devices report every few seconds (median interval 7 s across 3,814 trips, 95% of intervals under 1.5 min), yet intervals longer than an hour — 0.6% of the data — produced **half of all fishing hours**, and the 0.15% pinned exactly at the 4-hour limit produced a fifth of them on their own.

* **CHANGED** `prepare_tracks_for_effort()` gains `max_gap_hours` (default `0.25`, i.e. 15 minutes) and `gap_policy` (`"cap"`, the default, or `"drop"` to count only observed time). Fifteen minutes is around 130 missed pings, so normal reporting is untouched, while a single dropout can add at most a quarter of an hour to one cell instead of four. On a clean sample this takes fishing hours to 56% of their former value; `"drop"` takes them to 43%.
* `aggregate_pds_effort()`, `aggregate_trip_effort()` and `model_cpue()` all take and forward both settings, so the H3 grid and CPUE cannot end up measuring effort differently. **CPUE roughly doubles**: the same catch is now divided by hours that no longer include device silence.
* The settings are recorded in `aggregated_settings.rds` beside the effort store. Changing either rebuilds the grid from the predicted tracks rather than mixing hours measured two different ways.

## Incremental state, hardened

* The manifest is uploaded **last** and a trip's rows **replace** rather than add to what is stored, so a run interrupted mid-upload leaves the batch to be read again — harmlessly — instead of recording files whose effort never arrived.
* A file that cannot be read is left out of the manifest, so a transient storage error no longer retires its effort permanently.
* The state check covers every column the derivation reads, so a store written by an older schema rebuilds instead of failing partway through.
* An empty bucket listing returns cleanly again rather than erroring on a column that is not there.
* A model version bump no longer needs a rebuild trigger of its own. `predict_pds_tracks()` deletes every old-version file and writes new ones, which the per-file comparison already sees — and it sees exactly which files moved, where the old check assumed all of them had. Running the aggregation against an unchanged store after a version bump no longer re-reads 29,021 files to arrive at the same grid.
* Gap settings are normalised before comparison, so passing `1L` where `1` was stored no longer sets off an hours-long rebuild for a setting that did not change.
* `prepare_tracks_for_effort()` no longer computes `trip_total_hours`: the fidelity denominator is derived from the store, and the column had no readers left.

## `constancy` is now a fraction of the year, not of the series

* **FIX** `add_cell_effort_metrics()` divided per-year active days by the length of the *whole* study period (977 days), so every cell landed in the third decimal and years could not be compared: a 2023 cell had at most 39 days available but was divided by 977 all the same. The denominator is now the days of that row's year inside the study period. Measured on the production grid, the median stopped being 1/977 for every year alike, and the most consistently fished cell reads 0.72 — fished on 149 of the 207 available days of 2026 — instead of 0.153. `derive_fishing_grounds()` is unchanged: it collapses years before computing the metric, so its numerator and denominator already agreed.

# coasts 4.4.1

* **ENHANCED** `summarize_data()` - New `exclude_dashboard_ids` argument drops listed `survey_id` values from the dashboard summaries. Defaults to the package config at `surveys$summaries$exclude_dashboard_ids`, so each pipeline manages its own list without changing the call; unset keeps all surveys.

# coasts 4.4.0

* **NEW** Gear and country dimension for the fishing-effort grid. `aggregate_pds_effort()` now partitions the H3 grid by `gear` and `country` in addition to `year`, so a cell can hold several rows (one per gear/country combination). Both attributes are resolved per trip (trip → IMEI → Airtable `pds_devices` metadata); trips with no device match are retained under `gear = "unknown"` / `country = "unknown"` so fleet-wide totals never shift. Because each trip maps to exactly one gear and one country, summing over them (and `year`) exactly reproduces the previous all-fleet grid. A one-time full rebuild is triggered automatically when an older grid lacking these columns is detected.
* **NEW** `export_effort_gear_shapefiles()` - Builds, per country, an all-time H3 effort layer broken down by gear class and uploads it as a zipped ESRI Shapefile bundle (the shapefile set plus a `README.txt` data dictionary) to the coasts bucket. Collapses years using the `active_dates` union for exact active-day counts, reuses `create_spatial_grid()` for hexagon polygons, and shortens columns to the 10-character DBF limit (`h3_id`, `gear_class`, `fish_hrs`, `trips`, `n_days`, `hrs_day`).
* **ENHANCED** `export_pds_spatial()` - Now emits a per-gear/country effort JSON (`pds-h3-effort-gear-r{h3_res}`) alongside the existing all-fleet file. The all-fleet effort JSON is kept byte-for-byte identical by collapsing the partitioned grid back over gear/country before export, so the current DeckGL portal is unaffected until a gear/country filter is built. Fishing-ground features now also carry a `country` attribute, derived by a centroid-to-ground spatial join (geometry, metrics, and thresholds are left untouched, since WIO countries are spatially disjoint and each ground falls in exactly one). Shared per-cell metric formulas were extracted into the internal `add_cell_effort_metrics()` helper used by both effort exports.
* `inst/conf.yml` - Added `portal.effort_gear.file_prefix` (`pds-h3-effort-gear-r`) for the new per-gear/country effort JSON.

# coasts 4.3.0
* **FIX** `export_pds_spatial()` per-cell metrics — `avg_hours_per_day` and `avg_visits_per_day` were divided by the whole study period (`n_total_days`, ~850+ days), producing values near zero. They now divide by `n_active_days` (the number of days the cell was actually visited), so the metric matches its name: average fishing hours / trips on days the cell was active. `constancy` (fraction of study period the cell was active) still uses `n_total_days` and is unchanged. Same fix applied to `derive_fishing_grounds()` per-cell metrics.
* **FIX** `aggregate_pds_effort()` — `n_active_days` was double-counted on incremental merge whenever the same calendar day was visited by trips from different aggregation runs (common: many boats fishing the same cell daily produce one parquet per trip, batched separately). The grid now stores `active_dates` as a list-column of `Date` per cell-year; merges take the unique union, and `n_active_days` is recomputed from it. `derive_fishing_grounds()` applies the same union semantics when collapsing years, rolling up to coarser resolutions, and aggregating cells into ground polygons.
# coasts 4.2.1

* **IMPROVEMENT** Filter out NAs in countries taxa summary (in `export_portal()`) to save storage space and loading time

# coasts 4.2.0
* **FIX** Fix critical bug in downloading versioned files

# coasts 4.1.0

* **IMPROVEMENT** Kenya matched trips now combine surveys from all Kenyan sources, not just KEFS — giving a more complete picture of fishing activity in the country.
* **FIX** Restored the fishing-effort aggregation step of the automated pipeline, which had stopped running on the server due to a missing system component.

# coasts 4.0.0

## Spatial CPUE Model Pipeline

* **NEW** `model_cpue()` - Estimates spatial Catch Per Unit Effort (CPUE) by joining matched survey trips with predicted PDS tracks. Supports two estimation methods: `"weighted"` (direct catch-to-effort ratio, robust for sparse data) and `"nnls"` (non-negative least squares, for denser datasets). Uploads results as a versioned parquet to cloud storage.
* **NEW** `run_weighted_cpue()` - Computes CPUE as `sum(catch_kg) / sum(fishing_hours)` per H3 cell and country.
* **NEW** `run_nnls_cpue()` - Solves a non-negative least squares system `min ||Xq - y||² s.t. q ≥ 0` across all H3 cells simultaneously.
* **NEW** `join_effort_catch()` - Builds the effort-catch matrix linking per-trip H3 effort vectors with catch records.
* **NEW** `load_matched_trips()` - Downloads the `trips-matched` parquet and returns validated catch records for matched PDS trips.
* **NEW** `download_predicted_tracks()` - Downloads predicted track files for a set of matched trip IDs from the PDS bucket.
* **NEW** `prepare_tracks_for_effort()` - Projects predicted fishing points into an H3 effort matrix (fishing hours and pings per cell).
* **NEW** `get_combined_tbl()` - Combines effort and catch into a single analysis table for CPUE modelling.
* **NEW** `build_catch_wide()` - Pivots catch records to a wide matrix (trips × species) for the NNLS solver.
* **NEW** `.finalise_cpue()` - Post-processes raw CPUE estimates: adds centroid coordinates, filters cells below `min_trips`, and attaches country labels.
* **NEW** `.top_species()` - Selects the top-N species by total catch weight to focus CPUE estimation.

## Web-Ready Spatial Export

* **NEW** `export_pds_spatial()` - Reads H3 effort grid and CPUE parquet files from cloud storage, derives fishing grounds, and uploads three web-ready files for the DeckGL portal: H3 effort JSON, CPUE JSON, and fishing grounds GeoJSON.
* **NEW** `derive_fishing_grounds()` - Converts an H3 effort grid to a GeoJSON `FeatureCollection` of discrete fishing ground polygons, enriched with area, constancy, and activity metrics.
* **NEW** `aggregate_trip_effort()` - Aggregates per-trip H3 effort vectors into a cumulative effort grid across all trips.
* **NEW** `plot_effort_map()` / `plot_cpue_map()` - Interactive Leaflet maps for visualising effort and CPUE grids during exploratory analysis.
## Taxa Enrichment

* **NEW** `enrich_taxa()` - Augments catch records with FishBase and SeaLifeBase taxonomic backbone data (class, order, family, genus) for all species in the matched trips dataset.
* **NEW** `get_taxa_backbone()` - Queries the GBIF taxonomic backbone to resolve species names to canonical taxonomy.
* **NEW** `expand_taxonomic_info()` - Expands the taxa lookup table with full higher classification.

## Bug Fixes

* **FIX** `aggregate_pds_effort()` - Manifest was silently uploaded to a temp-dir GCS path instead of the correct `{grid_prefix}/aggregated_manifest.rds` key, causing incremental processing to always rebuild the entire grid from scratch. Fixed by passing `name = manifest_name` explicitly to `upload_cloud_file()` in both the main and early-return paths.
* **FIX** `model_cpue()` - Removed dead code left from an earlier refactor (`map_effort`, `map_cpue`, `out_dir` block) that caused an R error at runtime: *"object 'map_effort' not found"*.
* **FIX** `export_pds_spatial()` - No longer crashes with a cryptic 404 when the effort grid parquet does not yet exist in GCS (e.g. first run or after manual deletion). The function now logs a warning and returns early, matching the existing behaviour for the CPUE file.
* **FIX** HTTP/2 `PROTOCOL_ERROR` failures on GCS uploads in CI — `upload_cloud_file()` now calls `cloud_storage_authenticate(force = TRUE)` unconditionally before every upload. Service-account tokens expire after 1 hour; long upstream jobs (e.g. `predict_pds_tracks`) can exhaust this window, causing `gargle` (which uses `httr2`) to attempt a mid-flight token refresh over a stale HTTP/2 connection. Forcing fresh re-auth before the upload avoids this path entirely.

## CI / Workflow

* Merged `predict-pds-tracks` and `aggregate-pds-effort` pipeline jobs into a single job — they are always sequential and sharing a container saves startup overhead.
* Deleted superseded `model-tracks.yaml` workflow (its steps are fully covered by `data-pipeline.yaml`).
* Fixed `pkgdown.yaml` deploy step: added required `environment: name: github-pages` block (needed by `actions/deploy-pages@v4`); bumped `actions/upload-pages-artifact` to `@v4` (native Node 24 support); added Changelog to pkgdown navbar.

## Naming & Versioning Coherence

* CPUE parquet files are now stored under `pds-cpue_r{h3_res}` (e.g. `pds-cpue_r9`) to match the effort grid naming convention (`predicted-pds-h3_grid_r9`). This ensures that running the pipeline at different H3 resolutions never silently mixes effort and CPUE data from different resolutions.
* Portal CPUE JSON files follow the same pattern: `pds-cpue-r{h3_res}__timestamp__json`.
* `inst/conf.yml` `portal.cpue.file_prefix` updated from `pds-cpue` to `pds-cpue-r`.

## Documentation & Website

* Vignettes (`pipeline.Rmd`, `metrics-and-models.Rmd`) moved from project root to `vignettes/` so pkgdown can discover them correctly.
* pkgdown CI workflow (`pkgdown.yaml`) fixed: system dependencies (GDAL, GEOS, PROJ, udunits2) now installed before `r-lib/actions/setup-r-dependencies@v2`.
* `_pkgdown.yml` articles section re-enabled now that vignettes are in the correct location.

# coasts 3.0.1

Align export functions according to countries API schema

# coasts 3.0.0

## Fishing Activity Prediction Pipeline

A new end-to-end pipeline for classifying GPS boat tracks into fishing and non-fishing activity using the `ssfaitk` statistical model, and aggregating the results into spatial effort maps.

### New Workflow Functions

* **NEW** `predict_pds_tracks()` - Downloads GPS tracks for all active vessels, applies the `ssfaitk` fishing activity model to each trip, and uploads fishing-only point files to cloud storage. Implements version-aware incremental processing: trips already classified with the current model version are skipped, and files from outdated model versions are automatically replaced when the model is updated.

* **NEW** `aggregate_pds_effort()` - Consolidates all classified fishing tracks into a single H3 hexagonal grid representing cumulative fishing effort across the fleet. Counts fishing pings and unique trips per cell and uploads the grid as a versioned parquet file ready for portal consumption.

### New Spatial Analysis Utilities

* **NEW** `assign_h3_indices()` - Maps GPS coordinates to H3 hexagon cell IDs at any resolution
* **NEW** `aggregate_h3_effort()` - Summarises fishing pings and unique vessel counts per H3 cell
* **NEW** `rollup_h3_resolution()` - Re-aggregates effort from a fine H3 resolution to any coarser level for multi-scale analysis
* **NEW** `create_spatial_grid()` - Converts an H3 effort table to an `sf` polygon object for mapping
* **NEW** `prep_fishing_points()` - Projects raw GPS coordinates to a metric CRS for distance-based spatial operations
* **NEW** `create_reference_grid()` - Generates a deterministic square or hexagonal reference grid over a study area
* **NEW** `aggregate_daily_effort()` - Counts fishing pings per reference grid cell via spatial join

### Automated Pipeline

* **NEW** GitHub Actions workflow (`model-tracks.yaml`) - Runs the full fishing activity prediction and effort aggregation pipeline every two days. Always fetches the latest `ssfaitk` model version at runtime, so improvements to the underlying model are picked up automatically without rebuilding the Docker image.

### Infrastructure

* **ENHANCED** Docker image - Added Python environment support required by the `ssfaitk` model, including automatic Python path configuration for `reticulate`

# coasts 2.2.7

* **IMPROVEMENT** Use scientific names rather than FAO alpha3 codes for dashboard data

# coasts 2.2.6

* **FIX** Update PDS ingestion and preprocessing according to new config paths

# coasts 2.2.5

* **FIX** Clarify `resolve_storage_opts()` arguments

# coasts 2.2.4

* **FIX** Export `resolve_storage_opts()`

# coasts 2.2.3

* **FIX** Refine pds ingestion functions to improve comatibility with country pipelines

# coasts 2.2.2

* **NEW** Upgrade and optimize all functions related to pds ingestion and preprocessing in order to be compatible with current countries pipelines. This means countries data flows follow the same data processing enhancing processes mangeabiity and data consistency

# coasts 2.2.1

## Minor fix

Add "version" argument to `download_parquet_from_cloud()`

# coasts 2.2.0

## New Features

* **NEW** Upgrade and optimize all functions related to storage (google cloud and mogodb auth, download and upload). These will then
replace the exsisting related functions for all the countries pipeline for improved manageability and centralization of common processes
# coasts 2.1.0

## New Features

* **NEW** `get_kobo_data()` - upgraded function to pull data from kobotoolbox according to [Kobo API changes](https://community.kobotoolbox.org/t/important-changes-to-api-v2-assets-uid-asset-data-result-limits/74610). The new function will replace the exisitn g data pulling process in all the pipeline for improved manageability and centralization of common processes

* **BUG FIX** Fixed bug related to the automatic generation of credentials of Peskas Tracks App.


# coasts 2.0.0

## Refactoring

Optmize package to export and process data from countries pipelines

# coasts 1.5.0

## New Features

### Survey & Fleet Analysis Pipeline
* **NEW** `summarize_data()` - End-to-end summarization of WorldFish survey data into five output tables (monthly, taxa, district, gear, grid summaries) uploaded to cloud storage as versioned parquet files
* **NEW** `calculate_fishery_metrics()` - Transforms catch-level records into normalized fishery indicators (site-level CPUE/RPUE, predominant gear, species composition) in long format for portal consumption
* **NEW** `generate_fleet_analysis()` - Orchestrates full fleet activity estimation pipeline and uploads aggregated results to cloud storage
* **NEW** `prepare_boat_registry()` - Constructs a boat registry from asset metadata for scaling GPS-tracked data to fleet-wide estimates
* **NEW** `process_trip_data()` - Processes PDS API trip records by device IMEI into per-trip summaries
* **NEW** `calculate_monthly_trip_stats()` - Aggregates trip data to monthly statistics per district
* **NEW** `estimate_fleet_activity()` - Scales GPS-sampled trips to fleet-wide activity estimates using boat registry sampling rates
* **NEW** `calculate_district_totals()` - Joins fleet estimates with survey summaries to produce district-level catch and revenue totals

### Data Export
* **NEW** `export_portal()` - Downloads WorldFish summary datasets from cloud storage, joins modelled aggregate estimates, pivots to long format, and uploads all tables to MongoDB portal collections

## Enhancements

### Multi-Package Architecture
* **ENHANCED** `read_config()` - Added `package` argument (default `"coasts"`). Downstream packages that ship their own `inst/conf.yml` can now call `read_config(package = "mypackage")` to load their own configuration instead of the `coasts` defaults
* **ENHANCED** All 12 top-level pipeline functions now accept a `package` argument threaded through to `read_config()`: `ingest_pds_trips()`, `ingest_pds_tracks()`, `backup_tracks()`, `ingest_assets()`, `preprocess_pds_tracks()`, `merge_survey_trips()`, `get_metadata()`, `summarize_data()`, `export_geos()`, `export_fishers_stats()`, `export_portal()`, `generate_fleet_analysis()`

### Automated Workflows
* **ENHANCED** `app-usage-report.yaml`, `sync-devices-users.yaml`, `tracks-backup.yaml` - All jobs now carry an explicit `if: github.ref == 'refs/heads/main'` guard, ensuring workflows triggered via `workflow_dispatch` on non-main branches are safely skipped

## Package Infrastructure
* **ENHANCED** `DESCRIPTION` - Migrated `Author`/`Maintainer` fields to `Authors@R: person(...)` format (fixes R CMD check WARNING); removed spurious `LazyData: true` (no `data/` directory); added `URL` and `BugReports` fields pointing to the GitHub repository
* **ENHANCED** `_pkgdown.yml` - Added new "Survey & Fleet Analysis" reference section; added `export_portal()` to "Data Export & Storage"; removed two non-exported internal helpers that would have caused build errors

# coasts 1.4.0

## New Features

### GPS-Survey Trip Matching
* **NEW** `merge_survey_trips()` - Downloads matched GPS and survey trip data across regions, harmonizes columns, and combines into a single dataset

### Automated Workflows
* **ENHANCED** GitHub Actions data pipeline with new `match-trips` job


### Multi-Bucket Regional Storage
* **ENHANCED** `download_parquet_from_cloud()` and `upload_parquet_to_cloud()` - Added `bucket_name` parameter to download/upload from regional buckets (Kenya, Mozambique, Zanzibar)
* **ENHANCED** `inst/conf.yml` - Regional bucket configuration with environment-specific bucket names (dev vs prod)

## Code Organization
* Refactored PDS ingestion and API functions into dedicated files (`R/ingestion-pds.R`, `R/pds-api.R`)
* Updated pkgdown reference index with tracks app and preprocessing sections

# coasts 1.3.0


### Fisher Performance Analytics
* **NEW** `export_fishers_stats()` - Comprehensive fisher performance analysis and export
  - Integrates catch events from tracks-app with GPS tracking data from PDS API
  - Matches fisher-reported landings with automated trip tracking by date and device
  - Calculates fishing efficiency metrics: CPUE (kg/hour, kg/km), search efficiency ratios
  - Estimates fuel consumption and catch per liter efficiency
  - Categorizes trips by distance (nearshore, mid-range, offshore)
  - Exports aggregated fisher statistics and trip-level performance metrics to MongoDB

### Automated Workflows
* **ENHANCED** GitHub Actions data pipeline workflow
  - Added `export-fishers-stats` job to automated pipeline
  - Runs after track preprocessing to ensure data availability
  - Automatically exports fisher performance data on every pipeline run

### Development Experience
* **NEW** `.Rprofile` - Interactive environment switching for local development
  - Added helper functions: `use_prod()`, `use_local()`, `use_default()`
  - Visual environment indicator on R session startup
  - Quick commands reference displayed in interactive sessions
  - Simplified testing across different configuration profiles

## Configuration Updates

### MongoDB Collections
* **ENHANCED** tracks-app MongoDB configuration in `inst/conf.yml`
  - Added `fishers-stats` collection for aggregated fisher summaries
  - Added `fishers-performance` collection for trip-level efficiency metrics
  - Improved data organization for analytics and reporting

# coasts 1.2.0

## Breaking Changes

### Configuration System Migration
* **BREAKING CHANGE** - Migrated from auth folder to `.env`-based credentials management
  - Removed `local` configuration profile from `inst/conf.yml`
  - All environments now use environment variables loaded via `.env` file in local development
  - Added `dotenv` package dependency for automatic `.env` file loading
  - Created `.env.example` template with all required environment variables
  - Updated `.gitignore` to properly handle `.env` files while tracking `.env.example`
  - **Migration Guide**: Copy `.env.example` to `.env` and fill in credentials (see updated README)

## New Features

### Asset Management
* **ENHANCED** `ingest_assets()` - Comprehensive fisheries asset metadata ingestion
  - Added `log_threshold` parameter for configurable logging
  - Now includes PDS device metadata from Airtable (`pds_devices` table)
  - Retrieves 6 asset types: taxa, gear, vessels, landing sites, forms, and devices
  - Changed output format from parquet to RDS for better R object serialization
  - Added complete roxygen documentation following package standards

### Data Ingestion Improvements
* **ENHANCED** `ingest_pds_trips()` - Improved trip data ingestion workflow
  - Now downloads device metadata from cloud storage instead of Google Sheets
  - Filters devices by `last_seen` date (>= 2023-01-01) for active devices only
  - Enhanced PDS API calls with `deviceInfo` and `withLastSeen` parameters
  - Client-side IMEI filtering for reliable data retrieval
  - Updated documentation with detailed configuration examples and notes

## Documentation

### Package Documentation
* **ENHANCED** README with `.env`-based configuration instructions
  - Added step-by-step local development setup guide
  - Documented all required environment variables with descriptions
  - Separated local and production deployment instructions
* **UPDATED** CLAUDE.md with new configuration system details
  - Revised Configuration System section to explain `.env` approach
  - Updated Configuration Requirements with clear setup steps
  - Added `dotenv` to Key Dependencies section
* **NEW** `.env.example` - Template file for local development credentials
  - Includes all 12 required environment variables with helpful comments
  - Proper formatting examples for complex values (JSON keys, connection strings)

### Function Documentation
* **ENHANCED** `ingest_assets()` with comprehensive roxygen documentation
  - Detailed @description with step-by-step operations
  - Complete @details section with YAML configuration structure
  - Asset type descriptions (Taxa, Gear, Vessels, Landing Sites, Forms, Devices)
  - Added @examples, @seealso, and @keywords tags

## Technical Improvements

### Configuration Loading
* **ENHANCED** `read_config()` function in `R/utils.R`
  - Automatic detection and loading of `.env` file if present
  - Seamless integration with existing `config::get()` workflow
  - Informative logging when `.env` file is loaded

### Development Experience
* Simplified credentials management for local development
* Consistent approach with other peskas packages (e.g., peskas.kenya.data.pipeline)
* Improved security with proper `.gitignore` configuration
* Easier onboarding for new developers with template file

# coasts 1.1.0

* **NEW** - Integrate (Beta) Cabo Delgado (Mozambique) estimates
* **NEW** - Ddeveloping code to integrate catch events records from tracks-app

# coasts 1.0.0

## Major New Features

### Airtable Integration System
* **NEW** `airtable_to_df()` - Convert Airtable tables to R data frames with pagination support
* **NEW** `df_to_airtable()` - Create new records in Airtable tables with batch processing  
* **NEW** `bulk_update_airtable()` - Update multiple Airtable records efficiently (10 record batches)
* **NEW** `update_airtable_record()` - Update individual Airtable records
* **NEW** `get_writable_fields()` - Identify writable fields in Airtable tables (excludes computed fields)
* **NEW** `device_sync()` - Comprehensive sync function for device data (updates existing, creates new)
* **NEW** `ingest_pelagic_boats()` - Complete workflow for PDS boat data ingestion and Airtable sync
* **NEW** `sync_device_users()` - Sync device users to MongoDB with password generation and Airtable updates

### Enhanced PDS API Integration
* **NEW** `pelagic_auth()` - Authentication with Pelagic Analytics API
* **NEW** `pelagic_refresh_token()` - Token refresh functionality for sustained API access
* **NEW** `get_pelagic_boats()` - Retrieve boat information with server-side filtering and column selection
* **NEW** `get_pelagic_devices()` - Retrieve device information with advanced filtering capabilities
* Enhanced `ingest_pds_tracks()` with improved error handling and parallel processing

### Automated Workflows
* **NEW** GitHub Actions workflow: `ingest-pelagic-boats.yaml` (runs every 15 days)
* **NEW** GitHub Actions workflow: `sync-device-users.yaml` (runs every 10 days)
* Enhanced main data pipeline workflow with improved container management

### Configuration System Improvements
* **BREAKING CHANGE** Restructured MongoDB configuration to support dual databases:
  - `mongodb.coasts_portal` - For main coasts geospatial data
  - `mongodb.tracks_app` - For tracks application user data
* **BREAKING CHANGE** Enhanced Airtable configuration with separate base IDs:
  - `airtable.frame` - For device and country metadata
  - `airtable.tracks_app` - For user management
* Updated environment variable requirements for production deployments

### Documentation and Development
* **NEW** Professional pkgdown website with enhanced theming and navigation
* Enhanced README with status badges and improved structure
* Fixed pkgdown configuration issues with pipe operators and tidy evaluation functions
* Updated function documentation with detailed examples and use cases

## Bug Fixes and Improvements

### Data Processing
* Fixed KES to USD conversion units in `export_geos()`
* Improved MongoDB collection references to use new dual-database configuration
* Enhanced error handling in data ingestion functions
* Better logging and progress tracking across all functions

### API and Authentication
* Robust token refresh mechanisms for long-running processes
* Improved error messages for authentication failures
* Server-side filtering for PDS API calls to reduce data transfer

### Workflow and Deployment
* Streamlined Docker image build process with better caching
* Enhanced GitHub Actions workflows with proper credential management
* Improved container registry integration

## Technical Improvements
* Password generation system for new users with reproducible seeding
* Comprehensive data validation and duplicate handling
* Enhanced country mapping for global fisheries data (13 countries supported)
* Improved spatial data processing with WGS84 coordinate system standardization
* Advanced MongoDB operations with geospatial indexing (2dsphere)

## Geographic Coverage Expansion
* Enhanced support for multi-country deployments
* Improved regional data harmonization
* Currency conversion support for multiple regions (KES, TZS to USD)

# coasts 0.1.0

* Initial release of the coastal fisheries data pipeline for Western Indian Ocean region.

## New Features

### Data Ingestion
* `ingest_pds_trips()` - Automated ingestion of GPS boat trip data from Pelagic Data Systems (PDS) API
* `ingest_pds_tracks()` - Parallel processing of detailed GPS track data with batch processing capabilities
* `get_metadata()` - Retrieval of fishery metadata from Google Sheets

### Data Preprocessing  
* `preprocess_pds_tracks()` - Spatial gridding and summarization of fishing activity patterns
* Multi-scale spatial analysis support (100m, 250m, 500m, 1000m grid cells)
* Parallel processing for efficient handling of large datasets
* `preprocess_track_data()` - Core function for converting GPS tracks to spatial grid summaries

### Data Export and Storage
* `export_geos()` - Comprehensive export of geospatial data and regional metrics to MongoDB
* MongoDB integration with 2dsphere geospatial indexing
* Currency conversion for Kenya (KES to USD) and Zanzibar (TZS to USD) economic indicators
* Support for regional boundary data and time series metrics

### Cloud Storage Integration
* `upload_cloud_file()` and `download_cloud_file()` - Google Cloud Storage integration
* `cloud_object_name()` - Versioned object naming and retrieval
* `upload_parquet_to_cloud()` and `download_parquet_from_cloud()` - Optimized parquet file handling
* Automatic file compression using LZ4 algorithm

### Database Operations
* `mdb_collection_push()` and `mdb_collection_pull()` - MongoDB collection management
* Geospatial indexing support for spatial queries
* Bulk data operations with error handling

### API Integration
* `get_trips()` - PDS API integration for trip data retrieval
* `get_trip_points()` - Detailed GPS point data from PDS API
* Authentication and token management for external APIs

### Automation and Workflow
* GitHub Actions workflow for automated data pipeline execution
* Runs every 2 days with complete data processing pipeline
* Docker containerization for reproducible execution environment
* Configuration management through `conf.yml` files

## Geographic Coverage
* Kenya coastal fisheries data processing
* Zanzibar fisheries data integration
* Regional harmonization and standardization

## Technical Features
* Parallel processing using `future` and `furrr` packages
* Efficient data formats using Apache Arrow/Parquet
* Comprehensive logging with configurable thresholds
* Error handling and recovery mechanisms
* Versioned data management system
