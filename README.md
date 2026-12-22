# EatOut places

Food-spot data for the EatOut iPhone app, served as small static JSON files on GitHub Pages.

- **Source:** [Overture Maps Places](https://docs.overturemaps.org/guides/places/), US only.
- **Refresh:** a GitHub Action rebuilds and republishes the files on the 25th of every month (or on demand from the Actions tab).
- **Listing checks** use operating status, the age of the evidence, business contacts, address matches and reviewed corrections. The directory can include places without an explicit open status when other evidence supports them. It cannot guarantee that a location is open today.
- **Closures** apply to a specific operator and address. The next build checks the prior year's permanent closure records to prevent stale listings from returning. A temporary closure does not become a permanent one. An unconfirmed reopening can be withheld until better evidence arrives.
- **Scope** excludes trucks, carts, temporary stands, carryouts, pop-ups, caterers and private clubs. The full rules are in [the directory builder](pipeline/overture/build.py).

## Files

`https://kevinmallonjr-ux.github.io/eatout-places/v1/`

- `meta.json`: release, build time, counts, credits.
- `<row>_<col>.json`: one 0.05° square, where `row = floor(lat / 0.05)` and `col = floor(lon / 0.05)`. Each record is `[id, name, lat, lon, kind, cuisine, address, phone, website, alternateNames, brand, positionSource]`, with empty trailing fields left off. A missing file means the square has no spots.
- `closures/<row>_<col>.json` lists inactive records in 1° squares so clients can suppress older copies.
- `closure-history.json.gz` carries forward public directory identifiers, dates and business address matching keys for the next refresh.

## License

Data © Overture Maps Foundation, [CDLA Permissive 2.0](https://cdla.dev/permissive-2-0/), with contributions from Meta, Microsoft, Foursquare, AllThePlaces and others. See [Overture attribution](https://docs.overturemaps.org/attribution/).
