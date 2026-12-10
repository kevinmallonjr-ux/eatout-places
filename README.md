# EatOut places

Food-spot data for the EatOut iPhone app, served as small static JSON files on GitHub Pages.

- **Source:** [Overture Maps Places](https://docs.overturemaps.org/guides/places/), US only.
- **Refresh:** a GitHub Action rebuilds and republishes the files on the 25th of every month (or on demand from the Actions tab).
- **Filters:** only open, high-confidence, permanent food and drink spots. Food trucks, carts, stands, kiosks, sno-ball and shaved-ice shops, carryouts, pop-ups, caterers and private clubs are left out. See `pipeline/overture/build.py`.

## Files

`https://kevinmallonjr-ux.github.io/eatout-places/v1/`

- `meta.json`: release, build time, counts, credits.
- `<row>_<col>.json`: one 0.05° square, where `row = floor(lat / 0.05)` and `col = floor(lon / 0.05)`. Each record is `[id, name, lat, lon, kind, cuisine, address, phone, website]`, with empty trailing fields left off. A missing file means the square has no spots.

## License

Data © Overture Maps Foundation, [CDLA Permissive 2.0](https://cdla.dev/permissive-2-0/), with contributions from Meta, Microsoft, Foursquare, AllThePlaces and others. See [Overture attribution](https://docs.overturemaps.org/attribution/).
