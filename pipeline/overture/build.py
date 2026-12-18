#!/usr/bin/env python3
"""
Builds EatOut's food-spot files from Overture Maps (free, open data, new release monthly).

    pip install duckdb==1.4.5
    python pipeline/overture/build.py          # download + build
    python pipeline/overture/build.py stage    # only download US food spots (slow, ~once a month)
    python pipeline/overture/build.py build    # only clean them and write the files (fast)

Output goes to pipeline/overture/out/v1/ and is uploaded as plain static files:
    meta.json        which Overture release, how many spots, the credit line
    <y>_<x>.json     every spot in one 0.05° square (~5 km), as
                     [id, name, lat, lon, kind, cuisine, address, phone, website]

The app loads these first and adds OpenStreetMap spots on top (see src/data/overture.ts).
"""
from __future__ import annotations

import json
import math
import re
import shutil
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import duckdb

HERE = Path(__file__).resolve().parent
CACHE = HERE / ".cache"
OUT = HERE / "out" / "v1"

TILE_SIZE = 0.05  # must match OVERTURE_TILE in src/data/overture.ts
MIN_CONFIDENCE = 0.75  # Overture's guess that the place is real (0-1)

# The US: lower 48, Alaska, Hawaii (lon_min, lon_max, lat_min, lat_max)
US_BOXES = [(-125.0, -66.9, 24.4, 49.5), (-170.0, -129.9, 51.0, 71.5), (-160.5, -154.5, 18.8, 22.5)]

# --- What we leave off the map -------------------------------------------------------------
# Not permanent sit-down or walk-in spots: trucks, carts, stands, kiosks, carryout windows.
SKIP_CATEGORIES = {
    "food_truck_stand", "food_truck", "food_stand", "food_cart", "street_vendor", "kiosk",
    "concession_stand", "snack_bar", "shaved_ice_shop", "hot_dog_stand", "pop_up_restaurant",
    "mobile_catering", "catering", "caterer", "food_delivery_service", "popcorn_shop",
    "take_out_restaurant", "takeout_restaurant", "cafeteria", "vending_machine", "pretzel_shop",
    "food_court", "canteen", "drive_thru_bar", "sugar_shack",
    # Not places you'd go to eat: production sites, lounges, internet cafés.
    "winery", "distillery", "wine_tasting_room", "cidery", "internet_cafe", "airport_lounge",
    "cigar_bar", "hookah_bar",
}
SKIP_NAMES = re.compile(
    r"\b(food\s*trucks?|taco\s*trucks?|trucks?|trailer|food\s*carts?|carts?|kiosks?|concessions?"
    r"|sno[\s-]?balls?|snoballs?|snow[\s-]?cones?|shaved\s*ice|italian\s*ice|water\s*ice|kona\s*ice"
    r"|carry[\s-]?outs?|take[\s-]?outs?"
    r"|pop[\s-]?ups?|vending|catering|caterers?|drive[\s-]?thru|drive[\s-]?through"
    r"|moose\s+lodge|elks\s+lodge|lodge\s+(no\.?\s*)?#?\d+|vfw|american\s+legion|amvets|knights\s+of\s+columbus"
    r"|(lemonade|fruit|hot\s*dog|taco|food|farm|produce|snack|juice|coffee|corn|crab)\s+stand)\b",
    re.I,
)
# Business-registry names that aren't storefronts ("Simpav, Inc").
CORPORATE = re.compile(r"[\s,]+(inc|llc|l\.l\.c|corp|corporation|ltd|pllc|lp|llp)\.?$", re.I)
CORPORATE_BQ = re.compile(
    r"[\s,]+(co|company|enterprises?|holdings?|group|partners|associates|management|services|international)\.?$",
    re.I,
)

# --- Overture category -> the app's kinds and cuisines --------------------------------------
DESSERT = {"dessert_shop", "candy_store", "chocolatier", "ice_cream_shop", "frozen_yogurt_shop",
           "donut_shop", "cupcake_shop", "bubble_waffle_shop", "gelato_shop", "custard_shop",
           "patisserie", "pastry_shop", "cake_shop", "cookie_shop", "pie_shop"}
BAKERY = {"bakery", "bagel_shop", "bread_shop"}
FAST_FOOD = {"fast_food_restaurant", "sandwich_shop", "delicatessen", "deli", "food_court",
             "hot_dog_restaurant", "fish_and_chips_restaurant"}
# Only where stripping "_restaurant" / "_shop" doesn't give a good word.
CUISINE = {
    "ice_cream_shop": "ice_cream", "frozen_yogurt_shop": "frozen_yogurt", "donut_shop": "donut",
    "dessert_shop": "dessert", "cupcake_shop": "cupcake", "candy_store": "candy", "chocolatier": "chocolate",
    "bagel_shop": "bagel", "sandwich_shop": "sandwich", "delicatessen": "deli", "coffee_shop": "coffee",
    "tea_room": "tea", "tea_house": "tea", "bubble_tea_shop": "bubble_tea", "smoothie_juice_bar": "smoothie",
    "juice_bar": "juice", "steakhouse": "steak_house", "pancake_house": "pancake", "texmex_restaurant": "tex-mex",
    "salad_bar": "salad", "tapas_bar": "tapas", "irish_pub": "pub", "breakfast_and_brunch_restaurant": "breakfast",
    "bar_and_grill_restaurant": "bar_and_grill", "fish_and_chips_restaurant": "fish_and_chips",
    "restaurant": None, "theme_restaurant": None, "fast_food_restaurant": None, "cafe": None, "bakery": None,
    "bar": None, "casual_eatery": None, "food_and_drink": None, "lounge": None,
}


def latest_release() -> str:
    with urllib.request.urlopen("https://stac.overturemaps.org/catalog.json", timeout=30) as r:
        return json.load(r)["latest"]


def stage_path(release: str) -> Path:
    return CACHE / f"us_food_{release}.parquet"


def stage(release: str) -> Path:
    """Downloads every US food & drink place in this release (only the columns we use)."""
    dest = stage_path(release)
    if dest.exists():
        print(f"already downloaded: {dest.name}")
        return dest
    CACHE.mkdir(parents=True, exist_ok=True)
    boxes = " OR ".join(
        f"(bbox.xmin BETWEEN {a} AND {b} AND bbox.ymin BETWEEN {c} AND {d})" for a, b, c, d in US_BOXES
    )
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2';")
    t = time.time()
    tmp = dest.with_suffix(".part")
    con.execute(f"""
        COPY (
          SELECT id, names.primary AS name, taxonomy.primary AS category, taxonomy.hierarchy AS hierarchy,
                 confidence, operating_status, bbox.xmin AS lon, bbox.ymin AS lat,
                 addresses[1].freeform AS street, addresses[1].locality AS city,
                 addresses[1].region AS region, addresses[1].country AS country,
                 phones[1] AS phone, websites[1] AS website, sources[1].dataset AS source
          FROM read_parquet('s3://overturemaps-us-west-2/release/{release}/theme=places/type=place/*',
                            hive_partitioning=1)
          WHERE ({boxes}) AND taxonomy.hierarchy[1] = 'food_and_drink'
        ) TO '{tmp}' (FORMAT parquet)
    """)
    tmp.rename(dest)
    n = con.execute(f"SELECT count(*) FROM '{dest}'").fetchall()[0][0]
    print(f"downloaded {n:,} food & drink places in {time.time() - t:.0f}s")
    return dest


def classify(category: str | None, hierarchy: list[str] | None) -> tuple[str, str | None]:
    h = hierarchy or []
    group = h[1] if len(h) > 1 else None
    leaf = category or (h[-1] if h else None) or ""
    seen = set(h) | {leaf}
    if group == "alcoholic_beverage_venue":
        kind = "bar"
    elif group == "non_alcoholic_beverage_venue":
        kind = "cafe"
    elif seen & DESSERT:
        kind = "dessert"
    elif seen & BAKERY:
        kind = "bakery"
    elif "cafe" in seen or "coffee_shop" in seen:
        kind = "cafe"
    elif seen & FAST_FOOD:
        kind = "fast_food"
    else:
        kind = "restaurant"
    if leaf in CUISINE:
        cuisine = CUISINE[leaf]
    elif leaf.endswith("_restaurant"):
        cuisine = leaf[: -len("_restaurant")]
    elif leaf.endswith("_shop"):
        cuisine = leaf[: -len("_shop")]
    else:
        cuisine = leaf or None
    return kind, cuisine


def norm_name(name: str) -> str:
    s = name.lower().replace("&", " and ").replace("'", "").replace("’", "")
    s = re.sub(r"[^a-z0-9]+", " ", s)
    s = re.sub(r"^the\s+", "", s).strip()
    return s


def title_case_if_shouting(name: str) -> str:
    # "JOE'S CRAB SHACK" -> "Joe's Crab Shack"; leaves normal names alone.
    letters = [c for c in name if c.isalpha()]
    if len(letters) > 3 and all(c.isupper() for c in letters):
        return re.sub(r"[A-Za-z]+('[A-Za-z]+)?", lambda m: m.group(0).capitalize(), name.lower())
    return name


def clean_name(name: str) -> str:
    # "Blue Moon Bistro Llc Dba Blue Moon Grill" -> "Blue Moon Grill"
    name = re.split(r"\s+d\.?/?b\.?/?a\.?\s+", name.strip(), flags=re.I)[-1]
    return title_case_if_shouting(name.strip(" -,"))


# New shops can have a low confidence score even with a storefront and
# contact details. Keep the normal threshold everywhere else.
FROZEN_SHOPS = {"ice_cream_shop", "frozen_yogurt_shop", "gelato_shop", "custard_shop", "sorbet_shop", "soft_serve_shop"}
FROZEN_NAME = re.compile(
    r"\b(ice[ -]?creams?|fro[ -]?yo|frozen (?:yogh?urt|custard|desserts?)|soft[ -]?serve|gelato|gelater[ií]a"
    r"|sorbets?|paleter[ií]a|helader[ií]a|kulfi|creamery|yogh?urt (?:bar|shop))\b", re.I,
)
DIRECTORIES = {
    "facebook.com", "instagram.com", "linktr.ee", "mapquest.com", "yelp.com", "yellowpages.com",
    "google.com", "business.site", "tripadvisor.com", "doordash.com", "ubereats.com", "grubhub.com",
}


def supported_frozen_shop(row: dict) -> bool:
    """Require a physical US shop plus corroboration, not just a frozen-sounding name."""
    if row["category"] not in FROZEN_SHOPS and not (
        row["category"] in {"dessert_shop", "cafe", "coffee_shop"} and FROZEN_NAME.search(row["name"] or "")
    ):
        return False
    if row["country"] != "US" or not row["city"] or not re.match(r"^\s*\d+\S*\s+\w", row["street"] or ""):
        return False
    if (row["confidence"] or 0) < 0.25 or re.search(
        r"(?:\b(?:mobile|stands?|wholesale|distribut(?:ors?|ion)|franchise|warehouse|events?|rentals?|shave ice|sno cones?)"
        r"|trucks?|trailers?|carts?)\b",
        row["name"] or "", re.I,
    ):
        return False
    phone = re.sub(r"\D", "", row["phone"] or "")
    phone_ok = re.fullmatch(r"1?[2-9]\d{9}", phone) and len(set(phone[-10:])) > 2
    site = (row["website"] or "").strip().lower()
    try:
        host = urlsplit(site).hostname or ""
    except ValueError:
        return False
    site_ok = site.startswith(("http://", "https://")) and "." in host and not any(
        host == domain or host.endswith("." + domain) for domain in DIRECTORIES
    )
    # An explicitly open shop with a matching specialty still needs a contact.
    if row["operating_status"] == "open" and FROZEN_NAME.search(row["name"]):
        return bool(phone_ok or site_ok)
    # Unknown operating status needs both contacts and a name matching
    # the site, so a weak directory or generic social link cannot qualify.
    if not (phone_ok and site_ok):
        return False
    tokens = re.findall(r"[a-z0-9]{4,}", norm_name(row["name"]))
    domain = host.rsplit(".", 1)[0]
    return any(word in domain for word in tokens
               if word not in {"frozen", "yogurt", "yoghurt", "cream", "custard", "shop", "cafe", "gelato"})


def keep_reason(row: dict) -> str | None:
    """Returns why a place is left out, or None to keep it."""
    name = clean_name(row["name"] or "")
    if not name:
        return "no name"
    if row["operating_status"] not in (None, "open"):
        return "closed"
    if (row["confidence"] or 0) < MIN_CONFIDENCE and not supported_frozen_shop(row):
        return "low confidence"
    if row["country"] not in (None, "US"):
        return "not US"
    if row["category"] in (None, "food_and_drink", "non_alcoholic_beverage_venue"):
        return "no clear category"
    h = set(row["hierarchy"] or []) | {row["category"]}
    if h & SKIP_CATEGORIES:
        return "truck/stand category"
    if SKIP_NAMES.search(name):
        return "truck/stand/carryout name"
    if CORPORATE.search(name) or (row["source"] == "BrightQuery" and CORPORATE_BQ.search(name)):
        return "company name"
    return None


def build(release: str) -> None:
    src = stage_path(release)
    if not src.exists():
        sys.exit(f"run `stage` first: {src} is missing")
    t = time.time()
    con = duckdb.connect()
    rows = con.execute(f"SELECT * FROM '{src}'").fetchall()
    cols = ["id", "name", "category", "hierarchy", "confidence", "operating_status", "lon", "lat",
            "street", "city", "region", "country", "phone", "website", "source"]
    # A weak listing must not bring back a closed shop or sit on top of
    # a better documented occupant. Use the street including any unit.
    occupied = con.execute(f"""
        SELECT lower(trim(street)), lower(trim(city)), region
        FROM '{src}' WHERE confidence < {MIN_CONFIDENCE} AND country = 'US' AND
          (category IN ('dessert_shop', 'cafe', 'coffee_shop') OR category IN {tuple(sorted(FROZEN_SHOPS))})
        INTERSECT
        SELECT lower(trim(street)), lower(trim(city)), region
        FROM '{src}'
        WHERE street IS NOT NULL AND city IS NOT NULL AND country = 'US'
          AND (confidence >= {MIN_CONFIDENCE} OR operating_status IN ('permanently_closed', 'temporarily_closed'))
    """).fetchall()
    occupied = set(occupied)
    dropped: dict[str, int] = defaultdict(int)
    best: dict[tuple, dict] = {}  # same name within ~200 m counts as one place
    for values in rows:
        row = dict(zip(cols, values))
        reason = keep_reason(row)
        if reason:
            dropped[reason] += 1
            continue
        if row["confidence"] < MIN_CONFIDENCE and (
            row["street"].strip().lower(), row["city"].strip().lower(), row["region"]
        ) in occupied:
            dropped["conflicting storefront"] += 1
            continue
        key = (norm_name(clean_name(row["name"])), round(row["lat"] / 0.002), round(row["lon"] / 0.002))
        other = best.get(key)
        if other is None or row["confidence"] > other["confidence"]:
            if other is not None:
                dropped["duplicate"] += 1
            best[key] = row
        else:
            dropped["duplicate"] += 1

    tiles: dict[str, list] = defaultdict(list)
    for row in best.values():
        kind, cuisine = classify(row["category"], row["hierarchy"])
        address = ", ".join(title_case_if_shouting(x) for x in (row["street"], row["city"]) if x)
        website = (row["website"] or "").strip()
        if len(website) > 200:
            website = ""
        rec = [
            row["id"],
            clean_name(row["name"]),
            round(row["lat"], 5),
            round(row["lon"], 5),
            kind,
            cuisine or "",
            address,
            (row["phone"] or "").strip(),
            website,
        ]
        while rec and rec[-1] == "":
            rec.pop()
        tiles[f"{math.floor(row['lat'] / TILE_SIZE)}_{math.floor(row['lon'] / TILE_SIZE)}"].append(rec)

    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    total_bytes = 0
    for key, recs in tiles.items():
        recs.sort(key=lambda r: r[0])
        data = json.dumps(recs, ensure_ascii=False, separators=(",", ":"))
        (OUT / f"{key}.json").write_text(data, encoding="utf-8")
        total_bytes += len(data.encode())
    meta = {
        "release": release,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tileSize": TILE_SIZE,
        "places": len(best),
        "tiles": len(tiles),
        "credits": "Overture Maps Foundation (data from Meta, Microsoft, Foursquare, AllThePlaces and others)",
    }
    (OUT / "meta.json").write_text(json.dumps(meta, indent=1))
    (OUT.parent / "index.html").write_text("<!doctype html><title>EatOut places</title>Food spot data for the EatOut app. Data &copy; Overture Maps Foundation contributors.\n")
    print(f"kept {len(best):,} spots in {len(tiles):,} files ({total_bytes / 1e6:.0f} MB) in {time.time() - t:.0f}s")
    for reason, n in sorted(dropped.items(), key=lambda kv: -kv[1]):
        print(f"  left out {n:>9,}  {reason}")


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    release = sys.argv[2] if len(sys.argv) > 2 else latest_release()
    print(f"Overture release {release}")
    if step in ("stage", "all"):
        stage(release)
    if step in ("build", "all"):
        build(release)
