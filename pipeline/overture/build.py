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
                     [id, name, lat, lon, kind, cuisine, address, phone, website, alternateNames?, brand?, corrected?]

The app loads these first and adds OpenStreetMap spots on top (see src/data/overture.ts).
"""
from __future__ import annotations

import gzip
import json
import math
import re
import shutil
import sys
import time
import unicodedata
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit

import duckdb

if __package__:
    from . import addresses
else:
    import addresses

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
           "patisserie", "pastry_shop", "cake_shop", "cookie_shop", "pie_shop", "macaron_shop", "indian_sweets_shop",
           "japanese_confectionery_shop", "chocolate_shop", "confectionery", "milkshake_bar"}
BAKERY = {"bakery", "bake_shop", "bagel_shop", "bread_shop"}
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
    return CACHE / f"us_food_status_{release}.parquet"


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
    con.execute("INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2'; SET threads=8; SET memory_limit='1900MB'")
    t = time.time()
    tmp = dest.with_suffix(".part")
    con.execute(f"""
        COPY (
          SELECT id, names.primary AS name, taxonomy.primary AS category, taxonomy.hierarchy AS hierarchy,
                 confidence, operating_status, bbox.xmin AS lon, bbox.ymin AS lat,
                 addresses[1].freeform AS street, addresses[1].locality AS city,
                 addresses[1].region AS region, addresses[1].country AS country,
                 phones[1] AS phone, websites[1] AS website, sources[1].dataset AS source,
                 taxonomy.alternates AS alternates, map_values(names.common) AS other_names,
                 brand.names.primary AS brand, sources[1].update_time AS source_time,
                 addresses[1].postcode AS postcode,
                 list_max(list_transform(list_filter(sources, s -> s.property = '/properties/operating_status'),
                                         s -> s.update_time)) AS signal_time
          FROM read_parquet('s3://overturemaps-us-west-2/release/{release}/theme=places/type=place/*',
                            hive_partitioning=1)
          WHERE ({boxes}) AND (taxonomy.hierarchy[1] = 'food_and_drink'
              OR taxonomy.primary IN ('bake_shop','bakery','patisserie','chocolate_shop','confectionery','coffee_roastery','delicatessen')
              OR (taxonomy.hierarchy[1] = 'shopping'
                AND taxonomy.primary IN ('specialty_food_store','gourmet_food_store','frozen_foods_store','coffee_and_tea_shop')
                AND list_has_any(taxonomy.alternates, ['restaurant','ice_cream_shop','frozen_yogurt_shop','gelato_shop','bakery','cafe','coffee_shop','chocolatier','candy_store','sandwich_shop'])))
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
    if group == "alcoholic_beverage_venue" or leaf in BAR_LABELS:
        kind = "bar"
    elif group == "non_alcoholic_beverage_venue" or leaf in CAFE_LABELS:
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
    s = "".join(ch for ch in unicodedata.normalize("NFKD", s) if not unicodedata.combining(ch))
    s = re.sub(r"[\W_]+", " ", s)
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
    "chamberofcommerce.com", "restaurantguru.com", "restaurantji.com", "manta.com", "facebook.com", "instagram.com", "linktr.ee", "mapquest.com", "yelp.com", "yellowpages.com",
    "foursquare.com", "yellowbook.com", "allmenus.com", "zomato.com", "opentable.com", "restaurant.com",
    "order.online", "seamless.com", "postmates.com", "ezcater.com", "tiktok.com", "twitter.com", "x.com",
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


# An address shared by two restaurants is not a closure. Match the whole business
# name and the numbered address (including suites) within the same city and state.
CLOSED_NAME = re.compile(
    r"\b(?:permanently closed|temporarily closed|closed permanently|closed indefinitely|out of business"
    r"|no longer (?:open|in business|operating)|ceased operations|coming soon|not yet open|opening soon)\b"
    r"|\b(?:perm\.?[ -]closed|closed[ -](?:temporarily|permanently|permanantly|pemanantly|for good|for renovations?|effective|until further notice|at\s+\d+)|(?:location|business|store) (?:is )?closed\b|moved to\s+\d+|relocated to\s+\d+|no longer at this (?:location|address))\b"
    r"|(?:^|[\s(–—:*-])closed\s*(?:[!.)*]|\(for sale\)|until further notice)*\s*$"
    r"|^\s*\(?closed\s*(?:[-:)]|for business\b|business\b)", re.I,
)
PLACEHOLDER = re.compile(
    r"^(?:test|unknown|unnamed|(?:test|demo|sample|fake|dummy|example|unknown|unnamed) (?:location|restaurant|listing|store|place|account|business|venue|cafe|kitchen)"
    r"|(?:restaurant|store|location) (?:test|demo)|do not (?:use|order|list)|delete me|null|none|n/a|tbd)(?:[ #_-]*\d+)?$",
    re.I,
)
NON_VENUE = re.compile(
    r"\b(?:40[13]\s*[-(]?\s*[kb]\b|profit[ -]sharing|pension (?:plan|fund|trust)|retirement (?:plan|trust|savings)"
    r"|employee benefits? (?:plan|trust)|sba small 7a|corporate (?:office|headquarters)|administrative offices?"
    r"|franchise (?:office|development)|distribution (?:cent(?:er|re)|warehouse)|wholesale only|wholesale location"
    r"|virtual (?:brand|restaurant)|online (?:orders? )?only|permanently relocated|not a (?:restaurant|storefront)|test account|do not (?:order from|use this)|commissary only|support cent(?:er|re)"
    r"|cigar lounge|bikes? (?:and|&) surreys|virtual kitchen|ghost kitchen|delivery[ -]only|not open to (?:the )?public|insurance agency|wealth management"
    r"|financial (?:services|advisors?|planning)|law (?:offices?|firm)|attorneys? at law|funeral home|chiropractic"
    r"|tax (?:services?|preparation)|dental (?:office|clinic|studio|care|group|implants?)|medical (?:practice|clinic)"
    r"|(?:corporate|regional|company|restaurant|restaurants|pizza|bread|inc|llc|johns) headquarters"
    r"|restaurant (?:management|consulting) (?:group|company)|real estate collective|(?:elementary|high) school$"
    r"|restaurant (?:equipment|supply|supplies|management company)|food service equipment|bakery (?:equipment|supplies))\b"
    r"|\b(?:realty|realtor|investments?|property management|accounting|dentistry|holdings|insurance|mortgage"
    r"|distributors?|wholesalers?|transfer and storage|distribution center|franchise services|office suites|franchisee|restaurant consulting|coffee consulting)\s*$", re.I,
)
SHOP_WORDS = re.compile(
    r"\b(?:caf[eé]|coffee|grill[e]?|bar|bistro|restaurant|kitchen|bakery|diner|pizza|pizzeria|sushi|tacos?|seafood"
    r"|sandwich(?:es)?|deli|pub|pancakes?|bagels?|brunch|donuts?|doughnuts?|tavern|burgers?|ramen|noodles?"
    r"|bbq|barbecue|steakhouse|trattoria|chicken|wings|taquer[ií]a|patisserie|cupcakes?|hot dogs?|buffet)\b", re.I,
)
RETAIL = {"specialty_food_store", "gourmet_food_store", "frozen_foods_store", "coffee_and_tea_shop"}
AMBIGUOUS = RETAIL | {"food_and_drink", "casual_eatery", "non_alcoholic_beverage_venue"}
BAR_LABELS = {"bar", "pub", "brewery", "cocktail_bar", "gastropub", "beer_garden", "irish_pub", "sports_bar",
              "dive_bar", "wine_bar", "beer_bar", "lounge", "brewpub", "tavern", "bar_and_grill"}
CAFE_LABELS = {"coffee_shop", "coffee_roastery", "coffeehouse", "tea_room", "cafe", "espresso_bar"}
FOOD_LABELS = DESSERT | BAKERY | FAST_FOOD | CAFE_LABELS | BAR_LABELS | {
    "restaurant", "pancake_house", "chocolatier", "diner", "steakhouse", "bistro", "brasserie",
    "supper_club", "macaron_shop", "creperie", "pizza", "sushi", "bagels", "breakfast", "brunch",
    "soul_food", "confectionery", "milkshake_bar", "dessert", "soft_serve_shop", "ice_cream",
}


def alternatives(row):
    return [k for k in row.get("alternates") or [] if k and k != row["category"] and k not in SKIP_CATEGORIES
            and (k.endswith("_restaurant") or k in FOOD_LABELS)]


def supported_opening(row: dict) -> bool:
    """Lower the threshold only with a precise storefront and independent contact evidence."""
    if supported_frozen_shop(row):
        return True
    if (row["category"] in FROZEN_SHOPS or (row["confidence"] or 0) < 0.45 or row["country"] != "US"
            or not row["city"] or not re.match(r"^\s*\d+\S*\s+\w", row["street"] or "")
            or row["source"] == "BrightQuery" or row["category"] in AMBIGUOUS):
        return False
    if not (row["category"] in FOOD_LABELS or (row["category"] or "").endswith("_restaurant")):
        return False
    phone = re.sub(r"\D", "", row["phone"] or "")
    if not re.fullmatch(r"1?[2-9]\d{9}", phone) or len(set(phone[-10:])) < 3:
        return False
    name = row["name"] or ""
    if row["operating_status"] == "open" and SHOP_WORDS.search(name):
        return True
    site = (row["website"] or "").strip().lower()
    try:
        host = urlsplit(site).hostname or ""
    except ValueError:
        return False
    if not site.startswith(("http://", "https://")) or "." not in host or any(
        host == d or host.endswith("." + d) for d in DIRECTORIES
    ):
        return False
    tokens = re.findall(r"[a-z0-9]{4,}", norm_name(name))
    domain = host.rsplit(".", 1)[0]
    return any(word in domain for word in tokens if not SHOP_WORDS.fullmatch(word)
               and word not in {"food", "house", "shop", "company", "market", "store", "street", "fresh", "city"})


def venue_labels(row):
    """Keep independent food specialties without making a bakery into a sit-down restaurant."""
    extra = alternatives(row)
    primary = row["category"]
    if primary in AMBIGUOUS and extra:
        primary, extra = extra[0], extra[1:]
    kind, cuisine = classify(primary, row["hierarchy"])
    labels = [cuisine] if cuisine else []
    for k in extra:
        if k in ("restaurant", "fast_food_restaurant", "theme_restaurant"):
            continue
        label = classify(k, [k])[1] or k
        if label not in labels:
            labels.append(label)
    return kind, ";".join(labels)


def location(row):
    if not row["street"] or not row["city"] or not row["region"] or not re.match(r"^\s*\d", row["street"]):
        return None
    street = re.sub(r"\b(?:street|avenue|road|drive|boulevard|lane|highway|suite|unit|ste)\b",
                    lambda m: {"street":"st", "avenue":"ave", "road":"rd", "drive":"dr", "boulevard":"blvd",
                               "lane":"ln", "highway":"hwy", "suite":"unit", "unit":"unit", "ste":"unit"}[m[0]],
                    norm_name(row["street"].replace("#", " unit ")))
    return (street, norm_name(row["city"]), row["region"].removeprefix("US-"))


def closed_key(row):
    key = location(row)
    if key:
        name = norm_name(CLOSED_NAME.sub("", clean_name(row["name"] or "")))
        if name:
            return (*key, name)


def keep_reason(row: dict) -> str | None:
    """Returns why a place is left out, or None to keep it."""
    name = clean_name(row["name"] or "")
    if not name:
        return "no name"
    if row["operating_status"] not in (None, "open") or CLOSED_NAME.search(name):
        return "closed"
    # Keep a grill or a real drinks venue that mentions cigars. A tobacco
    # retailer alone does not belong in a food collection.
    if re.search(r"\b(?:cigars?|tobacco shop|smoke shop|vape shop)$", name, re.I) and not re.search(
            r"\b(?:restaurant|bar|pub|grill|kitchen|cafe|coffee|wine|cocktails?|cuisine|bistro)\b", name, re.I):
        return "non-venue"
    if NON_VENUE.search(name) or PLACEHOLDER.fullmatch(name) or not any(c.isalnum() for c in name):
        return "non-venue"
    if not row["operating_status"] and not (row["street"] or row["phone"] or row["website"]):
        return "no storefront or contact"
    if (row["confidence"] or 0) < MIN_CONFIDENCE and not supported_opening(row):
        return "low confidence"
    if row["country"] not in (None, "US"):
        return "not US"
    if row["source"] == "BrightQuery" and not row["phone"] and not row["website"] and (
        re.search(r"\b(?:enterprises?|ventures?|partners|management|industries|advisors|planners|properties|consulting|trucking|transportation|auto repair|storage|associates|construction|development|capital|logistics|contracting|hospitality group)\b", name, re.I) and not SHOP_WORDS.search(name)
    ):
        return "registry only"
    if row["category"] is None or (row["category"] in AMBIGUOUS and not alternatives(row)):
        return "no clear category"
    h = set(row["hierarchy"] or []) | {row["category"]}
    if h & SKIP_CATEGORIES:
        return "truck/stand category"
    if SKIP_NAMES.search(name):
        return "truck/stand/carryout name"
    if CORPORATE.search(name) or (row["source"] == "BrightQuery" and CORPORATE_BQ.search(name)):
        return "company name"
    return None


def review_key(row):
    # Some venue addresses start with a building name. Never use a missing
    # street key as a wildcard across all unnumbered businesses in a city.
    key = closed_key(row)
    if key is not None:
        return key
    name = norm_name(clean_name(row.get("name") or ""))
    street = norm_name(row.get("street") or "")
    if name and street:
        return ("named address", street, name)


def review_index(as_of):
    # A correction is for one operator at one street address. Never pin a
    # business open or closed indefinitely, or override an explicit closure.
    index = {}
    for entry in json.loads((HERE / "reviews.json").read_text(encoding="utf-8")):
        if as_of and (as_of-date.fromisoformat(entry["checked"])).days > 365:
            continue
        key = review_key({**entry, "region": entry["state"]})
        if key is None:
            raise ValueError("A storefront review needs a name and address")
        index.setdefault((entry["city"].lower(), entry["state"]), {}).setdefault(key, []).append(entry)
    return index


def review_for(row, index):
    scope = ((row.get("city") or "").strip().lower(), (row.get("region") or "").removeprefix("US-"))
    if scope not in index:
        return None
    for review in index[scope].get(review_key(row), []):
        if "near" in review and math.hypot(review["near"][0]-row["lat"], review["near"][1]-row["lon"]) > .00055:
            continue
        return review


def status_date(row):
    # A directory refresh is not itself a check that a business still operates.
    # Where available, use the date attached to the status field specifically.
    return (row.get("signal_time") or row.get("source_time") or "")[:10]


def storefront_issue(row, as_of):
    """Hold back weak records without declaring a business permanently closed."""
    street = (row.get("street") or "").strip()
    if re.search(r"\b(?:p\.?\s*o\.?\s*box|post office box|mailbox|postal box)\b", street, re.I):
        return "mailing address"
    if not all(isinstance(row.get(k), (int, float)) and math.isfinite(row[k])
               for k in ("lat", "lon")) or not any(a <= row["lon"] <= b and c <= row["lat"] <= d
                                                   for a, b, c, d in US_BOXES):
        return "invalid position"
    numbered = bool(re.search(r"^\d+\S*\s+\w", street)) and bool(row.get("city"))
    evidence = status_date(row)
    source = row.get("source")
    phone = re.sub(r"\D", "", row["phone"] or "")
    phone_ok = bool(re.fullmatch(r"1?[2-9]\d{9}", phone) and len(set(phone[-10:])) >= 3)
    site = (row["website"] or "").strip().lower()
    try:
        host = urlsplit(site).hostname or ""
    except ValueError:
        host = ""
    site_ok = site.startswith(("https://", "http://")) and "." in host and not any(
        host == domain or host.endswith("." + domain) for domain in DIRECTORIES
    )
    # Business registrations can be a corporate address, or an old franchise.
    if source == "BrightQuery" and not (site_ok or phone_ok):
        return "unsupported business registration"
    if not numbered and not (street and (phone_ok or site_ok)):
        return "no physical address"
    if evidence and as_of and evidence < (as_of - timedelta(days=1095)).isoformat():
        return "stale record"
    if as_of and (not evidence or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", evidence) or
                  evidence > (as_of + timedelta(days=1)).isoformat()):
        return "undated or future evidence"
    if as_of and evidence < (as_of - timedelta(days=365)).isoformat():
        return "outdated operating evidence"
    if row["operating_status"] == "open":
        if as_of and source == "BrightQuery" and not site_ok and not SHOP_WORDS.search(row["name"]):
            return "registry without venue evidence"
        return None
    # No operating status. Favor direct store directories and physical shops
    # with contact evidence over a bare pin or a lone directory phone number.
    if not numbered:
        return "unknown status without storefront"
    if source in {"AllThePlaces","Uberall","DAC","PinMeTo","RenderSEO"} and site_ok:
        return None
    # A refreshed aggregator entry alone is weak evidence. In particular,
    # an old phone and URL often survive the previous tenant for years.
    if as_of and evidence < (as_of - timedelta(days=180)).isoformat():
        return "old unconfirmed listing"
    if as_of and source == "Foursquare" and (row["confidence"] or 0) < .85:
        # Branch-specific URLs with an exact town and street number are
        # stronger than a chain homepage attached to an arbitrary address.
        path = urlsplit(site).path.casefold() if site_ok else ""
        town = norm_name(row["city"]).replace(" ", "")
        if not (phone_ok and len(town) >= 3 and town in norm_name(path).replace(" ", "")
                and re.search(r"(?<!\d)" + re.escape(street.split()[0]) + r"(?!\d)", path)):
            return "unconfirmed directory listing"
    if phone_ok and site_ok:
        return None
    if (row["confidence"] or 0) >= 0.90 and (phone_ok or site_ok):
        return None
    return "insufficient operating evidence"


def conflicting_records(con, as_of):
    """Old and low-evidence tenants at the same address. Do not infer a
    closure just from co-location. Exclude multi-tenant and ambiguous cases."""
    if not as_of:
        return set(), set()
    fresh = (as_of - timedelta(days=180)).isoformat()
    stale = (as_of - timedelta(days=365)).isoformat()
    vintage = (as_of - timedelta(days=5*365)).isoformat()
    # Exact address including unit, one recent different operator,
    # same business type and distinct contacts. A pair with different unit
    # numbers or an address with three or more candidates cannot qualify.
    uncertain = con.execute("""
      WITH candidates AS (
        SELECT id, lower(trim(street)) addr, lower(trim(city)) town, region, category,
               lower(trim(name)) title, phone, website, confidence, operating_status,
               left(coalesce(signal_time,source_time),10) stamp,
               left(source_time,10) original,
               lower(split_part(regexp_replace(coalesce(website,''),'^https?://(www[.])?', ''),'/',1)) AS web_host
        FROM places WHERE country='US' AND confidence>=0.75 AND regexp_matches(street,'^[0-9]+ ')
          AND city IS NOT NULL AND (operating_status='open' OR operating_status IS NULL)
      ), pairs AS (
        SELECT addr,town,region FROM candidates GROUP BY ALL HAVING count(*)=2
      )
      SELECT old.id FROM pairs JOIN candidates old USING (addr,town,region)
          JOIN candidates current_shop USING (addr,town,region)
      WHERE current_shop.operating_status='open' AND current_shop.stamp>=?
        AND current_shop.confidence>=0.89 AND (
          (old.stamp<? AND old.category=current_shop.category)
          -- Only override a refreshed status where the other operator has
          -- recent underlying evidence, in addition to different contacts.
          OR (old.original < ? AND current_shop.original >= ? AND current_shop.confidence >= .95
              AND old.category=current_shop.category AND old.confidence < .95)
          OR (old.operating_status IS NULL AND old.confidence<0.85 AND old.stamp<current_shop.stamp
              AND old.category=current_shop.category AND current_shop.confidence>=0.95)
        )
        AND current_shop.phone IS NOT NULL AND old.phone IS NOT NULL AND current_shop.phone<>old.phone
        AND current_shop.web_host<>'' AND current_shop.web_host<>old.web_host AND old.title<>current_shop.title
        AND old.id<>current_shop.id
    """, [fresh,stale,vintage,fresh]).fetchall()
    # Many unrelated street addresses assigned the very same point is a
    # geocoding fallback, not the shops sharing a single building.
    piles = con.execute("""
      WITH p AS (
        SELECT id, round(lat,5) y, round(lon,5) x,
          lower(regexp_extract(trim(street), '^[0-9]+ (.+)', 1)) road, split_part(trim(street),' ',1) num
        FROM places WHERE country='US' AND confidence>=0.75 AND regexp_matches(street,'^[0-9]+ ')
          AND (operating_status='open' OR operating_status IS NULL)
      )
      SELECT id FROM p JOIN (
        SELECT x,y FROM p GROUP BY x,y HAVING count(DISTINCT road)>=5 AND count(DISTINCT num)>=6
      ) USING(x,y)
    """).fetchall()
    return {r[0] for r in uncertain}, {r[0] for r in piles}


def load_history(as_of, folder=CACHE):
    """Keep a previous permanent closure tied to one directory ID and storefront.
    Each monthly release can seed the next via the compressed history in out/v1.
    Temporary or seasonal closures never enter this history.
    """
    history = {}
    if not as_of:
        return history
    for archive in (HERE / 'closure-seed.json.gz', folder / 'closure-history.json.gz'):
        if archive.exists():
            with gzip.open(archive, "rt", encoding="utf8") as file:
                for uid, stamp, key in json.load(file):
                    checked = date.fromisoformat(stamp)
                    if 0 < (as_of-checked).days <= 365 and (uid not in history or history[uid][0] < stamp):
                        history[uid] = (stamp, tuple(key))
    return history


def write_history(path, history):
    with gzip.GzipFile(filename=str(path), mode='wb', mtime=0, compresslevel=6) as stream:
        stream.write(json.dumps([[uid, *history[uid]] for uid in sorted(history)],
                               separators=(",",":"),ensure_ascii=False).encode())


def disputed_reopening(row, history, review):
    record = history.get(row["id"])
    if not record or record[1] != closed_key(row):
        return False
    if review and review["action"] in {"correct", "supported"} and review["checked"] > record[0]:
        return False
    # A location feed from the operator is stronger than an automatic
    # directory refresh. A bare "open" signal after a closure is not enough.
    return not (row["operating_status"] == "open" and row["source"] in
                {"AllThePlaces","Uberall","DAC","PinMeTo","RenderSEO"} and row["website"]
                and (row["source_time"] or "")[:10] > record[0])


def build(release: str) -> None:
    src = stage_path(release)
    if not src.exists():
        sys.exit(f"run `stage` first: {src} is missing")
    t = time.time()
    con = duckdb.connect()
    con.execute("SET threads=5; SET memory_limit='1550MB'; SET preserve_insertion_order=false")
    con.execute(f"CREATE VIEW places AS SELECT * FROM '{src}'")
    as_of = date.fromisoformat(release.split(".")[0]) if release != "test" else None
    reviews = review_index(as_of)
    history = load_history(as_of, CACHE)
    uncertain, piles = conflicting_records(con, as_of)
    corrections = {}
    misplaced = set()
    if as_of:
        points = addresses.references(release, CACHE)
        corrections = addresses.fixes(con, points)
        misplaced = addresses.distant_postcodes(con, points)
        if not corrections:
            raise RuntimeError("No address outliers found. Check address coverage before publishing.")
    shifted = 0
    # Check the individual suite. A new opening should not resurrect an old
    # tenant, or displace a shop on another floor of the same building.
    occupied = set(con.execute(f"""
        SELECT lower(trim(street)), lower(trim(city)), region FROM places
        WHERE confidence < {MIN_CONFIDENCE} AND country = 'US'
        INTERSECT
        SELECT lower(trim(street)), lower(trim(city)), region FROM places
        WHERE street IS NOT NULL AND city IS NOT NULL AND country = 'US'
          AND (confidence >= {MIN_CONFIDENCE} OR operating_status IN ('permanently_closed', 'temporarily_closed'))
    """).fetchall())

    def records(where="true"):
        result = con.execute(f"SELECT * FROM places WHERE {where}")
        cols = [c[0] for c in result.description]
        while batch := result.fetchmany(8192):
            for values in batch:
                yield dict(zip(cols, values))

    # Closed locations are never emitted as active listings. Their matching
    # keys let the app suppress stale copies from previous visits or other maps.
    closed = {}
    closed_cities = set()
    for r in records("operating_status IN ('permanently_closed','temporarily_closed') OR regexp_matches(name, '(?i)closed|out of business|no longer|ceased operations')"):
        if r["country"] not in ("US", None) or not r["name"] or NON_VENUE.search(r["name"]):
            continue
        if r["operating_status"] in (None, "open") and not CLOSED_NAME.search(r["name"]):
            continue
        key = closed_key(r)
        if key:
            closed.setdefault(key, []).append(r)
            if as_of and r["operating_status"] == "permanently_closed":
                history[r["id"]] = (as_of.isoformat(), key)
            closed_cities.add(key[1:3])
    reopened = set()
    dropped: dict[str, int] = defaultdict(int)
    best = {}
    reviewed = 0
    for row in records():
        reviewed += 1
        review = review_for(row, reviews)
        if review and review["action"] in ("hold", "former"):
            if review["action"] == "former":
                key = closed_key(row)
                if key:
                    closed.setdefault(key, []).append(row)
            dropped["reviewed storefront"] += 1
            continue
        reason = keep_reason(row)
        if reason:
            dropped[reason] += 1
            continue
        if disputed_reopening(row, history, review):
            dropped["disputed reopening"] += 1
            continue
        reason = storefront_issue(row, as_of)
        if review and review["action"] == "correct":
            row["street"] = review["streetNow"]
        if (reason or row["id"] in uncertain) and not (review and reason in (
                None, "insufficient operating evidence", "unsupported business registration",
                "old unconfirmed listing", "unconfirmed directory listing")):
            dropped[reason or "older conflicting operator"] += 1
            continue
        fix = None if review and review["action"] == "correct" else corrections.get(row["id"])
        if fix and fix[2] > 8000:
            dropped["address far from pin"] += 1
            continue
        if row["id"] in misplaced and not fix and not review:
            dropped["town and ZIP disagree with pin"] += 1
            continue
        if not fix and row["id"] in piles:
            dropped["shared fallback coordinates"] += 1
            continue
        score = row["confidence"]
        if score < MIN_CONFIDENCE and (
            row["street"].strip().lower(), row["city"].strip().lower(), row["region"]
        ) in occupied:
            dropped["conflicting storefront"] += 1
            continue
        previous = closed_key(row) if (norm_name(row["city"] or ""), (row["region"] or "").removeprefix("US-")) in closed_cities else None
        if previous in closed:
            newest = max(status_date(item) for item in closed[previous])
            if row["operating_status"] != "open" or (newest and status_date(row) <= newest):
                dropped["closed duplicate"] += 1
                continue
            reopened.add(previous)
        if fix:
            row["lat"], row["lon"] = float(fix[0]), float(fix[1])
            shifted += 1
        name = clean_name(row["name"])
        # Separate street numbers and unit numbers must remain separate branches.
        key = (norm_name(name) or name.casefold(), round(row["lat"] / 0.002), round(row["lon"] / 0.002),
               norm_name(row["street"] or ""))
        kind, cuisine = venue_labels(row)
        brand = (row.get("brand") or "").strip()
        if brand == name or len(brand) > 100:
            brand = ""
        names = list(dict.fromkeys(label.strip() for label in row.get("other_names") or []
                     if label and label.strip() != name and 1 < len(label.strip()) <= 120
                     and not CLOSED_NAME.search(label) and not NON_VENUE.search(label)))[:4]
        address = ", ".join(title_case_if_shouting(x) for x in (row["street"], row["city"]) if x)
        website = (row["website"] or "").strip()
        rec = [row["id"], name, round(row["lat"], 5), round(row["lon"], 5), kind, cuisine,
               address, (row["phone"] or "").strip(), website if len(website) <= 200 else "",
               names or "", brand, "address" if fix else ""]
        if key in best:
            dropped["duplicate"] += 1
            prior_score, old = best[key]
            if prior_score > score or (prior_score == score and old[0] < rec[0]):
                rec, old, score = old, rec, prior_score
            rec[5] = ";".join(dict.fromkeys(t for t in (rec[5] + ";" + old[5]).split(";") if t))
            if rec[4] != old[4] and old[4] in {"bar", "cafe", "bakery", "dessert"}:
                rec[5] = (rec[5] + ";" + old[4]).strip(";")
            rec[9] = list(dict.fromkeys([*(rec[9] or []), *(old[9] or [])]))[:4] or ""
            for i in (7, 8, 10):
                rec[i] = rec[i] or old[i]
        best[key] = score, rec
    con.close()
    tiles = defaultdict(list)
    recovered = 0
    for score, rec in best.values():
        recovered += score < MIN_CONFIDENCE
        while rec and rec[-1] == "":
            rec.pop()
        tiles[f"{math.floor(rec[2] / TILE_SIZE)}_{math.floor(rec[3] / TILE_SIZE)}"].append(rec)
    count = len(best)
    del best
    if reviewed > 100000 and (count < max(1000000, reviewed * 0.35) or len(tiles) < 40000 or shifted > count * .08):
        raise RuntimeError("Unexpected drop in US coverage. Keep the previous release live.")

    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    if as_of:
        write_history(OUT / "closure-history.json.gz", history)
    total_bytes = 0
    for key, recs in tiles.items():
        recs.sort(key=lambda r: r[0])
        data = json.dumps(recs, ensure_ascii=False, separators=(",", ":"))
        (OUT / f"{key}.json").write_text(data, encoding="utf-8")
        total_bytes += len(data.encode())
    # Small regional files, separate from searchable data. No phone, website,
    # or other contact data needed for matching a former storefront.
    inactive = defaultdict(list)
    for identity, records_here in closed.items():
        if identity in reopened:
            continue
        for r in records_here:
            old_name = CLOSED_NAME.sub("", clean_name(r["name"])).strip(" ()[]-.!")
            if not old_name:
                continue
            key = f"{math.floor(r['lat'])}_{math.floor(r['lon'])}"
            inactive[key].append([r["id"], old_name, round(r["lat"], 5), round(r["lon"], 5),
                                  f"{r['street']}, {r['city']}"])
    (OUT / "closures").mkdir()
    for key, listings in inactive.items():
        (OUT / "closures" / f"{key}.json").write_text(json.dumps(sorted(listings), ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    meta = {
        "release": release,
        "built": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tileSize": TILE_SIZE,
        "places": count,
        "reviewed": reviewed,
        "addressCorrections": shifted,
        "storefrontRules": 5,
        "recovered": recovered,
        "excluded": dict(sorted(dropped.items())),
        "closureRegions": sorted(inactive),
        "tiles": len(tiles),
        "credits": "Overture Maps Foundation (data from Meta, Microsoft, Foursquare, AllThePlaces and others). Address checks from US DOT National Address Database and participating states.",
    }
    (OUT / "meta.json").write_text(json.dumps(meta, indent=1))
    (OUT.parent / "index.html").write_text("<!doctype html><title>EatOut places</title>Food spot data for the EatOut app. Data &copy; Overture Maps Foundation contributors. Street locations checked with the <a href='https://www.transportation.gov/gis/national-address-database'>National Address Database</a> from the US Department of Transportation and participating states.\n")
    print(f"adjusted {shifted:,} positions with address evidence")
    print(f"kept {count:,} spots in {len(tiles):,} files ({total_bytes / 1e6:.0f} MB) in {time.time() - t:.0f}s")
    for reason, n in sorted(dropped.items(), key=lambda kv: -kv[1]):
        print(f"  left out {n:>9,}  {reason}")


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "all"
    release = sys.argv[2] if len(sys.argv) > 2 else latest_release()
    print(f"Overture release {release}")
    if not re.fullmatch(r"\d{4}-\d\d-\d\d\.\d+", release):
        sys.exit("Invalid release")
    if step in ("stage", "all"):
        stage(release)
    if step in ("build", "all"):
        build(release)
