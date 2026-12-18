"""Match exact US street numbers and ZIP codes to public-domain NAD points.
Uses only US DOT address points via Overture. No personal or contact data.
"""
from pathlib import Path
import re
import duckdb

def references(release, cache):
    if not re.fullmatch(r"\d{4}-\d\d-\d\d\.\d+", release):
        raise ValueError("Invalid release")
    dest = cache / f"us_address_points_{release}.parquet"
    if dest.exists():
        return dest
    cache.mkdir(exist_ok=True, parents=True)
    tmp = dest.with_suffix(".part")
    db = duckdb.connect()
    db.execute("INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2'; SET threads=9; SET memory_limit='1600MB'; SET preserve_insertion_order=false")
    db.execute(f"""
        COPY (
            SELECT left(postcode,5) AS zip, number AS num, street, bbox.xmin AS lon, bbox.ymin AS lat
            FROM read_parquet('s3://overturemaps-us-west-2/release/{release}/theme=addresses/type=address/*')
            WHERE bbox.xmin BETWEEN -170 AND -66.9 AND bbox.ymin BETWEEN 18.8 AND 71.5
              AND country='US' AND sources[1].dataset='National Address Database'
              AND sources[1].license='LicenseRef-Public-Domain-US'
              AND length(postcode)>=5 AND street IS NOT NULL AND number IS NOT NULL
        ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)
    """)
    count = db.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
    if count < 50000000:
        raise RuntimeError("Insufficient US address coverage. Retain the previous catalog.")
    print("US address points", count)
    db.close()
    tmp.replace(dest)
    return dest

if __name__ == "__main__":
    import sys
    references(sys.argv[1], Path(__file__).resolve().parent / ".cache")

# Exact, never fuzzy. A directional prefix, a suffix or a different ZIP can
# change the destination entirely. Leave uncertain locations alone.
PARTS = {
    'street':'st','road':'rd','avenue':'ave','boulevard':'blvd','lane':'ln','drive':'dr',
    'court':'ct','place':'pl','terrace':'ter','circle':'cir','parkway':'pkwy','square':'sq',
    'highway':'hwy','trail':'trl','turnpike':'tpke','expressway':'expy',
    'north':'n','south':'s','east':'e','west':'w','northeast':'ne','northwest':'nw',
    'southeast':'se','southwest':'sw',
}

def distant_postcodes(db, points):
    """Flag large disagreements, never move a pin to a ZIP centroid.

    Require both a well-represented ZIP and a consensus of named local
    storefronts. A wrong ZIP by itself is common and insufficient.
    """
    return {row[0] for row in db.execute(f"""
        WITH boxes AS (
            SELECT zip, min(lat) south, max(lat) north, min(lon) west, max(lon) east
            FROM read_parquet('{points}')
            GROUP BY zip HAVING count(*) >= 200
        ), shops AS (
            SELECT id, lower(trim(city)) town, left(postcode,5) zip, region,
                   street, lat, lon, confidence, operating_status
            FROM places WHERE country='US' AND city IS NOT NULL
              AND regexp_matches(postcode, '^[0-9]{{5}}(-[0-9]{{4}})?$')
              AND (operating_status IS NULL OR operating_status='open')
        ), towns AS (
            SELECT town, zip, median(lat) y, median(lon) x
            FROM shops WHERE confidence>=0.85 AND operating_status='open'
            GROUP BY town,zip HAVING count(DISTINCT street)>=5
        )
        SELECT id FROM shops JOIN boxes USING(zip) JOIN towns USING(town,zip)
        WHERE y BETWEEN south AND north AND x BETWEEN west AND east
          AND greatest(south-lat, lat-north, (west-lon)*cos(radians(lat)),
                       (lon-east)*cos(radians(lat))) > 0.25
        UNION ALL
        SELECT id FROM shops WHERE lat > 24 AND (
          (region='US-PR' AND left(zip,3) IN ('006','007','009'))
          OR (region='US-VI' AND left(zip,3)='008'))
    """).fetchall()}


def fixes(db, points):
    """Return only outliers. A ZIP/number match alone is never sufficient."""
    db.execute("""
        CREATE OR REPLACE TEMP TABLE candidates AS
        SELECT id, left(postcode,5) AS zip, split_part(trim(street),' ',1) AS num,
               lower(trim(substr(trim(street),strpos(trim(street),' ')+1))) AS road,
               lon,lat
        FROM places WHERE country='US' AND length(postcode)>=5 AND confidence>=0.25
          AND regexp_matches(trim(street),'^[0-9]+ [a-zA-Z0-9]')
          AND (operating_status IS NULL OR operating_status='open')
    """)
    # Filter by number and zip before doing any street-name normalization.
    # Collapse units only when every point is within the same small footprint.
    db.execute(r"""
        CREATE OR REPLACE MACRO street_tokens(s) AS string_split_regex(
            trim(regexp_replace(lower(s),'[.]','','g')), '\s+')
    """)
    db.execute(f"""
        CREATE OR REPLACE MACRO normal(s) AS array_to_string(
            list_transform(street_tokens(s), w -> coalesce(map_extract_value(MAP {PARTS}, w), w)), ' ')
    """)
    db.execute(f"""
        CREATE OR REPLACE TEMP TABLE possible AS
        SELECT c.id, c.lon AS old_x,c.lat AS old_y, a.lat, a.lon, c.road, a.street
        FROM candidates c JOIN read_parquet('{points}') a ON c.zip=a.zip AND c.num=a.num
    """)
    db.execute("""
        CREATE OR REPLACE TEMP TABLE exact AS
        SELECT id,old_x,old_y,lat,lon FROM possible WHERE normal(road)=normal(street)
    """)
    db.execute("DROP TABLE possible; DROP TABLE candidates")
    rows = db.execute("""
        WITH coords AS (
          SELECT id, old_x, old_y, median(lat) AS y, median(lon) AS x
          FROM exact GROUP BY id,old_x,old_y
          HAVING max(lat)-min(lat)<0.00025 AND max(lon)-min(lon)<0.0003
        )
        SELECT id, y, x, 111320*sqrt((old_y-y)^2 + ((old_x-x)*cos(radians(y)))^2) AS metres
        FROM coords WHERE metres>150
    """).fetchall()
    db.execute("DROP TABLE exact")
    return {k: (lat, lon, metres) for k,lat,lon,metres in rows}
