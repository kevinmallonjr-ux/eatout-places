"""Public data only. Exercise the same SQL and decision rules as the release."""
from datetime import date
import tempfile
import unittest
from pathlib import Path
import duckdb
from pipeline.overture import addresses, build


class AddressChecks(unittest.TestCase):
    def test_strict_point_match(self):
        with tempfile.TemporaryDirectory() as folder, duckdb.connect() as db:
            db.execute("""CREATE TEMP TABLE places AS
                SELECT n id, '18888' postcode, cast(n AS VARCHAR)||' N Main Rd' street,
                       41.0 lat, -75.0 lon, 'US' country, 1 confidence, 'open' operating_status
                FROM range(1,9) t(n)""")
            db.execute("""CREATE TEMP TABLE points(zip VARCHAR, num VARCHAR, street VARCHAR, lat DOUBLE, lon DOUBLE)""")
            for n,street,lat,zip in [(1,"North Main Road",41.003,"18888"),
                (2,"North Main Road",41.0001,"18888"), (3,"S Main Rd",41.003,"18888"),
                (4,"N Main Rd",41.003,"18889"), (5,"N Main St",41.003,"18888"),
                (6,"N Main Road",41.003,"18888"), (6,"N Main Rd",41.014,"18888"),
                (7,"N Main Rd",41.004,"18888"), (7,"N Main Rd",41.00403,"18888")]:
                db.execute("INSERT INTO points VALUES (?,?,?,?,?)",[zip,str(n),street,lat,-75.0])
            path=Path(folder)/'points.parquet'
            db.execute(f"COPY points TO '{path}' (FORMAT PARQUET)")
            changes=addresses.fixes(db,path)
            self.assertEqual(set(changes), {1,7})
            self.assertAlmostEqual(changes[1][2],334,delta=1)

    def test_distant_postcodes(self):
        with tempfile.TemporaryDirectory() as folder, duckdb.connect() as db:
            path = Path(folder) / "points.parquet"
            db.execute(f"""COPY (SELECT '01888' AS zip, 41 + i * .0001 lat, -75.0 lon
                                FROM range(200) t(i)) TO '{path}' (FORMAT PARQUET)""")
            db.execute("""CREATE TABLE places AS SELECT i id, 'Example City' city,
                       '01888' postcode, 'US-MA' region, i::varchar street,
                       41.0 lat,-75.0 lon,0.99 confidence,'open' operating_status,'US' country
                       FROM range(9) t(i)""")
            db.execute("UPDATE places SET lat=42.0 WHERE id>=5")
            db.execute("UPDATE places SET city='Different Town' WHERE id=6")
            db.execute("UPDATE places SET postcode='01999' WHERE id=7")
            db.execute("UPDATE places SET lat=41.1 WHERE id=8")
            self.assertEqual(addresses.distant_postcodes(db,path), {5})
            db.execute("UPDATE places SET postcode='00924', region='US-PR' WHERE id=7")
            self.assertEqual(addresses.distant_postcodes(db,path), {5,7})

    def test_weigh_status(self):
        sample=dict(name='Shore Pizza',source='meta',phone='+12125550009',website='https://shorepizza.example',
                    city='Somewhere',lat=40.,lon=-75.,street='123 Main St',confidence=0.77,
                    operating_status=None,source_time='2026-12-01')
        def check(**kw):
            return build.storefront_issue({**sample,**kw},date(2026,12,16))
        self.assertIsNone(check())
        self.assertIsNone(check(source_time='2014-01-01',signal_time='2026-10-01',operating_status='open'))
        self.assertIsNone(check(operating_status='open',website=None))
        self.assertIsNone(check(source='AllThePlaces',phone=None))
        for change in [dict(website=None),dict(website='https://m.yelp.com/stores'),
                       dict(street='P.O. Box 441'),dict(operating_status='open',signal_time='2018-01-01'),
                       dict(lat=0),dict(lon=float('nan')),dict(phone=None,website=None,source='BrightQuery')]:
            self.assertTrue(check(**change),change)

    def test_reviews_match_only_the_right_branch_and_expire(self):
        p=dict(city='Ocean City',street='928 Boardwalk',region='US-NJ',name="Sweet Charlie’s")
        reviews=build.review_index(date(2026,12,16))
        self.assertEqual(build.review_for(p,reviews)['action'],'former')
        for change in [dict(name='Kilwins'),dict(street='928 Boardwalk Unit C'),dict(region='US-MD')]:
            self.assertIsNone(build.review_for({**p,**change},reviews))
        self.assertIsNone(build.review_for(p,build.review_index(date(2028,1,1))))

    def test_competing_tenants(self):
        with duckdb.connect() as db:
            db.execute("""CREATE TABLE places AS SELECT 'US' country, 'CA' region, 'City' city,
               '10 Oak St' street, 1 id,'Former Diner' AS name,'diner' category,'111' phone,
               'https://former.example/' website,0.950 confidence,'open' operating_status,
               '2024-08-01' source_time,NULL::varchar signal_time,40.0 lat,-75.0 lon""")
            db.execute("""INSERT INTO places SELECT * REPLACE (2 AS id, 'Current' AS name, '222' AS phone,
                          'https://current.example' AS website, '2026-12-01' AS source_time) FROM places""")
            def hold():
                return build.conflicting_records(db,date(2026,12,16))[0]
            self.assertEqual(hold(),{1})
            db.execute("UPDATE places SET street='10 Oak St Unit B' WHERE id=2")
            self.assertFalse(hold())
            db.execute("UPDATE places SET street='10 Oak St',signal_time='2026-11-01'")
            self.assertFalse(hold())
