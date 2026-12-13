"""Portable fixture exercising model SQL. Run python3 tests/test_history.py."""
import re
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DBT = ROOT / "dbt_cloud"


def render(sql):
    # Adapt the small set of PostgreSQL/dbt expressions used by these queries.
    sql = re.sub(r"{% if var.*?{% endif %}", "", sql, flags=re.S)
    sql = re.sub(r"\{\{ ref\('([^']+)'\) \}\}", r"\1", sql)
    sql = re.sub(r"\{\{.*?\}\}|\{%.*?%\}", "", sql, flags=re.S)
    sql = re.sub(r"::(?:numeric\(\d+,\d+\)|date|timestamp|int)", "", sql)
    # Median is outside the scope of these join checks.
    sql = sql.replace("percentile_cont(0.5) within group (order by price)", "avg(price)")
    sql = sql.replace("month_start - interval '1 month'", "date(month_start, '-1 month')")
    return sql.replace("gold.", "").replace(
        "MAX(month_start) - INTERVAL '11 months'", "date(MAX(month_start), '-11 months')"
    )


class History(unittest.TestCase):
    def setUp(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        self.db = db
        db.create_function("date_trunc", 2, lambda unit, d: d[:7] + "-01")
        db.create_function("greatest", 2, max)
        db.executescript("""
        create table nsw_lga_code_clean(lga_code_2016, lga_name, lga_name_norm);
        insert into nsw_lga_code_clean values (1,'REGION','REGION'),(2,'OTHER','OTHER');
        create table lga_suburb_bridge(lga_code_2016, suburb_name);
        insert into lga_suburb_bridge values
          (1,'ONE'),(1,'TWO'),(1,'SHARED'),(2,'SHARED'),(2,'THREE'),(1,'OTHER');
        create table airbnb_listings_clean(listing_id, host_id, scraped_date, scrape_id,
          host_name, host_since, host_is_superhost, host_neighbourhood, property_type,
          room_type, accommodates, listing_neighbourhood, price, has_availability,
          availability_30, review_scores_rating);
        insert into airbnb_listings_clean values
          (10,5,'2020-05-20',1,'A','2018',0,'Region','flat','whole',2,'One',100,1,29,90),
          (10,5,'2020-06-20',2,'A','2018',1,'Three','house','whole',6,'Three',200,1,29,90),
          (11,5,'2020-06-20',2,'A','2018',1,'Three','flat','whole',2,'Two',100,1,29,90),
          (20,6,'2020-06-20',2,'B','2019',0,'Shared','flat','whole',2,'Shared',100,1,29,90),
          (21,6,'2020-06-20',2,'B','2019',0,'Shared','flat','whole',2,'Two',100,1,29,90),
          (30,7,'2020-06-20',2,'C','2019',0,'Missing','flat','whole',2,'One',100,1,29,90);
        create table ref_census_g02(lga_code_2016, median_mortgage_repay_monthly);
        insert into ref_census_g02 values (1,5),(2,10);
        """)
        for name in (
            "host_observations", "listing_observations", "dim_lga", "dim_suburb",
            "geo_lookup", "listing_geo_lookup", "dim_listing", "dim_host", "fact_listings_monthly",
            "listing_month_with_host", "dm_host_neighbourhood", "host_snapshot",
            "dm_listing_neighbourhood", "dm_property_type",
            "listing_snapshot",
        ):
            path = next(DBT.rglob(name + ".sql"))
            db.execute(f"create table {name} as " + render(path.read_text()))
        self.queries = re.split(r"--4\.[a-e]\.", (ROOT / "part_4.sql").read_text())

    def rows(self, query):
        return self.db.execute(render(query)).fetchall()

    def test_host_change_and_rates(self):
        self.db.executescript("""
        insert into listing_observations
          select listing_id, 7, property_type, room_type, accommodates,
                 listing_neighbourhood, price, has_availability, availability_30,
                 review_scores_rating, '2020-06-25'
          from listing_observations where listing_id=10 and scraped_date='2020-06-20';
        """)
        for name in ("dim_listing", "fact_listings_monthly", "listing_month_with_host"):
            self.db.execute("drop table " + name)
            self.db.execute("create table " + name + " as " + render(next(DBT.rglob(name+'.sql')).read_text()))
        self.assertEqual(self.rows("select host_id from fact_listings_monthly where listing_id=10 and month_start='2020-06-01'"), [(7,)])
        self.db.execute("update listing_month_with_host set has_availability=0 where listing_id=30")
        self.db.execute("update listing_month_with_host set host_is_superhost=1 where month_start='2020-05-01'")
        query = render(next(DBT.rglob('dm_listing_neighbourhood.sql')).read_text())
        self.assertEqual(self.rows("select distinct_hosts, superhost_rate_pct, pct_change_active_listings, pct_change_inactive_listings from (" + query + ") x where listing_neighbourhood='one' order by month_start"),
                         [(1, 100, None, None), (1, 0, -100, None)])
        self.db.execute("update listing_month_with_host set month_start='2020-08-01' where listing_id=30")
        self.assertEqual(self.rows("select pct_change_active_listings from (" + query + ") x where month_start='2020-08-01'"), [(None,)])

    def test_property_lga(self):
        # The host lives in OTHER, but listing 11 contributes to REGION.
        self.db.execute("update fact_listings_monthly set price=500 where listing_id=11")
        sql = self.queries[1].split(",\nranked as (")[0].split(",\nranked AS (")[0]
        self.assertEqual(self.rows(sql.replace("::numeric", "") + " select * from lga_rev_12m order by 1"),
                         [(1, 166.67), (2, 200)])

    def test_unknown_availability_and_gap(self):
        self.db.execute("update listing_observations set availability_30=null where listing_id=30")
        self.db.execute("update listing_observations set availability_30=31 where listing_id=21")
        self.db.execute("update listing_observations set scraped_date='2020-08-20' where listing_id=30")
        for name in ('fact_listings_monthly', 'listing_month_with_host', 'dm_property_type'):
            self.db.execute("drop table " + name)
            self.db.execute("create table " + name + " as " + render(next(DBT.rglob(name+'.sql')).read_text()))
        self.assertEqual(self.rows("select estimated_nights from fact_listings_monthly where listing_id in (21,30)"), [(None,), (None,)])
        self.assertEqual(self.rows("select total_stays, avg_est_revenue_per_active_listing, pct_change_active_listings from dm_property_type where month_start='2020-08-01'"), [(None, None, None)])
        self.assertEqual(self.rows(self.queries[5]), [])

    def test_analysis_coverage(self):
        self.assertEqual(self.rows(self.queries[4])[0][-3:], (1, 0, 2))
        self.db.execute('update dim_listing set listing_lga_code=null where listing_id=21')
        self.assertEqual(self.rows(self.queries[4])[0][-3:], (0, 1, 2))
        self.db.execute('alter table ref_census_g02 add column median_age_persons int')
        self.db.execute('update ref_census_g02 set median_age_persons=40')
        self.db.execute('insert into ref_census_g02 values(1,5,40)')
        self.db.execute("update dm_listing_neighbourhood set avg_est_revenue_per_active_listing=null where listing_neighbourhood='two'")
        sql = self.queries[2].split('  CORR(')[0].replace('::double precision','')
        self.assertEqual(self.rows(sql + ' count(*) from neigh_with_age'), [(2,)])
        self.db.execute("update fact_listings_monthly set has_availability=0 where listing_id=10")
        sql = self.queries[3].replace('::numeric','')
        results = self.rows(sql)
        self.assertTrue(results)
        self.assertFalse(any(r[0] == 'three' for r in results))
        self.assertTrue(all(r[4] is not None and r[6] > 0 for r in results))

    def test_versions(self):
        self.assertEqual(self.rows("""
          select accommodates, host_is_superhost, host_lga_code
          from listing_month_with_host join dim_listing using(listing_sk)
          where listing_month_with_host.listing_id=10 order by month_start
        """), [(2, 0, 1), (6, 1, 2)])
        self.assertEqual(self.rows("select count(*) from host_snapshot"), [(3,)])
        self.assertEqual(self.rows("select count(*) from listing_snapshot"), [(5,)])
        self.assertEqual(self.rows("select accommodates from listing_snapshot where listing_id=10"), [(6,)])
        for name in ("host_snapshot", "listing_snapshot"):
            self.db.execute(f"alter table {name} add column dbt_valid_to")
        for path in (DBT / "tests").glob("*.sql"):
            self.assertEqual(self.rows(path.read_text()), [], path.name)

    def test_historical_marts(self):
        self.assertEqual(self.rows("""
          select property_type, accommodates, superhost_rate_pct from dm_property_type
          where month_start='2020-05-01' or property_type='house' order by month_start
        """), [('flat', 2, 0), ('house', 6, 100)])
        self.assertEqual(self.rows("""
          select listing_neighbourhood, avg_price_active from dm_listing_neighbourhood
          where month_start='2020-05-01'
        """), [('one', 100)])
        self.assertEqual(self.rows("""
          select sum(total_listings) from dm_property_type
        """), [(6,)])
        self.assertEqual(self.rows("""
          select sum(total_listings) from dm_listing_neighbourhood
        """), [(6,)])

    def test_legacy_rooms_and_quality(self):
        self.db.executescript("""
          update airbnb_listings_clean set property_type='apartment',
            room_type=case when listing_id=10 then 'entire home/apt' else 'private room' end,
            host_neighbourhood=null, price=case when listing_id=10 then 10001 else 10000 end;
        """)
        for model in ('listing_observations', 'host_observations', 'dim_host',
                      'fact_listings_monthly', 'listing_month_with_host', 'monthly_quality'):
            self.db.execute(f"drop table if exists {model}")
            sql = next(DBT.rglob(model + '.sql')).read_text()
            self.db.execute(f"create table {model} as " + render(sql))
        self.assertEqual(self.rows("select distinct property_type from listing_observations order by 1"),
                         [('entire apartment',), ('private room in apartment',)])
        self.assertEqual(self.rows("""
            select host_geo_status, sum(flagged_active), sum(revenue), sum(revenue_excluding_flagged)
            from monthly_quality group by 1
        """), [('missing', 2, 60002, 40000)])

    def test_geography(self):
        self.assertEqual(self.rows("select lga_code_2016 from listing_geo_lookup where place='other'"), [(2,)])
        self.assertEqual(self.rows("""
          select est_revenue_per_host from dm_host_neighbourhood
          where host_neighbourhood_lga='REGION'
        """), [(100,)])
        self.assertEqual(self.rows("""
          select place from geo_lookup where status='ambiguous' order by place
        """), [('other',), ('shared',)])
        self.assertEqual(self.rows("""
          select host_geo_status, count(*) from listing_month_with_host group by 1 order by 1
        """), [('ambiguous', 2), ('resolved', 3), ('unmapped', 1)])
        self.assertEqual(self.rows(self.queries[4])[0][:3], (0, 1, 1))
        self.assertEqual(self.rows(self.queries[5]), [('REGION', 100, 1, 1)])


if __name__ == "__main__":
    unittest.main()
