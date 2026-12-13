"""Exercise dbt templates with Jinja2 and portable SQL fixtures."""
import re
import sqlite3
import unittest
from pathlib import Path
from graphlib import TopologicalSorter

from jinja2 import Environment, StrictUndefined

ROOT = Path(__file__).resolve().parents[1] / 'dbt_cloud'


def render(path, incremental=False):
    env = Environment(undefined=StrictUndefined)
    macro = env.from_string((ROOT/'macros/safe_number.sql').read_text()).module.safe_number
    sql = re.sub(r'{% (?:snapshot \w+|endsnapshot) %}', '', path.read_text())
    return env.from_string(sql).render(
        var=lambda key, default=None: default, config=lambda **kwargs: '', ref=lambda name: name,
        source=lambda schema, name: name, safe_number=macro,
        is_incremental=lambda: incremental, this='current_silver'
    )


class Validation(unittest.TestCase):
    def test_templates_and_refs(self):
        nodes = {p.stem: p for folder in ('models', 'tests', 'snapshots')
                 for p in (ROOT/folder).rglob('*.sql')}
        graph = {}
        for name, path in nodes.items():
            graph[name] = re.findall(r"ref\('([^']+)'\)", path.read_text())
            for flag in (False, True):
                self.assertIn('select', render(path, flag).lower())
        self.assertEqual(set(TopologicalSorter(graph).static_order()), set(nodes))

    def test_invalid_inputs(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.create_function('date_trunc', 2, lambda _, value: value[:7]+'-01')
        db.create_function('regexp', 2, lambda pat, val: bool(val and re.search(pat, val)))
        db.create_function('concat_ws', -1, lambda sep,*args: sep.join(a for a in args if a))
        db.execute('''create table airbnb_listings_raw(listing_id text,host_id text,
          host_name text,host_since text,availability_30 text,price text,
          scrape_id text,scraped_date text,ingested_at text,source_file text,source_month text)''')
        db.executemany("insert into airbnb_listings_raw values(?,?,?,?,?,?,'1','2020-05-05','2020-06-01','05_2020.csv','2020-05-01')", [
            ('1','1','Ann','2018','0','$1,250.00'),
            ('2','1',' ',None,'31','2,3'),
            ('bad','9223372036854775808','John','2018','-2','NaN'),
            ('4','1','Lee','2019','30','99999999999.99')
        ])
        for name in ('listing_validation','listing_rejections'):
            sql = render(ROOT/'models/silver'/f'{name}.sql').replace(' ~', ' regexp').replace('::date', '')
            db.execute(f'create view {name} as '+sql)
        self.assertEqual(db.execute('select valid_price,valid_availability from listing_validation order by scrape_id, listing_id').fetchall(),
                         [(1250,0),(None,None),(None,30),(None,None)])
        self.assertEqual(db.execute('select rejection_reason from listing_rejections order by listing_id').fetchall(),
                         [('missing_host_name,missing_host_since',),('invalid_listing_id,invalid_host_id',)])

        db.execute("update airbnb_listings_raw set scraped_date='2020-09-05', source_file='07_2020.csv', source_month='2020-07-01' where listing_id='1'")
        self.assertEqual(db.execute("select source_file, rejection_reason from listing_rejections where listing_id='1'").fetchone(),
                         ('07_2020.csv', 'source_month_mismatch'))
