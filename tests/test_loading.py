"""Portable checks for Airflow control flow and dbt month selection."""
import ast
import csv
import tempfile
from datetime import date, datetime
from contextlib import closing
import re
import sqlite3
import unittest
from unittest.mock import MagicMock
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAG = ast.parse((ROOT / 'dag_airbnb_bronze_loader.py').read_text())
# Run only the transaction helpers without importing Airflow providers.
helpers = [n for n in DAG.body if isinstance(n, ast.FunctionDef)
           and n.name in ('_check_sequence', '_publish_month', '_load_month')]
scope = dict(csv=csv, LOG=MagicMock(), date=date, FIRST_MONTH=date(2020, 5, 1), closing=closing,
             COLS_LISTINGS=['listing_id'], TBL_LISTINGS='bronze.airbnb_listings_raw')
exec(compile(ast.Module(body=helpers, type_ignores=[]), 'dag', 'exec'), scope)
MAY = date(2020, 5, 1)


class Loading(unittest.TestCase):
    def test_sequence(self):
        check = scope['_check_sequence']
        check(MAY, set())
        check(date(2021, 1, 1), {date(2020, m, 1) for m in range(5, 13)})
        with self.assertRaises(ValueError):
            check(date(2020, 7, 1), {MAY})

    def test_replay_and_correction(self):
        for changed, replace in [(False, False), (True, False), (True, True)]:
            cur = MagicMock()
            cur.fetchall.return_value = [(MAY,)]
            cur.fetchone.side_effect = [(2, 2, 2), (changed,)]
            cur.rowcount = 2
            if changed and not replace:
                with self.assertRaises(ValueError):
                    scope['_publish_month'](cur, MAY, replace)
            else:
                scope['_publish_month'](cur, MAY, replace)
            writes = [call.args[0].split()[0] for call in cur.execute.call_args_list
                      if call.args[0].startswith(('delete', 'insert'))]
            self.assertEqual(writes, ['delete', 'insert'] if changed and replace else [])

    def test_mixed_file_replaces_only_its_source(self):
        cur = MagicMock()
        july = date(2020, 7, 1)
        cur.fetchall.return_value = [(date(2020, m, 1),) for m in range(5, 10)]
        cur.fetchone.side_effect = [(36057, 31277, 31270), (True,)]
        cur.rowcount = 36057
        scope['_publish_month'](cur, july, True)
        compare, delete, insert = cur.execute.call_args_list[-3:]
        for call in (compare, delete):
            self.assertIn('where source_file = %s', call.args[0])
            self.assertEqual(call.args[1], ('07_2020.csv',))
        self.assertEqual(insert.args[1], ('07_2020.csv', july))

    def test_bad_header_before_transaction(self):
        pg = MagicMock()
        with self.assertRaisesRegex(ValueError, 'column order'):
            scope['_load_month'](pg, __file__, MAY, False)
        pg.get_conn.assert_not_called()

    def test_rollback_and_terminal_rule(self):
        pg = MagicMock()
        conn = pg.get_conn.return_value
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (3, 0, 0)
        with tempfile.NamedTemporaryFile(mode='w') as fixture:
            fixture.write('listing_id\n1\n')
            fixture.flush()
            with self.assertRaisesRegex(ValueError, 'no usable rows'):
                scope['_load_month'](pg, fixture.name, MAY, False)
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        rules = [n.value.value for n in ast.walk(DAG)
                 if isinstance(n, ast.keyword) and n.arg == 'trigger_rule']
        self.assertEqual(rules, ['all_success'])

    def test_silver_rebuild_and_replacement(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.executescript("""
        create table bronze(listing_id, scraped_date, ingested_at, host_name, host_since, price);
        create table silver(listing_id, scraped_month, batch_ts, price);
        """)
        months = [f'{2020+i//12}-{i%12+1:02}-01' for i in range(4,16)]
        db.executemany("insert into bronze values(1,?,1,'H','2019',100)", [(m,) for m in months])
        db.execute("insert into bronze values(2,'2020-06-01',1,'H','2019',150)")
        sql = (ROOT/'dbt_cloud/models/silver/airbnb_listings_clean.sql').read_text()
        sql = sql[sql.index('with bronze_all'):sql.index('typed as (')].rstrip().rstrip(',')
        sql = sql.replace("{{ ref('listing_validation') }}", 'bronze').replace('rejection_reason is null','1=1')
        sql = sql.replace("{{ this }}", 'silver').replace("date_trunc('month', scraped_date::date)::date", 'scraped_date')
        sql = sql.replace('(listing_key, scraped_date::date)', 'listing_id')
        sql = sql.replace('is distinct from', 'is not')
        sql += ' select listing_id, scraped_month, batch_ts, price from filtered order by 2,1'
        full = re.sub(r'{% if is_incremental\(\) %}.*?{% endif %}', '', sql, flags=re.S)
        incremental = re.sub(r'{%.*?%}', '', sql)
        for month in months:
            rows = db.execute(incremental).fetchall()
            self.assertEqual({r[1] for r in rows}, {month})
            db.executemany('insert into silver values(?,?,?,?)', rows)
        self.assertFalse(db.execute(incremental).fetchall())
        db.execute("delete from bronze where listing_id=2")
        db.execute("update bronze set price=220, ingested_at=2 where scraped_date='2020-06-01'")
        rows = db.execute(incremental).fetchall()
        self.assertEqual(rows, [(1, '2020-06-01', 2, 220)])
        # Emulate dbt delete+insert by the configured partition key.
        db.execute('delete from silver where scraped_month=?', (rows[0][1],))
        db.executemany('insert into silver values(?,?,?,?)', rows)
        self.assertEqual(db.execute(full).fetchall(), db.execute('select * from silver order by 2,1').fetchall())


if __name__ == '__main__':
    unittest.main()
