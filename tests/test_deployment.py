"""Load the DAG with stand-in Airflow services and real temporary files."""
import os
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]


class Deployment(unittest.TestCase):
    def setUp(self):
        names = ('airflow', 'airflow.models.param', 'airflow.operators.python',
                 'airflow.providers.google.cloud.hooks.gcs',
                 'airflow.providers.postgres.hooks.postgres')
        env = patch.dict(os.environ, {'AIRBNB_GCS_BUCKET': 'fixture-bucket',
                                     'AIRBNB_RAW_PREFIX': '/inputs/',
                                     'AIRBNB_GCP_CONN_ID': 'fixture-gcs',
                                     'AIRBNB_POSTGRES_CONN_ID': 'fixture-pg'})
        env.start()
        self.addCleanup(env.stop)
        with patch.dict(sys.modules, {name: MagicMock() for name in names}):
            self.dag = runpy.run_path(str(ROOT / 'dag_airbnb_bronze_loader.py'))
        self.pg = self.dag['PostgresHook'].return_value
        self.pg.get_first.return_value = [False]
        self.pg.get_records.return_value = [('code',)]
        self.download = self.dag['GCSHook'].return_value.download
        self.download.side_effect = self.write_csv

    def write_csv(self, filename, **kwargs):
        self.path = Path(filename)
        self.path.write_text('lga,suburb,,\n Area , Town ,,\n,skip,,\n')

    def test_reference_cleanup_and_settings(self):
        for key in ('TBL_G01', 'TBL_G02', 'TBL_LGA_CODE', 'TBL_LGA_SUBURB'):
            def check_copy(sql, filename):
                self.assertTrue(Path(filename).exists())
                if key == 'TBL_LGA_SUBURB':
                    self.assertEqual(Path(filename).read_text(), 'lga_name,suburb_name\nArea,Town\n')
            self.pg.copy_expert.side_effect = check_copy
            self.dag['_load_reference'](self.dag[key], 'input.csv')
            self.assertFalse(self.path.parent.exists())
        self.assertEqual(self.download.call_args.kwargs['object_name'], 'inputs/input.csv')
        self.assertEqual(self.download.call_args.kwargs['bucket_name'], 'fixture-bucket')
        self.dag['GCSHook'].assert_called_with(gcp_conn_id='fixture-gcs')
        self.dag['PostgresHook'].assert_called_with(postgres_conn_id='fixture-pg')

    def test_failed_copy_and_partial_download(self):
        self.pg.copy_expert.side_effect = RuntimeError('COPY failed')
        with self.assertRaises(RuntimeError):
            self.dag['_load_reference'](self.dag['TBL_LGA_SUBURB'], 'suburbs.csv')
        self.assertFalse(self.path.parent.exists())

        def fail(**kwargs):
            self.write_csv(**kwargs)
            raise OSError('interrupted download')
        self.download.side_effect = fail
        with self.assertRaises(OSError):
            with self.dag['_download_csv']('listings/05_2020.csv'):
                self.fail('Partial file reached the loader')
        self.assertFalse(self.path.parent.exists())

    def test_missing_bucket(self):
        os.environ.pop('AIRBNB_GCS_BUCKET')
        with self.assertRaisesRegex(ValueError, 'AIRBNB_GCS_BUCKET'):
            with self.dag['_download_csv']('input.csv'):
                self.fail('Missing bucket allowed')
        self.download.assert_not_called()

    def test_marts_use_shared_host_resolution(self):
        marts = list((ROOT / 'dbt_cloud/models/gold/mart').glob('dm_*.sql'))
        self.assertEqual(len(marts), 3)
        for path in marts:
            sql = path.read_text()
            self.assertIn("ref('listing_month_with_host')", sql)
            self.assertNotIn("ref('host_snapshot')", sql)
