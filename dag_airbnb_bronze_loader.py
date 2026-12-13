"""Load reference CSVs and complete monthly source files into Bronze.

The filename owns the batch. Scrape dates are observations, never deletion keys.
Silver quarantines observations outside their source month.
"""
from __future__ import annotations
from datetime import date, datetime
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
import logging
import os
import re

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Resolve settings on the worker so the scheduler can parse the DAG without secrets.
def _setting(name, default=""):
    value = os.environ.get("AIRBNB_" + name, default).strip()
    if not value:
        raise ValueError(f"Set AIRBNB_{name} in the worker environment")
    return value


def _postgres():
    return PostgresHook(postgres_conn_id=_setting("POSTGRES_CONN_ID", "postgres_airbnb"))


LOG = logging.getLogger(__name__)
FILE_PATTERN = r"^(0[1-9]|1[0-2])_[0-9]{4}\.csv$"

# Bronze tables
TBL_G01 = "bronze.census_g01_raw"
TBL_G02 = "bronze.census_g02_raw"
TBL_LGA_CODE   = "bronze.nsw_lga_code_raw"
TBL_LGA_SUBURB = "bronze.nsw_lga_suburb_raw"
TBL_LISTINGS   = "bronze.airbnb_listings_raw"

# Column lists for small mapping tables (census tables will be fetched dynamically)
COLS_LGA_CODE   = ["lga_code", "lga_name"]

# Listings column list (exclude ingested_at which has a default)
COLS_LISTINGS = [
    "listing_id","scrape_id","scraped_date","host_id","host_name","host_since","host_is_superhost",
    "host_neighbourhood","listing_neighbourhood","property_type","room_type","accommodates","price",
    "has_availability","availability_30","number_of_reviews","review_scores_rating",
    "review_scores_accuracy","review_scores_cleanliness","review_scores_checkin",
    "review_scores_communication","review_scores_value",
]

DEFAULT_ARGS = dict(owner=os.getenv("AIRBNB_DAG_OWNER", "airflow"), depends_on_past=False, retries=2)

# ---------- helpers ----------

@contextmanager
def _download_csv(relative_path):
    bucket = _setting("GCS_BUCKET")
    if "/" in bucket or bucket == "your-gcs-bucket-name":
        raise ValueError("AIRBNB_GCS_BUCKET must be a bare bucket name")
    prefix = os.getenv("AIRBNB_RAW_PREFIX", "data/raw").strip().strip("/")
    key = "/".join(part for part in (prefix, relative_path) if part)
    hook = GCSHook(gcp_conn_id=_setting("GCP_CONN_ID", "google_cloud_default"))
    with TemporaryDirectory(prefix="airbnb-") as directory:
        path = Path(directory) / "source.csv"
        hook.download(bucket_name=bucket, object_name=key, filename=str(path))
        yield path


def _get_cols_excluding_ingested(pg: PostgresHook, schema: str, table: str) -> list[str]:
    sql = """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
          AND column_name <> 'ingested_at'
        ORDER BY ordinal_position
    """
    rows = pg.get_records(sql, parameters=(schema, table))
    return [r[0] for r in rows]

def _copy_csv_into_table(pg: PostgresHook, csv_path: str, table: str, columns: list[str]):
    col_list = ", ".join(columns)
    copy_sql = f"""
        COPY {table} ({col_list})
        FROM STDIN WITH (FORMAT csv, HEADER true, QUOTE '"', ESCAPE '"')
    """
    pg.copy_expert(sql=copy_sql, filename=csv_path)

def _clean_suburbs(source):
    cleaned = source.with_name("suburbs.csv")
    with source.open(encoding="utf-8", newline="") as raw, cleaned.open(
        "w", newline="", encoding="utf-8"
    ) as output:
        reader = csv.reader(raw)
        next(reader, None)
        writer = csv.writer(output)
        writer.writerow(["lga_name", "suburb_name"])
        for row in reader:
            if len(row) >= 2 and row[0].strip() and row[1].strip():
                writer.writerow([row[0].strip(), row[1].strip()])
    return cleaned


def _load_reference(table, relative_path):
    pg = _postgres()
    if _table_has_rows(pg, table):
        print(f"[SKIP] {table} already populated")
        return
    with _download_csv(relative_path) as source:
        if table == TBL_LGA_SUBURB:
            source = _clean_suburbs(source)
            columns = ["lga_name", "suburb_name"]
        elif table == TBL_LGA_CODE:
            columns = COLS_LGA_CODE
        else:
            columns = _get_cols_excluding_ingested(pg, *table.split("."))
        _copy_csv_into_table(pg, str(source), table, columns)


# quick row-exists check
def _table_has_rows(pg: PostgresHook, table: str) -> bool:
    return bool(pg.get_first(f"select exists (select 1 from {table} limit 1)")[0])

FIRST_MONTH = date(2020, 5, 1)


def _check_sequence(month, loaded):
    """Allow replays and gap repairs, but never skip an earlier missing month."""
    expected = FIRST_MONTH
    while expected in loaded:
        expected = date(expected.year + int(expected.month == 12), expected.month % 12 + 1, 1)
    if month < FIRST_MONTH or month > expected:
        raise ValueError(f"Load {expected:%m_%Y} next or correct an earlier loaded month")


def _file_month(filename):
    if not isinstance(filename, str) or not re.fullmatch(FILE_PATTERN, filename):
        raise ValueError("Expected a filename such as 07_2020.csv")
    return datetime.strptime(filename, "%m_%Y.csv").date()


def _publish_month(cur, month, replace_month):
    """Publish a complete staged file under a serialised source-month lock."""
    filename = month.strftime("%m_%Y.csv")
    cur.execute("""
        select count(*) as total_rows,
               count(*) filter (where date_trunc('month', scraped_date::date)::date = %s) as matching_rows,
               count(*) filter (where date_trunc('month', scraped_date::date)::date = %s
                   and nullif(trim(host_name), '') is not null
                   and nullif(trim(host_since), '') is not null
                   and listing_id is not null and host_id is not null) as eligible_rows
        from incoming
    """, (month, month))
    total, matching, eligible = cur.fetchone()
    if not eligible:
        raise ValueError(f"{filename} has no usable rows in its declared month")
    if matching != total:
        LOG.warning("%s: preserving %d of %d rows outside the source month for Silver review",
                    filename, total - matching, total)

    cur.execute("lock table bronze.airbnb_listings_raw in share row exclusive mode")
    cur.execute("select distinct source_month from bronze.airbnb_listings_raw")
    loaded = {row[0] for row in cur.fetchall()}
    if None in loaded:
        raise ValueError("Legacy Bronze rows lack source metadata. Reload from original files.")
    _check_sequence(month, loaded)
    cols = ", ".join(COLS_LISTINGS)
    if month in loaded:
        # Match duplicate counts as well as values, ignoring row order and ingestion time.
        cur.execute(f"""
            with existing as (select {cols} from {TBL_LISTINGS} where source_file = %s)
            select exists (
                (select {cols} from incoming except all select * from existing)
                union all
                (select * from existing except all select {cols} from incoming)
            )
        """, (filename,))
        if not cur.fetchone()[0]:
            LOG.info("Skipping identical source file %s", filename)
            return
        if not replace_month:
            raise ValueError("Changed file requires replace_month=true and a complete replacement")
        cur.execute(f"delete from {TBL_LISTINGS} where source_file = %s", (filename,))

    cur.execute(f"insert into {TBL_LISTINGS} ({cols}, source_file, source_month) "
                f"select {cols}, %s, %s from incoming", (filename, month))
    if cur.rowcount != total:
        raise RuntimeError("Listing row count mismatch")
    LOG.info("Staged %s: %d rows, %d matching the file month", filename, total, matching)


def _load_month(pg, csv_path, month, replace_month):
    # COPY maps by position. Refuse reordered or missing columns before changing Bronze.
    with open(csv_path, encoding="utf-8-sig", newline="") as source:
        header = next(csv.reader(source), [])
        if [value.strip().lower() for value in header] != COLS_LISTINGS:
            raise ValueError("Unexpected listing CSV columns or column order")

    with closing(pg.get_conn()) as conn:
        conn.autocommit = False
        try:
            with conn.cursor() as cur, open(csv_path, "rb") as stream:
                cols = ", ".join(COLS_LISTINGS)
                cur.execute(f"create temporary table incoming on commit drop as "
                            f"select {cols} from {TBL_LISTINGS} with no data")
                sql = f"copy incoming ({cols}) from stdin with (format csv, header true)"
                if hasattr(cur, "copy_expert"):
                    cur.copy_expert(sql, stream)
                else:
                    with cur.copy(sql) as copy:
                        while chunk := stream.read(65536):
                            copy.write(chunk)
                _publish_month(cur, month, replace_month)
            conn.commit()
        except Exception:
            conn.rollback()
            raise


# ---------- DAG ----------

with DAG(
    dag_id="airbnb_bronze_loader",
    description="Manual, parameterized loader for Bronze (Airbnb month + static refs)",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "replace_month": Param(default=False, type="boolean"),
        "listings_file": Param(
            default="05_2020.csv",
            type="string",
            description="CSV under the configured listings prefix (e.g. 05_2020.csv)",
            pattern=FILE_PATTERN,
        ),
    },
    render_template_as_native_obj=True,
    tags=["manual", "bronze", "airbnb", "refs"],
) as dag:

    # --------------- Static loads ---------------

    reference_tasks = [
        PythonOperator(task_id=task_id, python_callable=_load_reference,
                       op_args=[table, relative_path])
        for task_id, table, relative_path in [
            ("load_census_g01", TBL_G01, "Census_LGA/2016Census_G01_NSW_LGA.csv"),
            ("load_census_g02", TBL_G02, "Census_LGA/2016Census_G02_NSW_LGA.csv"),
            ("load_mapping_code", TBL_LGA_CODE, "NSW_LGA/NSW_LGA_CODE.csv"),
            ("load_mapping_suburb", TBL_LGA_SUBURB, "NSW_LGA/NSW_LGA_SUBURB.csv"),
        ]
    ]

    # --------------- Dynamic listings (manual param) ---------------

    def _validate_params(**context):
        lf = (context.get("params") or {}).get("listings_file")
        _file_month(lf)
        context["ti"].xcom_push(key="listings_file", value=lf)
    validate_conf = PythonOperator(task_id="validate_conf", python_callable=_validate_params)

    def _load_airbnb_dynamic(**context):
        lf = context["ti"].xcom_pull(task_ids="validate_conf", key="listings_file")
        month = _file_month(lf)
        with _download_csv(f"listings/{lf}") as csv_path:
            _load_month(_postgres(), csv_path, month, context["params"]["replace_month"])

    load_airbnb_dynamic = PythonOperator(task_id="load_airbnb_dynamic", python_callable=_load_airbnb_dynamic)

    # --------------- Simple end-of-run counts ---------------

    def _rowcount_logs():
        pg = _postgres()
        for label, sql in [
            ("airbnb_listings_raw", "select count(*) from bronze.airbnb_listings_raw"),
            ("census_g01_raw",     "select count(*) from bronze.census_g01_raw"),
            ("census_g02_raw",     "select count(*) from bronze.census_g02_raw"),
            ("nsw_lga_code_raw",   "select count(*) from bronze.nsw_lga_code_raw"),
            ("nsw_lga_suburb_raw", "select count(*) from bronze.nsw_lga_suburb_raw"),
        ]:
            cnt = pg.get_first(sql)[0]
            print(f"[ROWCOUNT] {label}: {cnt}")
            if not cnt:
                raise ValueError(f"Empty Bronze table: {label}")
    rowcount_logs = PythonOperator(
        task_id="rowcount_logs",
        python_callable=_rowcount_logs,
        trigger_rule="all_success",
    )

    validate_conf >> load_airbnb_dynamic
    [*reference_tasks, load_airbnb_dynamic] >> rowcount_logs
