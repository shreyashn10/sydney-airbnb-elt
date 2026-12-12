# dag_airbnb_bronze_loader.py
# Manual & static loaders for Bronze (Postgres) from GCS
# Tasks: load_mapping_code, load_mapping_suburb, load_census_g01, load_census_g02, load_airbnb_dynamic

from __future__ import annotations
from datetime import date, datetime
from contextlib import closing
from pathlib import Path
from tempfile import NamedTemporaryFile
import csv

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator


from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# ----------------------------
# Adjust if your environment differs
# ----------------------------
GCP_CONN_ID = "google_cloud_default"
POSTGRES_CONN_ID = "postgres_airbnb"

GCS_BUCKET = "your-gcs-bucket-name"

# Static reference file paths in the bucket
G01_PATH = "data/raw/Census_LGA/2016Census_G01_NSW_LGA.csv"
G02_PATH = "data/raw/Census_LGA/2016Census_G02_NSW_LGA.csv"
LGA_CODE_PATH   = "data/raw/NSW_LGA/NSW_LGA_CODE.csv"
LGA_SUBURB_PATH = "data/raw/NSW_LGA/NSW_LGA_SUBURB.csv"

# Dynamic listings (manual param) prefix
LISTINGS_PREFIX = "data/raw/listings"

# Bronze tables
TBL_G01 = "bronze.census_g01_raw"
TBL_G02 = "bronze.census_g02_raw"
TBL_LGA_CODE   = "bronze.nsw_lga_code_raw"
TBL_LGA_SUBURB = "bronze.nsw_lga_suburb_raw"
TBL_LISTINGS   = "bronze.airbnb_listings_raw"

# Column lists for small mapping tables (census tables will be fetched dynamically)
COLS_LGA_CODE   = ["lga_code", "lga_name"]
COLS_LGA_SUBURB = ["lga_name", "suburb_name"]

# Listings column list (exclude ingested_at which has a default)
COLS_LISTINGS = [
    "listing_id","scrape_id","scraped_date","host_id","host_name","host_since","host_is_superhost",
    "host_neighbourhood","listing_neighbourhood","property_type","room_type","accommodates","price",
    "has_availability","availability_30","number_of_reviews","review_scores_rating",
    "review_scores_accuracy","review_scores_cleanliness","review_scores_checkin",
    "review_scores_communication","review_scores_value",
]

DEFAULT_ARGS = dict(owner="Shreyash", depends_on_past=False, retries=2)

# ---------- helpers ----------

def _download_from_gcs_to_temp(bucket: str, object_path: str, gcp_conn_id: str) -> str:
    gcs = GCSHook(gcp_conn_id)
    tmp = NamedTemporaryFile(suffix=".csv", delete=False)
    gcs.download(bucket_name=bucket, object_name=object_path, filename=tmp.name)
    return tmp.name

def _truncate_table(pg: PostgresHook, table: str):
    pg.run(f"TRUNCATE TABLE {table};")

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

# --- small cleaner JUST for NSW_LGA_SUBURB.csv (trailing commas issue) ---
def _copy_first_two_cols_cleaned(pg: PostgresHook, bucket: str, object_path: str, gcp_conn_id: str, table: str):
    """Download CSV, keep only first 2 columns (lga_name, suburb_name), then COPY."""
    gcs = GCSHook(gcp_conn_id)
    orig = NamedTemporaryFile(suffix=".csv", delete=False)
    gcs.download(bucket_name=bucket, object_name=object_path, filename=orig.name)

    cleaned = NamedTemporaryFile(suffix=".csv", delete=False, mode="w", newline="", encoding="utf-8")
    writer = csv.writer(cleaned, quoting=csv.QUOTE_MINIMAL)
    writer.writerow(["lga_name", "suburb_name"])  # header expected by table

    with open(orig.name, mode="r", encoding="utf-8", newline="") as f_in:
        reader = csv.reader(f_in)
        # skip original header if present
        try:
            next(reader)
        except StopIteration:
            pass
        for row in reader:
            c1 = (row[0] if len(row) > 0 else "").strip()
            c2 = (row[1] if len(row) > 1 else "").strip()
            if c1 and c2:  # keep only valid pairs
                writer.writerow([c1, c2])

    cleaned.flush()

    copy_sql = """
        COPY bronze.nsw_lga_suburb_raw (lga_name, suburb_name)
        FROM STDIN WITH (FORMAT csv, HEADER true, QUOTE '"', ESCAPE '"')
    """
    pg.copy_expert(sql=copy_sql, filename=cleaned.name)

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


def _publish_month(cur, month, replace_month):
    # Both staging and publication use the same transaction and connection.
    cur.execute("""
        select count(*), count(*) filter (
            where scraped_date::date >= %s and scraped_date::date < %s + interval '1 month'
              and listing_id is not null
        ), count(*) filter (where host_name is not null and host_since is not null)
        from incoming
    """, (month, month))
    total, valid, eligible = cur.fetchone()
    if not total or valid != total or not eligible:
        raise ValueError("Empty, unusable or wrong-month listing file")

    cur.execute("lock table bronze.airbnb_listings_raw in share row exclusive mode")
    cur.execute("select distinct date_trunc('month', scraped_date::date)::date from bronze.airbnb_listings_raw")
    loaded = {row[0] for row in cur.fetchall()}
    _check_sequence(month, loaded)
    period = "scraped_date::date >= %s and scraped_date::date < %s + interval '1 month'"
    cols = ", ".join(COLS_LISTINGS)
    if month in loaded:
        # Compare multisets so reordered files are no-ops and duplicates remain visible.
        cur.execute(f"""
            with existing as (select {cols} from {TBL_LISTINGS} where {period})
            select exists (
                (select {cols} from incoming except all select * from existing)
                union all
                (select * from existing except all select {cols} from incoming)
            )
        """, (month, month))
        if not cur.fetchone()[0]:
            print(f"Already loaded {month}, skipping identical file")
            return
        if not replace_month:
            raise ValueError("Changed month requires replace_month=true and a complete replacement file")
        cur.execute(f"delete from {TBL_LISTINGS} where {period}", (month, month))
    cur.execute(f"insert into {TBL_LISTINGS} ({cols}) select {cols} from incoming")
    if cur.rowcount != total:
        raise RuntimeError("Listing row count mismatch")


def _load_month(pg, csv_path, month, replace_month):
    with closing(pg.get_conn()) as conn:
        conn.autocommit = False
        try:
            with conn.cursor() as cur, open(csv_path, "rb") as stream:
                cur.execute("create temporary table incoming (like bronze.airbnb_listings_raw) on commit drop")
                sql = f"copy incoming ({', '.join(COLS_LISTINGS)}) from stdin with (format csv, header true)"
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
            description="CSV in gs://.../data/raw/listings/ (e.g. 05_2020.csv)",
            pattern=r"^(0[1-9]|1[0-2])_\d{4}\.csv$",
        ),
    },
    render_template_as_native_obj=True,
    tags=["manual", "bronze", "airbnb", "refs"],
) as dag:

    # --------------- Static loads ---------------

    def _load_census_g01():
        pg = PostgresHook(POSTGRES_CONN_ID)
        # Skip if already populated
        if _table_has_rows(pg, TBL_G01):
            print(f"[SKIP] {TBL_G01} already has rows; not reloading static G01.")
            return
        csv_path = _download_from_gcs_to_temp(GCS_BUCKET, G01_PATH, GCP_CONN_ID)
        _truncate_table(pg, TBL_G01)
        cols = _get_cols_excluding_ingested(pg, "bronze", "census_g01_raw")
        _copy_csv_into_table(pg, csv_path, TBL_G01, cols)
    load_census_g01 = PythonOperator(task_id="load_census_g01", python_callable=_load_census_g01)

    def _load_census_g02():
        pg = PostgresHook(POSTGRES_CONN_ID)
        # Skip if already populated
        if _table_has_rows(pg, TBL_G02):
            print(f"[SKIP] {TBL_G02} already has rows; not reloading static G02.")
            return
        csv_path = _download_from_gcs_to_temp(GCS_BUCKET, G02_PATH, GCP_CONN_ID)
        _truncate_table(pg, TBL_G02)
        cols = _get_cols_excluding_ingested(pg, "bronze", "census_g02_raw")
        _copy_csv_into_table(pg, csv_path, TBL_G02, cols)
    load_census_g02 = PythonOperator(task_id="load_census_g02", python_callable=_load_census_g02)

    def _load_mapping_code():
        pg = PostgresHook(POSTGRES_CONN_ID)
        # Skip if already populated
        if _table_has_rows(pg, TBL_LGA_CODE):
            print(f"[SKIP] {TBL_LGA_CODE} already has rows; not reloading NSW_LGA_CODE.")
            return
        csv_path = _download_from_gcs_to_temp(GCS_BUCKET, LGA_CODE_PATH, GCP_CONN_ID)
        _truncate_table(pg, TBL_LGA_CODE)
        _copy_csv_into_table(pg, csv_path, TBL_LGA_CODE, COLS_LGA_CODE)
    load_mapping_code = PythonOperator(task_id="load_mapping_code", python_callable=_load_mapping_code)

    def _load_mapping_suburb():
        pg = PostgresHook(POSTGRES_CONN_ID)
        # Skip if already populated
        if _table_has_rows(pg, TBL_LGA_SUBURB):
            print(f"[SKIP] {TBL_LGA_SUBURB} already has rows; not reloading NSW_LGA_SUBURB.")
            return
        _truncate_table(pg, TBL_LGA_SUBURB)
        # Use cleaner for this specific file (it has many trailing commas)
        _copy_first_two_cols_cleaned(
            pg=pg,
            bucket=GCS_BUCKET,
            object_path=LGA_SUBURB_PATH,
            gcp_conn_id=GCP_CONN_ID,
            table=TBL_LGA_SUBURB,
        )
    load_mapping_suburb = PythonOperator(task_id="load_mapping_suburb", python_callable=_load_mapping_suburb)

    # --------------- Dynamic listings (manual param) ---------------

    def _validate_params(**context):
        lf = (context.get("params") or {}).get("listings_file")
        if not lf:
            raise ValueError("Provide 'listings_file' (e.g. 05_2020.csv) in the Trigger DAG form.")
        context["ti"].xcom_push(key="listings_file", value=lf)
    validate_conf = PythonOperator(task_id="validate_conf", python_callable=_validate_params)

    def _load_airbnb_dynamic(**context):
        lf = context["ti"].xcom_pull(key="listings_file")
        object_path = f"{LISTINGS_PREFIX}/{lf}"
        pg = PostgresHook(POSTGRES_CONN_ID)
        csv_path = _download_from_gcs_to_temp(GCS_BUCKET, object_path, GCP_CONN_ID)
        try:
            month = datetime.strptime(lf, "%m_%Y.csv").date()
            _load_month(pg, csv_path, month, context["params"]["replace_month"])
        finally:
            Path(csv_path).unlink(missing_ok=True)
    load_airbnb_dynamic = PythonOperator(task_id="load_airbnb_dynamic", python_callable=_load_airbnb_dynamic)

    # --------------- Simple end-of-run counts ---------------

    def _rowcount_logs():
        pg = PostgresHook(POSTGRES_CONN_ID)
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
    [load_mapping_code, load_mapping_suburb, load_census_g01, load_census_g02, load_airbnb_dynamic] >> rowcount_logs
