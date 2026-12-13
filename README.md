# Sydney Airbnb ELT pipeline

How does estimated Airbnb revenue vary across Sydney, and how often could one listing cover a typical local mortgage? This project combines **12 monthly Airbnb extracts from May 2020 through April 2021** with **2016 NSW Census data** and suburb mappings. It uses Apache Airflow on Google Cloud Composer for ingestion, PostgreSQL for storage and dbt Cloud for transformation.

[Pipeline](#pipeline) · [Findings](#findings) · [Run the project](#run-the-project) · [Validation](#validation)

## Pipeline

```mermaid
flowchart TD
    A["Google Cloud Storage · monthly listings and four reference files"] --> B["Cloud Composer · manual Airflow DAG"]
    B --> C["PostgreSQL Bronze · five raw tables"]
    C --> D["dbt Silver · cleaned listings"]
    C --> E["dbt Silver · Census and LGA mappings"]
    D --> F["Host and listing snapshots"]
    D --> G["Monthly listing facts"]
    D --> H["Versioned host and listing dimensions"]
    H --> G
    E --> I["Geographic dimensions and Census references"]
    G --> J["Gold views · listing area, property type and host area"]
    H --> J
    E --> J
    E --> H
    I --> J
    J --> K["Five business queries"]
    G --> K
    H --> K
    I --> K
```

The [Airflow DAG](dag_airbnb_bronze_loader.py) downloads CSV files to temporary storage and uses PostgreSQL COPY. Four reference loaders skip populated tables. The suburb loader trims the first two columns and discards incomplete pairs. The listings loader stages a complete month and publishes it in one transaction. The terminal count check requires all loaders to succeed and fails on empty Bronze tables.

| Layer | What it produces |
| --- | --- |
| [Bronze](dbt_cloud/models/bronze/source.yml) | Five source declarations for tables created by [part_1.sql](part_1.sql) |
| [Silver](dbt_cloud/models/silver) | Ten models that validate, track rejected rows, type and deduplicate listings, select Census fields, normalise geographic names and link suburbs to local government areas (LGAs) |
| [Snapshots](dbt_cloud/snapshots) | Timestamp-based Type 2 history for hosts and listings using scrape dates |
| [Gold](dbt_cloud/models/gold) | Four dimensions, two Census references and a fact table with one row per listing and month, using the latest observed host |
| [Data marts](dbt_cloud/models/gold/mart) | Three monthly views covering listing activity, distinct hosts, superhost rate, monthly active and inactive changes, prices, property mix and superhost rates, and revenue by host location |

### Historical and geographic joins

Silver retains one listing observation per listing and scrape date. Host observations use the highest scrape ID then lowest listing ID for a same-day tie. Each dbt timestamp snapshot receives only the latest known observation per ID. Missing months do not imply deletion. Snapshots record forward changes for audit. To support rebuilding from retained Silver observations, the dimensions independently use LEAD over all observed dates. Each version starts on the scrape date and ends just before the next version starts. Missing observations cannot establish when an attribute actually changed.

The [monthly fact](dbt_cloud/models/gold/fact_listings_monthly.sql) keeps the latest observation per listing and calendar month and resolves both version keys on its actual scrape date. Use `listing_sk` and `host_sk` for dimension joins. Filter on `valid_to is null` for current-only lookups. The [host helper](dbt_cloud/models/gold/helpers/listing_month_with_host.sql) replaces `scd_link_host_month` and preserves the listing-month grain.

The [geographic lookup](dbt_cloud/models/gold/geo_lookup.sql) combines LGA names, normalised LGA aliases and suburb names. For hosts, all candidates must agree. A blank location is missing, a name with no match is unmapped, and conflicting codes are ambiguous. Property neighbourhoods in this extract are council names, so [listing geography](dbt_cloud/models/gold/listing_geo_lookup.sql) gives a unique exact council name priority over suburb aliases. Other names use the conservative host rule. Check `host_geo_status` and `listing_geo_status` for ambiguous or unmapped observations. The host mart retains these under Unknown. Question A ranks resolved property LGAs by the mean of monthly active-listing revenue averages, B requires resolved complete pairs, D requires every observation to resolve and E requires one consistent resolved LGA across the period. These exclusions change the eligible population.

**Source metadata upgrade.** For an empty legacy Bronze listing table only, run [001_listing_source.sql](migrations/001_listing_source.sql) once. Fresh installations already include both columns. For populated legacy tables, retain the existing database and replay the original CSVs in a new one. Deriving filenames from scrape dates would misattribute mixed-month observations. Never run the reset script against a populated warehouse.

**Monthly replay.** To recover audit history from all twelve Bronze files, configure dbt for an isolated database with empty snapshot targets. From the repository root with dbt on PATH, run `python scripts/replay_snapshots.py` before the first complete `dbt build --project-dir dbt_cloud`. Replay refuses existing snapshots, refreshes Silver and advances one month at a time from May 2020 through April 2021. Override both boundaries with `--start YYYY-MM-01 --end YYYY-MM-01` for a different dataset. Missing monthly versions fail replay and raise a warning during ordinary builds. Coverage checks compare against observed dates and cannot detect a missing source file.

**Reporting quality.** Silver preserves the source dwelling label in `airbnb_listings_clean`. Listing observations combine known legacy dwelling labels with room type to align the May–July categories with later months. The [monthly quality view](dbt_cloud/models/gold/helpers/monthly_quality.sql) breaks down listing counts and revenue by host mapping status. It also shows revenue excluding nightly prices above AUD 10,000, a review threshold chosen for this analysis. Filter the fact table on `price_review_required` to inspect those records. Official totals retain the original prices. No host address is inferred from a rental location.

**Migration.** Build in an isolated database first. Preserve old snapshots for comparison and start clean snapshot targets if prior versions overlap. Rebuild the downstream dimensions, facts and marts together using complete Silver history. Retire the old helper view after checking external dependencies. When upgrading the old Silver schema, first verify that Bronze contains the required months and run `dbt build --full-refresh` in the isolated environment to introduce scraped_month and batch_ts. This rebuilds derived history from retained observations. It does not replay historical dbt audit snapshots. Compare counts, unresolved shares and revenue before adopting the new results.

## Findings

These figures predate the history and geography fixes and come from the original project report. The source CSVs and database are external, so the results have not been independently reproduced here. [part_4.sql](part_4.sql) contains all five queries in order.

| Question | Reported result |
| --- | --- |
| A · Which host LGAs had the highest and lowest average monthly revenue per active listing? | Bathurst Regional ($12,515.15), Northern Beaches ($9,556.11) and Woollahra ($7,889.31) led. Parramatta ($1,315.82), Cumberland ($477.06) and Mid-Western Regional ($228.00) were lowest. The query joins these groups to income, household size, mortgage, age and population data. |
| B · How did median age relate to estimated revenue? | Pearson’s r was +0.7454 across 21 reported matches. This association does not establish causation. |
| C · Which listing types accounted for the most estimated stays in the five highest-earning neighbourhoods? | Entire apartments for four guests led in Hunters Hill and Northern Beaches. Two-guest apartments led in Mosman, Waverley and Woollahra. |
| D · How geographically concentrated were multi-listing hosts? | Of 3,747 hosts with mapped listings, 3,081 (82.23%) appeared in one LGA and 666 (17.77%) in multiple LGAs. |
| E · Could one listing cover the local median mortgage? | Estimated annual gross revenue reached the benchmark for 173 of 335 hosts in Mosman (51.64%), 26 of 53 in Hunters Hill (49.06%) and 1,884 of 4,030 in Waverley (46.75%). |

**Reading the estimates.** Active listings have `has_availability = true`. The revised queries use `30 − availability_30` for active observations with availability from 0 to 30. Missing or invalid availability leaves estimated nights and revenue unknown. Blocked dates can still look like bookings. The mortgage benchmark is 12 times the 2016 median monthly repayment. Expenses and individual loan terms are outside the analysis. The original Question A figures used host residence. The revised query groups by property LGA.

### Revised results for May 2020 through April 2021

The local replay retained 406,193 of 412,122 rows. It excluded 4,780 month mismatches and 1,149 rows missing both host name and host start date. All retained property locations resolved. Host locations remained missing for 149,373 listing-months, ambiguous for 1,067 and unmapped for 4,323. Estimated gross revenue was AUD 1,852,621,749.90, or AUD 1,814,735,890.90 excluding 119 flagged active observations.

| Question | Revised result |
|---|---|
| A | Mosman led at AUD 9,369.53 per active listing per month. Fairfield was lowest at AUD 1,300.04. |
| B | The correlation between median age and revenue was 0.6576 across 29 pairs. |
| C | The same five winning apartment groups shown above now cover all 12 months. |
| D | Of 5,090 multi-listing hosts, 3,906 operated in one LGA and 1,184 in several. |
| E | Northern Beaches led with 2,365 of 4,210 eligible hosts covering the benchmark (56.18%). |

## Local setup

Use Python 3.12.13 and uv. Separate environments isolate Airflow, dbt and test dependencies. The lock files were resolved on macOS arm64. For a different platform, regenerate the relevant lock from its direct pins with `uv pip compile requirements/airflow.txt --python-version 3.12 -o requirements/airflow.lock`, substituting the environment name. In managed Composer or dbt Cloud environments, use the platform's supported runtime and check compatibility before changing packages.

```bash
for name in airflow dbt test
do
  uv venv ".venv-$name" --python 3.12.13
  uv pip sync --python ".venv-$name/bin/python" "requirements/$name.lock"
  uv pip check --python ".venv-$name/bin/python"
done
.venv-test/bin/python -m unittest discover -s tests -v
AIRFLOW_HOME="$PWD/.airflow" .venv-airflow/bin/python -c 'from dag_airbnb_bronze_loader import dag; dag.validate(); print(dag.task_ids)'
```

For a local worker, copy `config/airflow.env.example` to an ignored `.env` file, edit the values and export them before launching Airflow. For local dbt, copy [the example profile](config/profiles.example.yml) to a dedicated directory outside the checkout as `profiles.yml`. Set `DBT_PROFILES_DIR` to that directory and supply `DBT_HOST`, `DBT_USER` and `DBT_ENV_SECRET_PASSWORD` through your environment. The profile defaults to database `airbnb_dw`, port 5432 and required TLS. Set `DBT_DATABASE` to override the database name. Bronze sources follow the active target. Use the same database in the Airflow connection. Use a dedicated database because the schema macro writes directly to the named schemas.

```bash
.venv-dbt/bin/dbt parse --project-dir dbt_cloud
.venv-dbt/bin/dbt debug --project-dir dbt_cloud
```

Parsing checks project configuration. Debugging requires a live connection. Run builds only after the Bronze inputs are available.

## Run the project

1. Prepare an empty PostgreSQL database named `airbnb_dw` with a compatible dbt PostgreSQL adapter. Run [part_1.sql](part_1.sql) once. **It drops and recreates the five Bronze tables.**
2. Supply the following files in a Google Cloud Storage bucket. The counts are checkpoints from the report's initial load.

| Object path | Initial rows |
| --- | ---: |
| `data/raw/listings/05_2020.csv` | 37,562 |
| `data/raw/Census_LGA/2016Census_G01_NSW_LGA.csv` | 132 |
| `data/raw/Census_LGA/2016Census_G02_NSW_LGA.csv` | 132 |
| `data/raw/NSW_LGA/NSW_LGA_CODE.csv` | 129 |
| `data/raw/NSW_LGA/NSW_LGA_SUBURB.csv` | 4,470 |

3. Set the worker environment using [the Airflow example](config/airflow.env.example). Supply `AIRBNB_GCS_BUCKET` as a bare bucket name and deploy the DAG to Composer. The prefix defaults to `data/raw`. Set `AIRBNB_GCP_CONN_ID` and `AIRBNB_POSTGRES_CONN_ID` to the names of existing Airflow connections. Keep credentials in the connection backend. Each download and its cleaned copy share a temporary directory removed on success or exception.
4. Configure dbt Cloud with [dbt_cloud](dbt_cloud) as the project directory and a connection to the same database. For local dbt, configure the `airbnb_postgres` profile outside this repository.
5. Trigger `airbnb_bronze_loader` with `{"listings_file":"05_2020.csv"}`. Check all tasks, then run `dbt build` in the dbt project. Repeat for each month in order through `04_2021.csv`, running dbt after each file. The DAG does not launch dbt.
6. Check coverage before running [the analysis](part_4.sql).

## Validation

```sql
SELECT month_start, COUNT(*) AS listing_month_rows,
       COUNT(DISTINCT listing_id) AS listings
FROM gold.fact_listings_monthly
GROUP BY month_start
ORDER BY month_start;
```

Expect 12 rows spanning May 2020 to April 2021. The [mapping tests](dbt_cloud/models/silver/lga_mapping_tests.yml) check required fields, unique codes, relationships and unique LGA–suburb pairs.

### Limits to check before reusing the pipeline

- **Sequence.** Start with May 2020. The DAG accepts the earliest missing month or a replay of a preceding month. The filename determines the batch. Bronze keeps every observation in a mixed-month file alongside `source_file` and `source_month`. Silver flags `source_month_mismatch` and excludes those rows from the reporting models. Check `silver.listing_rejections` by source file before accepting results. A malformed header, unparseable date or file with no usable observations for its own month fails before publication. Runs are serialised and the publication transaction locks the listings table against concurrent writes.
- **Replay and correction.** Identical CSV rows in any order are a no-op. For a changed file, verify that it contains the entire intended month and retain the previous source object for recovery. Trigger with `{"listings_file":"06_2020.csv","replace_month":true}` to replace June atomically. Omitted rows will be removed. Run dbt after publication. Avoid editing Bronze in place because correction detection uses its ingestion timestamps.
- **Rebuild.** [Silver](dbt_cloud/models/silver/airbnb_listings_clean.sql) replaces the earliest pending month per incremental build using delete+insert. A changed batch timestamp or observation count triggers reprocessing. Repeat builds for a backlog. Initial builds and full refreshes include every available eligible month. Snapshot audit history cannot reconstruct same-date corrections, so reporting dimensions derive from Silver.
- **Mapping coverage.** Review unresolved shares by month and confirm the source meaning of each neighbourhood field before interpreting rankings. Equal names alone cannot prove a geographic match.

### Data quality and interpretation

- Inspect `silver.listing_rejections` by scrape date and rejection reason. It reflects current Bronze contents, so retain source objects separately for historical audit. Missing host name or start date, invalid entity IDs and blank scrape dates exclude a row. A dbt warning surfaces rejections. An entirely unusable month fails the batch test. Use `dbt build` to enforce tests.
- Guarded numeric parsing accepts bounded nonnegative values. Invalid optional values become NULL. Inspect `silver.listing_validation` to compare raw price and availability with their parsed values. A zero availability value is valid. Estimated nights and revenue averages exclude unknown inputs. A partial sum may understate revenue, so Question E excludes hosts missing any active observation's price or estimated nights.
- Both monthly change views require consecutive calendar months and a nonzero baseline. Question B uses one complete neighbourhood pair and excludes conflicting Census ages. Question C ranks configurations with observed active stays, including zero nights. Question D reports fully mapped, partially mapped and unmapped portfolios separately. Only fully mapped hosts enter the percentages.
- After upgrading, rebuild Silver and downstream models from verified Bronze history with `dbt build --full-refresh` in an isolated environment. Previously processed batches may otherwise retain the earlier parsing rules. Recalculate business results after checking the new tests.

### Regression checks

Run `.venv-test/bin/python -m unittest discover -s tests -v` from the repository root for synthetic SQLite checks using adapted model SQL and mocked ingestion checks. These cover version changes, latest snapshot inputs, ambiguous and missing places, revenue preservation and portfolio eligibility. Run `dbt build` in the configured PostgreSQL environment for native execution and [integrity tests](dbt_cloud/tests). The portable checks do not execute Airflow, native PostgreSQL COPY, dbt materialisations or the snapshot engine.
