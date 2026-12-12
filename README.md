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
    F --> G["Monthly listing facts"]
    F --> H["Host and listing dimensions"]
    E --> I["Geographic dimensions and Census references"]
    G --> J["Gold views · listing area, property type and host area"]
    H --> J
    E --> J
    F --> J
    D --> J
    I --> J
    J --> K["Five business queries"]
    G --> K
    H --> K
    I --> K
```

The [Airflow DAG](dag_airbnb_bronze_loader.py) downloads CSV files to temporary storage and uses PostgreSQL COPY. Four reference loaders skip populated tables. The suburb loader trims the first two columns and discards incomplete pairs. The listings loader appends each submitted file. Airflow logs Bronze counts even if an upstream task fails, so check each task before starting dbt.

| Layer | What it produces |
| --- | --- |
| [Bronze](dbt_cloud/models/bronze/source.yml) | Five source declarations for tables created by [part_1.sql](part_1.sql) |
| [Silver](dbt_cloud/models/silver) | Six models that type and deduplicate listings, select Census fields, normalise geographic names and link suburbs to local government areas (LGAs) |
| [Snapshots](dbt_cloud/snapshots) | Timestamp-based Type 2 history for hosts and listings using scrape dates |
| [Gold](dbt_cloud/models/gold) | Four dimensions, two Census references and a fact table with one row per listing, host and month |
| [Data marts](dbt_cloud/models/gold/mart) | Three monthly views covering listing activity and prices, property mix and superhost rates, and revenue by host location |

The [host history helper](dbt_cloud/models/gold/helpers/scd_link_host_month.sql) matches host versions to monthly validity windows. The host mart independently matches snapshots by scrape month.

## Findings

These figures come from the original project report. The source CSVs and database are external, so the results have not been independently reproduced here. [part_4.sql](part_4.sql) contains all five queries in order.

| Question | Reported result |
| --- | --- |
| A · Which host LGAs had the highest and lowest average monthly revenue per active listing? | Bathurst Regional ($12,515.15), Northern Beaches ($9,556.11) and Woollahra ($7,889.31) led. Parramatta ($1,315.82), Cumberland ($477.06) and Mid-Western Regional ($228.00) were lowest. The query joins these groups to income, household size, mortgage, age and population data. |
| B · How did median age relate to estimated revenue? | Pearson’s r was +0.7454 across 21 reported matches. This association does not establish causation. |
| C · Which listing types accounted for the most estimated stays in the five highest-earning neighbourhoods? | Entire apartments for four guests led in Hunters Hill and Northern Beaches. Two-guest apartments led in Mosman, Waverley and Woollahra. |
| D · How geographically concentrated were multi-listing hosts? | Of 3,747 hosts with mapped listings, 3,081 (82.23%) appeared in one LGA and 666 (17.77%) in multiple LGAs. |
| E · Could one listing cover the local median mortgage? | Estimated annual gross revenue reached the benchmark for 173 of 335 hosts in Mosman (51.64%), 26 of 53 in Hunters Hill (49.06%) and 1,884 of 4,030 in Waverley (46.75%). |

**Reading the estimates.** Active listings have `has_availability = true`. The queries estimate occupied nights as `max(0, 30 − coalesce(availability_30, 0))` and multiply by nightly price. Blocked dates can look like bookings, and missing availability implies 30 occupied nights. The mortgage benchmark is 12 times the 2016 median monthly repayment. Expenses and individual loan terms are outside the analysis. Question A groups by host location, which can differ from the property's location.

## Run the project

1. Prepare an empty PostgreSQL database named `airbnb_dw` with MERGE support and a compatible dbt PostgreSQL adapter. Run [part_1.sql](part_1.sql) once. **It drops and recreates the five Bronze tables.**
2. Supply the following files in a Google Cloud Storage bucket. The counts are checkpoints from the report's initial load.

| Object path | Initial rows |
| --- | ---: |
| `data/raw/listings/05_2020.csv` | 37,562 |
| `data/raw/Census_LGA/2016Census_G01_NSW_LGA.csv` | 132 |
| `data/raw/Census_LGA/2016Census_G02_NSW_LGA.csv` | 132 |
| `data/raw/NSW_LGA/NSW_LGA_CODE.csv` | 129 |
| `data/raw/NSW_LGA/NSW_LGA_SUBURB.csv` | 4,470 |

3. Configure Airflow with the Google and PostgreSQL providers and connections `google_cloud_default` and `postgres_airbnb`. Replace `your-gcs-bucket-name` in the DAG with the bucket name and deploy the Python file to Composer.
4. Configure dbt Cloud with [dbt_cloud](dbt_cloud) as the project directory and a connection to the same database. For local dbt, configure the `airbnb_postgres` profile outside this repository.
5. Trigger `airbnb_bronze_loader` with `{"listings_file":"05_2020.csv"}`. Check all tasks, then run `dbt build` in the dbt project. Repeat for each month in order through `04_2021.csv`, running dbt after each file. The DAG does not launch dbt.
6. Check coverage before running [the analysis](part_4.sql).

## Validation

```sql
SELECT month_start, COUNT(*) AS listing_host_rows,
       COUNT(DISTINCT listing_id) AS listings
FROM gold.fact_listings_monthly
GROUP BY month_start
ORDER BY month_start;
```

Expect 12 rows spanning May 2020 to April 2021. The [mapping tests](dbt_cloud/models/silver/lga_mapping_tests.yml) check required fields, unique codes, relationships and unique LGA–suburb pairs.

### Limits to check before reusing the pipeline

- **Replay and backfill.** Bronze accepts duplicate uploads. [Silver](dbt_cloud/models/silver/airbnb_listings_clean.sql) processes one unseen month per build, choosing the largest eligible row count and breaking ties by latest month. A single full refresh cannot rebuild all months. Corrections to processed months need separate handling.
- **History.** Snapshot inputs can contain several months for one entity key. Check for overlapping versions and multiple current rows. Some historical analyses use current listing attributes, so later changes can affect earlier groupings.
- **Geography.** Suburbs can map to several LGAs. The host mart's LGA-name fallback can repeat a fact for each matching suburb. Check join counts and unmatched locations before interpreting totals. Question B counts joined rows, which may differ from distinct neighbourhoods with complete data.

Developed by Shreyash Narayane for Big Data Engineering at the University of Technology Sydney, Spring 2025.
