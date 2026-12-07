# Transportation Analytics Lakehouse Pipeline

A Databricks lakehouse for cab-trip data from 10 Indian cities. Raw CSV files land in S3 and go through a **bronze → silver → gold** medallion pipeline built with **Lakeflow Declarative Pipelines**. The result is a clean, validated trips fact that analysts can query by city, date, passenger type and rating, from dashboards or in plain English with Genie.

![Architecture](architecture.png)

## The problem

A cab company (Goodcabs in this dataset) runs in 10 tier-2 cities. Every trip is written to the operational database that serves the booking app. That database is built to take bookings, not to answer business questions, so a question like *"How do fares and ratings in Jaipur compare on weekends vs weekdays this quarter?"* runs into these problems:

- **No analytics copy.** Analysts would have to query production, or work from one-off exports.
- **Raw files are messy.** Trip exports are CSVs with awkward column names such as `distance_travelled(km)` and inferred types, and ratings aren't checked when the data comes in.
- **The data keeps growing.** New trip files arrive all the time. Reprocessing the full history on every run gets slower and more expensive each day.
- **Corrections create duplicates.** If a trip is re-exported with a fixed fare, a plain append counts it twice.
- **No shared calendar.** Weekend, quarter and holiday logic gets rewritten in every report, and it doesn't always match.
- **Each city manager needs their own view** of the data, without filtering the full table every time.

## The solution at a glance

The pipeline copies trip and city files from the source system into S3 (in this project that step is simulated by uploading files to S3). From there, a declarative Databricks pipeline:

1. **Bronze:** loads new trip files incrementally with Auto Loader and keeps the raw data plus lineage columns.
2. **Silver:** renames columns to business names, checks ratings and dates with data-quality expectations, and upserts trips by `trip_id` with Auto CDC so a reloaded trip replaces the old row instead of duplicating it. It also builds a generated calendar dimension.
3. **Gold:** joins trips, cities and calendar into one analytics-ready `fact_trips` view, plus one view per city.

Everything is governed in **Unity Catalog** (`transportation.bronze | silver | gold`), and the gold layer feeds dashboards and **Genie**.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Source system (simulated)"]
        APP[Trip app + relational DB] -.->|data pull, simulated by file upload| S3[(S3<br/>goodcabs/data-store)]
    end

    subgraph Pipeline["Databricks: Lakeflow Declarative Pipeline (Unity Catalog: transportation)"]
        S3 -->|trips/*.csv<br/>Auto Loader stream| BT[bronze.trips<br/>streaming table]
        S3 -->|city/*.csv<br/>batch read| BC[bronze.city<br/>materialized view]

        BT --> STG[trips_silver_staging<br/>view + expectations]
        STG -->|Auto CDC<br/>SCD Type 1 on id| ST[silver.trips<br/>streaming table]
        BC --> SC[silver.city]
        CFG[[pipeline config<br/>start_date / end_date]] --> CAL[silver.calendar<br/>generated]
    end

    subgraph Gold["Gold (views)"]
        ST --> FT[gold.fact_trips]
        SC --> FT
        CAL --> FT
        FT --> CV[gold.fact_trips_&lt;city&gt;<br/>10 city views]
    end

    FT --> BI[Dashboards / Genie]
    CV --> BI
```

| Layer | Object | Type | What it holds |
|---|---|---|---|
| Bronze | `transportation.bronze.trips` | Streaming table | Raw trip rows exactly as loaded, plus `file_name` and `ingest_datetime` |
| Bronze | `transportation.bronze.city` | Materialized view | Raw city reference data, plus source file and load time |
| Silver | `transportation.silver.trips` | Streaming table (Auto CDC, SCD1) | One current row per trip, business column names, quality-checked |
| Silver | `transportation.silver.city` | Materialized view | `city_id` → `city_name` |
| Silver | `transportation.silver.calendar` | Materialized view | One row per date with `date_key`, week, month, quarter, weekend and holiday flags |
| Gold | `transportation.gold.fact_trips` | View | Trips joined to city and calendar: the main table for analysis |
| Gold | `transportation.gold.fact_trips_<city>` | View (×10) | `fact_trips` filtered to one city |

## How it's implemented

### Setup: [`project_setup.ipynb`](project_setup.ipynb)
Creates the `transportation` catalog and the `bronze`, `silver` and `gold` schemas. The catalog name is a notebook widget, so the same setup works for a dev catalog.

### Bronze: [`bronze/trips.py`](bronze/trips.py), [`bronze/city.py`](bronze/city.py)
- **Trips** are read as a stream with **Auto Loader** (`cloudFiles`) from `s3://goodcabs/data-store/trips`. Each run picks up only files it hasn't seen before.
  - `cloudFiles.inferColumnTypes` gives typed columns rather than all strings.
  - `cloudFiles.schemaEvolutionMode = rescue` puts unexpected columns in `_rescued_data` instead of failing the pipeline.
  - `cloudFiles.maxFilesPerTrigger = 100` limits how much each micro-batch processes.
  - The column `distance_travelled(km)` (a name Delta rejects) is renamed to `distance_travelled_km`.
- **City** is small reference data, so it's a batch-read **materialized view**, read in `PERMISSIVE` mode with a `_corrupt_record` column.
- Both tables add **lineage columns**: `file_name` (from `_metadata.file_path`) and `ingest_datetime`.

### Silver: [`silver/trips.py`](silver/trips.py), [`silver/city.py`](silver/city.py), [`silver/calendar.py`](silver/calendar.py)
- **Trips staging view** renames columns to business names (`trip_id → id`, `date → business_date`, `fare_amount → sales_amt`, `distance_travelled_km → distance_kms`, `passenger_type → passenger_category`) and casts the date.
- **Data-quality expectations** on the staging view:

  | Rule | Condition |
  |---|---|
  | `valid_date` | `year(business_date) >= 2020` |
  | `valid_driver_rating` | `driver_rating BETWEEN 1 AND 10` |
  | `valid_passenger_rating` | `passenger_rating BETWEEN 1 AND 10` |

  These use `@dp.expect`, so failing rows are **kept and counted**. The pass/fail numbers appear in the pipeline UI and event log.
- **Auto CDC** (`create_auto_cdc_flow`) merges the staging view into `silver.trips`, keyed on `id`, as **SCD Type 1**. When a trip arrives again, its row is updated in place rather than appended.
- **Calendar** is generated, not loaded. It explodes a date sequence between the `start_date` and `end_date` pipeline settings, then adds `date_key` (`yyyyMMdd` as an int), day/week/month/quarter attributes, `is_weekday` / `is_weekend`, and flags for Republic Day, Independence Day and Gandhi Jayanti.

### Gold: [`gold/`](gold/)
- [`trips_gold.sql`](gold/trips_gold.sql) builds `gold.fact_trips`, which joins `silver.trips` to `silver.city` on `city_id` and to `silver.calendar` on `business_date`.
- One view per city filters `fact_trips` on `city_id`:

  | City | `city_id` | View file |
  |---|---|---|
  | Chandigarh | CH01 | [`trips_chandigarh.sql`](gold/trips_chandigarh.sql) |
  | Coimbatore | TN01 | [`trips_coimbatore.sql`](gold/trips_coimbatore.sql) |
  | Indore | MP01 | [`trips_indore.sql`](gold/trips_indore.sql) |
  | Jaipur | RJ01 | [`trips_jaipur.sql`](gold/trips_jaipur.sql) |
  | Kochi | KL01 | [`trips_kochi.sql`](gold/trips_kochi.sql) |
  | Lucknow | UP01 | [`trips_lucknow.sql`](gold/trips_lucknow.sql) |
  | Mysore | KA01 | [`trips_mysore.sql`](gold/trips_mysore.sql) |
  | Surat | GJ01 | [`trips_surat.sql`](gold/trips_surat.sql) |
  | Vadodara | GJ02 | [`trips_vadodara.sql`](gold/trips_vadodara.sql) |
  | Visakhapatnam | AP01 | [`trips_visakhapatnam.sql`](gold/trips_visakhapatnam.sql) |

## Design decisions and trade-offs

- **Streaming for trips, batch for cities.** Trips grow without limit, so Auto Loader processes only new files and keeps track of what it has loaded. The city list is about ten rows, so reading it in full on every run is simpler than tracking changes.
- **Rescue, don't fail, on schema drift.** If the source adds a column, the pipeline keeps running and the extra data is kept in `_rescued_data` for review. The trade-off is that someone has to check that column; nothing breaks loudly.
- **Upsert, not append, in silver.** Auto CDC with `keys=["id"]` makes the pipeline **idempotent**: reloading a file or receiving a corrected trip doesn't double-count fares in gold.
- **Warn-only expectations.** Bad ratings are recorded, not dropped, so fare and distance totals stay complete while the quality issues stay visible. Switching a rule to `@dp.expect_or_drop` or `@dp.expect_or_fail` is a one-word change if the business wants stricter handling.
- **Lineage on every row.** `file_name`, `bronze_ingest_timestamp` and `silver_processed_timestamp` let you trace any gold row back to the S3 file it came from.
- **Generated calendar dimension.** One shared definition of weekend, quarter and holiday means every report uses the same logic, and the date range is set in configuration, not code.
- **Gold as views.** Views are always in sync with silver and use no extra storage. The trade-off is that the joins run at query time; if dashboards slow down, `fact_trips` can be turned into a materialized view.
- **Per-city views** give each city team a ready-made object that can be granted separately in Unity Catalog.
- **Delta table properties on every table:** Change Data Feed (so downstream consumers can read changes incrementally), plus `optimizeWrite` and `autoCompact` to avoid the small-file problem that streaming ingestion creates.

## Results

> **TODO (Darpan):** add 1–2 dashboard or Genie screenshots and a few real numbers from your run, e.g. rows per layer, number of files ingested, expectation pass rates from the pipeline event log, and pipeline run time.

## Running it

1. **Databricks workspace with Unity Catalog**, plus an external location (or storage credential) for the S3 bucket. To use your own bucket, change `SOURCE_PATH` in `bronze/trips.py` and `bronze/city.py`.
2. **Upload the data**: city CSVs to `<bucket>/data-store/city/` and trip CSVs to `<bucket>/data-store/trips/`.
3. **Run [`project_setup.ipynb`](project_setup.ipynb)** to create the catalog and schemas.
4. **Create a Lakeflow Declarative Pipeline (ETL pipeline)** with `bronze/` and `silver/` as source folders. Add these keys under **Configuration**:
   ```
   start_date = 2024-01-01   # example: first date the calendar should cover
   end_date   = 2024-12-31   # example: last date
   ```
5. **Run the pipeline.** To see incremental loading, upload another trips file to S3 and run it again: only the new file is processed.
6. **Create the gold views** by running `gold/trips_gold.sql` first, then the city files, in the SQL editor.
7. Build a dashboard or a Genie space on `transportation.gold.fact_trips`.

## Project layout

```
project_setup.ipynb       creates the catalog and bronze/silver/gold schemas
bronze/trips.py           Auto Loader streaming ingest of trip CSVs from S3
bronze/city.py            batch ingest of city CSVs
silver/trips.py           staging view + expectations + Auto CDC (SCD1) into silver.trips
silver/city.py            cleaned city dimension
silver/calendar.py        generated calendar dimension with holiday flags
gold/trips_gold.sql       fact_trips view (trips + city + calendar)
gold/trips_<city>.sql     one filtered view per city (10)
architecture.png          architecture diagram
```

## Next steps

- Add floating festival holidays (Diwali, Holi, Eid) to the calendar; only the three fixed-date national holidays are there now.
- Sequence Auto CDC by a source update timestamp instead of processing time, so out-of-order files can't overwrite newer data.
- Replace the 10 hand-written city views with Unity Catalog row filters, or generate them from `silver.city`.
- Add pipeline tests and deploy with Databricks Asset Bundles plus CI.
