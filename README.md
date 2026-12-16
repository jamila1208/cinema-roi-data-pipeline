# Global Cinema & Box Office ROI Data Pipeline

An end-to-end cloud data engineering pipeline built on **Databricks Free Edition** using **PySpark**, **Delta Lake**, **Unity Catalog**, **Lakeflow Jobs**, and **Databricks SQL**.

## Analytical Goal
**How do films from different world regions—and Non-English vs. English cinema—compare in box office Return on Investment (ROI) and audience ratings?**

$$\text{ROI} = \frac{\text{Revenue} - \text{Budget}}{\text{Budget}}$$

---

## Data Sources

| Source | Format | Ingestion Method | Key Fields Used | Update Frequency |
| :--- | :--- | :--- | :--- | :--- |
| **TMDB 5000 Movies** (Kaggle / public mirror) | CSV (with nested JSON strings) | HTTP download into Raw Volume | `id`, `title`, `original_language`, `release_date`, `budget`, `revenue`, `vote_average`, `vote_count`, `production_countries` | Static historical snapshot (1916–2016) |
| **World Bank Countries API** (`api.worldbank.org/v2/country`) | Nested JSON REST API | Live REST API call into Raw Volume | `iso2Code`, `name`, `region.value`, `incomeLevel.value` | Periodic reference updates (annual/as needed) |

* **Join Strategy:** Movies are enriched with World Bank country metadata using the 2-letter ISO country code (`primary_country = iso2_code`). For multi-country co-productions, the first listed country in `production_countries` is taken as `primary_country` to preserve one row per movie and prevent double-counting box office revenue. Overseas territory code `GP` (Guadeloupe) is mapped to `FR` to align with World Bank country groupings.
* **Data Limitations:** The TMDB 5000 dataset covers releases up to 2016 and exhibits selection bias toward English-language releases and critically acclaimed international films. About 34% of raw rows lack valid financial or vote data and are isolated in a quarantine table rather than silently dropped.
* **Privacy Considerations:** Both datasets contain only public film catalog statistics and country-level macroeconomic classifications. No personal or personally identifiable information (PII) is ingested or stored.

---

## Architecture & Data Flow

```text
  TMDB 5000 Movies (CSV)           World Bank Countries (REST JSON API)
            │                                       │
            └───────────────┬───────────────────────┘
                            ▼
                 [Task 1: 01_ingest.py]
            Immutable download + fail-fast check
                            │
                            ▼
        RAW LAYER (Unity Catalog Volume: workspace.cinema_project.raw)
        ├── movies/tmdb_5000_movies.csv
        └── countries/world_bank_countries.json
                            │
                            ▼
              [Task 2: 02_stage_and_test.py]
      Unit tests (transforms.py) + PySpark parsing/cleaning
                            │
           ┌────────────────┼────────────────┐
           ▼                ▼                ▼
    STAGED LAYER (Delta Tables in workspace.cinema_project)
    ├── movies_staged (3,166 valid)
    ├── movies_rejected (1,637 quarantined with reject_reason)
    └── countries_staged (217 real countries, deduplicated)
                            │
                            ▼
            [Task 3: 03_curate_and_publish.py]
       PySpark join + ROI/KPIs + Quality Gate + UC Docs
                            │
                            ▼
    CURATED LAYER / DATA PRODUCT (Delta Tables)
    ├── movies_curated (3,166 enriched films)
    └── region_cinema_kpis (14 region x language groups)
                            │
                            ▼
          Databricks SQL Editor (Serverless SQL Warehouse)
```

---

## Main Technologies & Services
* **Storage:** Unity Catalog Volumes (Raw layer) and Managed Delta Lake Tables (Staged & Curated layers).
* **Processing:** PySpark on Databricks Serverless Compute, modularized into `src/transforms.py`.
* **Testing & Quality:** `pyspark.testing.assertDataFrameEqual` unit tests, named quarantine rules, hard quality gate (`raise ValueError`), and soft outlier warnings.
* **Orchestration:** Databricks Lakeflow Job (`cinema_roi_pipeline`) with task dependencies and retry policy on ingestion.
* **SQL Access:** Databricks SQL Editor connected to Serverless Starter Warehouse.

---

## Configuration & Running the Pipeline

### Prerequisites & Configuration Variables
* A **Databricks Free Edition** workspace (no external cloud credentials, API keys, or secrets are required—both data sources are open and unauthenticated).
* Key paths/identifiers configured inside the notebooks:
  * Schema: `workspace.cinema_project`
  * Raw Volume: `/Volumes/workspace/cinema_project/raw`
  * Source URLs: defined in `SOURCES` inside `notebooks/01_ingest.py`

### Setup Steps
1. In your Databricks Workspace, create a folder named `cinema_project`.
2. Add `src/transforms.py` as `transforms.py` in `cinema_project`, and import the three notebooks (`01_ingest`, `02_stage_and_test`, `03_curate_and_publish`) into the same folder (all configured with **Python** and **Serverless** compute).
3. Create a Lakeflow Job named `cinema_roi_pipeline` with three Notebook tasks on Serverless compute:
   * `ingest` -> `cinema_project/01_ingest` (Retry policy: 1 retry, 30s delay)
   * `stage_and_test` -> `cinema_project/02_stage_and_test` (Depends on: `ingest`)
   * `curate_and_publish` -> `cinema_project/03_curate_and_publish` (Depends on: `stage_and_test`)

### Execution
* **One-click run:** Open **Jobs & Pipelines** -> `cinema_roi_pipeline` -> click **Run now**.
* **Query results:** Open **SQL Editor**, attach the **Serverless Starter Warehouse**, and run `sql/analytics_queries.sql`.
* **Repeatability:** Re-running the job skips already-landed raw files, replaces staged/quarantined movie records cleanly by `source_file` via Delta `replaceWhere`, and overwrites curated tables without duplicating records.

## Stopping or Deleting Cloud Resources
Databricks Free Edition uses **Serverless compute**, which automatically scales down and terminates after inactivity so no idle virtual machines accrue charges. To completely remove all project resources:
1. Delete the Lakeflow Job `cinema_roi_pipeline` under **Jobs & Pipelines**.
2. Run the following command in the **SQL Editor** to drop all volumes and Delta tables:
   ```sql
   DROP SCHEMA IF EXISTS workspace.cinema_project CASCADE;
   ```
3. Delete the `cinema_project` folder in **Workspace**.
