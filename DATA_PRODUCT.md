# Data Product Documentation

This document describes the curated analytical datasets produced by the **Global Cinema & Box Office ROI** pipeline in Unity Catalog (`workspace.cinema_project`).

## 1. Curated Datasets

### `workspace.cinema_project.movies_curated`
Movie-level analytical table (3,166 rows, covering 1916–2016 across 7 World Bank regions) joining validated TMDB films with World Bank country metadata and computed financial metrics.

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `movie_id` | `BIGINT` | Unique TMDB movie identifier (primary key) |
| `title` | `STRING` | English release title of the film |
| `original_language` | `STRING` | Lowercase ISO 639-1 original language code (e.g., `en`, `ko`, `fr`) |
| `language_group` | `STRING` | Derived category: `English` (`en`) vs. `Non-English` |
| `release_year` | `INT` | Year extracted from `release_date` |
| `release_date` | `DATE` | Official theatrical release date |
| `budget_usd` | `DOUBLE` | Production budget in USD (`>= 1,000`) |
| `revenue_usd` | `DOUBLE` | Box office gross revenue in USD (`> 0`) |
| `profit_usd` | `DOUBLE` | Calculated box office profit (`revenue_usd - budget_usd`) |
| `roi` | `DOUBLE` | Return on Investment: `(revenue_usd - budget_usd) / budget_usd` |
| `vote_average` | `DOUBLE` | Average TMDB audience rating (0–10 scale) |
| `vote_count` | `INT` | Number of TMDB user ratings (`>= 10`) |
| `primary_country` | `STRING` | 2-letter ISO code of the primary production country |
| `country_name` | `STRING` | Official country name from World Bank |
| `region` | `STRING` | World Bank geographic region |
| `income_level` | `STRING` | World Bank country income group (e.g., `High income`) |

### `workspace.cinema_project.region_cinema_kpis`
Aggregated summary table (14 rows: 7 regions x 2 language groups) directly answering the analytical question.

| Column | Type | Meaning |
| :--- | :--- | :--- |
| `region` | `STRING` | World Bank geographic region |
| `language_group` | `STRING` | `English` vs. `Non-English` |
| `movie_count` | `BIGINT` | Number of valid films in the group |
| `avg_roi` | `DOUBLE` | Mean ROI (sensitive to viral low-budget outliers) |
| `median_roi` | `DOUBLE` | Median ROI (robust indicator of typical profitability) |
| `avg_rating` | `DOUBLE` | Average TMDB audience score |
| `avg_budget_musd` | `DOUBLE` | Average production budget in millions of USD |
| `total_revenue_musd` | `DOUBLE` | Combined box office revenue in millions of USD |

---

## 2. Intended Update Frequency
* **Current snapshot:** On-demand / manual execution via Lakeflow Job (since TMDB 5000 is a historical catalog).
* **Production cadence:** Monthly refresh (matching new theatrical releases and box office reporting), with annual refresh of World Bank country classifications.

---

## 3. Data Quality Checks & Reliability Controls
1. **Fail-Fast Ingestion Check (`01_ingest`):** Verifies every raw source folder contains non-empty files before downstream processing begins.
2. **Automated Unit Tests (`02_stage_and_test`):** Runs `assertDataFrameEqual` tests on `parse_and_flag_movies`, `clean_countries`, and `quality_problems` using synthetic edge cases before reading full datasets.
3. **Named Quarantine Rules (`movies_rejected`):** Instead of silently dropping invalid records, 1,637 rows are preserved in `workspace.cinema_project.movies_rejected` tagged with the first broken rule:
   * `missing or unrealistic budget` (`budget < $1,000` or null): 1,069 rows
   * `missing or non-positive revenue` (`revenue <= 0` or null): 518 rows
   * `fewer than 10 votes` (unreliable audience ratings): 35 rows
   * `missing production_country` (empty JSON array): 15 rows
4. **Reference Deduplication (`countries_staged`):** Trims whitespace, excludes 79 World Bank `Aggregates` rows, and guarantees unique `iso2_code` keys via a deterministic `row_number()` window function.
5. **Hard Quality Gate (`03_curate_and_publish`):** Blocks publishing with `ValueError` if curated tables are empty, contain duplicate keys (`movie_id` or `region + language_group`), contain invalid financial figures, or have any unmatched World Bank regions (`region IS NULL`).
6. **Soft Anomaly Warning:** Logs a visible warning for extreme box office outliers (`ROI > 100x`, 21 films) without discarding real data, guiding analysts to inspect `median_roi` alongside `avg_roi`.

---

## 4. Example SQL Queries

### Compare Regional ROI & Ratings (Groups with >= 5 Films)
```sql
SELECT
  region,
  language_group,
  movie_count,
  median_roi,
  avg_roi,
  avg_rating,
  avg_budget_musd,
  total_revenue_musd
FROM workspace.cinema_project.region_cinema_kpis
WHERE movie_count >= 5
ORDER BY median_roi DESC;
```

### Top 10 Non-English Films by ROI
```sql
SELECT
  title,
  country_name,
  region,
  original_language,
  release_year,
  ROUND(budget_usd / 1e6, 2) AS budget_musd,
  ROUND(revenue_usd / 1e6, 2) AS revenue_musd,
  roi,
  vote_average
FROM workspace.cinema_project.movies_curated
WHERE language_group = 'Non-English'
ORDER BY roi DESC
LIMIT 10;
```

### Inspect Quarantined Records by Reason
```sql
SELECT reject_reason, COUNT(*) AS rejected_movies
FROM workspace.cinema_project.movies_rejected
GROUP BY reject_reason
ORDER BY rejected_movies DESC;
```
