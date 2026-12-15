-- Repeatability check
select
    count(*) as total_rows, 
    count(distinct movie_id) as unique_movies,
    count(distinct region) as regions_covered,
    min(release_year) as earliest_year,
    max(release_year) as latest_year
from workspace.cinema_project.movies_curated;

-- Delta Lake audit trail: 
select version, timestamp, operation
from (describe history workspace.cinema_project.movies_curated)
where operation in ('CREATE OR REPLACE TABLE AS SELECT', 'CREATE TABLE AS SELECT', 'WRITE')
order by version DESC;

-- Main analytical question: English vs. Non-English ROI & ratings by region
select
  region,
  language_group,
  movie_count,
  median_roi,
  avg_roi,
  avg_rating,
  avg_budget_musd,
  total_revenue_musd
from workspace.cinema_project.region_cinema_kpis
where movie_count >= 5
order by median_roi DESC;

-- Top 10 Non-English movies by ROI
select
  title,
  country_name,
  region,
  original_language,
  release_year,
  round(budget_usd / 1e6, 2) AS budget_musd,
  round(revenue_usd / 1e6, 2) AS revenue_musd,
  roi,
  vote_average
from workspace.cinema_project.movies_curated
where language_group = 'Non-English'
order by roi DESC
limit 10;
