%load_ext autoreload
%autoreload 2

from transforms import aggregate_region_kpis, enrich_movies, quality_problems

movies_staged = spark.table("workspace.cinema_project.movies_staged")
countries_staged = spark.table("workspace.cinema_project.countries_staged")

# join both sources and calculate regional KPIs
movies_curated = enrich_movies(movies_staged, countries_staged)
region_kpis = aggregate_region_kpis(movies_curated)

# stop before publishing if any core rule fails
problems = quality_problems(movies_curated, region_kpis)
if problems:
    raise ValueError(f"QUALITY GATE FAILED: {'; '.join(problems)}")
print("QUALITY CHECK OK: all hard rules passed")

# warn on extreme ROI outliers without blocking
extreme_roi_count = movies_curated.filter("roi > 100").count()
if extreme_roi_count > 0:
    print(
        f"WARNING: {extreme_roi_count} movies have ROI > 100x "
        "(kept as real box-office outliers; use median_roi alongside avg_roi)"
    )

(
    movies_curated.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.cinema_project.movies_curated")
)
(
    region_kpis.write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.cinema_project.region_cinema_kpis")
)

print(
    f"PUBLISHED: {movies_curated.count():,} rows in workspace.cinema_project.movies_curated; "
    f"{region_kpis.count():,} groups in workspace.cinema_project.region_cinema_kpis"
)

# COMMAND ----------

# Document tables and key columns directly in Unity Catalog
spark.sql("""
    COMMENT ON TABLE workspace.cinema_project.movies_curated IS
    'Curated movie-level dataset combining TMDB 5000 Movies with World Bank country regions and income levels, including profit and ROI.'
""")
spark.sql("""
    COMMENT ON TABLE workspace.cinema_project.region_cinema_kpis IS
    'Analytical data product comparing English vs. Non-English cinema ROI, ratings, budgets, and revenue across World Bank regions.'
""")

column_comments = {
    "movies_curated": {
        "movie_id": "Unique TMDB movie identifier",
        "language_group": "English vs. Non-English based on original_language",
        "profit_usd": "Box office profit (revenue_usd - budget_usd)",
        "roi": "Return on Investment: (revenue_usd - budget_usd) / budget_usd",
        "region": "World Bank geographic region joined via primary_country ISO-2 code",
        "income_level": "World Bank country income classification",
    },
    "region_cinema_kpis": {
        "region": "World Bank geographic region",
        "language_group": "English vs. Non-English cinema",
        "avg_roi": "Mean Return on Investment (sensitive to viral low-budget hits)",
        "median_roi": "Median Return on Investment (typical film profitability)",
        "avg_rating": "Average TMDB audience rating (0-10 scale, >= 10 votes)",
    },
}

for table_name, cols in column_comments.items():
    for col_name, desc in cols.items():
        safe_desc = desc.replace("'", "''")
        spark.sql(
            f"ALTER TABLE workspace.cinema_project.{table_name} "
            f"ALTER COLUMN {col_name} COMMENT '{safe_desc}'"
        )

print("DOCUMENTATION OK: Unity Catalog table and column comments updated")
display(spark.table("workspace.cinema_project.region_cinema_kpis"))
