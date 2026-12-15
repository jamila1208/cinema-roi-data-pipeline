"""Reusable PySpark transformations for the Global Cinema & Box Office ROI pipeline.

Every function takes DataFrames and returns a DataFrame (or a list of quality problems),
so each step can be unit-tested on small hand-made DataFrames before running on full data.
"""

from pyspark.sql import DataFrame, Window, functions as F

COUNTRIES_JSON_SCHEMA = "ARRAY<STRUCT<iso_3166_1: STRING, name: STRING>>"


def parse_and_flag_movies(movies_raw: DataFrame) -> DataFrame:
    """Parse types, extract the primary production country, and tag invalid rows with reject_reason.

    Valid rows have reject_reason = NULL. Invalid rows get the name of the first rule they break.
    """
    parsed = (
        movies_raw
        .withColumn("movie_id", F.expr("try_cast(id AS BIGINT)"))
        .withColumn("budget_usd", F.expr("try_cast(budget AS DOUBLE)"))
        .withColumn("revenue_usd", F.expr("try_cast(revenue AS DOUBLE)"))
        .withColumn("vote_average", F.expr("try_cast(vote_average AS DOUBLE)"))
        .withColumn("vote_count", F.expr("try_cast(vote_count AS INT)"))
        .withColumn("runtime_min", F.expr("try_cast(runtime AS DOUBLE)"))
        .withColumn("release_date", F.expr("try_cast(release_date AS DATE)"))
        .withColumn("countries_arr", F.from_json("production_countries", COUNTRIES_JSON_SCHEMA))
        .withColumn("raw_country", F.try_element_at("countries_arr", F.lit(1)).getField("iso_3166_1"))
        # Normalize overseas territories grouped under parent country in World Bank (GP = Guadeloupe -> FR)
        .withColumn(
            "primary_country",
            F.when(F.col("raw_country") == "GP", F.lit("FR")).otherwise(F.col("raw_country"))
        )
        .withColumn("original_language", F.lower(F.trim("original_language")))
    )

    reject_reason = (
        F.when(F.col("movie_id").isNull(), "missing movie_id")
        .when(F.col("budget_usd").isNull() | (F.col("budget_usd") < 1000), "missing or unrealistic budget")
        .when(F.col("revenue_usd").isNull() | (F.col("revenue_usd") <= 0), "missing or non-positive revenue")
        .when(F.col("release_date").isNull(), "missing release_date")
        .when(F.col("primary_country").isNull(), "missing production_country")
        .when(F.col("vote_count").isNull() | (F.col("vote_count") < 10), "fewer than 10 votes")
    )

    return parsed.select(
        "movie_id",
        "title",
        "original_language",
        "release_date",
        "budget_usd",
        "revenue_usd",
        "vote_average",
        "vote_count",
        "runtime_min",
        "primary_country",
        "source_file",
        reject_reason.alias("reject_reason"),
    )


def clean_countries(countries_raw: DataFrame) -> DataFrame:
    """Trim whitespace, drop World Bank 'Aggregates' groups, and guarantee one row per iso2_code."""
    cleaned = (
        countries_raw
        .select(
            F.upper(F.trim("iso2_code")).alias("iso2_code"),
            F.trim("country_name").alias("country_name"),
            F.trim("region").alias("region"),
            F.trim("income_level").alias("income_level"),
        )
        .filter(F.col("iso2_code").isNotNull() & (F.col("iso2_code") != ""))
        .filter(F.col("region").isNotNull() & (F.col("region") != "Aggregates"))
    )
    # Deterministic deduplication by iso2_code using a Window function
    by_code = Window.partitionBy("iso2_code").orderBy("country_name")
    return (
        cleaned
        .withColumn("rn", F.row_number().over(by_code))
        .filter("rn = 1")
        .drop("rn")
    )


def enrich_movies(movies_staged: DataFrame, countries_staged: DataFrame) -> DataFrame:
    """Join valid movies with World Bank country metadata and compute financial/analytical metrics."""
    return (
        movies_staged
        .join(
            countries_staged,
            movies_staged["primary_country"] == countries_staged["iso2_code"],
            how="left",
        )
        .select(
            "movie_id",
            "title",
            "original_language",
            F.when(F.col("original_language") == "en", "English")
             .otherwise("Non-English")
             .alias("language_group"),
            F.year("release_date").alias("release_year"),
            "release_date",
            "budget_usd",
            "revenue_usd",
            F.round(F.col("revenue_usd") - F.col("budget_usd"), 2).alias("profit_usd"),
            F.round((F.col("revenue_usd") - F.col("budget_usd")) / F.col("budget_usd"), 2).alias("roi"),
            "vote_average",
            "vote_count",
            "primary_country",
            "country_name",
            "region",
            "income_level",
        )
    )


def aggregate_region_kpis(movies_curated: DataFrame) -> DataFrame:
    """Aggregate curated movies into regional KPIs comparing English vs. Non-English cinema."""
    return (
        movies_curated
        .groupBy("region", "language_group")
        .agg(
            F.count("*").alias("movie_count"),
            F.round(F.avg("roi"), 2).alias("avg_roi"),
            F.round(F.median("roi"), 2).alias("median_roi"),
            F.round(F.avg("vote_average"), 2).alias("avg_rating"),
            F.round(F.avg("budget_usd") / 1e6, 2).alias("avg_budget_musd"),
            F.round(F.sum("revenue_usd") / 1e6, 2).alias("total_revenue_musd"),
        )
        .orderBy(F.desc("movie_count"))
    )


def quality_problems(movies_curated: DataFrame, region_kpis: DataFrame) -> list:
    """Hard quality gate run before publishing. An empty list means the data is safe to publish."""
    problems = []

    movie_rows = movies_curated.count()
    distinct_ids = movies_curated.select("movie_id").distinct().count()
    if movie_rows == 0:
        problems.append("movies_curated is empty")
    if movie_rows != distinct_ids:
        problems.append(f"duplicate movie_id rows: {movie_rows - distinct_ids}")

    unmatched_regions = movies_curated.filter("region IS NULL").count()
    if unmatched_regions > 0:
        problems.append(f"movies without matched World Bank region: {unmatched_regions}")

    invalid_finance = movies_curated.filter(
        "budget_usd IS NULL OR budget_usd < 1000 OR revenue_usd IS NULL OR revenue_usd <= 0"
    ).count()
    if invalid_finance > 0:
        problems.append(f"movies with invalid budget/revenue: {invalid_finance}")

    kpi_rows = region_kpis.count()
    distinct_kpi_keys = region_kpis.select("region", "language_group").distinct().count()
    if kpi_rows == 0:
        problems.append("region_cinema_kpis is empty")
    if kpi_rows != distinct_kpi_keys:
        problems.append(f"duplicate KPI groups: {kpi_rows - distinct_kpi_keys}")

    return problems
