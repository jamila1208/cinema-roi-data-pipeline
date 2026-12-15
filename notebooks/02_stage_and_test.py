%load_ext autoreload
%autoreload 2

from pyspark.testing import assertDataFrameEqual
from transforms import clean_countries, parse_and_flag_movies, quality_problems


def test_parse_and_flag_movies():
    raw = spark.createDataFrame(
        [
            ("1", "Parasite", "ko", "2019-05-30", "11000000", "250000000", "8.5", "5000", "132",
             '[{"iso_3166_1": "KR", "name": "South Korea"}]', "test.csv"),
            ("2", "Island Film", "fr", "2015-01-10", "2000000", "5000000", "7.0", "50", "95",
             '[{"iso_3166_1": "GP", "name": "Guadeloupe"}]', "test.csv"),
            ("3", "Tiny Budget", "en", "2010-06-01", "500", "1000000", "6.0", "100", "100",
             '[{"iso_3166_1": "US", "name": "USA"}]', "test.csv"),
            ("4", "No Revenue", "en", "2010-06-01", "5000000", "0", "6.0", "100", "100",
             '[{"iso_3166_1": "US", "name": "USA"}]', "test.csv"),
            ("5", "Few Votes", "en", "2010-06-01", "5000000", "9000000", "9.5", "5", "100",
             '[{"iso_3166_1": "US", "name": "USA"}]', "test.csv"),
            ("6", "No Country", "en", "2010-06-01", "5000000", "9000000", "6.5", "100", "100",
             "[]", "test.csv"),
        ],
        "id STRING, title STRING, original_language STRING, release_date STRING, "
        "budget STRING, revenue STRING, vote_average STRING, vote_count STRING, "
        "runtime STRING, production_countries STRING, source_file STRING",
    )
    actual = parse_and_flag_movies(raw).select("movie_id", "primary_country", "reject_reason")
    expected = spark.createDataFrame(
        [
            (1, "KR", None),
            (2, "FR", None),  # GP normalized to FR
            (3, "US", "missing or unrealistic budget"),
            (4, "US", "missing or non-positive revenue"),
            (5, "US", "fewer than 10 votes"),
            (6, None, "missing production_country"),
        ],
        "movie_id BIGINT, primary_country STRING, reject_reason STRING",
    )
    assertDataFrameEqual(actual, expected)


def test_clean_countries():
    raw = spark.createDataFrame(
        [
            ("kr ", " Korea, Rep.", "East Asia & Pacific ", "High income "),
            ("1W", "World", "Aggregates", "Aggregates"),
            ("FR", "France", "Europe & Central Asia", "High income"),
            ("FR", "France (duplicate)", "Europe & Central Asia", "High income"),
        ],
        "iso2_code STRING, country_name STRING, region STRING, income_level STRING",
    )
    actual = clean_countries(raw)
    expected = spark.createDataFrame(
        [
            ("KR", "Korea, Rep.", "East Asia & Pacific", "High income"),
            ("FR", "France", "Europe & Central Asia", "High income"),
        ],
        "iso2_code STRING, country_name STRING, region STRING, income_level STRING",
    )
    assertDataFrameEqual(actual, expected)


def test_quality_problems_catches_errors():
    bad_movies = spark.createDataFrame(
        [
            (1, "East Asia & Pacific", 10000.0, 50000.0),
            (1, None, 10000.0, 50000.0),
            (2, "North America", 500.0, 50000.0),
        ],
        "movie_id BIGINT, region STRING, budget_usd DOUBLE, revenue_usd DOUBLE",
    )
    ok_kpis = spark.createDataFrame(
        [("East Asia & Pacific", "Non-English")],
        "region STRING, language_group STRING",
    )
    problems = quality_problems(bad_movies, ok_kpis)
    assert problems == [
        "duplicate movie_id rows: 1",
        "movies without matched World Bank region: 1",
        "movies with invalid budget/revenue: 1",
    ], problems


for test_fn in [test_parse_and_flag_movies, test_clean_countries, test_quality_problems_catches_errors]:
    test_fn()
    print(f"PASSED: {test_fn.__name__}")

# COMMAND ----------

from pyspark.sql import functions as F

RAW = "/Volumes/workspace/cinema_project/raw"
MOVIES_FILE = "tmdb_5000_movies.csv"

movies_raw = (
    spark.read
    .option("header", True)
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .csv(f"{RAW}/movies/{MOVIES_FILE}")
    .withColumn("source_file", F.col("_metadata.file_name"))
)

flagged = parse_and_flag_movies(movies_raw)
movies_staged = flagged.filter("reject_reason IS NULL").drop("reject_reason")
movies_rejected = flagged.filter("reject_reason IS NOT NULL")

(
    movies_staged.write.mode("overwrite")
    .option("replaceWhere", f"source_file = '{MOVIES_FILE}'")
    .saveAsTable("workspace.cinema_project.movies_staged")
)
(
    movies_rejected.write.mode("overwrite")
    .option("replaceWhere", f"source_file = '{MOVIES_FILE}'")
    .saveAsTable("workspace.cinema_project.movies_rejected")
)

print(
    f"STAGED MOVIES ({MOVIES_FILE}): "
    f"{movies_staged.count():,} kept, {movies_rejected.count():,} quarantined"
)
display(
    movies_rejected.groupBy("reject_reason").count().orderBy(F.desc("count"))
)

# COMMAND ----------

import json

with open(f"{RAW}/countries/world_bank_countries.json", "r", encoding="utf-8") as f:
    wb_payload = json.load(f)

wb_rows = [
    (
        c.get("iso2Code"),
        c.get("name"),
        c.get("region", {}).get("value"),
        c.get("incomeLevel", {}).get("value"),
    )
    for c in wb_payload[1]
]

countries_raw = spark.createDataFrame(
    wb_rows,
    "iso2_code STRING, country_name STRING, region STRING, income_level STRING",
)
countries_staged = clean_countries(countries_raw)

(
    countries_staged.write.mode("overwrite")
    .saveAsTable("workspace.cinema_project.countries_staged")
)

print(f"STAGED COUNTRIES: {countries_staged.count():,} real countries saved")
display(countries_staged.limit(5))
