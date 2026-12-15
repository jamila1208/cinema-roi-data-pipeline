import os
import urllib.request

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.cinema_project")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.cinema_project.raw")

RAW = "/Volumes/workspace/cinema_project/raw"

SOURCES = {
    "movies": {
        "url": "https://raw.githubusercontent.com/Arya920/Movie-Recommendation-System/main/tmdb_5000_movies.csv",
        "filename": "tmdb_5000_movies.csv",
    },
    "countries": {
        "url": "https://api.worldbank.org/v2/country?format=json&per_page=300",
        "filename": "world_bank_countries.json",
    },
}


def land_file(url: str, target_path: str) -> None:
    """Download a source file unchanged into the raw volume. Never overwrite an existing file."""
    if os.path.exists(target_path) and os.path.getsize(target_path) > 0:
        print(f"SKIPPED: {target_path} already landed ({os.path.getsize(target_path):,} bytes)")
        return

    os.makedirs(os.path.dirname(target_path), exist_ok=True)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=60) as response:
        body = response.read()

    with open(target_path, "wb") as f:
        f.write(body)
    print(f"LANDED: {target_path} ({len(body):,} bytes)")


for source_name, cfg in SOURCES.items():
    target = f"{RAW}/{source_name}/{cfg['filename']}"
    land_file(cfg["url"], target)


for source_name in SOURCES:
    folder = f"{RAW}/{source_name}"
    files = sorted(os.listdir(folder)) if os.path.isdir(folder) else []
    non_empty = [f for f in files if os.path.getsize(f"{folder}/{f}") > 0]
    if not non_empty:
        raise FileNotFoundError(f"INGESTION FAILED: no non-empty files found in {folder}")
    print(f"INPUT OK: {folder} -> {non_empty}")
