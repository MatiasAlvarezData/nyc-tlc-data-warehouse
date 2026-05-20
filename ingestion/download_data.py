import requests
import os
from pathlib import Path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

def download_file(url, dest_path):
    print(f"Downloading {url}...")
    r = requests.get(url, stream=True)
    r.raise_for_status()
    with open(dest_path, 'wb') as f:
        for chunk in r.iter_content(chunk_size=8192):
            f.write(chunk)
    print(f"  → Saved in {dest_path}")

def main():
    data_dir = Path("data/raw")
    data_dir.mkdir(parents=True, exist_ok=True)

    # Download 3 months of data
    months = [(2023, 1), (2023, 2), (2023, 3)]
    for year, month in months:
        fname = f"yellow_tripdata_{year}-{month:02d}.parquet"
        url   = f"{BASE_URL}/{fname}"
        dest  = data_dir / fname
        if not dest.exists():
            download_file(url, dest)
        else:
            print(f"  {fname} already exists, skipping...")

    # Zones table
    download_file(ZONE_URL, data_dir / "taxi_zone_lookup.csv")

if __name__ == "__main__":
    main()