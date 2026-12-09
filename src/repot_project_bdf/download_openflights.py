import argparse
import pathlib
import urllib.request

BASE_URL = "https://raw.githubusercontent.com/jpatokal/openflights/master/data"
# OpenFlights publishes ".dat" files, stored locally with the ".data" extension
DATASETS = ["airports", "airlines", "routes"]


def download(output_dir="raw/data"):
    """Download the OpenFlights files and check the 1 MB - 5 MB constraint of the project."""
    directory = pathlib.Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    total = 0
    for name in DATASETS:
        path = directory / f"{name}.data"
        urllib.request.urlretrieve(f"{BASE_URL}/{name}.dat", path)
        size = path.stat().st_size
        lines = sum(1 for _ in path.open(encoding="utf-8"))
        print(f"{path.name}: {size} bytes, {lines} lines")
        total += size
    print(f"Total: {total} bytes")
    if not 1_000_000 <= total <= 5_000_000:
        raise SystemExit("ERROR: raw data must be between 1 MB and 5 MB")
    return total


def main():
    parser = argparse.ArgumentParser(prog="download-openflights", description="OpenFlights downloader")
    parser.add_argument(
        "-o", "--output-dir", help="Directory of the raw files.", default="raw/data"
    )
    args = parser.parse_args()
    download(args.output_dir)


if __name__ == "__main__":
    main()
