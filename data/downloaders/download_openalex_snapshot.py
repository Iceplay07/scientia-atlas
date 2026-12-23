"""Read selected source columns from public OpenAlex snapshot shards in S3."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
from urllib.request import urlopen

import pyarrow.fs as fs
import pyarrow.parquet as pq

from data import DATA_DIR
from data.downloaders.download_openaire import russian
from data.preparation.prepare import restore_abstract


MANIFEST = "https://openalex.s3.amazonaws.com/data/parquet/works/manifest.json"
COLUMNS = ["id", "doi", "title", "language", "type", "publication_year", "abstract_inverted_index"]


def fetch_shard(key, directory, filesystem):
    partition = Path(key).parent.name
    name = f"{partition}_{Path(key).stem}.jsonl"
    destination = directory / name
    counts = Counter()
    if destination.exists():
        with destination.open(encoding="utf-8") as file:
            for line in file:
                counts[json.loads(line)["publication_year"]] += 1
        return key, {"accepted": dict(counts), "reused": True}

    source = pq.ParquetFile(key, filesystem=filesystem)
    with tempfile.TemporaryDirectory(dir=directory) as stage:
        output = Path(stage) / name
        with output.open("w", encoding="utf-8") as file:
            for batch in source.iter_batches(batch_size=8192, columns=COLUMNS):
                for row in batch.to_pylist():
                    year = row["publication_year"]
                    if row["language"] != "ru" or row["type"] != "article" or year not in (2024, 2025, 2026):
                        continue
                    if not row["title"] or not row["abstract_inverted_index"] or not russian(row["title"]):
                        continue
                    abstract = restore_abstract(json.loads(row["abstract_inverted_index"]))
                    if not russian(abstract):
                        continue
                    normalized = {
                        "paper_id": row["id"], "title": row["title"], "abstract": abstract,
                        "publication_year": year, "language": "ru", "source": "openalex_snapshot",
                        "doi": row["doi"], "source_url": row["id"],
                    }
                    file.write(json.dumps(normalized, ensure_ascii=False) + "\n")
                    counts[year] += 1
        output.replace(destination)
    return key, {"scanned": source.metadata.num_rows, "accepted": dict(counts)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--partition-date", default="2026-10-14")
    parser.add_argument("--shards", type=int, default=8)
    args = parser.parse_args()
    if args.shards < 1:
        parser.error("--shards должен быть положительным")

    directory = args.data_dir / "raw" / "recent" / "openalex_snapshot"
    directory.mkdir(parents=True, exist_ok=True)
    with urlopen(MANIFEST, timeout=30) as response:
        manifest = json.load(response)
    entries = manifest.get("entries") or manifest["files"]
    keys = sorted(entry["url"].removeprefix("s3://") for entry in entries
                  if f"/updated_date={args.partition_date}/" in entry["url"])
    if not keys:
        raise ValueError(f"В снимке нет раздела {args.partition_date}")
    n = min(args.shards, len(keys))
    selected = [keys[(i * len(keys)) // n] for i in range(n)]
    filesystem = fs.S3FileSystem(anonymous=True, region="us-east-1")
    results = {}
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = {executor.submit(fetch_shard, key, directory, filesystem): key for key in selected}
        for future, key in futures.items():
            try:
                _, stats = future.result()
            except (OSError, ValueError, TypeError) as error:
                stats = {"error": str(error)}
            results[key] = stats
            print(Path(key).name, stats, flush=True)
    report = {"partition_date": args.partition_date, "available_shards": len(keys), "results": results}
    (directory / "download.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    main()
