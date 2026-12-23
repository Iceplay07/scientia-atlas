"""Merge available Russian supplements into the ML corpus without adding duplicates."""

import argparse
from collections import Counter, defaultdict
from difflib import SequenceMatcher
import json
import os
from pathlib import Path
import tempfile

import pyarrow.parquet as pq

from data import DATA_DIR
from data.ml_filter.filter_ml import normalize
from data.preparation.prepare import PAPER_SCHEMA, write_corpus, write_json
from data.preparation.prepare_cs_recent import parquet_records
from data.preparation.prepare_ml_ru_recent import PaperIndex


SUPPLEMENTS = (
    "papers_ml_ru_2024_2026_added.parquet",
    "papers_ml_ru_2020_2023_added.parquet",
)


def same_work(abstract, doi, candidates):
    normalized = normalize(abstract)
    if len(normalized) < 100:
        return False
    for existing_doi, existing_abstract in candidates:
        if doi and existing_doi and doi != existing_doi:
            continue
        comparison = SequenceMatcher(
            None, normalized, normalize(existing_abstract), autojunk=False
        )
        if comparison.quick_ratio() >= 0.98 and comparison.ratio() >= 0.98:
            return True
    return False


def rows_for_merge(corpus, supplements, changes, removed):
    index = PaperIndex()
    abstracts = defaultdict(list)
    for row in parquet_records(corpus, PAPER_SCHEMA.names):
        key = index.key(row)
        _, doi, _, title, year = key
        reason = index.locate(key)
        index.add(key)
        if reason in {"id", "doi", "text"} or (
            reason == "title_year" and same_work(row["abstract"], doi, abstracts[title, year])
        ):
            removed[row["language"]] += 1
            continue
        if title:
            abstracts[title, year].append((doi, row["abstract"]))
        yield row
    for path in supplements:
        change = changes[path.name]
        for row in parquet_records(path, PAPER_SCHEMA.names):
            change["read"] += 1
            key = index.key(row)
            reason = index.locate(key)
            index.add(key)
            if reason:
                change[f"duplicate_{reason}"] += 1
                continue
            change["added"] += 1
            yield row


def merge_ml_corpus(processed):
    corpus = processed / "papers_ml.parquet"
    source = pq.ParquetFile(corpus)
    previous_rows = source.metadata.num_rows
    supplements = [processed / name for name in SUPPLEMENTS if (processed / name).is_file()]
    if not supplements:
        raise FileNotFoundError("Нет Parquet-файлов пополнений для ML-корпуса.")
    changes = {path.name: Counter() for path in supplements}
    removed = Counter()
    summary = processed / "ml_corpus_summary.json"
    with tempfile.TemporaryDirectory(dir=processed) as temporary:
        stage = Path(temporary)
        merged = stage / corpus.name
        stats, _ = write_corpus(rows_for_merge(corpus, supplements, changes, removed), merged)
        added = sum(change["added"] for change in changes.values())
        total = previous_rows + added - sum(removed.values())
        changed = added or removed
        if stats["counts"]["output"] != total:
            raise RuntimeError("Число записанных строк не совпало с числом уникальных записей при слиянии.")
        report = {
            "rows": total,
            "languages": stats["languages"],
            "bytes": stats["bytes"] if changed else corpus.stat().st_size,
            "previous_rows": previous_rows,
            "added_rows": added,
            "removed_existing_duplicates_by_language": dict(removed),
            "supplements": {name: dict(counts) for name, counts in changes.items()},
        }
        write_json(stage / summary.name, report)
        if changed:
            merged.replace(corpus)
        (stage / summary.name).replace(summary)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    print(json.dumps(merge_ml_corpus(args.data_dir / "processed"), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
