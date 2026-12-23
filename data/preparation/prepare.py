"""Prepare shared corpora and deterministic benchmark and forecast splits."""

import argparse
from collections import Counter, defaultdict
import hashlib
import html
from itertools import chain
import json
import os
from pathlib import Path
import re
import tempfile
import unicodedata

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from data import DATA_DIR


BATCH_SIZE = 4_096
CYRILLIC = re.compile(r"[А-Яа-яЁё]")
LATIN = re.compile(r"[A-Za-z]")
PAPER_SCHEMA = pa.schema([
    ("paper_id", pa.string()), ("title", pa.string()), ("abstract", pa.string()),
    ("publication_year", pa.int16()), ("language", pa.string()), ("source", pa.string()),
    ("doi", pa.string()), ("source_url", pa.string()),
])


def tidy(text):
    return " ".join(html.unescape(text or "").split())


def mostly_russian(text):
    return len(CYRILLIC.findall(text)) > len(LATIN.findall(text))


def restore_abstract(index):
    words = sorted((position, word) for word, positions in (index or {}).items() for position in positions)
    return tidy(" ".join(word for _, word in words))


def canonical_doi(doi):
    value = tidy(doi).casefold()
    return re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:\s*)", "", value)


def text_key(title, abstract):
    text = unicodedata.normalize("NFKC", f"{title}\n{abstract}").casefold().replace("ё", "е")
    return hashlib.sha256(text.encode()).digest()


def ruscibench_records(raw):
    source = pq.ParquetFile(raw / "ruscibench_ru.parquet")
    for batch in source.iter_batches(batch_size=BATCH_SIZE):
        for row in batch.to_pylist():
            yield {
                "paper_id": f'ruscibench:{row["paper_id"]}',
                "title": tidy(row["title"]),
                "abstract": tidy(row["abstract"]),
                "publication_year": None,
                "language": "ru",
                "source": "ruscibench",
                "doi": None,
                "source_url": None,
            }


def openalex_files(raw):
    root = raw / "openalex"
    return sorted(root.glob("*.jsonl")) + sorted(
        path for path in root.glob("*/*.jsonl") if len(path.parent.name) in (2, 3)
    )


def openalex_records(paths):
    for path in paths:
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                yield openalex_record(json.loads(line))


def openalex_record(work):
    return {
        "paper_id": work["id"],
        "title": tidy(work["title"]),
        "abstract": restore_abstract(work["abstract_inverted_index"]),
        "publication_year": work["publication_year"],
        "language": work.get("language") or "und",
        "source": "openalex",
        "doi": work.get("doi"),
        "source_url": work["id"],
    }


def arxiv_records(path, *, years=None, category_prefix=None):
    source = pq.ParquetFile(path)
    columns = ["paper_id", "title", "abstract", "year", "doi"]
    if category_prefix:
        columns.append("primary_category")
    for batch in source.iter_batches(batch_size=BATCH_SIZE, columns=columns):
        for row in batch.to_pylist():
            if years is not None and row["year"] not in years:
                continue
            if category_prefix and not (row["primary_category"] or "").startswith(category_prefix):
                continue
            yield {
                "paper_id": f'arxiv:{row["paper_id"]}',
                "title": tidy(row["title"]),
                "abstract": tidy(row["abstract"]),
                "publication_year": row["year"],
                "language": "en",
                "source": "arxiv",
                "doi": row["doi"],
                "source_url": f'https://arxiv.org/abs/{row["paper_id"]}',
            }


def recent_records(raw):
    root = raw / "recent"
    for source in ("mfti", "ispras", "math_net", "cyberleninka", "openalex_snapshot", "openaire"):
        for path in sorted((root / source).glob("*.jsonl")):
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    yield json.loads(line)


def write_corpus(records, dest, max_english=None, *, max_rows=None):
    counts = Counter()
    years = Counter()
    russian_years = Counter()
    openalex_forecast_years = Counter()
    languages = Counter()
    sources = Counter()
    recent = defaultdict(Counter)
    ids = set()
    dois = set()
    texts = set()
    batch = []
    with tempfile.TemporaryDirectory(dir=dest.parent) as temporary:
        tmp = Path(temporary) / dest.name
        with pq.ParquetWriter(tmp, PAPER_SCHEMA, compression="zstd") as writer:
            for row in records:
                counts["input"] += 1
                source_year = (row["source"], row["publication_year"])
                recent_counts = recent[source_year] if row["source"] not in {"openalex", "ruscibench", "arxiv"} else None
                if recent_counts is not None:
                    recent_counts["downloaded_with_abstract"] += 1
                if not row["title"] or not row["abstract"]:
                    counts["empty_text"] += 1
                    if recent_counts is not None:
                        recent_counts["empty_text"] += 1
                    continue
                if max_english is not None and row["language"] == "en" and languages["en"] >= max_english:
                    counts["over_english_limit"] += 1
                    continue
                if row["language"] == "ru" and not all(
                    mostly_russian(row[column]) for column in ("title", "abstract")
                ):
                    counts["check_language"] += 1
                paper_id = row["paper_id"]
                doi = canonical_doi(row["doi"])
                fingerprint = text_key(row["title"], row["abstract"])
                duplicate = None
                if paper_id in ids:
                    duplicate = "duplicate_id"
                elif doi and doi in dois:
                    duplicate = "duplicate_doi"
                elif fingerprint in texts:
                    duplicate = "duplicate_text"
                if duplicate:
                    counts[duplicate] += 1
                    if recent_counts is not None:
                        recent_counts["duplicates"] += 1
                    continue
                ids.add(paper_id)
                if doi:
                    dois.add(doi)
                texts.add(fingerprint)
                row["doi"] = doi or None
                year = row["publication_year"]
                if year is not None:
                    years[year] += 1
                    if row["language"] == "ru":
                        russian_years[year] += 1
                        if row["source"] == "openalex":
                            openalex_forecast_years[year] += 1
                languages[row["language"]] += 1
                sources[row["source"]] += 1
                if recent_counts is not None:
                    recent_counts["added"] += 1
                batch.append(row)
                if len(batch) == BATCH_SIZE:
                    writer.write_table(pa.Table.from_pylist(batch, schema=PAPER_SCHEMA))
                    batch.clear()
                if len(ids) == max_rows:
                    break
            if batch:
                writer.write_table(pa.Table.from_pylist(batch, schema=PAPER_SCHEMA))
        tmp.replace(dest)
    counts["output"] = len(ids)
    recent_report = defaultdict(dict)
    for (source, year), values in sorted(recent.items()):
        recent_report[source][year] = dict(values)
    return {
        "counts": dict(counts),
        "languages": dict(sorted(languages.items())),
        "sources": dict(sorted(sources.items())),
        "russian_fraction": languages["ru"] / len(ids) if ids else None,
        "years": dict(sorted(years.items())),
        "russian_years": dict(sorted(russian_years.items())),
        "openalex_forecast_years": dict(sorted(openalex_forecast_years.items())),
        "recent_added_by_source_year": dict(recent_report),
        "bytes": dest.stat().st_size,
    }, ids


def write_benchmark_split(ids, dest):
    ordered = sorted(ids, key=lambda paper_id: hashlib.sha256(f"atlas-v1:{paper_id}".encode()).digest())
    table = pa.table({"paper_id": ordered, "position": pa.array(range(1, len(ordered) + 1), type=pa.int32())})
    pq.write_table(table, dest, compression="zstd")


def write_balanced_corpus(source_path, dest, per_language_limit):
    source = pq.ParquetFile(source_path)
    ids_by_language = {"ru": [], "en": []}
    for batch in source.iter_batches(batch_size=BATCH_SIZE, columns=["paper_id", "language"]):
        for row in batch.to_pylist():
            if row["language"] in ids_by_language:
                ids_by_language[row["language"]].append(row["paper_id"])
    per_language = min(per_language_limit, *(len(ids) for ids in ids_by_language.values()))
    selected_ids = []
    for ids in ids_by_language.values():
        ids.sort(key=lambda paper_id: hashlib.sha256(f"atlas-balanced-v1:{paper_id}".encode()).digest())
        selected_ids.extend(ids[:per_language])
    selected = pa.array(selected_ids, type=pa.string())

    with tempfile.TemporaryDirectory(dir=dest.parent) as temporary:
        tmp = Path(temporary) / dest.name
        with pq.ParquetWriter(tmp, PAPER_SCHEMA, compression="zstd") as writer:
            for batch in source.iter_batches(batch_size=BATCH_SIZE):
                matches = pc.is_in(batch.column(PAPER_SCHEMA.get_field_index("paper_id")), value_set=selected)
                filtered = batch.filter(matches)
                if filtered.num_rows:
                    writer.write_batch(filtered)
        tmp.replace(dest)

    stats = {
        "languages": {language: per_language for language in ids_by_language},
        "count": len(selected_ids),
        "bytes": dest.stat().st_size,
    }
    return stats, selected_ids


def forecast_windows(years):
    last_year = max(years)
    first_year = min(years)
    missing = set(range(first_year, last_year + 1)) - years.keys()
    if missing:
        raise ValueError(f"Годовой ряд OpenAlex неполный: {sorted(missing)}")
    years_with_labels = list(reversed(range(last_year, first_year + 3, -2)))
    if len(years_with_labels) < 3:
        raise ValueError("Недостаточно лет для обучения, настройки и теста прогноза")
    splits = {}
    for i, labels_end in enumerate(years_with_labels):
        if i == len(years_with_labels) - 1:
            split = "test"
        elif i == len(years_with_labels) - 2:
            split = "validation"
        else:
            split = "train"
        splits.setdefault(split, []).append({
            "feature_cutoff_year": labels_end - 2,
            "target_years": [labels_end - 1, labels_end],
        })
    return splits


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--max-english", type=int, default=100_000)
    args = parser.parse_args()
    if args.max_english < 0:
        parser.error("--max-english должен быть неотрицательным")
    raw = args.data_dir / "raw"
    processed = args.data_dir / "processed"
    splits = args.data_dir / "splits"
    processed.mkdir(parents=True, exist_ok=True)
    splits.mkdir(parents=True, exist_ok=True)

    paths = openalex_files(raw)
    arxiv_path = raw / "arxiv_ml_metadata.parquet"
    english_records = arxiv_records(arxiv_path) if arxiv_path.exists() else ()
    records = chain(openalex_records(paths), ruscibench_records(raw), english_records, recent_records(raw))
    corpus = processed / "papers.parquet"
    stats, _ = write_corpus(records, corpus, args.max_english)
    benchmark, ids = write_balanced_corpus(corpus, processed / "papers_balanced.parquet", args.max_english)
    write_benchmark_split(ids, splits / "benchmark_ids.parquet")
    report = {"papers": stats, "balanced": benchmark}
    if stats["openalex_forecast_years"]:
        write_json(splits / "openalex_forecast_windows.json", forecast_windows(stats["openalex_forecast_years"]))
    for name in ("year", "oecd"):
        report[f"ruscibench_{name}_official"] = {
            part: pq.ParquetFile(raw / f"ruscibench_{name}_{part}.parquet").metadata.num_rows
            for part in ("train", "test")
        }
    write_json(processed / "summary.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
