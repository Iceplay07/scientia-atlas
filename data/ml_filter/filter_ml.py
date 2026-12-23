"""Filter the shared Parquet corpus using title and abstract evidence about ML."""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
import re
import tempfile
import unicodedata

import pyarrow as pa
import pyarrow.parquet as pq

from data import DATA_DIR
from data.preparation.prepare import BATCH_SIZE, write_json


SENTENCES = re.compile(r"[.!?;…]+(?:\s+|$)|(?<=[а-яё])[.!?](?=[А-ЯЁ])|\n+")
MARKUP = re.compile(r"<[^>]*>")
NON_WORDS = re.compile(r"[\W_]+")
MAX_CONTEXT_CHARS = 100
RULES_PATH = Path(__file__).with_name("ml_terms.json")
EXTRACTION_ARTIFACTS = str.maketrans("", "", "\u00ad\ue090")


def normalize(text):
    normalized = unicodedata.normalize("NFKC", text).lower().replace("ё", "е")
    normalized = MARKUP.sub(" ", normalized.translate(EXTRACTION_ARTIFACTS))
    return NON_WORDS.sub(" ", normalized).strip()


def compile_phrases(phrases):
    patterns = []
    for phrase in phrases:
        words = []
        for token in phrase.split():
            word = re.escape(normalize(token.removesuffix("*")))
            words.append(word + (r"\w*" if token.endswith("*") else ""))
        patterns.append(" ".join(words))
    return re.compile(r"\b(?:" + "|".join(patterns) + r")\b")


def classify(title, abstract, methods, actions, incidental, evidence, nontechnical_titles):
    title = normalize(title or "")
    title_has_method = bool(methods.search(title)) and not incidental.search(title)
    technical_title = title_has_method and not nontechnical_titles.search(title)
    review = title_has_method
    previous_method = previous_evidence = False
    for sentence in SENTENCES.split(abstract or ""):
        passage = normalize(sentence)
        if not passage:
            continue
        if incidental.search(passage):
            previous_method = previous_evidence = False
            continue

        method_hits = tuple(methods.finditer(passage))
        has_evidence = bool(evidence.search(passage))
        if technical_title and (method_hits or has_evidence):
            return "title"
        if (has_evidence and (method_hits or previous_method)) or (method_hits and previous_evidence):
            return "abstract"
        if method_hits:
            review = True
            for action in actions.finditer(passage):
                for method in method_hits:
                    gap = max(action.start() - method.end(), method.start() - action.end(), 0)
                    if gap <= MAX_CONTEXT_CHARS:
                        return "abstract"
        previous_method, previous_evidence = bool(method_hits), has_evidence
    return "review" if review else "excluded"


def filter_corpus(processed):
    path = processed / "papers.parquet"
    source = pq.ParquetFile(path)
    rules = json.loads(RULES_PATH.read_text(encoding="utf-8"))
    patterns = {name: compile_phrases(phrases) for name, phrases in rules.items()}
    outcomes = Counter()
    breakdown = defaultdict(Counter)
    columns = ["title", "abstract", "publication_year", "language", "source"]

    with tempfile.TemporaryDirectory(dir=processed) as temporary:
        stage = Path(temporary)
        accepted = stage / "papers_ml.parquet"
        review = stage / "papers_ml_review.parquet"
        with (
            pq.ParquetWriter(accepted, source.schema_arrow, compression="zstd") as selected_writer,
            pq.ParquetWriter(review, source.schema_arrow, compression="zstd") as review_writer,
        ):
            for batch in source.iter_batches(batch_size=BATCH_SIZE):
                selected_rows = []
                review_rows = []
                for index, row in enumerate(batch.select(columns).to_pylist()):
                    decision = classify(row["title"], row["abstract"], **patterns)
                    outcomes[decision] += 1
                    group = (row["language"], row["publication_year"], row["source"])
                    breakdown[group][decision] += 1
                    if decision in {"title", "abstract"}:
                        selected_rows.append(index)
                    elif decision == "review":
                        review_rows.append(index)
                if selected_rows:
                    selected_writer.write_batch(batch.take(pa.array(selected_rows, type=pa.int32())))
                if review_rows:
                    review_writer.write_batch(batch.take(pa.array(review_rows, type=pa.int32())))

        report = {
            "input_rows": source.metadata.num_rows,
            "selected_rows": outcomes["title"] + outcomes["abstract"],
            "review_rows": outcomes["review"],
            "decisions": dict(outcomes),
            "by_language_year_source": [
                {"language": language, "year": year, "source": name, "decisions": dict(counts)}
                for (language, year, name), counts in sorted(
                    breakdown.items(), key=lambda item: (item[0][0], item[0][1] or 0, item[0][2])
                )
            ],
        }
        summary = stage / "ml_filter_report.json"
        write_json(summary, report)
        for artifact in (accepted, review, summary):
            artifact.replace(processed / artifact.name)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    report = filter_corpus(args.data_dir / "processed")
    print(f"Просмотрено: {report['input_rows']:,}")
    print(f"Отобрано: {report['selected_rows']:,}")
    print(f"На проверку: {report['review_rows']:,}")


if __name__ == "__main__":
    main()
