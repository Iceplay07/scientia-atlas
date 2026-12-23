"""Split the cleaned corpus into one Parquet file per language."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import tempfile

import pyarrow.compute as pc
import pyarrow.parquet as pq

from data import DATA_DIR
from data.preparation.prepare import BATCH_SIZE


def split_languages(source_path, dest_dir):
    source = pq.ParquetFile(source_path)
    language_index = source.schema_arrow.get_field_index("language")
    counts = {}
    dest_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(dir=dest_dir) as temporary:
        stage = Path(temporary)
        with ExitStack() as stack:
            writers = {}
            for batch in source.iter_batches(batch_size=BATCH_SIZE):
                languages = batch.column(language_index)
                for code in pc.unique(languages).to_pylist():
                    if not code or not code.isascii() or not code.isalpha():
                        raise ValueError(f"Недопустимый язык в корпусе: {code!r}")
                    if code not in writers:
                        writers[code] = stack.enter_context(
                            pq.ParquetWriter(stage / f"{code}.parquet", source.schema_arrow, compression="zstd")
                        )
                        counts[code] = 0
                    filtered = batch.filter(pc.equal(languages, code))
                    writers[code].write_batch(filtered)
                    counts[code] += filtered.num_rows
        summary = {}
        for code, count in sorted(counts.items()):
            destination = dest_dir / f"{code}.parquet"
            (stage / destination.name).replace(destination)
            summary[code] = {"articles": count, "bytes": destination.stat().st_size}
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    result = split_languages(args.data_dir / "processed/papers.parquet", args.data_dir / "splits/language")
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
