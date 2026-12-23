"""Download pinned Russian data into the shared raw directory."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
from urllib.request import urlopen

from data import DATA_DIR


def verify(path, source):
    if not path.is_file() or path.stat().st_size != source["bytes"]:
        return False
    expected_hash = source.get("sha256")
    if expected_hash is None:
        return True
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() == expected_hash


def download(source, raw_dir):
    dest = raw_dir / source["file"]
    if verify(dest, source):
        return f"Есть {dest.name}"
    dest.parent.mkdir(parents=True, exist_ok=True)

    url = f'https://huggingface.co/datasets/{source["repo"]}/resolve/{source["revision"]}/{source["path"]}'
    for attempt in range(3):
        try:
            with tempfile.TemporaryDirectory(dir=raw_dir) as temporary_dir:
                temporary = Path(temporary_dir) / dest.name
                with urlopen(url, timeout=60) as response, temporary.open("wb") as stream:
                    shutil.copyfileobj(response, stream, length=1024 * 1024)
                if not verify(temporary, source):
                    raise OSError(f"{dest.name}: размер или SHA-256 не совпадает с манифестом")
                temporary.replace(dest)
            return f"Скачан {dest.name}: {source['bytes']:,} байт"
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2**attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    manifest = json.loads((DATA_DIR / "sources.json").read_text(encoding="utf-8"))
    sources = [source for source in manifest if "file" in source]
    raw_dir = args.data_dir / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    with ThreadPoolExecutor(max_workers=3) as executor:
        for result in executor.map(lambda source: download(source, raw_dir), sources):
            print(result, flush=True)


if __name__ == "__main__":
    main()
