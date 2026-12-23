"""Download journal archive candidates for the Russian ML supplement."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil

from data import DATA_DIR
from data.downloaders.download_journals import YEARS, collect, mathnet_article, mathnet_links, mipt_article, mipt_links
from data.downloaders.download_ml_ru_openalex import HISTORICAL_YEARS
from data.ml_filter.filter_ml import RULES_PATH, compile_phrases, normalize


TITLE_HINTS = (
    "классификаци*", "кластеризаци*", "сегментаци*", "распознавани*", "прогнозирован*",
    "обнаружени* объект*", "машинн* зрени*", "нейросет*", "датасет*", "обучен* модел*",
    "обработк* текст*", "компьютерн* зрени*", "интеллектуальн* анализ*", "эмбеддинг*",
    "classification", "clustering", "segmentation", "recognition", "prediction",
    "computer vision", "machine vision", "anomaly detection", "embeddings",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--historical", action="store_true", help="Проверить оглавления за 2020–2023")
    args = parser.parse_args()
    years = HISTORICAL_YEARS if args.historical else YEARS
    root = args.data_dir / "raw" / ("ru_ml_historical" if args.historical else "ru_ml_recent")
    rules = json.loads(RULES_PATH.read_text(encoding="utf-8"))
    title_hints = compile_phrases([*rules["methods"], *TITLE_HINTS])
    for source in ("mfti", "ispras", "math_net"):
        (root / source).mkdir(parents=True, exist_ok=True)
        for year in years:
            previous = args.data_dir / "raw/recent" / source / f"{year}.jsonl"
            target = root / source / previous.name
            if previous.is_file() and not target.exists():
                shutil.copyfile(previous, target)

    def candidate_links(year, journals):
        for url, title in mathnet_links(year, journals=journals, sample_mm=False):
            if title_hints.search(normalize(title)):
                yield url, title

    jobs = (
        ("mfti", mipt_links, mipt_article),
        ("ispras", lambda year: candidate_links(year, ("tisp",)), mathnet_article),
        ("math_net", lambda year: candidate_links(year, ("ia", "ssi", "vyuru", "mm", "vmp")), mathnet_article),
    )
    with ThreadPoolExecutor(max_workers=3) as executor:
        tasks = [executor.submit(collect, source, root, links, parse, years=years) for source, links, parse in jobs]
        for task in tasks:
            task.result()


if __name__ == "__main__":
    main()
