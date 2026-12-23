"""Download Russian candidates for the ML supplement from OpenAlex."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
from pathlib import Path

from data import DATA_DIR
from data.downloaders.download_cs_recent import SELECT, YEARS, collect_query


KEYWORDS = (
    "machine-learning", "deep-learning", "neural-network", "artificial-neural-network",
    "reinforcement-learning", "random-forest", "support-vector-machine", "large-language-model",
)
SEARCH = '"машинное обучение" OR "нейронная сеть" OR "глубокое обучение"'
MIPT_ID = "I153845743"
CYBERLENINKA_ID = "S4306401404"
HISTORICAL_YEARS = (2023, 2022, 2021, 2020)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    parser.add_argument("--historical", action="store_true", help="Загрузить 2020–2023 по точным запросам ML")
    args = parser.parse_args()
    years = HISTORICAL_YEARS if args.historical else YEARS
    root = args.data_dir / "raw" / ("ru_ml_historical" if args.historical else "ru_ml_recent")
    key = os.environ.get("OPENALEX_API_KEY", "")
    failures = 0
    with ThreadPoolExecutor(max_workers=3) as executor:
        jobs = {}
        for year in years:
            base = f"language:ru,has_abstract:true,type:article,publication_year:{year}"
            keyword_query = ("openalex", f"{year}-keywords", f"{base},keywords.id:{'|'.join(KEYWORDS)}", {})
            cyber_scope = f"{base},locations.source.id:{CYBERLENINKA_ID}"
            if args.historical:
                queries = (
                    keyword_query,
                    ("cyberleninka", str(year), f"{cyber_scope},topics.subfield.id:1702", {"select": f"{SELECT},locations"}),
                )
            else:
                queries = (
                    ("cyberleninka", str(year), cyber_scope, {"select": f"{SELECT},locations"}),
                    ("mfti_affiliation", str(year), f"{base},institutions.id:{MIPT_ID}", {}),
                    keyword_query,
                    ("openalex", f"{year}-ai", f"{base},topics.subfield.id:1702", {}),
                    ("openalex", f"{year}-text", base, {"search": SEARCH}),
                )
            for source, name, filters, params in queries:
                path = root / source / f"{name}.jsonl"
                jobs[executor.submit(collect_query, key, path, filters, page_size=200, **params)] = path
        for job in as_completed(jobs):
            try:
                print(jobs[job].parent.name, jobs[job].name, job.result(), flush=True)
            except (OSError, RuntimeError, ValueError) as error:
                failures += 1
                print(jobs[job].name, f"ошибка: {error}", flush=True)
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
