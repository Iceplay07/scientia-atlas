"""Download 2024–2026 metadata from the Informatics and Automation OAI-PMH service."""

import argparse
import json
import os
from pathlib import Path
import tempfile
from urllib.parse import urlencode
from urllib.request import urlopen
from xml.etree import ElementTree as ET

from bs4 import BeautifulSoup

from data import DATA_DIR


API = "https://ia.spcras.ru/index.php/sp/oai"
XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"


def values(dc, tag):
    return [(node.get(XML_LANG, "")[:2].lower(), node.text.strip())
            for node in dc.findall(f"{{*}}{tag}") if node.text and node.text.strip()]


def normalize(record):
    dc = record.find("./{*}metadata/{*}dc")
    if dc is None or not any(v.casefold().endswith("/article") for _, v in values(dc, "type")):
        return None
    year = next((v[:4] for _, v in values(dc, "date") if v[:4] in {"2024", "2025", "2026"}), None)
    if year is None:
        return None
    titles = dict(values(dc, "title"))
    descriptions = dict(values(dc, "description"))
    languages = {"rus": "ru", "ru": "ru", "eng": "en", "en": "en"}
    original = next((languages.get(v.lower()) for _, v in values(dc, "language")
                     if v.lower() in languages), None)
    language = original or next((code for code in ("ru", "en") if titles.get(code) and descriptions.get(code)), None)
    if not language or not titles.get(language) or not descriptions.get(language):
        return None
    abstract = BeautifulSoup(descriptions[language], "html.parser").get_text(" ", strip=True)
    if not abstract.strip("-–— \t\n"):
        return None
    ids = [v for _, v in values(dc, "identifier")]
    url = next((v for v in ids if "/article/view/" in v), None)
    doi = next((v for v in ids if v.startswith(("10.", "https://doi.org/"))), None)
    paper_id = record.findtext("./{*}header/{*}identifier")
    if not paper_id:
        return None
    return {
        "paper_id": paper_id, "title": titles[language], "abstract": abstract,
        "publication_year": int(year), "language": language, "source": "informatics_automation",
        "doi": doi, "source_url": url,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=os.environ.get("SCIENTIA_ATLAS_DATA", DATA_DIR))
    args = parser.parse_args()
    dest = args.data_dir / "raw" / "cs_recent" / "informatics_automation"
    dest.mkdir(parents=True, exist_ok=True)
    request = {"verb": "ListRecords", "metadataPrefix": "oai_dc", "from": "2024-01-01"}
    seen = 0
    saved = 0
    with tempfile.TemporaryDirectory(dir=dest) as stage:
        temp = Path(stage) / "2024-2026.jsonl"
        with temp.open("w", encoding="utf-8") as file:
            while True:
                with urlopen(f"{API}?{urlencode(request)}", timeout=35) as response:
                    root = ET.fromstring(response.read())
                error = root.find("./{*}error")
                if error is not None:
                    raise ValueError(f"OAI-PMH: {error.get('code')} {error.text}")
                for record in root.findall("./{*}ListRecords/{*}record"):
                    seen += 1
                    row = normalize(record)
                    if row:
                        file.write(json.dumps(row, ensure_ascii=False) + "\n")
                        saved += 1
                cursor = root.findtext("./{*}ListRecords/{*}resumptionToken")
                if not cursor or cursor == request.get("resumptionToken"):
                    break
                request = {"verb": "ListRecords", "resumptionToken": cursor}
        temp.replace(dest / temp.name)
    print(f"Информатика и автоматизация: просмотрено {seen}, сохранено {saved}")


if __name__ == "__main__":
    main()
