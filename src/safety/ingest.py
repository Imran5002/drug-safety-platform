"""Find, download and verify the FDA quarterly files.

The FDA page is the source of truth for which quarters exist, because file names change between
upper and lower case from one release to the next. A manifest records the size and SHA-256 of each
file, so a republished quarter is noticed and processed again.
"""
import hashlib
import json
import logging
import re
import time
import zipfile
from pathlib import Path

import requests

from .config import FDA_PAGE, FIRST_QUARTER, LANDING

log = logging.getLogger(__name__)
LINK = re.compile(r'href="(https://fis\.fda\.gov/content/Exports/faers_ascii_(\d{4}[qQ][1-4])\.zip)"')


def available(html: str, first: str = FIRST_QUARTER) -> dict[str, str]:
    """Quarter -> URL for every ASCII file on the page from `first` on."""
    found = {q.upper(): url for url, q in LINK.findall(html)}
    return {q: found[q] for q in sorted(found) if q >= first}


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while block := f.read(1 << 20):
            h.update(block)
    return h.hexdigest()


def download(url: str, path: Path, attempts: int = 4) -> None:
    """Download to a .part file, check the zip is intact, then rename."""
    part = path.with_suffix(".part")
    for n in range(attempts):
        try:
            with requests.get(url, stream=True, timeout=120) as r:
                r.raise_for_status()
                with open(part, "wb") as f:
                    for block in r.iter_content(1 << 20):
                        f.write(block)
            with zipfile.ZipFile(part) as z:
                bad = z.testzip()
            if bad:
                raise zipfile.BadZipFile(f"{bad} is corrupt")
            part.replace(path)
            return
        except (requests.RequestException, zipfile.BadZipFile) as e:
            log.warning("%s: %s (attempt %d of %d)", path.name, e, n + 1, attempts)
            if n + 1 == attempts:
                raise
            time.sleep(15 * 2 ** n)


def read_manifest(landing: Path) -> dict:
    path = landing / "manifest.json"
    return json.loads(path.read_text()) if path.exists() else {}


def run(landing: Path = LANDING, refresh_latest: bool = False) -> list[str]:
    """Download missing quarters. `refresh_latest` fetches the newest again in case it was reissued."""
    landing.mkdir(parents=True, exist_ok=True)
    page = requests.get(FDA_PAGE, timeout=60)
    page.raise_for_status()
    quarters = available(page.text)
    if not quarters:
        raise RuntimeError("No quarterly files found: the FDA page layout has probably changed")
    manifest = read_manifest(landing)
    changed = []
    for q, url in quarters.items():
        path = landing / f"{q}.zip"
        if not path.exists() or (refresh_latest and q == max(quarters)):
            log.info("downloading %s", q)
            download(url, path)
        entry = {"bytes": path.stat().st_size, "url": url}
        if manifest.get(q, {}).get("bytes") != entry["bytes"] or refresh_latest and q == max(quarters):
            entry["sha256"] = sha256(path)
            if manifest.get(q, {}).get("sha256") != entry["sha256"]:
                manifest[q] = entry
                changed.append(q)
    (landing / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True))
    log.info("%d quarters on disk, %d new or changed", len(manifest), len(changed))
    return changed
