"""Local .rw Parquet index construction from the November 2026 public CDXJ blocks."""

import argparse
from ctypes import CDLL, c_char_p, c_void_p
from ctypes.util import find_library
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import duckdb

from crawl_archive import fetch_archive_range


CRAWL = "CC-MAIN-2026-47"
INDEX_PATH = f"cc-index/collections/{CRAWL}/indexes"
SHARD = "cdx-00277.gz"
START, END = 417079355, 429515599
GROUP_AGENT = "aims-bda2-group7 (contact: david.wogute@aims.ac.rw)"


def cached_index_block(directory):
    path = directory / f"{SHARD}-{START}-{END}.gz"
    if path.is_file() and path.stat().st_size == END - START + 1:
        return path
    directory.mkdir(parents=True, exist_ok=True)
    raw = fetch_archive_range(
        f"{INDEX_PATH}/{SHARD}", START, END - START + 1, user_agent=GROUP_AGENT
    )
    with TemporaryDirectory(dir=directory) as scratch:
        temporary = Path(scratch) / path.name
        temporary.write_bytes(raw)
        temporary.replace(path)
    return path


def iter_rw_metadata(block):
    with gzip.open(block, "rb") as stream:
        for line in stream:
            surt, timestamp, document = line.split(b" ", 2)
            if surt.startswith((b"rw,", b"rw)")):
                yield timestamp, json.loads(document)


def build_index(directory):
    block = cached_index_block(directory)
    library_path = find_library("psl")
    if not library_path:
        raise RuntimeError("libpsl is needed to compute registered domains.")
    psl = CDLL(library_path)
    psl.psl_builtin.restype = c_void_p
    psl.psl_registrable_domain.argtypes = [c_void_p, c_char_p]
    psl.psl_registrable_domain.restype = c_char_p
    suffixes = psl.psl_builtin()
    records = []
    all_rows = status_200 = 0
    for timestamp, item in iter_rw_metadata(block):
        host = (urlsplit(item["url"]).hostname or "").lower().rstrip(".")
        if not host.endswith(".rw"):
            continue
        all_rows += 1
        if str(item.get("status")) != "200":
            continue
        status_200 += 1
        mime = item.get("mime-detected") or item.get("mime")
        if mime not in {"text/html", "application/xhtml+xml"} or "/warc/" not in item.get("filename", ""):
            continue
        ascii_host = host.encode("idna")
        domain = (psl.psl_registrable_domain(suffixes, ascii_host) or ascii_host).decode("ascii")
        date = datetime.strptime(timestamp.decode("ascii"), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        records.append((
            item["url"], host, domain, date, item.get("languages"), item["filename"],
            int(item["offset"]), int(item["length"]), mime, CRAWL,
        ))

    with duckdb.connect() as db, TemporaryDirectory(dir=directory) as scratch:
        db.execute("""
            CREATE TABLE captures (
                url VARCHAR, url_host_name VARCHAR, url_host_registered_domain VARCHAR,
                fetch_time TIMESTAMPTZ, content_languages VARCHAR, warc_filename VARCHAR,
                warc_record_offset BIGINT, warc_record_length BIGINT,
                content_mime_detected VARCHAR, crawl VARCHAR
            )
        """)
        db.executemany("INSERT INTO captures VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", records)
        path = Path(scratch) / "rw-index.parquet"
        db.execute("COPY captures TO ? (FORMAT PARQUET)", [str(path)])
        domains = db.execute("SELECT count(DISTINCT url_host_registered_domain) FROM captures").fetchone()[0]
        path.replace(directory / "rw-index.parquet")

    (directory / "index-provenance.json").write_text(json.dumps({
        "crawl": CRAWL,
        "source": f"https://data.commoncrawl.org/{INDEX_PATH}/",
        "selection": "URL hostname ends in .rw, HTTP 200, detected HTML or XHTML, WARC responses",
        "format": "CDXJ index converted to Parquet; registered domains computed with libpsl",
        "captured_rows": len(records),
        "rw_index_records": all_rows,
        "rw_status_200_records": status_200,
        "index_ranges": [[SHARD, START, END]],
    }, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(records):,} captures across {domains:,} domains.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    build_index(parser.parse_args().directory)
