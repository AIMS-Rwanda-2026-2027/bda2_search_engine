"""Bounded, reproducible WARC sampling from the local Common Crawl index."""

import argparse
from base64 import b32encode
import csv
from hashlib import sha1, sha256
from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from warcio.archiveiterator import ArchiveIterator
from warcio.exceptions import ArchiveLoadFailed

from crawl_archive import fetch_warc_record, iter_responses
from public_rw_index import GROUP_AGENT, cached_index_block, iter_rw_metadata


ZONES = ("gov.rw", "ac.rw", "co.rw", "org.rw", "other .rw")

CANDIDATES_SQL = """
WITH candidates AS (
    SELECT *,
        CASE
            WHEN ends_with(url_host_registered_domain, '.gov.rw') THEN 'gov.rw'
            WHEN ends_with(url_host_registered_domain, '.ac.rw') THEN 'ac.rw'
            WHEN ends_with(url_host_registered_domain, '.co.rw') THEN 'co.rw'
            WHEN ends_with(url_host_registered_domain, '.org.rw') THEN 'org.rw'
            ELSE 'other .rw'
        END AS zone
    FROM read_parquet(?)
    WHERE ends_with(url_host_registered_domain, '.rw')
        AND warc_record_length BETWEEN 1 AND 262144
        AND warc_record_offset >= 0
        AND starts_with(warc_filename, 'crawl-data/')
    QUALIFY row_number() OVER (
        PARTITION BY url_host_registered_domain
        ORDER BY regexp_matches(url, '^https?://[^/?#]+/?$') DESC,
            fetch_time DESC, url, warc_filename, warc_record_offset
    ) = 1
)
SELECT zone, url_host_registered_domain, url, fetch_time,
    warc_filename, warc_record_offset, warc_record_length
FROM candidates
QUALIFY row_number() OVER (
    PARTITION BY zone ORDER BY md5(url_host_registered_domain), url_host_registered_domain
) <= ?
ORDER BY zone, md5(url_host_registered_domain), url_host_registered_domain
"""


def record_path(archive_dir, filename, offset, length):
    key = sha256(f"{filename}\t{offset}\t{length}".encode()).hexdigest()
    return archive_dir / f"{key}.warc.gz"


def collect_sample(index, output, per_zone):
    archive_dir = output / "warc"
    archive_dir.mkdir(parents=True, exist_ok=True)
    successes = dict.fromkeys(ZONES, 0)
    selected = []
    with duckdb.connect() as db:
        candidates = db.execute(CANDIDATES_SQL, [str(index), per_zone + 6]).fetchall()
        with (output / "retrieval.csv").open("w", newline="", encoding="utf-8") as log:
            writer = csv.writer(log)
            writer.writerow(("zone", "domain", "url", "capture_time", "file", "offset", "length", "status"))
            for zone, domain, url, timestamp, filename, offset, length in candidates:
                if successes[zone] >= per_zone:
                    continue
                archive_path = record_path(archive_dir, filename, offset, length)
                try:
                    cached = archive_path.is_file() and archive_path.stat().st_size == length
                    raw = archive_path.read_bytes() if cached else fetch_warc_record(
                        filename, offset, length, user_agent=GROUP_AGENT
                    )
                    records = list(iter_responses(BytesIO(raw)))
                    if len(records) != 1 or records[0][:2] != (url, timestamp):
                        raise ValueError("WARC URL or capture time differs from public index")
                    if not records[0][3]:
                        raise ValueError("WARC response has an empty payload")
                    if not cached:
                        with TemporaryDirectory(dir=archive_dir) as scratch:
                            incoming = Path(scratch) / archive_path.name
                            incoming.write_bytes(raw)
                            incoming.replace(archive_path)
                    selected.append((filename, offset, length))
                    successes[zone] += 1
                    status = "matched public index URL, timestamp and record length"
                except (OSError, ValueError, EOFError, ArchiveLoadFailed) as error:
                    status = f"failed: {type(error).__name__}: {error}"
                writer.writerow((zone, domain, url, timestamp, filename, offset, length, status))
                log.flush()
                if len(selected) and len(selected) % 10 == 0 and status.startswith("matched"):
                    print(f"Validated {len(selected)} WARC records.", flush=True)

        if not selected:
            raise RuntimeError(f"No archive records were validated. See {output / 'retrieval.csv'}.")
        db.execute("CREATE TABLE selected (filename VARCHAR, start_offset BIGINT, record_length BIGINT)")
        db.executemany("INSERT INTO selected VALUES (?, ?, ?)", selected)
        with TemporaryDirectory(dir=output) as scratch:
            path = Path(scratch) / "sample-index.parquet"
            db.execute("""
                COPY (
                    SELECT DISTINCT entries.*
                    FROM read_parquet(?) entries
                    JOIN selected keys
                        ON entries.warc_filename = keys.filename
                        AND entries.warc_record_offset = keys.start_offset
                        AND entries.warc_record_length = keys.record_length
                ) TO ? (FORMAT PARQUET)
            """, [str(index), str(path)])
            assert db.execute("SELECT count(*) FROM read_parquet(?)", [str(path)]).fetchone()[0] == len(selected)
            path.replace(output / "sample-index.parquet")
    (output / "sampling.json").write_text(json.dumps({
        "index": str(index),
        "requested_per_zone": per_zone,
        "downloaded_per_zone": successes,
        "method": "One capture per domain, preferring homepages; domains ordered by MD5 within each zone.",
        "validation": "Public index URL, capture timestamp, and archived byte length.",
    }, indent=2) + "\n", encoding="utf-8")
    print(f"Validated sample by zone: {successes}", flush=True)


def verify_public_digests(index, output):
    """Public CDXJ digest comparison for 20 sampled WARC payloads."""
    with (output / "retrieval.csv").open(newline="", encoding="utf-8") as file:
        rows = [row for row in csv.DictReader(file) if row["status"].startswith("matched")]
    chosen = [row for zone in ZONES for row in [row for row in rows if row["zone"] == zone][:4]]
    if len(chosen) != 20:
        raise ValueError("At least four successful captures in each zone are required for the 20 checks.")
    keys = {(row["file"], row["offset"], row["length"]): row for row in chosen}
    expected = {}
    for _, item in iter_rw_metadata(cached_index_block(index.parent)):
        key = (item.get("filename"), str(item.get("offset")), str(item.get("length")))
        if key in keys:
            expected[key] = item.get("digest")

    matched = 0
    with (output / "verification-public.csv").open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(("zone", "domain", "public_digest", "archive_digest", "recalculated_digest", "outcome"))
        for key, row in keys.items():
            with record_path(output / "warc", *key).open("rb") as stream:
                record = next(ArchiveIterator(stream))
                archive_digest = record.rec_headers.get_header("WARC-Payload-Digest", "").removeprefix("sha1:")
                recalculated = b32encode(sha1(record.raw_stream.read()).digest()).decode("ascii")
            digest = expected.get(key)
            match = digest == archive_digest == recalculated
            matched += int(match)
            writer.writerow((
                row["zone"], row["domain"], digest, archive_digest, recalculated,
                "payload matched" if match else "unverified",
            ))
    print(f"Public CDXJ and recalculated payload digests matched for {matched} of 20 records.")
    if matched != 20:
        raise RuntimeError(f"See {output / 'verification-public.csv'} for mismatches.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--per-zone", type=int, default=20)
    parser.add_argument("--verify-only", action="store_true", help="Verification of 20 already-downloaded payloads")
    args = parser.parse_args()
    if not 1 <= args.per_zone <= 30:
        parser.error("--per-zone must be between 1 and 30")
    if args.verify_only:
        verify_public_digests(args.index, args.output)
    else:
        collect_sample(args.index, args.output, args.per_zone)
