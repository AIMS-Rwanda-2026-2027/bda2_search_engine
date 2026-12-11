"""Reading and retrieval of archived Common Crawl responses."""

from datetime import datetime
from email.message import Message
from hashlib import sha256
from time import sleep
from urllib.request import Request, urlopen

from warcio.archiveiterator import ArchiveIterator


def iter_responses(stream):
    for record in ArchiveIterator(stream):
        if record.rec_type != "response" or record.http_headers is None:
            continue
        url = record.rec_headers.get_header("WARC-Target-URI")
        date = record.rec_headers.get_header("WARC-Date")
        if not url or not date:
            continue
        captured_at = datetime.fromisoformat(date.replace("Z", "+00:00")).replace(microsecond=0)
        header = Message()
        content_type = record.http_headers.get_header("Content-Type")
        if content_type:
            header["Content-Type"] = content_type
        charset = header.get_content_charset()
        payload = record.content_stream().read()
        yield url, captured_at, charset, payload, sha256(payload).hexdigest()


def fetch_archive_range(filename, offset, length, *, user_agent):
    end = offset + length - 1
    request = Request(
        f"https://data.commoncrawl.org/{filename}",
        headers={
            "Range": f"bytes={offset}-{end}",
            "User-Agent": user_agent,
        },
    )
    try:
        with urlopen(request, timeout=30) as response:
            content_range = response.headers.get("Content-Range", "")
            if response.status != 206 or not content_range.startswith(f"bytes {offset}-{end}/"):
                raise ValueError(f"Unexpected range response {response.status} {content_range}")
            raw = response.read(length + 1)
    finally:
        sleep(1)
    if len(raw) != length:
        raise ValueError(f"Expected {length} bytes, received {len(raw)}")
    return raw


def fetch_warc_record(filename, offset, length, *, user_agent):
    return fetch_archive_range(filename, offset, length, user_agent=user_agent)
