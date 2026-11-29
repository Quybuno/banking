"""`list_objects` và `get_object_to_file`: phân trang, ký truy vấn, lỗi HTTP không bị nuốt."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from n06.storage.object_store import (
    ObjectStoreError,
    ObjectStoreTarget,
    get_object_to_file,
    list_objects,
)

NS = "http://s3.amazonaws.com/doc/2006-03-01/"


def _page(keys: list[tuple[str, int]], token: str | None) -> bytes:
    items = "".join(f"<Contents><Key>{k}</Key><Size>{n}</Size></Contents>" for k, n in keys)
    more = (
        f"<IsTruncated>true</IsTruncated><NextContinuationToken>{token}</NextContinuationToken>"
        if token
        else "<IsTruncated>false</IsTruncated>"
    )
    return f'<ListBucketResult xmlns="{NS}">{more}{items}</ListBucketResult>'.encode()


class _Handler(BaseHTTPRequestHandler):
    seen: list[tuple[str, str]] = []

    def do_GET(self) -> None:  # noqa: N802 - tên do BaseHTTPRequestHandler quy định
        parts = urlsplit(self.path)
        self.seen.append((self.path, self.headers.get("Authorization", "")))
        query = parse_qs(parts.query)
        if parts.path == "/denied":
            status, body = 403, b"<Error><Code>AccessDenied</Code></Error>"
        elif "list-type" in query and "continuation-token" not in query:
            status, body = 200, _page([("silver/a/part-0.parquet", 3)], "next page")
        elif "list-type" in query:
            status, body = 200, _page([("silver/a/b=1/part-1.parquet", 5)], None)
        else:
            status, body = 200, b"x" * 200_000
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


@pytest.fixture
def target() -> Iterator[ObjectStoreTarget]:
    _Handler.seen = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield ObjectStoreTarget(
            "http", "127.0.0.1", server.server_address[1], "us-east-1", "AKIA", "SECRET"
        )
    finally:
        server.shutdown()
        server.server_close()


def test_list_objects_follows_every_page_with_a_signed_query(target: ObjectStoreTarget) -> None:
    found = list_objects(target, "bucket", "silver/a/")
    assert found == [("silver/a/part-0.parquet", 3), ("silver/a/b=1/part-1.parquet", 5)]
    first, second = (path for path, _ in _Handler.seen)
    assert first == "/bucket?list-type=2&prefix=silver%2Fa%2F"
    assert second == "/bucket?continuation-token=next%20page&list-type=2&prefix=silver%2Fa%2F"
    assert all("Signature=" in auth for _, auth in _Handler.seen)


def test_get_object_streams_the_whole_body_and_encodes_the_key(
    target: ObjectStoreTarget, tmp_path: Path
) -> None:
    destination = tmp_path / "d" / "part.parquet"
    get_object_to_file(target, "bucket", "silver/a/b=1/part.parquet", destination)
    assert destination.read_bytes() == b"x" * 200_000
    assert _Handler.seen[0][0] == "/bucket/silver/a/b%3D1/part.parquet"


def test_http_errors_are_raised_not_turned_into_an_empty_list(target: ObjectStoreTarget) -> None:
    with pytest.raises(ObjectStoreError, match="403"):
        list_objects(target, "denied", "x/")
