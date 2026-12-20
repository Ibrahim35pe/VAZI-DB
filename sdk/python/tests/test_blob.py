"""Streaming blob client unit tests: rechunking bounds, CRC-32, and
upload/download flows against an in-memory fake of the blob HTTP
API (the real server path is covered by the Rust SDK e2e test).
Run: python3 -m unittest discover -s sdk/python/tests -p test_blob.py
"""

import io
import json
import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vazi import RestClient, blob_crc32  # noqa: E402
from vazi.rest import _crc_hex, _rechunk  # noqa: E402


class FakeRestClient(RestClient):
    """In-memory fake of the server blob endpoints."""

    def __init__(self):
        super().__init__(host="127.0.0.1", port=1, token="t")
        self.uploads = {}
        self.blobs = {}
        self.calls = []

    def _request_raw(self, method, path, data, headers):
        self.calls.append((method, path, len(data) if data else 0))

        def reply(status, obj):
            return status, {}, json.dumps(obj).encode()

        if method == "POST" and path == "/v1/blobs/uploads":
            body = json.loads(data.decode())
            session = {
                "upload_id": "upl_test",
                "blob_id": "blob_test",
                "chunk_size": body.get("chunk_size", 1024 * 1024),
                "chunks": [],
            }
            self.uploads[session["upload_id"]] = session
            return reply(201, session)
        m = re.match(r"^/v1/blobs/uploads/(\w+)/chunks/(\d+)$", path)
        if method == "PUT" and m:
            session = self.uploads[m.group(1)]
            assert int(m.group(2)) == len(session["chunks"]), "sequential"
            assert len(data) <= session["chunk_size"], "chunk bound"
            assert headers["X-Vazi-Chunk-Crc32"] == _crc_hex(blob_crc32(data))
            session["chunks"].append(bytes(data))
            return reply(200, {"next_chunk": len(session["chunks"])})
        m = re.match(r"^/v1/blobs/uploads/(\w+)/commit$", path)
        if method == "POST" and m:
            session = self.uploads.pop(m.group(1))
            data_all = b"".join(session["chunks"])
            body = json.loads(data.decode())
            assert body["expected_crc32"] == _crc_hex(blob_crc32(data_all))
            meta = {
                "id": session["blob_id"],
                "size": len(data_all),
                "chunk_size": session["chunk_size"],
                "chunk_count": len(session["chunks"]),
                "crc32": _crc_hex(blob_crc32(data_all)),
            }
            self.blobs[meta["id"]] = (meta, session["chunks"])
            return reply(201, meta)
        m = re.match(r"^/v1/blobs/uploads/(\w+)$", path)
        if method == "DELETE" and m:
            self.uploads.pop(m.group(1), None)
            return reply(200, {"aborted": True})
        m = re.match(r"^/v1/blobs/(\w+)/chunks/(\d+)$", path)
        if method == "GET" and m:
            _meta, chunks = self.blobs[m.group(1)]
            chunk = chunks[int(m.group(2))]
            return 200, {"x-vazi-chunk-crc32": _crc_hex(blob_crc32(chunk))}, chunk
        m = re.match(r"^/v1/blobs/(\w+)$", path)
        if method == "GET" and m:
            return reply(200, self.blobs[m.group(1)][0])
        raise AssertionError(f"unexpected fake call {method} {path}")


class BlobUnitTest(unittest.TestCase):
    def test_crc32_vectors(self):
        self.assertEqual(blob_crc32(b""), 0)
        self.assertEqual(blob_crc32(b"123456789"), 0xCBF43926)

    def test_rechunk_bounds(self):
        pieces = [b"a" * 10, b"b" * 10, b"c" * 3]
        out = list(_rechunk(pieces, 16))
        self.assertEqual([len(c) for c in out], [16, 7])
        self.assertEqual(b"".join(out), b"".join(pieces))
        self.assertEqual([len(c) for c in _rechunk(b"x" * 40, 16)], [16, 16, 8])
        self.assertEqual(list(_rechunk([], 16)), [])
        self.assertEqual(
            [len(c) for c in _rechunk(io.BytesIO(b"y" * 40), 16)], [16, 16, 8]
        )

    def test_upload_from_file_like_and_download_chunks(self):
        client = FakeRestClient()
        data = bytes(range(256)) * 200  # 51200 bytes
        meta = client.upload_blob(io.BytesIO(data), chunk_size=16 * 1024)
        self.assertEqual(meta["size"], len(data))
        self.assertEqual(meta["chunk_count"], 4)
        puts = [c for c in client.calls if c[0] == "PUT"]
        self.assertEqual([c[2] for c in puts], [16384, 16384, 16384, 2048])

        parts = []
        for chunk in client.download_blob_chunks(meta["id"]):
            self.assertLessEqual(len(chunk), 16 * 1024)
            parts.append(chunk)
        self.assertEqual(b"".join(parts), data)

        # File-like reader with small reads.
        reader = client.blob_reader(meta["id"])
        got = b""
        while True:
            piece = reader.read(1000)
            if not piece:
                break
            self.assertLessEqual(len(piece), 1000)
            got += piece
        self.assertEqual(got, data)

    def test_writer_context_manager_and_abort_on_error(self):
        client = FakeRestClient()
        with client.begin_blob_writer(chunk_size=16 * 1024) as writer:
            writer.write(b"z" * 20000)
            writer.write(b"z" * 5)
        self.assertIsNotNone(writer.meta)
        self.assertEqual(writer.meta["size"], 20005)

        with self.assertRaises(RuntimeError):
            with client.begin_blob_writer(chunk_size=16 * 1024):
                raise RuntimeError("boom")
        self.assertEqual(client.uploads, {}, "session aborted")

    def test_upload_aborts_when_source_fails(self):
        client = FakeRestClient()

        def bad():
            yield b"a" * (16 * 1024)
            raise RuntimeError("source died")

        with self.assertRaises(RuntimeError):
            client.upload_blob(bad(), chunk_size=16 * 1024)
        self.assertEqual(client.uploads, {})

    def test_download_rejects_corrupted_chunk(self):
        client = FakeRestClient()
        meta = client.upload_blob(b"q" * 100, chunk_size=16 * 1024)
        _meta, chunks = client.blobs[meta["id"]]
        chunks[0] = b"r" * 100
        with self.assertRaises(Exception) as ctx:
            list(client.download_blob_chunks(meta["id"]))
        self.assertIn("crc32 mismatch", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
