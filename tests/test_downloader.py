"""Tests for the mstransfer download client."""

from __future__ import annotations

import asyncio
import gzip
import http.server
import io
import json
import os
import posixpath
import shutil
import sys
import tarfile
import threading
import urllib.parse
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from filelock import FileLock
from mscompress.mszx import compress_batch

from mstransfer.client import DownloadRequest, DownloadResult, FileResult
from mstransfer.client.downloader import (
    _FileProgressAdapter,
    async_download_batch,
    async_download_file,
    download_batch,
    download_file,
)
from mstransfer.server.app import create_app
from mstransfer.server.models import ServedFile

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_http_server(serve_dir):
    """Start a local HTTP server serving files from *serve_dir*."""
    handler = http.server.SimpleHTTPRequestHandler

    class QuietHandler(handler):
        """Suppress request logging."""

        def log_message(self, format, *args):  # noqa: A002
            pass

        def translate_path(self, path):
            path = urllib.parse.unquote(posixpath.normpath(path))
            parts = path.split("/")
            result = serve_dir
            for part in parts:
                if not part or part == ".":
                    continue
                result = result / part
            return str(result)

    server = http.server.HTTPServer(("127.0.0.1", 0), QuietHandler)
    port = server.server_address[1]

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    return server, thread, f"http://127.0.0.1:{port}"


@pytest.fixture()
def served_files(tmp_path):
    """Create files and serve them via a local HTTP server.

    Returns a dict with ``base_url`` and ``serve_dir``.
    """
    serve_dir = tmp_path / "serve"
    serve_dir.mkdir()

    # Create some test files to serve.
    (serve_dir / "small.bin").write_bytes(b"hello world")
    (serve_dir / "medium.bin").write_bytes(b"x" * 10_000)

    server, thread, base_url = _make_http_server(serve_dir)

    yield {"base_url": base_url, "serve_dir": serve_dir}

    server.shutdown()
    thread.join(timeout=5)


@pytest.fixture()
def served_ms_files(tmp_path, test_msz, test_mzml, test_mszx):
    """Serve real .msz, .mzML, and .mszx files via a local HTTP server."""
    serve_dir = tmp_path / "ms_serve"
    serve_dir.mkdir()

    shutil.copy(test_msz, serve_dir / "test.msz")
    shutil.copy(test_mzml, serve_dir / "test.mzML")
    shutil.copy(test_mszx, serve_dir / "test.mszx")

    server, thread, base_url = _make_http_server(serve_dir)

    yield {"base_url": base_url, "serve_dir": serve_dir}

    server.shutdown()
    thread.join(timeout=5)


# ---------------------------------------------------------------------------
# download_file
# ---------------------------------------------------------------------------


class TestDownloadFile:
    def test_basic_download(self, served_files, tmp_path):
        """Download a file and verify contents."""
        dest = tmp_path / "out" / "small.bin"
        result = download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
        )
        assert result == dest
        assert dest.exists()
        assert dest.read_bytes() == b"hello world"

    def test_creates_parent_directories(self, served_files, tmp_path):
        """Parent directories are created automatically."""
        dest = tmp_path / "a" / "b" / "c" / "small.bin"
        download_file(f"{served_files['base_url']}/small.bin", dest)
        assert dest.exists()

    def test_atomic_write_no_partial_file(self, served_files, tmp_path):
        """The .part file should not exist after a successful download."""
        dest = tmp_path / "out" / "small.bin"
        download_file(f"{served_files['base_url']}/small.bin", dest)
        assert list(dest.parent.iterdir()) == [dest]

    def test_progress_callback(self, served_files, tmp_path):
        """Progress callback is invoked with byte deltas."""
        dest = tmp_path / "medium.bin"
        deltas: list[int] = []

        class Tracker:
            def on_total(self, total_bytes: int | None) -> None:
                pass

            def on_progress(self, bytes_delta: int) -> None:
                deltas.append(bytes_delta)

        download_file(
            f"{served_files['base_url']}/medium.bin",
            dest,
            progress_callback=Tracker(),
            chunk_size=1024,
        )
        assert len(deltas) > 0
        assert sum(deltas) == 10_000

    def test_small_chunk_size(self, served_files, tmp_path):
        """Using a small chunk size still produces the correct file."""
        dest = tmp_path / "medium.bin"
        download_file(
            f"{served_files['base_url']}/medium.bin",
            dest,
            chunk_size=128,
        )
        assert dest.read_bytes() == b"x" * 10_000

    def test_skip_existing(self, served_files, tmp_path):
        """When skip_existing=True and file exists, download is skipped."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"already here")

        result = download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
            skip_existing=True,
        )
        assert result == dest
        # Content should NOT have been overwritten.
        assert dest.read_bytes() == b"already here"

    def test_force_overrides_skip_existing(self, served_files, tmp_path):
        """force=True re-downloads even when file exists."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"old content")

        download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
            skip_existing=True,
            force=True,
        )
        assert dest.read_bytes() == b"hello world"

    def test_force_overwrites_existing(self, served_files, tmp_path):
        """force=True overwrites an existing file."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"old content")

        download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
            force=True,
        )
        assert dest.read_bytes() == b"hello world"

    def test_http_404_raises(self, served_files, tmp_path):
        """HTTP 404 raises an httpx.HTTPStatusError."""
        dest = tmp_path / "out" / "missing.bin"
        with pytest.raises(httpx.HTTPStatusError):
            download_file(f"{served_files['base_url']}/nonexistent", dest)
        # No partial file should remain.
        assert list(dest.parent.iterdir()) == []

    def test_failed_stream_removes_part_file(self, tmp_path):
        """A body that fails partway leaves no .part file behind."""

        class FailingStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"partial"
                raise httpx.ReadError("connection lost")

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, stream=FailingStream())

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                await async_download_file(
                    "http://test/f.bin",
                    tmp_path / "f.bin",
                    chunk_size=1,
                    client=client,
                )

        with pytest.raises(httpx.ReadError):
            asyncio.run(_run())
        assert list(tmp_path.iterdir()) == []

    def test_concurrent_downloads_to_same_dest(self, tmp_path):
        """Two downloads to one dest don't share a .part file."""
        fills = iter([b"a", b"b"])

        class SlowStream(httpx.AsyncByteStream):
            def __init__(self, fill: bytes) -> None:
                self._fill = fill

            async def __aiter__(self):
                for _ in range(8):
                    yield self._fill * 4
                    await asyncio.sleep(0)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, stream=SlowStream(next(fills)))

        dest = tmp_path / "f.bin"

        async def _run() -> list:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                return await asyncio.gather(
                    *(
                        async_download_file(
                            "http://test/f.bin", dest, chunk_size=4, client=client
                        )
                        for _ in range(2)
                    )
                )

        assert asyncio.run(_run()) == [dest, dest]
        assert dest.read_bytes() in (b"a" * 32, b"b" * 32)
        assert list(tmp_path.iterdir()) == [dest]

    def test_no_progress_callback(self, served_files, tmp_path):
        """Download works fine without a progress callback."""
        dest = tmp_path / "small.bin"
        result = download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
            progress_callback=None,
        )
        assert result == dest
        assert dest.read_bytes() == b"hello world"

    def test_on_total_reports_content_length(self, served_files, tmp_path):
        """on_total receives the size from the GET response, before any data."""
        events: list[tuple[str, int | None]] = []

        class Tracker:
            def on_total(self, total_bytes: int | None) -> None:
                events.append(("total", total_bytes))

            def on_progress(self, bytes_delta: int) -> None:
                events.append(("progress", bytes_delta))

        download_file(
            f"{served_files['base_url']}/medium.bin",
            tmp_path / "medium.bin",
            progress_callback=Tracker(),
        )
        assert events == [("total", 10_000), ("progress", 10_000)]

    def test_on_total_ignores_encoded_length(self, tmp_path):
        """Content-Length of an encoded body is not the decoded size."""
        body = gzip.compress(b"y" * 5000)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, content=body, headers={"Content-Encoding": "gzip"}
            )

        totals: list[int | None] = []

        class Tracker:
            def on_total(self, total_bytes: int | None) -> None:
                totals.append(total_bytes)

            def on_progress(self, bytes_delta: int) -> None:
                pass

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                await async_download_file(
                    "http://test/g.bin",
                    tmp_path / "g.bin",
                    progress_callback=Tracker(),
                    client=client,
                )

        asyncio.run(_run())
        assert totals == [None]
        assert (tmp_path / "g.bin").read_bytes() == b"y" * 5000


# ---------------------------------------------------------------------------
# download_batch
# ---------------------------------------------------------------------------


class TestDownloadBatch:
    def test_single_file(self, served_files, tmp_path):
        """download_batch with a single file."""
        dest = tmp_path / "small.bin"
        requests = [
            DownloadRequest(url=f"{served_files['base_url']}/small.bin", dest=dest),
        ]
        results = download_batch(requests)
        assert results == [
            FileResult(
                filename=dest.name,
                response=DownloadResult(request=requests[0], path=dest),
            )
        ]
        assert dest.read_bytes() == b"hello world"

    def test_multiple_files(self, served_files, tmp_path):
        """download_batch downloads multiple files in parallel."""
        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
            DownloadRequest(
                url=f"{served_files['base_url']}/medium.bin",
                dest=tmp_path / "medium.bin",
            ),
        ]
        results = download_batch(requests, parallel=2)
        assert [r.response for r in results] == [
            DownloadResult(request=req, path=req.dest) for req in requests
        ]
        assert all(r.error is None for r in results)
        assert (tmp_path / "small.bin").read_bytes() == b"hello world"
        assert (tmp_path / "medium.bin").read_bytes() == b"x" * 10_000

    def test_parallel_capped_to_file_count(self, served_files, tmp_path):
        """Semaphore should not exceed the number of files."""
        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
        ]
        with patch(
            "asyncio.Semaphore",
            wraps=asyncio.Semaphore,
        ) as mock_sem:
            download_batch(requests, parallel=8)
            mock_sem.assert_called_once_with(1)

    def test_batch_progress_callback(self, served_files, tmp_path):
        """Batch progress callbacks are invoked correctly."""
        started: list[str] = []
        completed: list[str] = []
        progress_deltas: dict[str, list[int]] = {}

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                started.append(filename)

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                progress_deltas.setdefault(filename, []).append(bytes_delta)

            def on_file_complete(self, filename: str) -> None:
                completed.append(filename)

            def on_file_error(self, filename: str, error: Exception) -> None:
                pass

        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
        ]
        download_batch(requests, parallel=1, progress=Tracker())
        assert "small.bin" in started
        assert "small.bin" in completed
        assert sum(progress_deltas.get("small.bin", [])) == 11  # len(b"hello world")

    def test_error_does_not_block_others(self, served_files, tmp_path):
        """One failed download does not prevent others from completing."""
        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
            DownloadRequest(
                url=f"{served_files['base_url']}/nonexistent",
                dest=tmp_path / "missing.bin",
            ),
        ]

        errors: list[str] = []

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                pass

            def on_file_complete(self, filename: str) -> None:
                pass

            def on_file_error(self, filename: str, error: Exception) -> None:
                errors.append(filename)

        results = download_batch(requests, parallel=2, progress=Tracker())
        assert [r.filename for r in results] == ["small.bin", "missing.bin"]
        assert results[0].response == DownloadResult(
            request=requests[0], path=tmp_path / "small.bin"
        )
        assert results[0].error is None
        assert results[1].response is None
        assert isinstance(results[1].error, httpx.HTTPStatusError)
        assert (tmp_path / "small.bin").read_bytes() == b"hello world"
        assert "missing.bin" in errors

    def test_skip_existing_in_batch(self, served_files, tmp_path):
        """Existing files are skipped and flagged; new ones are downloaded."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"pre-existing")

        requests = [
            DownloadRequest(url=f"{served_files['base_url']}/small.bin", dest=dest),
            DownloadRequest(
                url=f"{served_files['base_url']}/medium.bin",
                dest=tmp_path / "medium.bin",
            ),
        ]
        completed: list[str] = []

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                pass

            def on_file_complete(self, filename: str) -> None:
                completed.append(filename)

            def on_file_error(self, filename: str, error: Exception) -> None:
                pass

        results = download_batch(requests, skip_existing=True, progress=Tracker())
        assert [r.response for r in results] == [
            DownloadResult(request=requests[0], path=dest, skipped=True),
            DownloadResult(request=requests[1], path=tmp_path / "medium.bin"),
        ]
        assert dest.read_bytes() == b"pre-existing"
        assert (tmp_path / "medium.bin").read_bytes() == b"x" * 10_000
        assert sorted(completed) == ["medium.bin", "small.bin"]

    def test_force_in_batch_is_not_skipped(self, served_files, tmp_path):
        """With force, an existing file is downloaded again, not skipped."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"pre-existing")
        requests = [
            DownloadRequest(url=f"{served_files['base_url']}/small.bin", dest=dest),
        ]
        results = download_batch(requests, skip_existing=True, force=True)
        assert results[0].response == DownloadResult(request=requests[0], path=dest)
        assert dest.read_bytes() == b"hello world"

    def test_skip_existing_archive_dir_in_batch(self, served_batch_mszx, tmp_path):
        """An existing .mszx archive directory is reported as skipped."""
        existing = tmp_path / "gone"
        existing.mkdir()
        # gone.mszx isn't served, so any request would fail with a 404.
        requests = [
            DownloadRequest(
                url=f"{served_batch_mszx['base_url']}/gone.mszx",
                dest=tmp_path / "gone.mszx",
            ),
        ]
        results = download_batch(requests, store_as="msz", skip_existing=True)
        assert results[0].error is None
        assert results[0].response == DownloadResult(
            request=requests[0], path=existing, skipped=True
        )

    def test_raising_on_file_complete_is_not_a_failure(self, served_files, tmp_path):
        """A raising on_file_complete leaves the result a success.

        Its exception is logged, not reported through on_file_error, and the
        other downloads in the batch still finish.
        """
        errors: list[str] = []

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                pass

            def on_file_complete(self, filename: str) -> None:
                raise RuntimeError("callback bug")

            def on_file_error(self, filename: str, error: Exception) -> None:
                errors.append(filename)

        base = served_files["base_url"]
        requests = [
            DownloadRequest(url=f"{base}/small.bin", dest=tmp_path / "small.bin"),
            DownloadRequest(url=f"{base}/medium.bin", dest=tmp_path / "medium.bin"),
        ]
        results = download_batch(requests, parallel=1, progress=Tracker())

        assert [r.response for r in results] == [
            DownloadResult(request=req, path=req.dest) for req in requests
        ]
        assert all(r.error is None for r in results)
        assert errors == []
        assert (tmp_path / "small.bin").read_bytes() == b"hello world"
        assert (tmp_path / "medium.bin").read_bytes() == b"x" * 10_000

    def test_failures_reported_without_progress(self, served_files, tmp_path):
        """Regression test for #81: each failure stays in its input slot.

        Without a progress callback the result is the only way to learn
        which request failed and why.
        """
        base = served_files["base_url"]
        requests = [
            DownloadRequest(url=f"{base}/nonexistent", dest=tmp_path / "a.bin"),
            DownloadRequest(url=f"{base}/small.bin", dest=tmp_path / "small.bin"),
            DownloadRequest(url=f"{base}/also-missing", dest=tmp_path / "b.bin"),
        ]
        results = download_batch(requests, parallel=1)

        assert [r.filename for r in results] == ["a.bin", "small.bin", "b.bin"]
        assert [r.response for r in results] == [
            None,
            DownloadResult(request=requests[1], path=tmp_path / "small.bin"),
            None,
        ]
        assert results[1].error is None
        for failed in (results[0], results[2]):
            assert isinstance(failed.error, httpx.HTTPStatusError)
            assert failed.error.response.status_code == 404

    def test_total_from_get_response_not_head(self, tmp_path):
        """The total comes from the GET response; HEAD is never sent.

        Regression test for #67: the mstransfer server answers HEAD with 405,
        whose error body length used to be reported as the file size.
        """
        payload = b"x" * 1234
        methods: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            methods.append(request.method)
            if request.method != "GET":
                return httpx.Response(405, json={"detail": "Method Not Allowed"})
            return httpx.Response(200, content=payload)

        events: list[tuple[str, int | None]] = []

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                events.append(("start", total_bytes))

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                events.append(("total", total_bytes))

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                pass

            def on_file_complete(self, filename: str) -> None:
                events.append(("complete", None))

            def on_file_error(self, filename: str, error: Exception) -> None:
                events.append(("error", None))

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                await async_download_batch(
                    [DownloadRequest(url="http://test/f.bin", dest=tmp_path / "f.bin")],
                    progress=Tracker(),
                    client=client,
                )

        asyncio.run(_run())
        assert methods == ["GET"]
        assert events == [
            ("start", None),
            ("total", len(payload)),
            ("complete", None),
        ]

    @pytest.mark.parametrize(
        ("api_key", "expected"),
        [("secret", "Bearer secret"), (None, None)],
    )
    def test_api_key_sent_as_bearer(self, tmp_path, api_key, expected):
        """Regression test for #77: the API key reaches the GET request."""
        auth_headers: list[str | None] = []

        def handler(request: httpx.Request) -> httpx.Response:
            auth_headers.append(request.headers.get("authorization"))
            return httpx.Response(200, content=b"data")

        req = DownloadRequest(url="http://test/f.bin", dest=tmp_path / "f.bin")

        async def _run() -> list:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                return await async_download_batch([req], api_key=api_key, client=client)

        [result] = asyncio.run(_run())
        assert result.response == DownloadResult(request=req, path=req.dest)
        assert auth_headers == [expected]


# ---------------------------------------------------------------------------
# _FileProgressAdapter
# ---------------------------------------------------------------------------


class TestFileProgressAdapter:
    def test_forwards_to_batch(self):
        """Adapter forwards on_progress to batch on_file_progress."""
        calls: list[tuple[str, int]] = []

        class FakeBatch:
            def on_file_start(self, filename, total_bytes):
                pass

            def on_file_total(self, filename, total_bytes):
                pass

            def on_file_progress(self, filename, bytes_delta):
                calls.append((filename, bytes_delta))

            def on_file_complete(self, filename):
                pass

            def on_file_error(self, filename, error):
                pass

        adapter = _FileProgressAdapter("test.bin", FakeBatch())
        adapter.on_progress(1024)
        adapter.on_progress(512)
        assert calls == [("test.bin", 1024), ("test.bin", 512)]


# ---------------------------------------------------------------------------
# Format conversion (integration with mscompress)
# ---------------------------------------------------------------------------


class TestFormatConversion:
    def test_download_msz_store_as_mzml(self, served_ms_files, test_mzml, tmp_path):
        """Download .msz and decompress to .mzML."""
        dest = tmp_path / "result.msz"
        result = download_file(
            f"{served_ms_files['base_url']}/test.msz",
            dest,
            store_as="mzml",
        )
        # Extension should have been changed to .mzML.
        assert result == tmp_path / "result.mzML"
        assert result.exists()
        # Decompressed file should match the original mzML.
        assert result.stat().st_size == test_mzml.stat().st_size

    def test_download_mzml_store_as_msz(self, served_ms_files, test_msz, tmp_path):
        """Download .mzML and compress to .msz."""
        dest = tmp_path / "result.mzML"
        result = download_file(
            f"{served_ms_files['base_url']}/test.mzML",
            dest,
            store_as="msz",
        )
        assert result == tmp_path / "result.msz"
        assert result.exists()
        assert result.stat().st_size > 0

    def test_download_msz_store_as_msz_no_conversion(
        self, served_ms_files, test_msz, tmp_path
    ):
        """Download .msz with store_as='msz' — no conversion needed."""
        dest = tmp_path / "result.msz"
        result = download_file(
            f"{served_ms_files['base_url']}/test.msz",
            dest,
            store_as="msz",
        )
        assert result == dest
        assert dest.exists()
        assert dest.read_bytes() == test_msz.read_bytes()

    def test_download_store_as_none_keeps_original(
        self, served_ms_files, test_msz, tmp_path
    ):
        """Download with store_as=None keeps file as-is."""
        dest = tmp_path / "result.msz"
        result = download_file(
            f"{served_ms_files['base_url']}/test.msz",
            dest,
            store_as=None,
        )
        assert result == dest
        assert dest.read_bytes() == test_msz.read_bytes()

    def test_no_intermediate_file_left(self, served_ms_files, tmp_path):
        """Intermediate temp file is cleaned up after conversion."""
        out_dir = tmp_path / "clean_output"
        out_dir.mkdir()
        dest = out_dir / "result.msz"
        download_file(
            f"{served_ms_files['base_url']}/test.msz",
            dest,
            store_as="mzml",
        )
        # No .part or temp .msz file should remain.
        remaining = list(out_dir.iterdir())
        assert len(remaining) == 1
        assert remaining[0].suffix == ".mzML"

    def test_batch_store_as_forwarded(self, served_ms_files, test_mzml, tmp_path):
        """download_batch forwards store_as to download_file."""
        requests = [
            DownloadRequest(
                url=f"{served_ms_files['base_url']}/test.msz",
                dest=tmp_path / "result.msz",
            ),
        ]
        results = download_batch(requests, store_as="mzml")
        assert [r.response for r in results] == [
            DownloadResult(request=requests[0], path=tmp_path / "result.mzML")
        ]
        assert (tmp_path / "result.mzML").stat().st_size == test_mzml.stat().st_size

    def test_download_mszx_store_as_mzml(self, served_ms_files, test_mzml, tmp_path):
        """Download .mszx and decompress inner spectra to .mzML."""
        dest = tmp_path / "result.mszx"
        result = download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="mzml",
        )
        assert result == tmp_path / "result.mzML"
        assert result.exists()
        assert result.stat().st_size == test_mzml.stat().st_size

    def test_download_mszx_store_as_msz(self, served_ms_files, test_msz, tmp_path):
        """Download .mszx and extract inner .msz — bytes match the original."""
        dest = tmp_path / "result.mszx"
        result = download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="msz",
        )
        assert result == tmp_path / "result.msz"
        assert result.exists()
        # Inner spectra.msz is a byte-for-byte copy of test.msz (conftest).
        assert result.read_bytes() == test_msz.read_bytes()

    def test_download_mszx_store_as_mszx_no_conversion(
        self, served_ms_files, test_mszx, tmp_path
    ):
        """Download .mszx with store_as='mszx' — no conversion, bytes match."""
        dest = tmp_path / "result.mszx"
        result = download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="mszx",
        )
        assert result == dest
        assert dest.read_bytes() == test_mszx.read_bytes()

    def test_download_mszx_store_as_none_keeps_original(
        self, served_ms_files, test_mszx, tmp_path
    ):
        """Download .mszx with store_as=None keeps file as-is."""
        dest = tmp_path / "result.mszx"
        result = download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as=None,
        )
        assert result == dest
        assert dest.read_bytes() == test_mszx.read_bytes()

    def test_no_intermediate_file_left_mszx(self, served_ms_files, tmp_path):
        """After mszx→mzml, only the final .mzML remains in the output dir."""
        out_dir = tmp_path / "clean_output_mszx"
        out_dir.mkdir()
        dest = out_dir / "result.mszx"
        download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="mzml",
        )
        remaining = list(out_dir.iterdir())
        assert len(remaining) == 1
        assert remaining[0].suffix == ".mzML"

    def test_batch_mszx_store_as_mzml_converts(
        self, served_ms_files, test_mzml, tmp_path
    ):
        """Regression: batch .mszx URL + store_as='mzml' must convert, not no-op."""
        requests = [
            DownloadRequest(
                url=f"{served_ms_files['base_url']}/test.mszx",
                dest=tmp_path / "result.mszx",
            ),
        ]
        results = download_batch(requests, store_as="mzml")
        assert [r.response for r in results] == [
            DownloadResult(request=requests[0], path=tmp_path / "result.mzML")
        ]
        # Not silently kept as mszx.
        assert not (tmp_path / "result.mszx").exists()
        assert (tmp_path / "result.mzML").stat().st_size == test_mzml.stat().st_size

    def test_msz_to_mszx_raises(self, served_ms_files, tmp_path):
        """Converting msz → mszx is out of scope and raises NotImplementedError."""
        dest = tmp_path / "result.msz"
        with pytest.raises(NotImplementedError):
            download_file(
                f"{served_ms_files['base_url']}/test.msz",
                dest,
                store_as="mszx",
            )

    def test_batch_reports_unsupported_conversion(self, served_ms_files, tmp_path):
        """Regression test for #81: the batch result carries the conversion error."""
        requests = [
            DownloadRequest(
                url=f"{served_ms_files['base_url']}/test.msz",
                dest=tmp_path / "result.msz",
            ),
        ]
        [result] = download_batch(requests, store_as="mszx")
        assert result.filename == "result.msz"
        assert result.response is None
        assert isinstance(result.error, NotImplementedError)

    def test_mzml_to_mszx_raises(self, served_ms_files, tmp_path):
        """Converting mzml → mszx is out of scope and raises NotImplementedError."""
        dest = tmp_path / "result.mzML"
        with pytest.raises(NotImplementedError):
            download_file(
                f"{served_ms_files['base_url']}/test.mzML",
                dest,
                store_as="mszx",
            )

    def test_malformed_mszx_cleans_up(self, served_ms_files, tmp_path):
        """A malformed .mszx archive raises and leaves no files behind."""
        # Overwrite the served file with invalid tar bytes.
        (served_ms_files["serve_dir"] / "broken.mszx").write_bytes(b"not a tar")

        out_dir = tmp_path / "broken_output"
        out_dir.mkdir()
        dest = out_dir / "broken.mszx"

        with pytest.raises(Exception):  # noqa: B017, PT011
            download_file(
                f"{served_ms_files['base_url']}/broken.mszx",
                dest,
                store_as="mzml",
            )

        # No .part, no partial mzML, no leftover mszx in the output dir.
        assert list(out_dir.iterdir()) == []


# ---------------------------------------------------------------------------
# Multi-member (batch v2) .mszx archives
# ---------------------------------------------------------------------------


def _write_batch_mszx(path, members):
    """Write a v2 batch .mszx whose *members* map entry name → source file."""
    manifest = json.dumps(
        {
            "version": "2.0",
            "container": "batch",
            "spectra_files": [{"entry": entry} for entry in members],
        }
    ).encode()
    with tarfile.open(path, "w") as tar:
        info = tarfile.TarInfo(name="manifest.json")
        info.size = len(manifest)
        tar.addfile(info, io.BytesIO(manifest))
        for entry, src in members.items():
            info = tar.gettarinfo(str(src), arcname=entry)
            # gettarinfo turns "\\" into "/" on Windows; keep the entry verbatim.
            info.name = entry
            with open(src, "rb") as f:
                tar.addfile(info, f)


@pytest.fixture()
def served_batch_mszx(served_ms_files, test_mzml, tmp_path):
    """Serve batch archives built by mscompress.

    ``batch.mszx`` has members ``a.msz`` and ``b.msz``; ``batch2.mszx`` has
    ``a.msz`` and ``z.msz``, so the two share a member name.
    """
    inputs = tmp_path / "batch_inputs"
    inputs.mkdir()
    for name in ("a", "b", "z"):
        (inputs / name).mkdir()
        shutil.copy(test_mzml, inputs / name / f"{name}.mzML")
    compress_batch(
        [inputs / "a" / "a.mzML", inputs / "b" / "b.mzML"],
        served_ms_files["serve_dir"] / "batch.mszx",
    )
    compress_batch(
        [inputs / "a" / "a.mzML", inputs / "z" / "z.mzML"],
        served_ms_files["serve_dir"] / "batch2.mszx",
    )
    return served_ms_files


class TestBatchMszx:
    def test_store_as_msz_writes_archive_dir(self, served_batch_mszx, tmp_path):
        """Members are written to dest.parent/<dest stem>/<entry stem>.msz."""
        out_dir = tmp_path / "out"
        result = download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            out_dir / "batch.mszx",
            store_as="msz",
        )
        assert result == out_dir / "batch"
        # Only the archive directory remains: no staging dirs, no archive.
        assert list(out_dir.iterdir()) == [result]
        assert sorted(p.name for p in result.iterdir()) == ["a.msz", "b.msz"]

        archive = served_batch_mszx["serve_dir"] / "batch.mszx"
        with tarfile.open(archive) as tar:
            for path in result.iterdir():
                member = tar.extractfile(path.name)
                assert member is not None
                assert path.read_bytes() == member.read()

    def test_store_as_mzml_writes_archive_dir(
        self, served_batch_mszx, test_mzml, tmp_path
    ):
        """Members are decompressed to dest.parent/<dest stem>/<entry stem>.mzML."""
        out_dir = tmp_path / "out"
        result = download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            out_dir / "batch.mszx",
            store_as="mzml",
        )
        assert result == out_dir / "batch"
        assert list(out_dir.iterdir()) == [result]
        assert sorted(p.name for p in result.iterdir()) == ["a.mzML", "b.mzML"]
        for path in result.iterdir():
            assert path.read_bytes() == test_mzml.read_bytes()

    def test_store_as_none_keeps_archive(self, served_batch_mszx, tmp_path):
        """Without store_as the batch archive is saved as-is."""
        dest = tmp_path / "batch.mszx"
        result = download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            dest,
        )
        assert result == dest
        archive = served_batch_mszx["serve_dir"] / "batch.mszx"
        assert dest.read_bytes() == archive.read_bytes()

    def test_does_not_touch_sibling_files(self, served_batch_mszx, tmp_path):
        """Files next to the archive directory are left alone."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        (out_dir / "a.msz").write_bytes(b"unrelated")
        download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            out_dir / "batch.mszx",
            store_as="msz",
        )
        assert (out_dir / "a.msz").read_bytes() == b"unrelated"

    def test_replaces_existing_archive_dir(self, served_batch_mszx, tmp_path):
        """An existing archive directory is replaced as a whole."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        old = out_dir / "batch"
        old.mkdir()
        (old / "a.msz").write_bytes(b"stale")
        (old / "old.msz").write_bytes(b"stale")
        result = download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            out_dir / "batch.mszx",
            store_as="msz",
        )
        assert sorted(p.name for p in result.iterdir()) == ["a.msz", "b.msz"]
        assert (result / "a.msz").read_bytes() != b"stale"
        assert list(out_dir.iterdir()) == [result]

    def test_skip_existing_archive_dir_skips_download(
        self, served_batch_mszx, tmp_path
    ):
        """An existing archive directory is trusted without fetching the URL."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        existing = out_dir / "gone"
        existing.mkdir()
        (existing / "a.msz").write_bytes(b"existing")
        # gone.mszx isn't served, so any request would fail with a 404.
        result = download_file(
            f"{served_batch_mszx['base_url']}/gone.mszx",
            out_dir / "gone.mszx",
            store_as="msz",
            skip_existing=True,
        )
        assert result == existing
        assert (existing / "a.msz").read_bytes() == b"existing"

    def test_force_overrides_skip_existing(self, served_batch_mszx, tmp_path):
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        existing = out_dir / "batch"
        existing.mkdir()
        (existing / "a.msz").write_bytes(b"existing")
        download_file(
            f"{served_batch_mszx['base_url']}/batch.mszx",
            out_dir / "batch.mszx",
            store_as="msz",
            skip_existing=True,
            force=True,
        )
        assert (existing / "a.msz").read_bytes() != b"existing"
        assert (existing / "b.msz").exists()

    def test_archive_dir_path_is_a_file(self, served_batch_mszx, tmp_path):
        """A regular file where the archive directory should go is an error."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        (out_dir / "batch").write_bytes(b"in the way")
        with pytest.raises(FileExistsError):
            download_file(
                f"{served_batch_mszx['base_url']}/batch.mszx",
                out_dir / "batch.mszx",
                store_as="msz",
            )
        assert (out_dir / "batch").read_bytes() == b"in the way"
        assert list(out_dir.iterdir()) == [out_dir / "batch"]

    def test_colliding_member_names_raise(self, served_ms_files, test_msz, tmp_path):
        """Entries that map to the same output name fail before writing."""
        _write_batch_mszx(
            served_ms_files["serve_dir"] / "dup.mszx",
            {"a.msz": test_msz, "sub/A.msz": test_msz},
        )
        out_dir = tmp_path / "out"
        with pytest.raises(ValueError, match="both map to"):
            download_file(
                f"{served_ms_files['base_url']}/dup.mszx",
                out_dir / "dup.mszx",
                store_as="msz",
            )
        assert list(out_dir.iterdir()) == []

    def test_member_dirs_are_stripped(self, served_ms_files, test_msz, tmp_path):
        r"""Directory parts of entry names, "/" or "\", never escape the dir."""
        _write_batch_mszx(
            served_ms_files["serve_dir"] / "nested.mszx",
            {"../x.msz": test_msz, "sub/y.msz": test_msz, "..\\w.msz": test_msz},
        )
        out_dir = tmp_path / "out"
        result = download_file(
            f"{served_ms_files['base_url']}/nested.mszx",
            out_dir / "nested.mszx",
            store_as="msz",
        )
        assert result == out_dir / "nested"
        assert list(out_dir.iterdir()) == [result]
        assert sorted(p.name for p in result.iterdir()) == ["w.msz", "x.msz", "y.msz"]

    def test_uppercase_msz_suffix_is_replaced(
        self, served_ms_files, test_msz, tmp_path
    ):
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        _write_batch_mszx(
            served_ms_files["serve_dir"] / "upper.mszx",
            {"A.MSZ": test_msz, "b.msz": test_msz},
        )
        result = download_file(
            f"{served_ms_files['base_url']}/upper.mszx",
            out_dir / "upper.mszx",
            store_as="msz",
        )
        assert sorted(p.name for p in result.iterdir()) == ["A.msz", "b.msz"]

    @pytest.mark.parametrize("entry", [".msz", "..", "sub/.hidden.msz"])
    def test_unsafe_member_names_raise(
        self, served_ms_files, test_msz, tmp_path, entry
    ):
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        _write_batch_mszx(
            served_ms_files["serve_dir"] / "unsafe.mszx",
            {"a.msz": test_msz, entry: test_msz},
        )
        with pytest.raises(ValueError, match="Unsafe"):
            download_file(
                f"{served_ms_files['base_url']}/unsafe.mszx",
                out_dir / "unsafe.mszx",
                store_as="msz",
            )
        assert list(out_dir.iterdir()) == []

    def test_failed_member_leaves_existing_dir(
        self, served_ms_files, test_msz, tmp_path
    ):
        """A bad member aborts the archive and keeps the previous output."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        src = served_ms_files["serve_dir"] / "bad.mszx"
        # Declare a second member in the manifest that isn't in the tar.
        manifest = json.dumps(
            {
                "version": "2.0",
                "container": "batch",
                "spectra_files": [{"entry": "a.msz"}, {"entry": "missing.msz"}],
            }
        ).encode()
        with tarfile.open(src, "w") as tar:
            info = tarfile.TarInfo(name="manifest.json")
            info.size = len(manifest)
            tar.addfile(info, io.BytesIO(manifest))
            tar.add(str(test_msz), arcname="a.msz")

        previous = out_dir / "bad"
        previous.mkdir()
        (previous / "old.msz").write_bytes(b"previous")
        with pytest.raises(ValueError, match="missing from the archive"):
            download_file(
                f"{served_ms_files['base_url']}/bad.mszx",
                out_dir / "bad.mszx",
                store_as="msz",
            )
        assert list(out_dir.iterdir()) == [previous]
        assert [p.name for p in previous.iterdir()] == ["old.msz"]

    def test_download_batch_returns_archive_dirs(self, served_batch_mszx, tmp_path):
        """download_batch returns one path per request, in input order."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        base = served_batch_mszx["base_url"]
        requests = [
            DownloadRequest(url=f"{base}/batch.mszx", dest=out_dir / "batch.mszx"),
            DownloadRequest(url=f"{base}/test.mszx", dest=out_dir / "single.mszx"),
        ]
        results = download_batch(requests, store_as="msz", parallel=1)
        assert [r.response for r in results] == [
            DownloadResult(request=requests[0], path=out_dir / "batch"),
            DownloadResult(request=requests[1], path=out_dir / "single.msz"),
        ]

    def test_parallel_archives_sharing_member_name(self, served_batch_mszx, tmp_path):
        """Archives with a common member name don't clobber each other."""
        out_dir = tmp_path / "out"
        out_dir.mkdir()
        base = served_batch_mszx["base_url"]
        requests = [
            DownloadRequest(url=f"{base}/batch.mszx", dest=out_dir / "batch.mszx"),
            DownloadRequest(url=f"{base}/batch2.mszx", dest=out_dir / "batch2.mszx"),
        ]
        results = download_batch(requests, store_as="msz", parallel=2)
        paths = [out_dir / "batch", out_dir / "batch2"]
        assert [r.response for r in results] == [
            DownloadResult(request=req, path=path)
            for req, path in zip(requests, paths, strict=True)
        ]
        assert sorted(p.name for p in (out_dir / "batch").iterdir()) == [
            "a.msz",
            "b.msz",
        ]
        assert sorted(p.name for p in (out_dir / "batch2").iterdir()) == [
            "a.msz",
            "z.msz",
        ]
        assert sorted(out_dir.iterdir()) == paths


# ---------------------------------------------------------------------------
# async_download_file
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAsyncDownloadFile:
    async def test_basic_download(self, served_files, tmp_path):
        """Download a file and verify contents (async)."""
        dest = tmp_path / "out" / "small.bin"
        result = await async_download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
        )
        assert result == dest
        assert dest.exists()
        assert dest.read_bytes() == b"hello world"

    async def test_progress_callback(self, served_files, tmp_path):
        """Progress callback is invoked with byte deltas (async)."""
        dest = tmp_path / "medium.bin"
        deltas: list[int] = []

        class Tracker:
            def on_total(self, total_bytes: int | None) -> None:
                pass

            def on_progress(self, bytes_delta: int) -> None:
                deltas.append(bytes_delta)

        await async_download_file(
            f"{served_files['base_url']}/medium.bin",
            dest,
            progress_callback=Tracker(),
            chunk_size=1024,
        )
        assert len(deltas) > 0
        assert sum(deltas) == 10_000

    async def test_skip_existing(self, served_files, tmp_path):
        """When skip_existing=True and file exists, download is skipped (async)."""
        dest = tmp_path / "small.bin"
        dest.write_bytes(b"already here")

        result = await async_download_file(
            f"{served_files['base_url']}/small.bin",
            dest,
            skip_existing=True,
        )
        assert result == dest
        assert dest.read_bytes() == b"already here"

    async def test_format_conversion_msz_to_mzml(
        self, served_ms_files, test_mzml, tmp_path
    ):
        """Download .msz and decompress to .mzML (async)."""
        dest = tmp_path / "result.msz"
        result = await async_download_file(
            f"{served_ms_files['base_url']}/test.msz",
            dest,
            store_as="mzml",
        )
        assert result == tmp_path / "result.mzML"
        assert result.exists()
        assert result.stat().st_size == test_mzml.stat().st_size

    async def test_format_conversion_mszx_to_mzml(
        self, served_ms_files, test_mzml, tmp_path
    ):
        """Download .mszx and decompress inner spectra to .mzML (async)."""
        dest = tmp_path / "result.mszx"
        result = await async_download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="mzml",
        )
        assert result == tmp_path / "result.mzML"
        assert result.stat().st_size == test_mzml.stat().st_size

    async def test_format_conversion_mszx_to_msz(
        self, served_ms_files, test_msz, tmp_path
    ):
        """Download .mszx and extract inner .msz (async)."""
        dest = tmp_path / "result.mszx"
        result = await async_download_file(
            f"{served_ms_files['base_url']}/test.mszx",
            dest,
            store_as="msz",
        )
        assert result == tmp_path / "result.msz"
        assert result.read_bytes() == test_msz.read_bytes()

    async def test_http_404_raises(self, served_files, tmp_path):
        """HTTP 404 raises an httpx.HTTPStatusError (async)."""
        dest = tmp_path / "missing.bin"
        with pytest.raises(httpx.HTTPStatusError):
            await async_download_file(f"{served_files['base_url']}/nonexistent", dest)
        assert not dest.exists()

    async def test_http_error_keeps_server_detail(self, tmp_path):
        """Regression test for #99: an error's body is read before raising.

        The response is streamed, so without that the body is gone once the
        stream closes and callers can't show the server's ``detail``.
        """
        app = create_app(output_dir=tmp_path / "served")
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            with pytest.raises(httpx.HTTPStatusError) as excinfo:
                await async_download_file(
                    "http://test/v1/files/nope.msz",
                    tmp_path / "nope.msz",
                    client=client,
                )
        assert excinfo.value.response.json() == {"detail": "File not found"}

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            # No timeout keeps the client's own configuration.
            ({}, {"connect": 5.0, "read": 5.0, "write": 5.0, "pool": 5.0}),
            # A timeout replaces it, even when client= is passed.
            (
                {"timeout": httpx.Timeout(42.0, connect=7.0)},
                {"connect": 7.0, "read": 42.0, "write": 42.0, "pool": 42.0},
            ),
            (
                {"timeout": httpx.Timeout(None)},
                {"connect": None, "read": None, "write": None, "pool": None},
            ),
        ],
    )
    async def test_timeouts_with_client(self, tmp_path, kwargs, expected):
        """A passed timeout replaces client='s; without one, its own is kept."""
        seen: list[dict[str, float | None]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.extensions["timeout"])
            return httpx.Response(200, content=b"data")

        # A client built only for headers keeps httpx's default 5 s timeout.
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler), headers={"X-Auth": "t"}
        ) as client:
            await async_download_file(
                "http://test/f.bin", tmp_path / "f.bin", client=client, **kwargs
            )

        assert seen == [expected]

    async def test_default_timeouts_without_client(self, tmp_path):
        """Without client= or timeout, requests use 10 s connect, 300 s otherwise."""
        seen: list[dict[str, float | None]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(request.extensions["timeout"])
            return httpx.Response(200, content=b"data")

        real_client = httpx.AsyncClient

        def make_client(**kwargs: object) -> httpx.AsyncClient:
            return real_client(transport=httpx.MockTransport(handler), **kwargs)  # type: ignore[arg-type]

        with patch("mstransfer.client.utils.httpx.AsyncClient", make_client):
            await async_download_file("http://test/f.bin", tmp_path / "f.bin")

        assert seen == [{"connect": 10.0, "read": 300.0, "write": 300.0, "pool": 300.0}]


# ---------------------------------------------------------------------------
# async_download_batch
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAsyncDownloadBatch:
    async def test_single_file(self, served_files, tmp_path):
        """async_download_batch with a single file."""
        dest = tmp_path / "small.bin"
        requests = [
            DownloadRequest(url=f"{served_files['base_url']}/small.bin", dest=dest),
        ]
        results = await async_download_batch(requests)
        assert results == [
            FileResult(
                filename=dest.name,
                response=DownloadResult(request=requests[0], path=dest),
            )
        ]
        assert dest.read_bytes() == b"hello world"

    async def test_multiple_files(self, served_files, tmp_path):
        """async_download_batch downloads multiple files concurrently."""
        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
            DownloadRequest(
                url=f"{served_files['base_url']}/medium.bin",
                dest=tmp_path / "medium.bin",
            ),
        ]
        results = await async_download_batch(requests, parallel=2)
        assert [r.response for r in results] == [
            DownloadResult(request=req, path=req.dest) for req in requests
        ]
        assert all(r.error is None for r in results)
        assert (tmp_path / "small.bin").read_bytes() == b"hello world"
        assert (tmp_path / "medium.bin").read_bytes() == b"x" * 10_000

    async def test_error_does_not_block_others(self, served_files, tmp_path):
        """One failed download does not prevent others from completing (async)."""
        requests = [
            DownloadRequest(
                url=f"{served_files['base_url']}/small.bin",
                dest=tmp_path / "small.bin",
            ),
            DownloadRequest(
                url=f"{served_files['base_url']}/nonexistent",
                dest=tmp_path / "missing.bin",
            ),
        ]

        errors: list[str] = []

        class Tracker:
            def on_file_start(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_total(self, filename: str, total_bytes: int | None) -> None:
                pass

            def on_file_progress(self, filename: str, bytes_delta: int) -> None:
                pass

            def on_file_complete(self, filename: str) -> None:
                pass

            def on_file_error(self, filename: str, error: Exception) -> None:
                errors.append(filename)

        results = await async_download_batch(requests, parallel=2, progress=Tracker())
        assert [r.filename for r in results] == ["small.bin", "missing.bin"]
        assert results[0].response == DownloadResult(
            request=requests[0], path=tmp_path / "small.bin"
        )
        assert results[1].response is None
        assert isinstance(results[1].error, httpx.HTTPStatusError)
        assert (tmp_path / "small.bin").read_bytes() == b"hello world"
        assert "missing.bin" in errors


# ---------------------------------------------------------------------------
# Split (ranged) downloads
# ---------------------------------------------------------------------------


@pytest.fixture()
def range_server(tmp_path, test_msz):
    """mstransfer app (which supports Range) serving a few files over ASGI.

    Returns a dict with an ``httpx.AsyncClient`` factory, the served
    payloads, and a list recording the ``Range`` header of every request.
    """
    serve_dir = tmp_path / "range_serve"
    serve_dir.mkdir()
    big = os.urandom(200_003)  # odd size so parts are uneven
    (serve_dir / "big.msz").write_bytes(big)
    shutil.copy(test_msz, serve_dir / "test.msz")

    app = create_app(output_dir=str(serve_dir), store_as="msz")
    ranges: list[str | None] = []

    async def _record(request: httpx.Request) -> None:
        ranges.append(request.headers.get("range"))

    def make_client() -> httpx.AsyncClient:
        return httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            event_hooks={"request": [_record]},
        )

    return {"client": make_client, "big": big, "ranges": ranges}


@pytest.mark.asyncio
class TestSplitDownload:
    async def test_split_download_byte_identical(self, range_server, tmp_path):
        """A file split across N connections matches the source exactly."""
        dest = tmp_path / "out" / "big.msz"
        async with range_server["client"]() as client:
            result = await async_download_file(
                "http://test/v1/files/big.msz",
                dest,
                connections=4,
                min_part_size=1024,
                chunk_size=4096,
                client=client,
            )

        assert result == dest
        assert dest.read_bytes() == range_server["big"]
        assert not dest.with_suffix(".msz.part").exists()

        # One probe followed by one ranged GET per part.
        size = len(range_server["big"])
        step = -(-size // 4)
        expected_parts = [
            f"bytes={s}-{min(s + step, size) - 1}" for s in range(0, size, step)
        ]
        assert range_server["ranges"][0] == "bytes=0-0"
        assert sorted(range_server["ranges"][1:]) == sorted(expected_parts)

    async def test_split_progress_sums_to_size(self, range_server, tmp_path):
        """Progress deltas from all parts add up to the file size."""
        deltas: list[int] = []

        class Tracker:
            def on_total(self, total_bytes: int | None) -> None:
                pass

            def on_progress(self, bytes_delta: int) -> None:
                deltas.append(bytes_delta)

        async with range_server["client"]() as client:
            await async_download_file(
                "http://test/v1/files/big.msz",
                tmp_path / "big.msz",
                connections=3,
                min_part_size=1024,
                progress_callback=Tracker(),
                client=client,
            )
        assert sum(deltas) == len(range_server["big"])

    async def test_parts_capped_by_min_part_size(self, range_server, tmp_path):
        """Fewer parts than connections are used for smaller files."""
        async with range_server["client"]() as client:
            await async_download_file(
                "http://test/v1/files/big.msz",
                tmp_path / "big.msz",
                connections=16,
                min_part_size=100_000,
                client=client,
            )
        # 200_003 // 100_000 == 2 parts, plus the probe.
        assert len(range_server["ranges"]) == 3
        assert (tmp_path / "big.msz").read_bytes() == range_server["big"]

    async def test_small_file_falls_back_to_single_stream(self, range_server, tmp_path):
        """Files below 2 * min_part_size are fetched with one plain GET."""
        async with range_server["client"]() as client:
            await async_download_file(
                "http://test/v1/files/big.msz",
                tmp_path / "big.msz",
                connections=4,
                client=client,
            )
        # Probe, then a single un-ranged GET.
        assert range_server["ranges"] == ["bytes=0-0", None]
        assert (tmp_path / "big.msz").read_bytes() == range_server["big"]

    async def test_split_with_conversion(self, range_server, test_mzml, tmp_path):
        """Split downloads still go through the store_as conversion step."""
        async with range_server["client"]() as client:
            result = await async_download_file(
                "http://test/v1/files/test.msz",
                tmp_path / "test.msz",
                store_as="mzml",
                connections=4,
                min_part_size=1024,
                client=client,
            )
        assert result == tmp_path / "test.mzML"
        assert result.stat().st_size == test_mzml.stat().st_size
        assert len(range_server["ranges"]) > 2
        assert list(tmp_path.glob("*.part")) == []
        assert not (tmp_path / "test.msz").exists()

    async def test_fallback_when_server_ignores_range(self, served_files, tmp_path):
        """A server without Range support is downloaded in a single request."""
        ranges: list[str | None] = []

        async def _record(request: httpx.Request) -> None:
            ranges.append(request.headers.get("range"))

        dest = tmp_path / "medium.bin"
        async with httpx.AsyncClient(event_hooks={"request": [_record]}) as client:
            await async_download_file(
                f"{served_files['base_url']}/medium.bin",
                dest,
                connections=4,
                min_part_size=100,
                client=client,
            )
        assert dest.read_bytes() == b"x" * 10_000
        # The 200 probe response is reused as the download itself.
        assert ranges == ["bytes=0-0"]

    async def test_short_part_raises_and_cleans_up(self, tmp_path):
        """A part with too few bytes fails the download and removes .part."""
        size = 4096

        def handler(request: httpx.Request) -> httpx.Response:
            header = request.headers["range"]
            if header == "bytes=0-0":
                return httpx.Response(
                    206,
                    content=b"x",
                    headers={"Content-Range": f"bytes 0-0/{size}"},
                )
            start, end = (int(v) for v in header.removeprefix("bytes=").split("-"))
            # Return one byte short of the requested range.
            return httpx.Response(
                206,
                content=b"x" * (end - start),
                headers={"Content-Range": f"bytes {start}-{end}/{size}"},
            )

        dest = tmp_path / "f.msz"
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            with pytest.raises(ValueError, match="sent 1023 of 1024 bytes"):
                await async_download_file(
                    "http://test/f.msz",
                    dest,
                    connections=4,
                    min_part_size=1024,
                    client=c,
                )
        assert not dest.exists()
        assert not dest.with_suffix(".msz.part").exists()

    async def test_mismatched_content_range_raises(self, tmp_path):
        """A part whose Content-Range differs from the request is rejected."""
        size = 4096

        def handler(request: httpx.Request) -> httpx.Response:
            # Always answer with the first bytes regardless of the range.
            return httpx.Response(
                206,
                content=b"x",
                headers={"Content-Range": f"bytes 0-0/{size}"},
            )

        dest = tmp_path / "f.msz"
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            with pytest.raises(ValueError, match="Content-Range bytes 0-0/4096"):
                await async_download_file(
                    "http://test/f.msz",
                    dest,
                    connections=2,
                    min_part_size=1024,
                    client=c,
                )
        assert not dest.with_suffix(".msz.part").exists()

    async def test_part_with_different_total_raises(self, tmp_path):
        """A part from a file of another size (it changed) is rejected."""

        def handler(request: httpx.Request) -> httpx.Response:
            start, end = (int(v) for v in request.headers["range"][6:].split("-"))
            total = 4096 if request.headers["range"] == "bytes=0-0" else 8192
            return httpx.Response(
                206,
                content=b"x" * (end - start + 1),
                headers={"Content-Range": f"bytes {start}-{end}/{total}"},
            )

        dest = tmp_path / "f.msz"
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            with pytest.raises(ValueError, match="/8192"):
                await async_download_file(
                    "http://test/f.msz",
                    dest,
                    connections=2,
                    min_part_size=1024,
                    client=c,
                )
        assert not dest.with_suffix(".msz.part").exists()

    async def test_parts_send_api_key_and_if_range(self, tmp_path):
        """Every ranged part carries the API key and the probe's ETag."""
        data = os.urandom(4096)
        seen: list[tuple[str | None, str | None]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            seen.append(
                (request.headers.get("authorization"), request.headers.get("if-range"))
            )
            start, end = (int(v) for v in request.headers["range"][6:].split("-"))
            return httpx.Response(
                206,
                content=data[start : end + 1],
                headers={
                    "Content-Range": f"bytes {start}-{end}/{len(data)}",
                    "ETag": '"v1"',
                },
            )

        dest = tmp_path / "f.msz"
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            await async_download_file(
                "http://test/f.msz",
                dest,
                connections=2,
                min_part_size=1024,
                api_key="secret",
                client=c,
            )
        assert dest.read_bytes() == data
        assert seen[0] == ("Bearer secret", None)
        assert seen[1:] == [("Bearer secret", '"v1"')] * 2

    async def test_invalid_connections_raises(self, tmp_path):
        with pytest.raises(ValueError, match="connections"):
            await async_download_file(
                "http://test/f.msz", tmp_path / "f.msz", connections=0
            )

    async def test_batch_forwards_connections(self, range_server, tmp_path):
        """Batch downloads split each file independently of `parallel`."""
        requests = [
            DownloadRequest(
                url="http://test/v1/files/big.msz", dest=tmp_path / "a.msz"
            ),
            DownloadRequest(
                url="http://test/v1/files/big.msz", dest=tmp_path / "b.msz"
            ),
        ]
        async with range_server["client"]() as client:
            results = await async_download_batch(
                requests,
                parallel=2,
                connections=2,
                min_part_size=1024,
                client=client,
            )
        assert len(results) == 2
        for r in results:
            assert r.response is not None
            assert r.response.path.read_bytes() == range_server["big"]
        # Two files × (probe + 2 parts).
        assert len(range_server["ranges"]) == 6


class _Body(httpx.AsyncByteStream):
    """A response body that drops the connection after *fail_after* bytes."""

    def __init__(self, data: bytes, fail_after: int | None) -> None:
        self._data = data
        self._fail_after = fail_after

    async def __aiter__(self):
        end = len(self._data) if self._fail_after is None else self._fail_after
        for i in range(0, end, 1000):
            yield self._data[i : min(i + 1000, end)]
        if self._fail_after is not None:
            raise httpx.ReadError("connection lost")


class RangeServer:
    """A mock HTTP server for *body*, with optional byte-range support.

    Set :attr:`fail_after` to cut the next response short.
    """

    def __init__(
        self,
        body: bytes,
        *,
        etag: str | None = '"v1"',
        ranges: bool = True,
        honor_if_range: bool = True,
        sized: bool = True,
    ) -> None:
        self.body = body
        self.etag = etag
        self.ranges = ranges
        self.honor_if_range = honor_if_range
        self.sized = sized
        self.fail_after: int | None = None
        self.requests: list[httpx.Request] = []
        self.statuses: list[int] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        headers = {}
        if self.etag:
            headers["etag"] = self.etag
        body, status = self.body, 200
        range_ = request.headers.get("range")
        if_range = request.headers.get("if-range")
        unchanged = if_range is None or if_range == self.etag
        if range_ and self.ranges and (unchanged or not self.honor_if_range):
            start = int(range_.removeprefix("bytes=").removesuffix("-"))
            size = len(self.body)
            if start >= size:
                self.statuses.append(416)
                return httpx.Response(416, headers={"content-range": f"bytes */{size}"})
            body, status = self.body[start:], 206
            headers["content-range"] = f"bytes {start}-{size - 1}/{size}"
        if self.sized:
            headers["content-length"] = str(len(body))
        fail_after, self.fail_after = self.fail_after, None
        self.statuses.append(status)
        return httpx.Response(status, headers=headers, stream=_Body(body, fail_after))


class _Progress:
    def __init__(self) -> None:
        self.totals: list[int | None] = []
        self.received = 0

    def on_total(self, total_bytes: int | None) -> None:
        self.totals.append(total_bytes)

    def on_progress(self, bytes_delta: int) -> None:
        self.received += bytes_delta


def _fetch(server: RangeServer, dest, url: str = "http://test/f.bin", **kwargs):
    async def _run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(server)) as client:
            return await async_download_file(
                url, dest, chunk_size=1000, client=client, **kwargs
            )

    return asyncio.run(_run())


def _interrupt(server: RangeServer, dest, at: int = 4000, **kwargs) -> None:
    server.fail_after = at
    with pytest.raises(httpx.ReadError):
        _fetch(server, dest, **kwargs)


BODY = bytes(range(256)) * 40


class TestResume:
    def test_resumes_from_partial(self, tmp_path):
        """An interrupted download continues from the bytes it had."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        part = tmp_path / "f.bin.part"
        assert part.read_bytes() == BODY[:4000]
        assert json.loads((tmp_path / "f.bin.part.json").read_text()) == {
            "url": "http://test/f.bin",
            "etag": '"v1"',
            "total": len(BODY),
        }

        progress = _Progress()
        assert _fetch(server, dest, progress_callback=progress) == dest
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]
        assert server.requests[-1].headers["range"] == "bytes=4000-"
        assert server.requests[-1].headers["if-range"] == '"v1"'
        assert server.statuses[-1] == 206
        assert progress.totals == [len(BODY)]
        assert progress.received == len(BODY)

    def test_cancelled_download_keeps_partial(self, tmp_path):
        """Cancellation keeps a resumable partial too."""
        started = asyncio.Event()

        class Stalls(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield BODY[:3000]
                started.set()
                await asyncio.Event().wait()

        def handler(request: httpx.Request) -> httpx.Response:
            headers = {"etag": '"v1"', "content-length": str(len(BODY))}
            return httpx.Response(200, headers=headers, stream=Stalls())

        dest = tmp_path / "f.bin"

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                task = asyncio.create_task(
                    async_download_file(
                        "http://test/f.bin", dest, chunk_size=1000, client=client
                    )
                )
                await started.wait()
                await asyncio.sleep(0.05)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

        asyncio.run(_run())
        assert (tmp_path / "f.bin.part").read_bytes() == BODY[:3000]
        assert (tmp_path / "f.bin.part.json").exists()

        server = RangeServer(BODY)
        _fetch(server, dest)
        assert dest.read_bytes() == BODY
        assert server.requests[0].headers["range"] == "bytes=3000-"

    def test_server_without_ranges_restarts(self, tmp_path):
        """A server that ignores Range sends the whole file to replace the partial."""
        server = RangeServer(BODY, ranges=False)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        _fetch(server, dest)
        assert server.statuses[-1] == 200
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]

    def test_changed_file_restarts(self, tmp_path):
        """If-Range makes the server send a changed file in full."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        server.body, server.etag = b"new" * 5000, '"v2"'
        _fetch(server, dest)
        assert server.statuses[-1] == 200
        assert dest.read_bytes() == b"new" * 5000
        assert list(tmp_path.iterdir()) == [dest]

    def test_failed_restart_does_not_mislabel_partial(self, tmp_path):
        """A restart that fails early leaves no old bytes under the new ETag."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        class Raises(_Progress):
            def on_total(self, total_bytes: int | None) -> None:
                raise RuntimeError("boom")

        new = b"new" * 5000
        server.body, server.etag = new, '"v2"'
        with pytest.raises(RuntimeError):
            _fetch(server, dest, progress_callback=Raises())

        _fetch(server, dest)
        assert dest.read_bytes() == new

    def test_range_of_changed_file_is_rejected(self, tmp_path):
        """A 206 for a different file version is not appended to the partial."""
        server = RangeServer(BODY, honor_if_range=False)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        server.body, server.etag = b"new" * 5000, '"v2"'
        _fetch(server, dest)
        assert server.statuses[-2:] == [206, 200]
        assert "range" not in server.requests[-1].headers
        assert dest.read_bytes() == b"new" * 5000

    def test_range_of_resized_file_is_rejected(self, tmp_path):
        """A 206 whose Content-Range does not continue the partial restarts."""
        server = RangeServer(BODY, honor_if_range=False)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        server.body = BODY + b"more"
        _fetch(server, dest)
        assert server.statuses[-2:] == [206, 200]
        assert dest.read_bytes() == BODY + b"more"

    def test_unsatisfiable_range_restarts(self, tmp_path):
        """A 416 (the file shrank) restarts the download."""
        server = RangeServer(BODY, honor_if_range=False)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        server.body = BODY[:100]
        _fetch(server, dest)
        assert server.statuses[-2:] == [416, 200]
        assert dest.read_bytes() == BODY[:100]
        assert list(tmp_path.iterdir()) == [dest]

    @pytest.mark.parametrize(
        "kwargs",
        [{"etag": None}, {"etag": 'W/"v1"'}, {"sized": False}],
        ids=["no-etag", "weak-etag", "no-size"],
    )
    def test_unverifiable_partial_is_not_kept(self, tmp_path, kwargs):
        """Without a strong ETag and a size, a failed download keeps nothing."""
        server = RangeServer(BODY, **kwargs)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize(
        "meta",
        [
            "not json",
            '{"url": "http://test/f.bin", "etag": "\\"v1\\""}',
            '{"url": "http://test/f.bin", "etag": 1, "total": 10240}',
            '{"url": "http://test/f.bin", "etag": "\\"v1\\"", "total": 0}',
        ],
        ids=["not-json", "missing-total", "non-string-etag", "zero-total"],
    )
    def test_invalid_partial_info_restarts(self, tmp_path, meta):
        """A .part.json that does not validate is ignored, not trusted or fatal."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)
        (tmp_path / "f.bin.part.json").write_text(meta)

        _fetch(server, dest)
        assert "range" not in server.requests[-1].headers
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]

    def test_empty_file(self, tmp_path):
        """An empty file with an ETag downloads and leaves nothing behind."""
        server = RangeServer(b"")
        dest = tmp_path / "f.bin"
        assert _fetch(server, dest) == dest
        assert dest.read_bytes() == b""
        assert list(tmp_path.iterdir()) == [dest]

    def test_resume_false_keeps_nothing(self, tmp_path):
        """resume=False neither uses nor keeps a partial, and removes an old one."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest, resume=False)
        assert list(tmp_path.iterdir()) == []

        _interrupt(server, dest)
        _fetch(server, dest, resume=False)
        assert "range" not in server.requests[-1].headers
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]

    def test_failed_resume_false_keeps_old_partial(self, tmp_path):
        """A failed resume=False download leaves an earlier partial resumable."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)
        _interrupt(server, dest, at=2000, resume=False)
        assert (tmp_path / "f.bin.part").read_bytes() == BODY[:4000]

        _fetch(server, dest)
        assert server.requests[-1].headers["range"] == "bytes=4000-"
        assert dest.read_bytes() == BODY

    def test_force_discards_partial(self, tmp_path):
        """force=True starts from zero."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest)

        _fetch(server, dest, force=True)
        assert "range" not in server.requests[-1].headers
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]

    def test_partial_of_other_url_is_discarded(self, tmp_path):
        """A partial of another URL to the same dest is not resumed."""
        server = RangeServer(BODY)
        dest = tmp_path / "f.bin"
        _interrupt(server, dest, url="http://test/a/f.bin")

        _fetch(server, dest, url="http://test/b/f.bin")
        assert "range" not in server.requests[-1].headers
        assert dest.read_bytes() == BODY
        assert list(tmp_path.iterdir()) == [dest]

    def test_size_mismatch_raises(self, tmp_path):
        """A body shorter than announced fails and keeps nothing."""

        def handler(request: httpx.Request) -> httpx.Response:
            headers = {"etag": '"v1"', "content-length": "20"}
            return httpx.Response(200, headers=headers, stream=_Body(b"x" * 10, None))

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                await async_download_file(
                    "http://test/f.bin", tmp_path / "f.bin", client=client
                )

        with pytest.raises(ValueError, match="expected 20"):
            asyncio.run(_run())
        assert list(tmp_path.iterdir()) == []

    def test_unrequested_partial_response_raises(self, tmp_path):
        """A 206 to a request without a Range is not taken as the whole file."""

        def handler(request: httpx.Request) -> httpx.Response:
            headers = {
                "etag": '"v1"',
                "content-length": "10",
                "content-range": f"bytes 10-19/{len(BODY)}",
            }
            return httpx.Response(206, headers=headers, stream=_Body(BODY[10:20], None))

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                await async_download_file(
                    "http://test/f.bin", tmp_path / "f.bin", client=client
                )

        with pytest.raises(ValueError, match="without asking for a range"):
            asyncio.run(_run())
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize("resume", [True, False])
    def test_concurrent_download_does_not_touch_owned_partial(self, tmp_path, resume):
        """A second download to a dest whose partial is in use streams elsewhere."""
        stalled = asyncio.Event()

        class Stalls(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b"a" * 3000
                stalled.set()
                await asyncio.Event().wait()

        def handler(request: httpx.Request) -> httpx.Response:
            headers = {"etag": '"v1"', "content-length": str(len(BODY))}
            if request.url.path == "/stall":
                return httpx.Response(200, headers=headers, stream=Stalls())
            return httpx.Response(200, headers=headers, stream=_Body(BODY, None))

        dest = tmp_path / "f.bin"
        part = tmp_path / "f.bin.part"

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                owner = asyncio.create_task(
                    async_download_file(
                        "http://test/stall", dest, chunk_size=1000, client=client
                    )
                )
                await stalled.wait()
                await asyncio.sleep(0.05)
                await async_download_file(
                    "http://test/f.bin", dest, resume=resume, client=client
                )
                assert dest.read_bytes() == BODY
                owner.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await owner

        asyncio.run(_run())
        assert part.read_bytes() == b"a" * 3000
        assert sorted(p.name for p in tmp_path.iterdir()) == [
            "f.bin",
            "f.bin.part",
            "f.bin.part.json",
        ]

    def test_leftover_lock_file_is_removed(self, tmp_path):
        """A lock file left behind by an older mstransfer is cleaned up."""
        dest = tmp_path / "f.bin"
        (tmp_path / "f.bin.part.lock").touch()
        _fetch(RangeServer(BODY), dest)
        assert list(tmp_path.iterdir()) == [dest]

    @pytest.mark.skipif(
        sys.platform == "win32", reason="filelock tries to remove it after release"
    )
    def test_lock_file_is_removed_before_release(self, tmp_path):
        """The lock file goes while held, so nobody can lock it after release."""
        lock_exists: list[bool] = []
        release = FileLock.release

        def checked_release(self, *args, **kwargs):
            lock_exists.append(Path(self.lock_file).exists())
            return release(self, *args, **kwargs)

        with patch.object(FileLock, "release", checked_release):
            _fetch(RangeServer(BODY), tmp_path / "f.bin")
        assert lock_exists
        assert not any(lock_exists)

    @pytest.mark.skipif(
        sys.platform == "win32", reason="filelock tries to remove it after release"
    )
    def test_lock_file_unlink_failure_still_releases(self, tmp_path):
        """Failing to remove the lock file neither fails nor keeps the lock."""
        released: list[str] = []
        release, unlink = FileLock.release, Path.unlink

        def tracked_release(self, *args, **kwargs):
            if not kwargs.get("force"):  # Not the release in FileLock.__del__.
                released.append(self.lock_file)
            return release(self, *args, **kwargs)

        def failing_unlink(self, *args, **kwargs):
            if self.name.endswith(".lock"):
                raise PermissionError(self)
            return unlink(self, *args, **kwargs)

        dest = tmp_path / "f.bin"
        with (
            patch.object(FileLock, "release", tracked_release),
            patch.object(Path, "unlink", failing_unlink),
        ):
            _fetch(RangeServer(BODY), dest)
        assert dest.read_bytes() == BODY
        assert released == [str(tmp_path / "f.bin.part.lock")]

    def test_cleanup_failure_still_releases(self, tmp_path):
        """A failure removing the partial still releases the lock."""
        released: list[str] = []
        release, unlink = FileLock.release, Path.unlink

        def tracked_release(self, *args, **kwargs):
            if not kwargs.get("force"):  # Not the release in FileLock.__del__.
                released.append(self.lock_file)
            return release(self, *args, **kwargs)

        def failing_unlink(self, *args, **kwargs):
            if self.name.endswith(".part"):
                raise PermissionError(self)
            return unlink(self, *args, **kwargs)

        # Without an ETag the partial is not kept, so it is removed.
        server = RangeServer(BODY, etag=None)
        server.fail_after = 4000
        with (
            patch.object(FileLock, "release", tracked_release),
            patch.object(Path, "unlink", failing_unlink),
            pytest.raises(PermissionError),
        ):
            _fetch(server, tmp_path / "f.bin")
        assert released == [str(tmp_path / "f.bin.part.lock")]

    def test_resumes_from_mstransfer_server(self, tmp_path):
        """Resume works end to end against the mstransfer server."""
        served = tmp_path / "served"
        served.mkdir()
        (served / "run.msz").write_bytes(BODY)
        app = httpx.ASGITransport(app=create_app(output_dir=served))
        cut = [4000]
        requests: list[httpx.Request] = []
        statuses: list[int] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            resp = await app.handle_async_request(request)
            statuses.append(resp.status_code)
            body = await resp.aread()
            fail_after = cut.pop() if cut else None
            return httpx.Response(
                resp.status_code, headers=resp.headers, stream=_Body(body, fail_after)
            )

        dest = tmp_path / "out" / "run.msz"

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                with pytest.raises(httpx.ReadError):
                    await async_download_file(
                        "http://test/v1/files/run.msz",
                        dest,
                        chunk_size=1000,
                        client=client,
                    )
                await async_download_file(
                    "http://test/v1/files/run.msz", dest, client=client
                )

        asyncio.run(_run())
        assert dest.read_bytes() == BODY
        assert requests[-1].headers["range"] == "bytes=4000-"
        assert statuses == [200, 206]
        assert list(dest.parent.iterdir()) == [dest]

    def test_resumes_served_file_from_mstransfer_server(self, tmp_path):
        """A ServedFile stored as an extensionless blob resumes under its name."""
        blob = tmp_path / "blobs" / "cdef0123"
        blob.parent.mkdir()
        blob.write_bytes(BODY)

        class BlobProvider:
            async def list_files(self) -> list:
                return []

            async def get_file(self, filename: str) -> ServedFile | None:
                if filename != "run.msz":
                    return None
                return ServedFile(path=blob, name=filename)

        app = httpx.ASGITransport(
            app=create_app(output_dir=tmp_path / "out", file_provider=BlobProvider())
        )
        cut = [4000]
        responses: list[httpx.Response] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            resp = await app.handle_async_request(request)
            responses.append(resp)
            body = await resp.aread()
            fail_after = cut.pop() if cut else None
            return httpx.Response(
                resp.status_code, headers=resp.headers, stream=_Body(body, fail_after)
            )

        dest = tmp_path / "dl" / "run.msz"

        async def _run() -> None:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(handler)
            ) as client:
                with pytest.raises(httpx.ReadError):
                    await async_download_file(
                        "http://test/v1/files/run.msz",
                        dest,
                        chunk_size=1000,
                        client=client,
                    )
                await async_download_file(
                    "http://test/v1/files/run.msz", dest, client=client
                )

        asyncio.run(_run())
        assert dest.read_bytes() == BODY
        assert [r.status_code for r in responses] == [200, 206]
        assert all(
            r.headers["content-disposition"] == 'attachment; filename="run.msz"'
            for r in responses
        )
        assert list(dest.parent.iterdir()) == [dest]
