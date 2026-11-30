from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, runtime_checkable

import aiofiles
import httpx
from filelock import BaseFileLock, FileLock, Timeout
from pydantic import BaseModel, Field, ValidationError

from mstransfer.client.results import FileResult
from mstransfer.client.utils import ThrottledCallback, optional_client
from mstransfer.store import DownloadFormat, StorePlan

__all__ = [
    "BatchDownloadProgress",
    "DownloadFormat",
    "DownloadProgressCallback",
    "DownloadRequest",
    "DownloadResult",
    "PartialDownloadError",
    "async_download_batch",
    "async_download_file",
    "download_batch",
    "download_file",
]

logger = logging.getLogger(__name__)


@runtime_checkable
class DownloadProgressCallback(Protocol):
    """Callback protocol for observing single-file download progress."""

    def on_total(self, total_bytes: int | None) -> None: ...
    def on_progress(self, bytes_delta: int) -> None: ...


@runtime_checkable
class BatchDownloadProgress(Protocol):
    """Callback protocol for observing batch download progress."""

    def on_file_start(self, filename: str, total_bytes: int | None) -> None: ...
    def on_file_total(self, filename: str, total_bytes: int | None) -> None: ...
    def on_file_progress(self, filename: str, bytes_delta: int) -> None: ...
    def on_file_complete(self, filename: str) -> None: ...
    def on_file_error(self, filename: str, error: Exception) -> None: ...


@dataclass
class DownloadRequest:
    """A single download request: URL to fetch and local destination path."""

    url: str
    dest: Path


@dataclass
class DownloadResult:
    """A completed download: the request and where its output was written.

    *skipped* is *True* when the output already existed and nothing was
    downloaded (see *skip_existing*).
    """

    request: DownloadRequest
    path: Path
    skipped: bool = False


class _PartialInfo(BaseModel):
    """What a resumable .part file holds: the start of *url*'s *total*-byte body.

    *etag* is the strong `ETag` the body was sent with, so a resumed range
    can be checked against it.
    """

    url: str
    etag: str
    total: int = Field(gt=0)


class PartialDownloadError(RuntimeError):
    """Raised when a ranged part does not match the requested byte range."""


def _parse_content_range(value: str | None) -> tuple[int, int, int] | None:
    """Parse `bytes start-end/size` into a tuple, or *None* if invalid."""
    if not value:
        return None
    unit, _, spec = value.strip().partition(" ")
    span, _, total = spec.partition("/")
    first, _, last = span.partition("-")
    if unit.lower() != "bytes" or not (
        first.isdigit() and last.isdigit() and total.isdigit()
    ):
        return None
    return int(first), int(last), int(total)


def _split_ranges(size: int, parts: int) -> list[tuple[int, int]]:
    """Split *size* bytes into *parts* contiguous inclusive byte ranges."""
    step = -(-size // parts)  # ceil division
    return [(s, min(s + step, size) - 1) for s in range(0, size, step)]


async def _download_range(
    client: httpx.AsyncClient,
    url: str,
    part_path: Path,
    start: int,
    end: int,
    *,
    headers: dict[str, str],
    timeout: httpx.Timeout | None,
    chunk_size: int,
    throttled: ThrottledCallback | None,
) -> None:
    """Fetch bytes `start..end` (inclusive) and write them at *start*."""
    expected = end - start + 1
    written = 0
    request_headers = {**headers, "Range": f"bytes={start}-{end}"}
    async with client.stream(
        "GET",
        url,
        headers=request_headers,
        timeout=httpx.USE_CLIENT_DEFAULT if timeout is None else timeout,
    ) as resp:
        if resp.is_error:
            await resp.aread()
        resp.raise_for_status()
        content_range = _parse_content_range(resp.headers.get("content-range"))
        if resp.status_code != 206 or content_range is None:
            raise PartialDownloadError(
                f"Server did not honor range {start}-{end} (status {resp.status_code})"
            )
        if content_range[:2] != (start, end):
            raise PartialDownloadError(
                f"Requested range {start}-{end}, got "
                f"{content_range[0]}-{content_range[1]}"
            )

        # Each part has its own handle so writes at different offsets
        # never share a file position.
        async with aiofiles.open(part_path, "r+b") as f:
            await f.seek(start)
            async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                written += len(chunk)
                if written > expected:
                    raise PartialDownloadError(
                        f"Range {start}-{end} returned more than {expected} bytes"
                    )
                await f.write(chunk)
                if throttled:
                    throttled(len(chunk))

    if written != expected:
        raise PartialDownloadError(
            f"Range {start}-{end} returned {written} of {expected} bytes"
        )


async def _download_split(
    client: httpx.AsyncClient,
    url: str,
    part_path: Path,
    size: int,
    parts: int,
    *,
    headers: dict[str, str],
    timeout: httpx.Timeout | None,
    chunk_size: int,
    throttled: ThrottledCallback | None,
) -> None:
    """Download *url* as *parts* concurrent ranged GETs into *part_path*."""
    # Preallocate so every part can seek to its offset independently.
    async with aiofiles.open(part_path, "wb") as f:
        await f.truncate(size)

    tasks = [
        asyncio.ensure_future(
            _download_range(
                client,
                url,
                part_path,
                start,
                end,
                headers=headers,
                timeout=timeout,
                chunk_size=chunk_size,
                throttled=throttled,
            )
        )
        for start, end in _split_ranges(size, parts)
    ]

    # Fail fast: on the first error, cancel the remaining parts.
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    for t in done:
        exc = t.exception()
        if exc is not None:
            raise exc


async def async_download_file(
    url: str,
    dest: Path,
    *,
    store_as: DownloadFormat | None = None,
    chunk_size: int = 1_048_576,
    connections: int = 1,
    min_part_size: int = 8_388_608,
    timeout: httpx.Timeout | None = None,
    progress_callback: DownloadProgressCallback | None = None,
    skip_existing: bool = False,
    force: bool = False,
    resume: bool = True,
    api_key: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> Path:
    """Download a single file from *url* to *dest* (async).

    The file is streamed to a temporary `.part` file first, then atomically
    renamed (or converted) to the final destination on success.

    With *resume*, an interrupted download keeps its partial `.part` file
    (and a `.part.json` describing it) next to *dest*, and a later call
    continues from the bytes already received.  A partial is only kept when
    the server sent a strong `ETag` and the body size, and it is only
    resumed with an `If-Range` request carrying that `ETag`.  If the
    server does not support ranges, or the file changed, the download
    restarts from zero.  The finished file must have exactly the expected
    size.

    Args:
        url: The URL to download from.
        dest: The local path where the file should be saved.  If *store_as*
            requires a format conversion, the extension will be adjusted
            automatically.
        store_as: Desired output format — `"msz"`, `"mzml"`, `"mszx"`, or
            *None* to keep the file as-is.  When set, the downloaded file
            is converted after download using **mscompress**.  Conversion
            *to* `"mszx"` is only supported when the source is already
            `.mszx` (no-op).  When a multi-member (batch) `.mszx` is
            stored as `"msz"` or `"mzml"`, its members are written to a
            directory named after the archive,
            `dest.parent/<dest stem>/<entry stem>.<ext>`.  The directory
            appears only once every member is written, and replaces any
            existing directory of that name.
        chunk_size: Number of bytes per read chunk (default 1 MiB).
        connections: Number of concurrent HTTP connections used to fetch
            this file via `Range` requests (default 1, a single stream).
            Falls back to a single stream if the server does not support
            ranges or the file is too small to split.  A split download is
            not resumable: its partial is discarded if it fails.
        min_part_size: Minimum bytes per ranged part (default 8 MiB); limits
            how many connections a small file is split across.
        timeout: Timeouts for the request, replacing *client*'s; pass
            `httpx.Timeout(None)` for no limit.  If *None*, *client*'s
            timeouts are used (10 s connect, 300 s otherwise, without
            *client*).
        progress_callback: Optional callback.  `on_total` is invoked once
            the server responds, with the file size (or *None* if unknown);
            `on_progress` is invoked with byte deltas per chunk.  A resumed
            download first reports the bytes it already had as one delta.
        skip_existing: If *True* and the final destination already exists,
            skip the download.  For an `.mszx` stored as `"msz"` or
            `"mzml"`, an existing archive directory (see *store_as*) also
            counts.
        force: If *True*, re-download even if the destination already exists
            (overrides *skip_existing*), discarding any partial download.
        resume: If *True* (the default), resume a partial download of *url*
            to *dest* and keep this one's partial if it is interrupted.  Only
            one download to *dest* at a time can do so; a concurrent one uses
            a private `.part` file that is never resumed.  If *False*, start
            from zero and keep nothing on failure; on success, remove the
            partial an earlier download left, unless one is using it.
        api_key: Optional API key, sent as `Authorization: Bearer <key>`.
        client: Optional `httpx.AsyncClient` to reuse; a temporary one is
            created and closed otherwise.

    Returns:
        The final destination path (may differ from *dest* if the extension
        was adjusted for format conversion), or the archive directory for a
        multi-member `.mszx`.

    Raises:
        NotImplementedError: The source cannot be converted to *store_as*.
        ValueError: Two members of a multi-member `.mszx` map to the same
            output name (raised before anything is written), the downloaded
            size does not match the size the server announced, or the server
            sent part of the file when it was not asked to.
    """
    if connections < 1:
        raise ValueError(f"connections must be >= 1, got {connections}")
    if min_part_size < 1:
        raise ValueError(f"min_part_size must be >= 1, got {min_part_size}")

    plan = StorePlan.for_download(url, dest, store_as)

    # Skip if the output already exists and we're not forcing.
    if not force and skip_existing and (existing := plan.existing()) is not None:
        logger.info("Skipping existing output: %s", existing)
        return existing

    # Ensure the parent directory exists.
    plan.final_dest.parent.mkdir(parents=True, exist_ok=True)

    # A resumable download streams to plan.part_path, described by a metadata
    # file, while it holds an exclusive lock, so only one download to *dest* at
    # a time owns them.  Any other download writes to a unique .part file that
    # is never resumed, so concurrent downloads to one dest never share it.
    part_path = plan.unique_part_path()
    meta_path = plan.part_path.with_name(plan.part_path.name + ".json")
    lock_path = plan.part_path.with_name(plan.part_path.name + ".lock")
    lock: BaseFileLock | None = None
    if resume:
        candidate = FileLock(lock_path, timeout=0)
        try:
            candidate.acquire()
        except Timeout:
            pass
        else:
            lock = candidate
            part_path = plan.part_path

    # What a partial from an earlier attempt claims to be: the bytes of a
    # *total*-byte body of *url*, as identified by *etag*.
    offset = 0
    etag: str | None = None
    total: int | None = None
    expected_range = ""
    if lock is not None and not force:
        info: _PartialInfo | None
        try:
            info = _PartialInfo.model_validate_json(meta_path.read_text())
            offset = part_path.stat().st_size
        except (OSError, ValidationError):
            info = None
        if info is not None and info.url == url and 0 < offset < info.total:
            etag, total = info.etag, info.total
            expected_range = f"bytes {offset}-{total - 1}/{total}"
        else:
            offset = 0

    # Whether the .part file is worth keeping if this attempt fails.
    retain = offset > 0

    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}

    # Throttle progress callbacks to reduce overhead (default: every 8 MiB).
    throttled = (
        ThrottledCallback(progress_callback.on_progress) if progress_callback else None
    )

    # With several connections, a fresh download first probes with
    # `Range: bytes=0-0` to learn the size and whether ranges work.
    probe = connections > 1 and not offset
    split_parts = 0
    size = 0

    try:
        async with optional_client(
            client, timeout=httpx.Timeout(300.0, connect=10.0)
        ) as c:
            while True:
                request_headers = dict(headers)
                if offset:
                    request_headers["Range"] = f"bytes={offset}-"
                    request_headers["If-Range"] = str(etag)
                elif probe:
                    request_headers["Range"] = "bytes=0-0"
                async with c.stream(
                    "GET",
                    url,
                    headers=request_headers,
                    timeout=httpx.USE_CLIENT_DEFAULT if timeout is None else timeout,
                ) as resp:
                    # Content-Length counts encoded bytes, but the body is read
                    # decoded, so neither its size nor byte ranges can be used.
                    encoded = "content-encoding" in resp.headers
                    resp_etag = resp.headers.get("etag")
                    if resp_etag and resp_etag.startswith("W/"):
                        resp_etag = None  # If-Range needs a strong ETag.

                    if offset and resp.status_code == 416:
                        # The server no longer has our range: start over.
                        logger.info("Range rejected for %s, restarting", url)
                        offset, retain = 0, False
                        continue
                    if probe and resp.status_code == 416:
                        # An empty file: fetch it normally.
                        probe = False
                        continue
                    if resp.is_error:
                        # Keep the body so callers can show the server's reason.
                        await resp.aread()
                    resp.raise_for_status()

                    if probe and resp.status_code == 206:
                        probe = False
                        content_range = _parse_content_range(
                            resp.headers.get("content-range")
                        )
                        if content_range is not None and not encoded:
                            total, etag = content_range[2], resp_etag
                            split_parts = min(connections, total // min_part_size)
                        if split_parts >= 2:
                            break
                        # Too small to split (or no usable size): one GET.
                        split_parts = 0
                        continue

                    if offset and resp.status_code == 206:
                        # The range must continue our partial of the same file.
                        if (
                            encoded
                            or resp_etag != etag
                            or resp.headers.get("content-range") != expected_range
                        ):
                            logger.info("Partial of %s is stale, restarting", url)
                            offset, retain = 0, False
                            continue
                        logger.info("Resuming %s from byte %d", url, offset)
                    else:
                        if resp.status_code == 206 and not offset:
                            raise ValueError(
                                f"Got part of {url} without asking for a range"
                            )
                        # A full body, either asked for or because the server
                        # ignored the range or the file changed.
                        if offset:
                            logger.info("Cannot resume %s, restarting", url)
                        offset = 0
                        # Drop any old bytes before the metadata describes the
                        # new body, so a failure in between cannot leave them
                        # labelled as its start.
                        part_path.unlink(missing_ok=True)
                        cl = resp.headers.get("content-length")
                        total = int(cl) if cl and not encoded else None
                        etag = resp_etag
                        # An empty body has nothing to resume.
                        retain = False
                        if lock is not None and etag is not None and total:
                            meta_path.write_text(
                                _PartialInfo(
                                    url=url, etag=etag, total=total
                                ).model_dump_json()
                            )
                            retain = True

                    if progress_callback:
                        progress_callback.on_total(total)
                        if offset:
                            progress_callback.on_progress(offset)

                    size = offset
                    async with aiofiles.open(part_path, "ab" if offset else "wb") as f:
                        async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                            await f.write(chunk)
                            size += len(chunk)
                            if throttled:
                                throttled(len(chunk))

                    if throttled:
                        throttled.flush()
                break

            if split_parts:
                assert total is not None
                logger.debug(
                    "Downloading %s in %d parts (%d bytes)", url, split_parts, total
                )
                # A split partial has holes, so it is never resumed.
                retain = False
                if progress_callback:
                    progress_callback.on_total(total)
                # If-Range makes every part fail if the file changes meanwhile.
                part_headers = dict(headers)
                if etag:
                    part_headers["If-Range"] = etag
                await _download_split(
                    c,
                    url,
                    part_path,
                    total,
                    split_parts,
                    headers=part_headers,
                    timeout=timeout,
                    chunk_size=chunk_size,
                    throttled=throttled,
                )
                if throttled:
                    throttled.flush()
                size = total

        if total is not None and size != total:
            retain = False
            raise ValueError(f"Downloaded {size} bytes of {url}, but expected {total}")

        result = await plan.finalize(part_path)
        if not resume:
            # A partial left by an earlier resumable attempt is dead weight now
            # that the output exists.  Take its lock so a download still using
            # it keeps it; the finally block removes its metadata and the lock.
            candidate = FileLock(lock_path, timeout=0)
            try:
                candidate.acquire()
            except Timeout:
                pass
            else:
                lock = candidate
                plan.part_path.unlink(missing_ok=True)
        return result
    finally:
        # Keep a resumable partial for a later attempt.  Anything else, like
        # the .part of a cancelled download without an ETag, is dead
        # weight.  Cancellation is covered too, as it is not an Exception.
        try:
            try:
                keep = retain and part_path.stat().st_size > 0
            except FileNotFoundError:
                keep = False
            if not keep:
                part_path.unlink(missing_ok=True)
                if lock is not None:
                    meta_path.unlink(missing_ok=True)
        finally:
            # Release even if cleanup fails, so the lock is never left held.
            if lock is not None:
                # filelock tries to remove the lock file after release on
                # Windows, but not on Unix, so remove it here while still
                # holding the lock.  A download that opened the old file
                # meanwhile then fails to lock it, as filelock rejects a lock
                # on an unlinked file.  A file left behind is harmless: a later
                # download removes it.
                if sys.platform != "win32":
                    with contextlib.suppress(OSError):
                        Path(lock.lock_file).unlink(missing_ok=True)
                lock.release()


async def async_download_batch(
    files: list[DownloadRequest],
    *,
    store_as: DownloadFormat | None = None,
    parallel: int = 4,
    chunk_size: int = 1_048_576,
    connections: int = 1,
    min_part_size: int = 8_388_608,
    timeout: httpx.Timeout | None = None,
    progress: BatchDownloadProgress | None = None,
    skip_existing: bool = False,
    force: bool = False,
    resume: bool = True,
    api_key: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> list[FileResult[DownloadResult]]:
    """Download multiple files in parallel (async).

    Args:
        files: List of `DownloadRequest` objects (url + dest pairs).
        store_as: Desired output format — `"msz"`, `"mzml"`, `"mszx"`, or
            *None* to keep files as-is.  Forwarded to each
            `async_download_file` call.
        parallel: Maximum number of concurrent downloads (capped to file
            count).
        chunk_size: Number of bytes per read chunk.
        connections: Concurrent ranged connections *per file*, independent
            of *parallel*.  See `async_download_file`.
        min_part_size: Minimum bytes per ranged part.
        timeout: Timeouts for each request, replacing *client*'s; pass
            `httpx.Timeout(None)` for no limit.  If *None*, *client*'s
            timeouts are used (10 s connect, 300 s otherwise, without
            *client*).
        progress: Optional batch progress callback.
        skip_existing: If *True*, skip files whose destination already exists.
        force: If *True*, re-download even if destination exists.
        resume: If *True* (the default), resume partial downloads and keep
            resumable partials of failed ones (see `async_download_file`).
        api_key: Optional API key, sent as `Authorization: Bearer <key>`.
        client: Optional `httpx.AsyncClient` shared by every download; a
            temporary one is created per request otherwise.

    Returns:
        One result per request, in input order, named after the request's
        *dest*, carrying either a `DownloadResult` or the error.  A
        multi-member `.mszx` yields its archive directory as the path.  A
        file skipped by *skip_existing* has `skipped` set and is still
        reported to *progress* as complete.
    """
    workers = min(parallel, len(files))
    sem = asyncio.Semaphore(workers)

    # Pre-allocate results list indexed by position for deterministic ordering.
    results: list[FileResult[DownloadResult]] = [
        FileResult(filename=req.dest.name) for req in files
    ]

    async def _download_one(idx: int, req: DownloadRequest) -> None:
        filename = req.dest.name

        async with sem:
            # The total is unknown until the GET response arrives.
            if progress:
                progress.on_file_start(filename, None)

            # Build a per-file progress adapter that implements
            # DownloadProgressCallback by forwarding to BatchDownloadProgress.
            file_progress: _FileProgressAdapter | None = None
            if progress:
                file_progress = _FileProgressAdapter(filename, progress)

            try:
                plan = StorePlan.for_download(req.url, req.dest, store_as)
                existing = plan.existing() if skip_existing and not force else None
                if existing is not None:
                    logger.info("Skipping existing output: %s", existing)
                    result = DownloadResult(request=req, path=existing, skipped=True)
                else:
                    path = await async_download_file(
                        req.url,
                        req.dest,
                        store_as=store_as,
                        chunk_size=chunk_size,
                        connections=connections,
                        min_part_size=min_part_size,
                        timeout=timeout,
                        progress_callback=file_progress,
                        skip_existing=skip_existing,
                        force=force,
                        resume=resume,
                        api_key=api_key,
                        client=client,
                    )
                    result = DownloadResult(request=req, path=path)
            except Exception as exc:
                results[idx].error = exc
                if progress:
                    progress.on_file_error(filename, exc)
                logger.error("Failed to download %s: %s", filename, exc)
            else:
                results[idx].response = result
                # A raising callback must not turn a finished download into
                # a failure, or abort the rest of the batch.
                if progress:
                    try:
                        progress.on_file_complete(filename)
                    except Exception:
                        logger.exception("on_file_complete failed for %s", filename)

    await asyncio.gather(*[_download_one(i, req) for i, req in enumerate(files)])

    return results


def download_file(
    url: str,
    dest: Path,
    *,
    store_as: DownloadFormat | None = None,
    chunk_size: int = 1_048_576,
    connections: int = 1,
    min_part_size: int = 8_388_608,
    timeout: httpx.Timeout | None = None,
    progress_callback: DownloadProgressCallback | None = None,
    skip_existing: bool = False,
    force: bool = False,
    resume: bool = True,
    api_key: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> Path:
    """Download a single file from *url* to *dest*.

    This is a synchronous wrapper around `async_download_file`.
    """
    return asyncio.run(
        async_download_file(
            url,
            dest,
            store_as=store_as,
            chunk_size=chunk_size,
            connections=connections,
            min_part_size=min_part_size,
            timeout=timeout,
            progress_callback=progress_callback,
            skip_existing=skip_existing,
            force=force,
            resume=resume,
            api_key=api_key,
            client=client,
        )
    )


def download_batch(
    files: list[DownloadRequest],
    *,
    store_as: DownloadFormat | None = None,
    parallel: int = 4,
    chunk_size: int = 1_048_576,
    connections: int = 1,
    min_part_size: int = 8_388_608,
    timeout: httpx.Timeout | None = None,
    progress: BatchDownloadProgress | None = None,
    skip_existing: bool = False,
    force: bool = False,
    resume: bool = True,
    api_key: str | None = None,
    client: httpx.AsyncClient | None = None,
) -> list[FileResult[DownloadResult]]:
    """Download multiple files in parallel.

    This is a synchronous wrapper around `async_download_batch`.
    """
    return asyncio.run(
        async_download_batch(
            files,
            store_as=store_as,
            parallel=parallel,
            chunk_size=chunk_size,
            connections=connections,
            min_part_size=min_part_size,
            timeout=timeout,
            progress=progress,
            skip_existing=skip_existing,
            force=force,
            resume=resume,
            api_key=api_key,
            client=client,
        )
    )


class _FileProgressAdapter:
    """Adapts `BatchDownloadProgress` to `DownloadProgressCallback`."""

    def __init__(self, filename: str, batch: BatchDownloadProgress) -> None:
        self._filename = filename
        self._batch = batch

    def on_total(self, total_bytes: int | None) -> None:
        self._batch.on_file_total(self._filename, total_bytes)

    def on_progress(self, bytes_delta: int) -> None:
        self._batch.on_file_progress(self._filename, bytes_delta)
