from __future__ import annotations

import asyncio
import contextlib
import logging
import multiprocessing
import re
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

import httpx
from filelock import BaseFileLock, FileLock, Timeout
from pydantic import BaseModel, Field, ValidationError

from mstransfer.client.results import FileResult
from mstransfer.client.utils import ThrottledCallback, optional_client
from mstransfer.store import DownloadFormat, StorePlan

if TYPE_CHECKING:
    from multiprocessing.synchronize import Event

__all__ = [
    "BatchDownloadProgress",
    "DownloadFormat",
    "DownloadProgressCallback",
    "DownloadRequest",
    "DownloadResult",
    "async_download_batch",
    "async_download_file",
    "download_batch",
    "download_file",
]

logger = logging.getLogger(__name__)

# Shared with the split-download worker processes by _init_range_worker:
# bytes written so far by each part, and a flag that tells them to stop.
_worker_progress: Any = None
_worker_abort: Event | None = None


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


def _init_range_worker(progress: Any, abort: Event) -> None:
    """Give a split-download worker process the shared progress and abort."""
    global _worker_progress, _worker_abort
    _worker_progress, _worker_abort = progress, abort


def _fetch_range(
    index: int,
    url: str,
    part_path: str,
    start: int,
    end: int,
    total: int,
    headers: dict[str, str],
    timeout: dict[str, float | None],
) -> None:
    """Fetch bytes `start..end` (inclusive) of *url* in a worker process.

    Uses its own `httpx.Client`, writes at *start* in the preallocated
    *part_path*, and records its byte count in slot *index* of the shared
    progress array.  Returns early once the abort flag is set.
    """
    expected = end - start + 1
    expected_range = f"bytes {start}-{end}/{total}"
    written = 0
    with (
        httpx.Client(timeout=httpx.Timeout(**timeout)) as client,
        client.stream(
            "GET", url, headers={**headers, "Range": f"bytes={start}-{end}"}
        ) as resp,
    ):
        # No raise_for_status: its error cannot be sent back to the parent.
        content_range = resp.headers.get("content-range")
        # Byte ranges of an encoded body do not match the file's bytes.
        if (
            resp.status_code != 206
            or content_range != expected_range
            or "content-encoding" in resp.headers
        ):
            raise ValueError(
                f"Asked {url} for {expected_range}, got status "
                f"{resp.status_code} with Content-Range {content_range}"
            )
        with open(part_path, "r+b") as f:
            f.seek(start)
            for chunk in resp.iter_raw():
                if _worker_abort is not None and _worker_abort.is_set():
                    return
                written += len(chunk)
                if written > expected:
                    raise ValueError(
                        f"Range {start}-{end} of {url} sent more than {expected} bytes"
                    )
                f.write(chunk)
                _worker_progress[index] = written

    if written != expected:
        raise ValueError(
            f"Range {start}-{end} of {url} sent {written} of {expected} bytes"
        )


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
        chunk_size: Bytes per chunk when decoding a compressed
            (`Content-Encoding`) body (default 1 MiB).  Other bodies are
            written as they arrive from the socket.
        connections: Number of concurrent HTTP connections used to fetch
            this file via `Range` requests (default 1, a single stream).
            Falls back to a single stream if the server does not support
            ranges or the file is too small to split.  A split download is
            not resumable: its partial is discarded if it fails.  Each part
            is fetched in its own worker process, on its own connection, so
            the parts are parsed on separate cores.  The workers use httpx's
            default settings, so *client*'s transport, TLS and proxy
            settings apply only to the first request.  Workers start with
            `spawn`, which re-imports the main module: a script that splits
            downloads needs an `if __name__ == "__main__":` guard.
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
            size does not match the size the server announced, the server
            sent part of the file when it was not asked to, or a ranged part
            of a split download does not match the range it asked for.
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
    # The file's size, once the probe shows it is worth splitting.
    split_total: int | None = None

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
                        match = re.fullmatch(
                            r"bytes 0-0/(\d+)", resp.headers.get("content-range", "")
                        )
                        if match and not encoded and int(match[1]) >= 2 * min_part_size:
                            split_total, etag = int(match[1]), resp_etag
                            break
                        # Too small to split (or no usable size): one GET.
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
                    # The raw body skips httpx's re-chunking copy.  An encoded
                    # body needs decoding, and one a transport already read
                    # into memory can only be replayed by aiter_bytes.
                    chunks = (
                        resp.aiter_bytes(chunk_size=chunk_size)
                        if encoded or resp.is_stream_consumed
                        else resp.aiter_raw()
                    )
                    with open(part_path, "ab" if offset else "wb") as f:
                        async for chunk in chunks:
                            f.write(chunk)
                            size += len(chunk)
                            if throttled:
                                throttled(len(chunk))

                    if throttled:
                        throttled.flush()

                    if total is not None and size != total:
                        retain = False
                        raise ValueError(
                            f"Downloaded {size} bytes of {url}, but expected {total}"
                        )
                break

            if split_total is not None:
                parts = min(connections, split_total // min_part_size)
                logger.debug(
                    "Downloading %s in %d parts (%d bytes)", url, parts, split_total
                )
                # A split partial has holes, so it is never resumed.
                retain = False
                if progress_callback:
                    progress_callback.on_total(split_total)
                # If-Range makes every part fail if the file changes meanwhile.
                part_headers = {**headers, "If-Range": etag} if etag else headers
                # Preallocate so every part can seek to its offset independently.
                with open(part_path, "wb") as f:
                    f.truncate(split_total)
                step = -(-split_total // parts)  # ceil division
                ranges = [
                    (start, min(start + step, split_total) - 1)
                    for start in range(0, split_total, step)
                ]
                # One worker process per part, each with one connection, so
                # the parts are parsed on separate cores.
                ctx = multiprocessing.get_context("spawn")
                part_progress = ctx.Array("q", len(ranges), lock=False)
                abort = ctx.Event()
                pool = ProcessPoolExecutor(
                    len(ranges),
                    mp_context=ctx,
                    initializer=_init_range_worker,
                    initargs=(part_progress, abort),
                )
                loop = asyncio.get_running_loop()
                part_timeout = (timeout or c.timeout).as_dict()
                try:
                    pending = {
                        loop.run_in_executor(
                            pool,
                            _fetch_range,
                            index,
                            url,
                            str(part_path),
                            start,
                            end,
                            split_total,
                            part_headers,
                            part_timeout,
                        )
                        for index, (start, end) in enumerate(ranges)
                    }
                    reported = 0
                    while pending:
                        done, pending = await asyncio.wait(
                            pending,
                            timeout=0.25,
                            return_when=asyncio.FIRST_EXCEPTION,
                        )
                        if throttled:
                            written = sum(part_progress)
                            throttled(written - reported)
                            reported = written
                        for future in done:
                            future.result()  # Raise the first part's error.
                finally:
                    # Stop parts still running after a failure or a
                    # cancellation, without blocking the event loop on them.
                    abort.set()
                    pool.shutdown(wait=False, cancel_futures=True)
                if throttled:
                    throttled.flush()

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
        chunk_size: Bytes per chunk when decoding a compressed body.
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
