from __future__ import annotations

import logging
from pathlib import PurePath
from typing import TYPE_CHECKING, Any, NamedTuple

import aiofiles
import aiofiles.os
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import FileResponse

from mstransfer import __version__
from mstransfer.server.models import (
    ErrorResponse,
    FileListResponse,
    HealthResponse,
    ServedFile,
    TransferRecord,
    TransferState,
    UploadResponse,
)
from mstransfer.store import MSFormat, StorePlan

if TYPE_CHECKING:
    from collections.abc import Callable

    from mstransfer.server.state import AppState


def _state_from_app(request: Request) -> AppState:
    state: AppState = request.app.state
    return state


logger = logging.getLogger(__name__)


_ERROR: dict[str, Any] = {"model": ErrorResponse}


class _Guard(NamedTuple):
    """Route dependencies and 401 response docs for an optional auth dependency."""

    dependencies: list[Any]
    responses: dict[int | str, dict[str, Any]]

    @classmethod
    def of(cls, dep: Callable[..., Any] | None) -> _Guard:
        if dep is None:
            return cls([], {})
        return cls([Depends(dep)], {401: _ERROR})


def _state_dependency(state: AppState | None) -> Any:
    """Resolve to *state* if given, else to the including app's `app.state`.

    Typed `Any`, as FastAPI types `Depends()`, so it can default a parameter.
    """
    if state is None:
        return Depends(_state_from_app)
    _fixed = state

    def _get_state() -> AppState:
        return _fixed

    return Depends(_get_state)


def make_router(
    auth_dep: Callable[..., Any] | None = None,
    state: AppState | None = None,
    *,
    upload_auth_dep: Callable[..., Any] | None = None,
    download_auth_dep: Callable[..., Any] | None = None,
) -> APIRouter:
    """Create the API router, optionally protecting routes with auth dependencies.

    Routes are split into two groups that can be protected separately:

    - upload: `POST /upload` and `GET /transfer/{transfer_id}/status`
    - download: `GET /files` and `GET /files/{filename}`

    `GET /health` is never protected.  To serve only one group, use
    `make_upload_router` or `make_download_router`.

    Args:
        auth_dep: Optional FastAPI dependency applied to both groups.  Can't
            be combined with *upload_auth_dep* or *download_auth_dep*.
        state: Optional `AppState` instance.  When provided the router uses
            it directly (via a closure) instead of reading
            `request.app.state`.  This allows the router to be included in
            a parent app with `app.include_router(...)` without requiring
            the parent to set up `app.state`.
        upload_auth_dep: Optional dependency for the upload group only.
        download_auth_dep: Optional dependency for the download group only.

    Raises:
        TypeError: If *auth_dep* is combined with *upload_auth_dep* or
            *download_auth_dep*.
    """
    if auth_dep is not None:
        if upload_auth_dep is not None or download_auth_dep is not None:
            msg = (
                "auth_dep can't be combined with upload_auth_dep or "
                "download_auth_dep; pass the per-direction dependencies instead"
            )
            raise TypeError(msg)
        upload_auth_dep = download_auth_dep = auth_dep

    state_dep = _state_dependency(state)
    router = APIRouter()
    _add_health(router, state_dep)
    _add_upload_routes(router, state_dep, _Guard.of(upload_auth_dep))
    _add_download_routes(router, state_dep, _Guard.of(download_auth_dep))
    return router


def make_upload_router(
    auth_dep: Callable[..., Any] | None = None,
    state: AppState | None = None,
) -> APIRouter:
    """Create a router with only the upload routes, plus `GET /health`.

    `POST /upload` and `GET /transfer/{transfer_id}/status`, protected by
    *auth_dep* if given.  For an app that receives files but serves
    downloads some other way, or not at all.  *state* is as for
    `make_router`.
    """
    state_dep = _state_dependency(state)
    router = APIRouter()
    _add_health(router, state_dep)
    _add_upload_routes(router, state_dep, _Guard.of(auth_dep))
    return router


def make_download_router(
    auth_dep: Callable[..., Any] | None = None,
    state: AppState | None = None,
) -> APIRouter:
    """Create a router with only the download routes, plus `GET /health`.

    `GET /files` and `GET /files/{filename}`, protected by *auth_dep* if
    given.  For an app that serves files but takes no uploads.  *state* is
    as for `make_router`.
    """
    state_dep = _state_dependency(state)
    router = APIRouter()
    _add_health(router, state_dep)
    _add_download_routes(router, state_dep, _Guard.of(auth_dep))
    return router


def _add_health(router: APIRouter, state_dep: Any) -> None:
    @router.get("/health", response_model=HealthResponse)
    async def health(state: AppState = state_dep) -> HealthResponse:
        """Return the server status, version, and storage configuration."""
        return HealthResponse(
            status="ok",
            version=__version__,
            store_as=state.store_as,
        )


def _add_upload_routes(router: APIRouter, state_dep: Any, guard: _Guard) -> None:
    upload_protected, upload_auth_errors = guard
    error = _ERROR

    @router.get(
        "/transfer/{transfer_id}/status",
        response_model=TransferRecord,
        dependencies=upload_protected,
        responses={**upload_auth_errors, 404: error},
    )
    async def transfer_status(
        transfer_id: str, state: AppState = state_dep
    ) -> TransferRecord:
        """Return the status of an ongoing or completed transfer by its ID."""
        # Get the corresponding transfer record from the registry.
        record = state.transfers.get(transfer_id)

        # If no record is found, return a 404 error.
        if record is None:
            raise HTTPException(status_code=404, detail="Transfer not found")
        return record

    @router.post(
        "/upload",
        response_model=UploadResponse,
        dependencies=upload_protected,
        responses={**upload_auth_errors, 400: error, 409: error, 500: error},
    )
    async def upload(request: Request, state: AppState = state_dep) -> UploadResponse:
        """Receive a file streamed in the request body.

        Requires the following headers:

        - `X-Transfer-ID`: A unique identifier for the transfer.
        - `X-Original-Filename`: The original filename of the uploaded file.

        and optionally:

        - `X-Source-Format`: `mzML`, `msz` or `mszx`. Inferred from the
          filename extension when absent.

        Responds 409 Conflict, before reading the request body, if the output
        file already exists or another transfer is writing it.

        The server will stream the incoming data to a file, update the transfer
        registry with the progress, and optionally decompress if configured to
        do so. MSZX archives are always stored as-is, regardless of `store_as`.
        """
        # Get the transfer ID, raise if missing.
        transfer_id = request.headers.get("X-Transfer-ID")
        if not transfer_id:
            raise HTTPException(status_code=400, detail="Missing X-Transfer-ID header")

        # Get the original filename, raise if missing.
        original_filename = request.headers.get("X-Original-Filename")
        if not original_filename:
            raise HTTPException(
                status_code=400, detail="Missing X-Original-Filename header"
            )

        # Determine the payload format, raise if unrecognised.
        # Without the header, the format is inferred from the filename.
        source_header = request.headers.get("X-Source-Format")
        try:
            source = (
                MSFormat.from_header(source_header)
                if source_header is not None
                else None
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=f"Unsupported X-Source-Format: {source_header!r}",
            ) from exc

        registry = state.transfers
        plan = StorePlan.for_upload(
            state.output_dir, original_filename, source, MSFormat(state.store_as)
        )

        # Refuse an upload that would replace a stored file, or one another
        # transfer is still writing, before any of the body is read.
        existing = plan.existing()
        if existing is not None:
            raise HTTPException(
                status_code=409,
                detail=f"{existing.name} already exists on the server",
            )
        dest = plan.final_dest
        if not state.outputs.claim(dest):
            raise HTTPException(
                status_code=409,
                detail=f"{dest.name} is already being written by another transfer",
            )
        try:
            # Create a new transfer record in the registry.
            registry.create(transfer_id, original_filename)
            logger.info("Receiving %s (transfer_id=%s)", original_filename, transfer_id)

            # Stream the incoming data to a temp .part file so a partial upload
            # is never visible under its final name.
            part_path = plan.unique_part_path()
            bytes_received = 0
            update_every = 64  # throttle registry updates to reduce lock overhead
            chunk_count = 0
            try:
                async with aiofiles.open(part_path, "wb") as f:
                    async for chunk in request.stream():
                        await f.write(chunk)
                        bytes_received += len(chunk)
                        chunk_count += 1
                        if chunk_count % update_every == 0:
                            registry.update(transfer_id, bytes_received=bytes_received)

                # Final update to ensure accurate total
                registry.update(transfer_id, bytes_received=bytes_received)

            except Exception as exc:
                part_path.unlink(missing_ok=True)
                registry.update(transfer_id, state=TransferState.ERROR, error=str(exc))
                raise HTTPException(
                    status_code=500, detail=f"Error receiving data: {exc}"
                ) from exc

            registry.update(transfer_id, state=TransferState.RECEIVED)
            logger.info(
                "Received %s (%d bytes, transfer_id=%s)",
                original_filename,
                bytes_received,
                transfer_id,
            )

            # Move the .part file into place, converting it if store_as asks for a
            # different format.  Archives are always kept as-is (see for_upload).
            if plan.conversion is not None:
                registry.update(transfer_id, state=TransferState.DECOMPRESSING)
            try:
                stored = await plan.finalize(part_path)
                registry.update(
                    transfer_id,
                    state=TransferState.DONE,
                    stored_as=str(stored),
                    bytes_received=bytes_received,
                )
            except Exception as exc:
                # On error, update the registry w/ error and log the failure.
                part_path.unlink(missing_ok=True)
                registry.update(transfer_id, state=TransferState.ERROR, error=str(exc))
                logger.error("Storing %s failed: %s", transfer_id, exc)

            # Return the final transfer record as the response.
            final = registry.get(transfer_id)

            # This should not be None,
            #  however if it is, return a 500 error indicating an unexpected state.
            if final is None:
                raise HTTPException(
                    status_code=500,
                    detail="Unexpected error: transfer record missing after processing",
                )
            return UploadResponse(
                transfer_id=final.transfer_id,
                filename=final.filename,
                stored_as=final.stored_as,
                state=final.state,
                bytes_received=final.bytes_received,
            )
        finally:
            state.outputs.release(dest)


def _add_download_routes(router: APIRouter, state_dep: Any, guard: _Guard) -> None:
    download_protected, download_auth_errors = guard
    error = _ERROR

    @router.get(
        "/files", dependencies=download_protected, responses=download_auth_errors
    )
    async def list_files(state: AppState = state_dep) -> FileListResponse:
        """List all files available for download.

        Note: `response_model` is intentionally omitted so that
        custom `FileInfo` subclass
        fields (added by a custom `FileProvider`) are preserved
        in the response via `SerializeAsAny`.
        """
        files = await state.files.list_files()
        return FileListResponse(files=files)

    @router.get(
        "/files/{filename}",
        dependencies=download_protected,
        responses={**download_auth_errors, 404: error},
    )
    async def download_file(filename: str, state: AppState = state_dep) -> FileResponse:
        """Download a single file by name.

        Supports byte `Range` requests (`206`/`416`) and `If-Range`,
        and sends `ETag` and `Last-Modified` validators, so an
        interrupted download can be resumed.
        """
        served = await state.files.get_file(filename)
        if served is None:
            raise HTTPException(status_code=404, detail="File not found")
        if isinstance(served, ServedFile):
            path, name = served.path, served.name
        else:
            path, name = served, served.name

        stat = await aiofiles.os.stat(path)
        content_type = (
            "application/xml"
            if PurePath(name).suffix.lower() == ".mzml"
            else "application/octet-stream"
        )

        response = FileResponse(
            path, media_type=content_type, filename=name, stat_result=stat
        )
        response.chunk_size = 1024 * 1024
        return response
