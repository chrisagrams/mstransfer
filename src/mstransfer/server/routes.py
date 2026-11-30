from __future__ import annotations

import logging
from pathlib import PurePath
from typing import TYPE_CHECKING, Any

import aiofiles
import aiofiles.os
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import FileResponse

from mstransfer import __version__
from mstransfer.server.models import (
    MAX_UPLOAD_PARTS,
    ErrorResponse,
    FileListResponse,
    HealthResponse,
    MultipartInitRequest,
    MultipartInitResponse,
    PartUploadResponse,
    ServedFile,
    TransferRecord,
    TransferState,
    UploadResponse,
)
from mstransfer.server.state import PartError
from mstransfer.store import MSFormat, StorePlan

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

    from mstransfer.server.state import AppState


def _state_from_app(request: Request) -> AppState:
    state: AppState = request.app.state
    return state


logger = logging.getLogger(__name__)


def make_router(
    auth_dep: Callable[..., Any] | None = None,
    state: AppState | None = None,
    *,
    upload_auth_dep: Callable[..., Any] | None = None,
    download_auth_dep: Callable[..., Any] | None = None,
) -> APIRouter:
    """Create the API router, optionally protecting routes with auth dependencies.

    Routes are split into two groups that can be protected separately:

    - upload: `POST /upload`, the multipart `/uploads` routes, and
      `GET /transfer/{transfer_id}/status`
    - download: `GET /files` and `GET /files/{filename}`

    `GET /health` is never protected.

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

    if state is not None:
        _fixed = state

        def _get_state() -> AppState:
            return _fixed

        state_dep = Depends(_get_state)
    else:
        state_dep = Depends(_state_from_app)

    router = APIRouter()
    error: dict[str, Any] = {"model": ErrorResponse}

    def _guard(
        dep: Callable[..., Any] | None,
    ) -> tuple[list[Any], dict[int | str, dict[str, Any]]]:
        """Return the route dependencies and 401 response docs for *dep*."""
        if dep is None:
            return [], {}
        return [Depends(dep)], {401: error}

    upload_protected, upload_auth_errors = _guard(upload_auth_dep)
    download_protected, download_auth_errors = _guard(download_auth_dep)

    @router.get("/health", response_model=HealthResponse)
    async def health(state: AppState = state_dep) -> HealthResponse:
        """Return the server status, version, and storage configuration."""
        return HealthResponse(
            status="ok",
            version=__version__,
            store_as=state.store_as,
        )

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

            return await _finalize_upload(
                state, transfer_id, plan, part_path, bytes_received
            )
        finally:
            state.outputs.release(dest)

    @router.post(
        "/uploads",
        response_model=MultipartInitResponse,
        dependencies=upload_protected,
        responses={**upload_auth_errors, 400: error, 409: error, 500: error},
    )
    async def init_multipart_upload(
        body: MultipartInitRequest, state: AppState = state_dep
    ) -> MultipartInitResponse:
        """Initiate a multipart upload of an MSZ / MSZX file of known size.

        The file is split into `part_size` byte parts, which may be sent
        concurrently and in any order with `PUT /uploads/{id}/parts/{n}`,
        then stored with `POST /uploads/{id}/complete`.  The format is
        inferred from *filename*.

        Like `POST /upload`, responds 409 if the output file already exists
        or another transfer is writing it.  The output stays reserved until
        the upload is completed or aborted.
        """
        registry = state.transfers

        # Refuse to clobber an existing transfer with the same ID.
        if registry.get(body.transfer_id) is not None:
            raise HTTPException(status_code=409, detail="Transfer ID already exists")

        part_count = -(-body.total_size // body.part_size)  # ceil division
        if part_count > MAX_UPLOAD_PARTS:
            raise HTTPException(
                status_code=400,
                detail=f"Too many parts ({part_count} > {MAX_UPLOAD_PARTS}); "
                "increase part_size",
            )

        plan = StorePlan.for_upload(
            state.output_dir, body.filename, None, MSFormat(state.store_as)
        )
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

        # Register before awaiting so a concurrent init with the same ID fails.
        part_path = plan.unique_part_path()
        registry.create_multipart(
            body.transfer_id,
            body.filename,
            plan=plan,
            path=part_path,
            total_size=body.total_size,
            part_size=body.part_size,
        )

        # Preallocate the .part file (sparse where the filesystem supports it)
        # so each part can be written in place at its offset.
        try:
            async with aiofiles.open(part_path, "wb") as f:
                await f.truncate(body.total_size)
        except Exception as exc:
            registry.abort_multipart(body.transfer_id, reason=str(exc))
            part_path.unlink(missing_ok=True)
            state.outputs.release(dest)
            raise HTTPException(
                status_code=500, detail=f"Error allocating file: {exc}"
            ) from exc

        logger.info(
            "Receiving %s in %d part(s) (%d bytes, transfer_id=%s)",
            body.filename,
            part_count,
            body.total_size,
            body.transfer_id,
        )
        return MultipartInitResponse(
            transfer_id=body.transfer_id,
            filename=body.filename,
            total_size=body.total_size,
            part_size=body.part_size,
            part_count=part_count,
        )

    @router.put(
        "/uploads/{transfer_id}/parts/{index}",
        response_model=PartUploadResponse,
        dependencies=upload_protected,
        responses={
            **upload_auth_errors,
            400: error,
            404: error,
            409: error,
            500: error,
        },
    )
    async def upload_part(
        transfer_id: str,
        index: int,
        request: Request,
        state: AppState = state_dep,
    ) -> PartUploadResponse:
        """Receive part *index* of a multipart upload.

        The body must be exactly the bytes of that part's range.  Re-sending
        a part overwrites it, so retries are safe; concurrent requests for
        the same part are rejected with 409.
        """
        registry = state.transfers
        try:
            upload, part = registry.begin_part(transfer_id, index)
        except PartError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

        received = 0
        try:
            # Reject a mismatched body size up front when the client declares it.
            declared = request.headers.get("Content-Length")
            if declared is not None and declared != str(part.size):
                raise HTTPException(
                    status_code=400,
                    detail=f"Part {index} must be {part.size} bytes "
                    f"(Content-Length: {declared})",
                )

            update_every = 64  # throttle registry updates
            chunk_count = 0
            async with aiofiles.open(upload.path, "r+b") as f:
                await f.seek(part.offset)
                async for chunk in request.stream():
                    # Never write past this part's range into a neighbouring part.
                    if received + len(chunk) > part.size:
                        raise HTTPException(
                            status_code=400,
                            detail=f"Part {index} exceeds expected size "
                            f"of {part.size} bytes",
                        )
                    await f.write(chunk)
                    received += len(chunk)
                    chunk_count += 1
                    if chunk_count % update_every == 0:
                        registry.update_part(transfer_id, index, received)

            if received != part.size:
                raise HTTPException(
                    status_code=400,
                    detail=f"Part {index} incomplete: received {received} "
                    f"of {part.size} bytes",
                )

            # The upload may have been aborted while this part was streaming.
            if registry.get_multipart(transfer_id) is not upload:
                raise HTTPException(
                    status_code=409, detail="Transfer is no longer accepting parts"
                )
            registry.update_part(transfer_id, index, received)

        except HTTPException:
            registry.update_part(transfer_id, index, 0)
            raise
        except Exception as exc:
            registry.update_part(transfer_id, index, 0)
            raise HTTPException(
                status_code=500, detail=f"Error receiving part {index}: {exc}"
            ) from exc
        finally:
            registry.end_part(transfer_id, index)

        return PartUploadResponse(
            transfer_id=transfer_id,
            index=index,
            offset=part.offset,
            size=part.size,
            bytes_received=received,
        )

    @router.post(
        "/uploads/{transfer_id}/complete",
        response_model=UploadResponse,
        dependencies=upload_protected,
        responses={**upload_auth_errors, 404: error, 409: error, 500: error},
    )
    async def complete_multipart_upload(
        transfer_id: str, state: AppState = state_dep
    ) -> UploadResponse:
        """Finish a multipart upload.

        Fails with 409 unless every part has been fully received.  On
        success the file is stored exactly like a single-stream
        `POST /upload`, converted if `store_as` asks for it.
        """
        registry = state.transfers
        try:
            upload = registry.complete_multipart(transfer_id)
        except PartError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

        logger.info(
            "Received %s (%d bytes, transfer_id=%s)",
            upload.plan.dest.name,
            upload.total_size,
            transfer_id,
        )
        try:
            return await _finalize_upload(
                state, transfer_id, upload.plan, upload.path, upload.total_size
            )
        finally:
            state.outputs.release(upload.plan.final_dest)

    @router.delete(
        "/uploads/{transfer_id}",
        response_model=TransferRecord,
        dependencies=upload_protected,
        responses={**upload_auth_errors, 404: error, 409: error},
    )
    async def abort_multipart_upload(
        transfer_id: str, state: AppState = state_dep
    ) -> TransferRecord:
        """Abort a multipart upload, marking it ERROR and removing partial data."""
        registry = state.transfers
        try:
            upload = registry.abort_multipart(transfer_id, reason="Aborted by client")
        except PartError as exc:
            raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc

        upload.path.unlink(missing_ok=True)
        state.outputs.release(upload.plan.final_dest)
        logger.info("Aborted multipart upload (transfer_id=%s)", transfer_id)

        record = registry.get(transfer_id)
        if record is None:
            raise HTTPException(status_code=404, detail="Transfer not found")
        return record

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

    return router


async def _finalize_upload(
    state: AppState,
    transfer_id: str,
    plan: StorePlan,
    part_path: Path,
    bytes_received: int,
) -> UploadResponse:
    """Store a fully received upload and build the response.

    Moves *part_path* into place, converting it if `store_as` asks for a
    different format; archives are always kept as-is (see `for_upload`).
    Shared by the single-stream and multipart upload paths.
    """
    registry = state.transfers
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
