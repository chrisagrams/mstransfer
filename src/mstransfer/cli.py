from __future__ import annotations

import argparse
import asyncio
import os
import socket
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import httpx
import uvicorn
from pydantic import ValidationError
from rich.live import Live
from rich.markup import escape
from rich.table import Table

from mstransfer import __version__
from mstransfer.client.downloader import (
    DownloadRequest,
    DownloadResult,
    async_download_batch,
)
from mstransfer.client.sender import async_send_batch
from mstransfer.client.utils import resolve_inputs
from mstransfer.server.auth import APIKeyAuthProvider

if TYPE_CHECKING:
    from rich.progress import TaskID

    from mstransfer.client.results import FileResult

from mstransfer.log import (
    console,
    make_file_progress,
    make_overall_progress,
    setup_logging,
)
from mstransfer.server.app import create_app
from mstransfer.server.models import ErrorResponse, TransferState, UploadResponse


def parse_target(target: str) -> str:
    """Parse a target string into a base URL.

    Accepts formats like:
      - host              → http://host:1319
      - host:port         → http://host:port
      - http://host:port  → http://host:port  (passed through)
      - https://host:port → https://host:port (passed through)
    """
    default_port = 1319

    # If the target already has a scheme, use it as-is.
    if target.startswith(("http://", "https://")):
        return target.rstrip("/")

    if ":" in target:
        host, port_str = target.rsplit(":", 1)
        try:
            port = int(port_str)
        except ValueError:
            console.print(f"[red]Invalid port in target: {target}")
            sys.exit(1)
        return f"http://{host}:{port}"
    return f"http://{target}:{default_port}"


def _positive_int(value: str) -> int:
    """Parse an argparse integer that must be >= 1."""
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {number}")
    return number


def describe_error(exc: Exception) -> str:
    """Describe a per-file failure, preferring the server's `detail`.

    httpx's own text for a status error wraps the URL and links to MDN, which
    pushes the server's actual reason off screen.
    """
    if not isinstance(exc, httpx.HTTPStatusError):
        return str(exc)
    resp = exc.response
    status = f"{resp.status_code} {resp.reason_phrase}".strip()
    try:
        body = ErrorResponse.model_validate_json(resp.content)
    except (ValidationError, httpx.ResponseNotRead):
        return status
    return f"{status}: {body.detail}"


def cmd_serve(args: argparse.Namespace) -> None:
    setup_logging()

    # Fail fast if the port is already in use. SO_REUSEADDR matches uvicorn's
    # listener so TIME-WAIT connections left by a previous server don't block
    # a restart. On Windows it would allow binding a port another process is
    # listening on, so leave it off there.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        if sys.platform != "win32":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((args.host, args.port))
        except OSError:
            console.print(
                f"[red]Port {args.port} is already in use. "
                "Is another mstransfer server running?"
            )
            sys.exit(1)

    auth = None
    if args.api_key:
        auth = APIKeyAuthProvider(args.api_key)

    app = create_app(
        output_dir=args.output_dir,
        store_as=args.store_as,
        auth=auth,
    )
    console.print(
        f"[bold green]mstransfer server[/] starting on "
        f"[cyan]{args.host}:{args.port}[/] "
        f"(store-as={args.store_as}, output={args.output_dir})"
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


class UploadProgressDisplay:
    """Rich-based implementation of BatchProgressCallback for the CLI."""

    def __init__(self, total_files: int) -> None:
        self.overall = make_overall_progress()
        self.files = make_file_progress()
        self.overall_task = self.overall.add_task("Transferring", total=total_files)
        self.table = Table.grid()
        self.table.add_row(self.overall)
        self.table.add_row(self.files)
        self._task_ids: dict[int, TaskID] = {}

    def file_started(
        self,
        index: int,
        file_path: Path,
        total_bytes: int | None,
    ) -> None:
        task_id = self.files.add_task(file_path.name, total=total_bytes)
        self._task_ids[index] = task_id

    def file_progress(self, index: int, delta: int) -> None:
        self.files.advance(self._task_ids[index], delta)

    def file_done(self, index: int, result: UploadResponse) -> None:  # noqa: ARG002
        task_id = self._task_ids[index]
        desc = self.files.tasks[task_id].description
        self.files.update(task_id, description=f"[green]{desc}")
        self.overall.advance(self.overall_task)

    def file_error(self, index: int, exc: Exception) -> None:  # noqa: ARG002
        task_id = self._task_ids[index]
        desc = self.files.tasks[task_id].description
        self.files.update(task_id, description=f"[red]{desc}")
        self.overall.advance(self.overall_task)


def cmd_upload(args: argparse.Namespace) -> None:
    setup_logging()

    if len(args.targets) < 2:
        console.print("[red]Usage: mstransfer upload <paths...> <target>")
        sys.exit(1)

    *raw_paths, target = args.targets
    base_url = parse_target(target)

    try:
        file_paths = resolve_inputs(raw_paths, recursive=args.recursive)
    except FileNotFoundError as exc:
        console.print(f"[red]{exc}")
        sys.exit(1)

    # Quick healthcheck before starting uploads.
    try:
        httpx.get(f"{base_url}/v1/health", timeout=5.0)
    except httpx.ConnectError:
        console.print(f"[red]Cannot connect to server at {base_url}. Is it running?")
        sys.exit(1)
    except httpx.TimeoutException:
        console.print(f"[red]Server at {base_url} did not respond in time.")
        sys.exit(1)

    console.print(
        f"Sending [bold]{len(file_paths)}[/] file(s) to "
        f"[cyan]{base_url}[/] (parallel={args.parallel}, "
        f"connections={args.connections})"
    )

    display = UploadProgressDisplay(len(file_paths))

    async def _run() -> list[FileResult[UploadResponse]]:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(3600.0, connect=10.0),
        ) as client:
            return await async_send_batch(
                file_paths,
                base_url,
                parallel=args.parallel,
                chunk_size=args.chunk_size,
                progress=display,
                api_key=args.api_key,
                client=client,
                connections=args.connections,
            )

    try:
        with Live(display.table, console=console, refresh_per_second=10):
            results = asyncio.run(_run())
    except KeyboardInterrupt:
        # Live ends its last frame with a newline only on a terminal.
        if not console.is_terminal:
            console.line()
        console.print("[yellow]Interrupted.")
        sys.exit(130)

    ok = sum(
        1 for r in results if r.response and r.response.state == TransferState.DONE
    )
    fail = len(results) - ok
    if fail:
        console.print(f"\n[green]{ok} succeeded[/], [red]{fail} failed[/]")
        for r in results:
            if r.response and r.response.state == TransferState.DONE:
                continue
            if r.error is not None:
                err = describe_error(r.error)
            else:
                err = r.response.state.value if r.response else "unknown"
            console.print(f"  [red]- {escape(r.filename)}: {escape(err)}")
        sys.exit(1)
    console.print(f"\n[green]All {ok} file(s) transferred successfully.")


class DownloadProgressDisplay:
    """Rich-based implementation of BatchDownloadProgress for the CLI."""

    def __init__(self, total_files: int) -> None:
        self.overall = make_overall_progress()
        self.files = make_file_progress()
        self.overall_task = self.overall.add_task("Downloading", total=total_files)
        self.table = Table.grid()
        self.table.add_row(self.overall)
        self.table.add_row(self.files)
        self._task_ids: dict[str, TaskID] = {}

    def on_file_start(self, filename: str, total_bytes: int | None) -> None:
        task_id = self.files.add_task(filename, total=total_bytes)
        self._task_ids[filename] = task_id

    def on_file_total(self, filename: str, total_bytes: int | None) -> None:
        self.files.update(self._task_ids[filename], total=total_bytes)

    def on_file_progress(self, filename: str, bytes_delta: int) -> None:
        self.files.advance(self._task_ids[filename], bytes_delta)

    def on_file_complete(self, filename: str) -> None:
        task_id = self._task_ids[filename]
        desc = self.files.tasks[task_id].description
        self.files.update(task_id, description=f"[green]{desc}")
        self.overall.advance(self.overall_task)

    def on_file_error(self, filename: str, error: Exception) -> None:  # noqa: ARG002
        task_id = self._task_ids[filename]
        desc = self.files.tasks[task_id].description
        self.files.update(task_id, description=f"[red]{desc}")
        self.overall.advance(self.overall_task)


def cmd_download(args: argparse.Namespace) -> None:
    setup_logging()

    if not args.urls:
        console.print("[red]Usage: mstransfer download <url>... --output-dir <dir>")
        sys.exit(1)

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Build download requests from the URL list.
    requests: list[DownloadRequest] = []
    for url in args.urls:
        # Derive filename from the URL path.
        filename = url.rstrip("/").rsplit("/", 1)[-1] or "download"
        dest = output_dir / filename
        requests.append(DownloadRequest(url=url, dest=dest))

    console.print(
        f"Downloading [bold]{len(requests)}[/] file(s) to "
        f"[cyan]{output_dir}[/] (parallel={args.parallel}, "
        f"connections={args.connections})"
    )

    display = DownloadProgressDisplay(len(requests))

    async def _run() -> list[FileResult[DownloadResult]]:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(300.0, connect=10.0),
        ) as client:
            return await async_download_batch(
                requests,
                store_as=args.store_as,
                parallel=args.parallel,
                connections=args.connections,
                chunk_size=args.chunk_size,
                progress=display,
                skip_existing=args.skip_existing,
                force=args.force,
                resume=not args.no_resume,
                api_key=args.api_key,
                client=client,
            )

    try:
        with Live(display.table, console=console, refresh_per_second=10):
            results = asyncio.run(_run())
            # A skipped file never reports a size, so finish its row as skipped
            # rather than leave it spinning at 0/? bytes.
            for r in results:
                if r.response is not None and r.response.skipped:
                    display.files.update(
                        display._task_ids[r.filename],
                        description=f"[yellow]{escape(r.filename)} (skipped)",
                        total=0,
                    )
    except KeyboardInterrupt:
        # Without --no-resume, interrupted downloads keep their partials.
        hint = "" if args.no_resume else " Run the same command again to resume."
        # Live ends its last frame with a newline only on a terminal.
        if not console.is_terminal:
            console.line()
        console.print(f"[yellow]Interrupted.{hint}")
        sys.exit(130)

    failed = [(r.filename, r.error) for r in results if r.error is not None]
    skipped = sum(1 for r in results if r.response is not None and r.response.skipped)
    downloaded = len(results) - len(failed) - skipped
    summary = f"[green]{downloaded} downloaded[/]"
    if skipped:
        summary += f", [yellow]{skipped} skipped (already exist)[/]"
    if failed:
        console.print(f"\n{summary}, [red]{len(failed)} failed[/]")
        for filename, error in failed:
            console.print(
                f"  [red]- {escape(filename)}: {escape(describe_error(error))}"
            )
        sys.exit(1)
    if skipped:
        console.print(f"\n{summary}")
    else:
        console.print(f"\n[green]All {downloaded} file(s) downloaded successfully.")


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="mstransfer",
        description=("Transfer mass spectrometry files (mzML/MSZ) between endpoints"),
    )
    parser.add_argument(
        "-V", "--version", action="version", version=f"%(prog)s {__version__}"
    )
    sub = parser.add_subparsers(dest="command")

    # --- serve ---
    lp = sub.add_parser("serve", help="Start the mstransfer server")
    lp.add_argument("--host", default="0.0.0.0", help="Bind address")
    lp.add_argument("--port", type=int, default=1319, help="Listen port")
    lp.add_argument(
        "--output-dir",
        default="./received",
        help="Directory for received files",
    )
    lp.add_argument(
        "--store-as",
        choices=["msz", "mzml"],
        default="msz",
        help="Storage format (default: msz)",
    )
    lp.add_argument(
        "--api-key",
        default=os.environ.get("MS_API_KEY"),
        help="Require this API key for all requests (default: $MS_API_KEY)",
    )
    lp.set_defaults(func=cmd_serve)

    # --- upload ---
    sp = sub.add_parser("upload", help="Upload files to a mstransfer server")
    sp.add_argument(
        "targets",
        nargs="+",
        help="File/directory paths followed by target host[:port]",
    )
    sp.add_argument(
        "--recursive",
        "-r",
        action="store_true",
        help="Recurse into directories",
    )
    sp.add_argument(
        "--parallel",
        "-p",
        type=int,
        default=4,
        help="Concurrent uploads (default: 4)",
    )
    sp.add_argument(
        "--connections",
        "-c",
        type=_positive_int,
        default=1,
        help=(
            "Concurrent connections per MSZ/MSZX file; large files are split "
            "into parts uploaded in parallel (default: 1)"
        ),
    )
    sp.add_argument(
        "--chunk-size",
        type=int,
        default=1_048_576,
        help="Upload chunk size in bytes (default: 1048576)",
    )
    sp.add_argument(
        "--api-key",
        default=os.environ.get("MS_API_KEY"),
        help="API key for authenticating with the server (default: $MS_API_KEY)",
    )
    sp.set_defaults(func=cmd_upload)

    # --- download ---
    dp = sub.add_parser("download", help="Download files from URLs")
    dp.add_argument(
        "urls",
        nargs="+",
        help="URLs to download",
    )
    dp.add_argument(
        "--output-dir",
        "-o",
        default="./downloads",
        help="Directory to save downloaded files (default: ./downloads)",
    )
    dp.add_argument(
        "--parallel",
        "-p",
        type=int,
        default=4,
        help="Concurrent downloads (default: 4)",
    )
    dp.add_argument(
        "--connections",
        "-c",
        type=int,
        default=1,
        help=("Split each file across this many ranged HTTP connections (default: 1)"),
    )
    dp.add_argument(
        "--chunk-size",
        type=int,
        default=1_048_576,
        help="Decode chunk size in bytes for compressed responses (default: 1048576)",
    )
    dp.add_argument(
        "--store-as",
        choices=["msz", "mzml", "mszx"],
        default=None,
        help="Convert downloaded files to this format (default: keep as-is)",
    )
    dp.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip download if destination file already exists",
    )
    dp.add_argument(
        "--force",
        action="store_true",
        help="Re-download even if destination file exists",
    )
    dp.add_argument(
        "--no-resume",
        action="store_true",
        help="Start interrupted downloads over instead of resuming them",
    )
    dp.add_argument(
        "--api-key",
        default=os.environ.get("MS_API_KEY"),
        help="API key for authenticating with the server (default: $MS_API_KEY)",
    )
    dp.set_defaults(func=cmd_download)

    args = parser.parse_args()
    if args.command is None:
        parser.print_help()
        sys.exit(0)
    args.func(args)
