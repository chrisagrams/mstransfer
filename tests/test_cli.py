"""Tests for CLI argument parsing and helpers."""

from __future__ import annotations

import argparse
import asyncio
import io
import json
import re
import signal
import socket
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from rich.console import Console

from mstransfer import __version__
from mstransfer.cli import (
    DownloadProgressDisplay,
    UploadProgressDisplay,
    cmd_download,
    cmd_serve,
    cmd_upload,
    describe_error,
    main,
    parse_target,
)
from mstransfer.client import DownloadRequest, DownloadResult, FileResult
from mstransfer.server.models import (
    TransferState,
    UploadResponse,
)


class TestParseTarget:
    def test_host_and_port(self):
        assert parse_target("192.168.1.1:8080") == "http://192.168.1.1:8080"

    def test_host_only(self):
        assert parse_target("myserver") == "http://myserver:1319"

    def test_localhost(self):
        assert parse_target("localhost:5000") == "http://localhost:5000"

    def test_default_port(self):
        assert parse_target("example.com") == "http://example.com:1319"

    def test_invalid_port_exits(self):
        with pytest.raises(SystemExit):
            parse_target("host:notaport")

    def test_http_url_passthrough(self):
        assert (
            parse_target("http://proxy.example.com:8080")
            == "http://proxy.example.com:8080"
        )

    def test_https_url_passthrough(self):
        assert parse_target("https://proxy.example.com") == "https://proxy.example.com"

    def test_url_trailing_slash_stripped(self):
        assert parse_target("https://proxy.example.com/") == "https://proxy.example.com"


class TestCliParsing:
    def test_serve_defaults(self):
        """Verify serve subcommand parses with defaults."""
        with patch.object(sys, "argv", ["mstransfer", "serve"]):
            parser = argparse.ArgumentParser(prog="mstransfer")
            sub = parser.add_subparsers(dest="command")
            lp = sub.add_parser("serve")
            lp.add_argument("--host", default="0.0.0.0")
            lp.add_argument("--port", type=int, default=1319)
            lp.add_argument("--output-dir", default="./received")
            lp.add_argument("--store-as", default="msz")
            args = parser.parse_args(["serve"])
            assert args.host == "0.0.0.0"
            assert args.port == 1319
            assert args.output_dir == "./received"
            assert args.store_as == "msz"

    def test_serve_custom(self):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="command")
        lp = sub.add_parser("serve")
        lp.add_argument("--host", default="0.0.0.0")
        lp.add_argument("--port", type=int, default=1319)
        lp.add_argument("--output-dir", default="./received")
        lp.add_argument("--store-as", default="msz")
        args = parser.parse_args(
            ["serve", "--host", "127.0.0.1", "--port", "9999", "--store-as", "mzml"]
        )
        assert args.host == "127.0.0.1"
        assert args.port == 9999
        assert args.store_as == "mzml"

    def test_upload_parsing(self):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="command")
        sp = sub.add_parser("upload")
        sp.add_argument("targets", nargs="+")
        sp.add_argument("--recursive", "-r", action="store_true")
        sp.add_argument("--parallel", "-p", type=int, default=4)
        sp.add_argument("--chunk-size", type=int, default=1_048_576)
        args = parser.parse_args(
            ["upload", "/data/file.mzML", "/data/dir", "myhost:1319", "-r", "-p", "8"]
        )
        assert args.targets == ["/data/file.mzML", "/data/dir", "myhost:1319"]
        assert args.recursive is True
        assert args.parallel == 8
        assert args.chunk_size == 1_048_576

    def test_upload_custom_chunk_size(self):
        parser = argparse.ArgumentParser()
        sub = parser.add_subparsers(dest="command")
        sp = sub.add_parser("upload")
        sp.add_argument("targets", nargs="+")
        sp.add_argument("--recursive", "-r", action="store_true")
        sp.add_argument("--parallel", "-p", type=int, default=4)
        sp.add_argument("--chunk-size", type=int, default=1_048_576)
        args = parser.parse_args(
            ["upload", "file.mzML", "host:1319", "--chunk-size", "8388608"]
        )
        assert args.chunk_size == 8_388_608


# ---------------------------------------------------------------------------
# cmd_serve tests
# ---------------------------------------------------------------------------


class TestCmdServe:
    def _make_args(self, **overrides):
        defaults = {
            "host": "0.0.0.0",
            "port": 1319,
            "output_dir": "./received",
            "store_as": "msz",
            "api_key": None,
        }
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    @patch("mstransfer.cli.uvicorn.run")
    @patch("mstransfer.cli.create_app")
    def test_serve_starts_uvicorn(self, mock_create_app, mock_run):
        mock_app = MagicMock()
        mock_create_app.return_value = mock_app
        args = self._make_args()

        cmd_serve(args)

        mock_create_app.assert_called_once_with(
            output_dir="./received",
            store_as="msz",
            auth=None,
        )
        mock_run.assert_called_once_with(
            mock_app,
            host="0.0.0.0",
            port=1319,
            log_level="warning",
        )

    @patch("mstransfer.cli.uvicorn.run")
    @patch("mstransfer.cli.create_app")
    def test_serve_custom_args(self, mock_create_app, mock_run):
        args = self._make_args(
            host="127.0.0.1",
            port=9999,
            output_dir="/tmp/out",
            store_as="mzml",
        )
        cmd_serve(args)
        mock_create_app.assert_called_once_with(
            output_dir="/tmp/out",
            store_as="mzml",
            auth=None,
        )
        mock_run.assert_called_once_with(
            mock_create_app.return_value,
            host="127.0.0.1",
            port=9999,
            log_level="warning",
        )

    def test_serve_port_in_use_exits(self):
        """If another process is listening on the port, cmd_serve exits 1."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            s.listen()
            port = s.getsockname()[1]

            args = self._make_args(host="127.0.0.1", port=port)
            with pytest.raises(SystemExit, match="1"):
                cmd_serve(args)

    @pytest.mark.skipif(
        sys.platform == "win32", reason="probe skips SO_REUSEADDR on Windows"
    )
    @patch("mstransfer.cli.uvicorn.run")
    @patch("mstransfer.cli.create_app")
    def test_serve_starts_with_time_wait_connections(self, mock_create_app, mock_run):
        """TIME-WAIT connections left by a killed server must not block a restart."""
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as srv:
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            srv.listen()
            port = srv.getsockname()[1]
            with socket.create_connection(("127.0.0.1", port)) as client:
                conn, _ = srv.accept()
                # Server side closes first, so its end goes into TIME-WAIT.
                conn.close()
                client.recv(1)

        args = self._make_args(host="127.0.0.1", port=port)
        cmd_serve(args)

        mock_run.assert_called_once()


# ---------------------------------------------------------------------------
# cmd_upload tests
# ---------------------------------------------------------------------------


def _status_error(status: int, **response_kwargs) -> httpx.HTTPStatusError:
    """The error ``raise_for_status`` raises for a *status* response."""
    request = httpx.Request("POST", "http://host:1319/v1/upload")
    response = httpx.Response(status, request=request, **response_kwargs)
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        return exc
    raise AssertionError(f"{status} is not an error status")


class TestDescribeError:
    def test_server_detail(self):
        exc = _status_error(409, json={"detail": "run1.msz already exists"})
        assert describe_error(exc) == "409 Conflict: run1.msz already exists"

    @pytest.mark.parametrize(
        "response_kwargs",
        [
            {"text": "<html>Bad Gateway</html>"},
            {"json": {"error": "no detail key"}},
            {"json": {"detail": [{"msg": "not a string"}]}},
            {"json": {"detail": ""}},
            {"json": ["not", "an", "object"]},
            {},
        ],
    )
    def test_falls_back_to_status_line(self, response_kwargs):
        exc = _status_error(502, **response_kwargs)
        assert describe_error(exc) == "502 Bad Gateway"

    def test_unread_streamed_body_falls_back(self):
        """A streamed error whose body was never read still gets a status."""
        request = httpx.Request("GET", "http://host:1319/v1/files/a.msz")
        response = httpx.Response(404, request=request, stream=httpx.ByteStream(b"{}"))
        exc = httpx.HTTPStatusError("404", request=request, response=response)
        assert describe_error(exc) == "404 Not Found"

    def test_other_errors_use_their_own_text(self):
        assert describe_error(ConnectionError("Connection reset")) == "Connection reset"


class TestCmdUpload:
    def _make_args(self, targets, **overrides):
        defaults = {
            "targets": targets,
            "recursive": False,
            "parallel": 4,
            "chunk_size": 1_048_576,
            "api_key": None,
            "connections": 1,
        }
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    def test_too_few_targets_exits(self):
        """upload requires at least <path> <target>."""
        args = self._make_args(["onlyone"])
        with pytest.raises(SystemExit, match="1"):
            cmd_upload(args)

    def test_no_valid_files_exits(self):
        with patch(
            "mstransfer.cli.resolve_inputs",
            side_effect=FileNotFoundError("No valid files"),
        ):
            args = self._make_args(["nonexistent.txt", "host:1319"])
            with pytest.raises(SystemExit, match="1"):
                cmd_upload(args)

    def test_healthcheck_connect_error_exits(self):
        with (
            patch(
                "mstransfer.cli.resolve_inputs",
                return_value=[Path("/data/a.mzML")],
            ),
            patch(
                "mstransfer.cli.httpx.get",
                side_effect=httpx.ConnectError("refused"),
            ),
        ):
            args = self._make_args(["/data/a.mzML", "badhost:1319"])
            with pytest.raises(SystemExit, match="1"):
                cmd_upload(args)

    def test_healthcheck_timeout_exits(self):
        with (
            patch(
                "mstransfer.cli.resolve_inputs",
                return_value=[Path("/data/a.mzML")],
            ),
            patch(
                "mstransfer.cli.httpx.get",
                side_effect=httpx.TimeoutException("timeout"),
            ),
        ):
            args = self._make_args(["/data/a.mzML", "slowhost:1319"])
            with pytest.raises(SystemExit, match="1"):
                cmd_upload(args)

    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_successful_upload(self, mock_resolve, mock_get, mock_send_batch):
        files = [Path("/data/a.mzML"), Path("/data/b.msz")]
        mock_resolve.return_value = files
        mock_get.return_value = MagicMock(status_code=200)
        mock_send_batch.return_value = [
            FileResult(
                filename="a.mzML",
                response=UploadResponse(
                    transfer_id="t1",
                    filename="a.msz",
                    stored_as="msz",
                    state=TransferState.DONE,
                    bytes_received=100,
                ),
            ),
            FileResult(
                filename="b.msz",
                response=UploadResponse(
                    transfer_id="t2",
                    filename="b.msz",
                    stored_as="msz",
                    state=TransferState.DONE,
                    bytes_received=200,
                ),
            ),
        ]

        args = self._make_args(["/data/a.mzML", "/data/b.msz", "myhost:1319"])
        # Should not raise
        cmd_upload(args)

        mock_send_batch.assert_called_once()
        call_kwargs = mock_send_batch.call_args
        assert call_kwargs[0][0] == files
        assert call_kwargs[0][1] == "http://myhost:1319"

    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_partial_failure_prints_errors(
        self,
        mock_resolve,
        mock_get,
        mock_send_batch,
    ):
        mock_resolve.return_value = [Path("/data/a.mzML"), Path("/data/b.msz")]
        mock_get.return_value = MagicMock(status_code=200)
        mock_send_batch.return_value = [
            FileResult(
                filename="a.mzML",
                response=UploadResponse(
                    transfer_id="t1",
                    filename="a.msz",
                    stored_as="msz",
                    state=TransferState.DONE,
                    bytes_received=100,
                ),
            ),
            FileResult(filename="b.msz", error=ConnectionError("Connection reset")),
        ]

        args = self._make_args(["/data/a.mzML", "/data/b.msz", "host"])
        with pytest.raises(SystemExit, match="1"):
            cmd_upload(args)

    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_upload_passes_parallel_and_chunk_size(
        self,
        mock_resolve,
        mock_get,
        mock_send_batch,
    ):
        mock_resolve.return_value = [Path("/data/a.mzML")]
        mock_get.return_value = MagicMock(status_code=200)
        mock_send_batch.return_value = [
            FileResult(
                filename="a.mzML",
                response=UploadResponse(
                    transfer_id="t1",
                    filename="a.msz",
                    stored_as="msz",
                    state=TransferState.DONE,
                    bytes_received=100,
                ),
            ),
        ]

        args = self._make_args(
            ["/data/a.mzML", "host"],
            parallel=8,
            chunk_size=4_194_304,
        )
        cmd_upload(args)

        _, kwargs = mock_send_batch.call_args
        assert kwargs["parallel"] == 8
        assert kwargs["chunk_size"] == 4_194_304

    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_upload_error_response_state(self, mock_resolve, mock_get, mock_send_batch):
        """A file that has a response but with ERROR state is counted as failure."""
        mock_resolve.return_value = [Path("/data/a.mzML")]
        mock_get.return_value = MagicMock(status_code=200)
        mock_send_batch.return_value = [
            FileResult(
                filename="a.mzML",
                response=UploadResponse(
                    transfer_id="t1",
                    filename="a.msz",
                    stored_as="msz",
                    state=TransferState.ERROR,
                    bytes_received=50,
                ),
            ),
        ]

        args = self._make_args(["/data/a.mzML", "host"])
        with pytest.raises(SystemExit, match="1"):
            cmd_upload(args)

    @pytest.mark.parametrize(
        ("status", "detail", "expected"),
        [
            (
                401,
                "Invalid or missing API key",
                "401 Unauthorized: Invalid or missing API key",
            ),
            (404, "File not found", "404 Not Found: File not found"),
            (
                409,
                "run1.msz already exists on the server",
                "409 Conflict: run1.msz already exists on the server",
            ),
        ],
    )
    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_http_error_shows_server_detail(
        self, mock_resolve, mock_get, mock_send_batch, status, detail, expected, capsys
    ):
        """Regression test for #99: show the server's reason, not httpx's text."""
        mock_resolve.return_value = [Path("/data/run1.msz")]
        mock_get.return_value = MagicMock(status_code=200)
        mock_send_batch.return_value = [
            FileResult(
                filename="run1.msz",
                error=_status_error(status, json={"detail": detail}),
            ),
        ]

        args = self._make_args(["/data/run1.msz", "host"])
        with pytest.raises(SystemExit, match="1"):
            cmd_upload(args)

        out = " ".join(capsys.readouterr().out.split())
        assert f"- run1.msz: {expected}" in out
        assert "developer.mozilla.org" not in out
        assert "Client error" not in out

    @patch("mstransfer.cli.async_send_batch", new_callable=AsyncMock)
    @patch("mstransfer.cli.httpx.get")
    @patch("mstransfer.cli.resolve_inputs")
    def test_ctrl_c_exits_130_without_traceback(
        self, mock_resolve, mock_get, mock_send_batch, cli_console
    ):
        """Ctrl-C cancels the uploads and exits 130 without a resume hint."""
        mock_resolve.return_value = [Path("/data/a.mzML")]
        mock_get.return_value = MagicMock(status_code=200)
        cancelled: list[bool] = []
        mock_send_batch.side_effect = _interrupted_batch(
            cancelled, lambda p: p.file_started(0, Path("/data/a.mzML"), None)
        )

        with pytest.raises(SystemExit) as exc_info:
            cmd_upload(self._make_args(["/data/a.mzML", "host"]))

        assert exc_info.value.code == 130
        assert cancelled == [True]
        # The message follows the progress rows on a line of its own.
        before, last = _last_lines(cli_console)
        assert "a.mzML" in before
        assert last == "Interrupted."


# ---------------------------------------------------------------------------
# UploadProgressDisplay tests
# ---------------------------------------------------------------------------


class TestUploadProgressDisplay:
    def test_file_started_adds_task(self):
        display = UploadProgressDisplay(total_files=2)
        display.file_started(0, Path("/data/a.mzML"), total_bytes=1000)

        assert 0 in display._task_ids
        task = display.files.tasks[display._task_ids[0]]
        assert task.description == "a.mzML"
        assert task.total == 1000

    def test_file_progress_advances(self):
        display = UploadProgressDisplay(total_files=1)
        display.file_started(0, Path("/data/a.mzML"), total_bytes=1000)
        display.file_progress(0, 500)

        task = display.files.tasks[display._task_ids[0]]
        assert task.completed == 500

    def test_file_done_marks_green(self):
        display = UploadProgressDisplay(total_files=1)
        display.file_started(0, Path("/data/a.mzML"), total_bytes=1000)
        resp = UploadResponse(
            transfer_id="t1",
            filename="a.msz",
            stored_as="msz",
            state=TransferState.DONE,
            bytes_received=1000,
        )
        display.file_done(0, resp)

        task = display.files.tasks[display._task_ids[0]]
        assert task.description == "[green]a.mzML"

    def test_file_error_marks_red(self):
        display = UploadProgressDisplay(total_files=1)
        display.file_started(0, Path("/data/a.mzML"), total_bytes=1000)
        display.file_error(0, RuntimeError("boom"))

        task = display.files.tasks[display._task_ids[0]]
        assert task.description == "[red]a.mzML"

    def test_overall_advances_on_done(self):
        display = UploadProgressDisplay(total_files=2)
        display.file_started(0, Path("a.mzML"), total_bytes=100)
        display.file_started(1, Path("b.msz"), total_bytes=200)
        resp = UploadResponse(
            transfer_id="t1",
            filename="a.msz",
            stored_as="msz",
            state=TransferState.DONE,
            bytes_received=100,
        )
        display.file_done(0, resp)

        overall_task = display.overall.tasks[display.overall_task]
        assert overall_task.completed == 1

    def test_overall_advances_on_error(self):
        display = UploadProgressDisplay(total_files=2)
        display.file_started(0, Path("a.mzML"), total_bytes=100)
        display.file_error(0, RuntimeError("fail"))

        overall_task = display.overall.tasks[display.overall_task]
        assert overall_task.completed == 1

    def test_none_total_bytes(self):
        """mzML files may have total_bytes=None (unknown compressed size)."""
        display = UploadProgressDisplay(total_files=1)
        display.file_started(0, Path("a.mzML"), total_bytes=None)

        task = display.files.tasks[display._task_ids[0]]
        assert task.total is None


# ---------------------------------------------------------------------------
# cmd_download tests
# ---------------------------------------------------------------------------


@pytest.fixture(params=[True, False], ids=["terminal", "pipe"])
def cli_console(request):
    """Send CLI output to a terminal or a pipe, returning what was written."""
    out = io.StringIO()
    console = Console(file=out, force_terminal=request.param, width=100)
    with patch("mstransfer.cli.console", console):
        yield out


def _last_lines(out: io.StringIO) -> tuple[str, str]:
    """The last two lines written, without styling."""
    text = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]|\r", "", out.getvalue())
    assert text.endswith("\n")
    before, last = text[:-1].split("\n")[-2:]
    return before, last


def _interrupted_batch(cancelled: list[bool], start_file):
    """A batch that starts a file, presses Ctrl-C and records being cancelled."""

    async def _batch(*args, progress, **kwargs):
        start_file(progress)
        signal.raise_signal(signal.SIGINT)
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    return _batch


def _ok_result(dest):
    req = DownloadRequest(url="http://host/x", dest=dest)
    return FileResult(
        filename=dest.name, response=DownloadResult(request=req, path=dest)
    )


class TestCmdDownload:
    def _make_args(self, urls, **overrides):
        defaults = {
            "urls": urls,
            "output_dir": "./downloads",
            "store_as": None,
            "parallel": 4,
            "connections": 1,
            "chunk_size": 1_048_576,
            "skip_existing": False,
            "force": False,
            "no_resume": False,
            "api_key": None,
        }
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    def test_no_urls_exits(self):
        """download with no URLs should exit."""
        args = self._make_args([])
        with pytest.raises(SystemExit, match="1"):
            cmd_download(args)

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_successful_download(self, mock_batch, tmp_path):
        dest = tmp_path / "file.msz"
        mock_batch.return_value = [_ok_result(dest)]

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
        )
        cmd_download(args)

        mock_batch.assert_called_once()
        call_kwargs = mock_batch.call_args[1]
        assert call_kwargs["parallel"] == 4
        assert call_kwargs["store_as"] is None
        assert call_kwargs["resume"] is True

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_no_resume(self, mock_batch, tmp_path):
        """--no-resume turns resuming off."""
        mock_batch.return_value = [_ok_result(tmp_path / "file.msz")]
        args = self._make_args(
            ["http://host/file.msz"], output_dir=str(tmp_path), no_resume=True
        )
        cmd_download(args)
        assert mock_batch.call_args[1]["resume"] is False

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_partial_failure(self, mock_batch, tmp_path, capsys):
        """A failed download exits non-zero and names the file and the error."""

        async def _batch(requests, *, progress, **kwargs):
            progress.on_file_start("a.msz", 10)
            progress.on_file_complete("a.msz")
            progress.on_file_start("b.msz", 10)
            progress.on_file_error("b.msz", RuntimeError("boom"))
            return [
                _ok_result(requests[0].dest),
                FileResult(filename="b.msz", error=RuntimeError("boom")),
            ]

        mock_batch.side_effect = _batch

        args = self._make_args(
            ["http://host/a.msz", "http://host/b.msz"],
            output_dir=str(tmp_path),
        )
        with pytest.raises(SystemExit, match="1"):
            cmd_download(args)

        out = capsys.readouterr().out
        assert "1 downloaded" in out
        assert "1 failed" in out
        assert "b.msz: boom" in out
        assert "a.msz:" not in out

    @pytest.mark.parametrize(
        ("status", "detail", "expected"),
        [
            (
                401,
                "Invalid or missing API key",
                "401 Unauthorized: Invalid or missing API key",
            ),
            (404, "File not found", "404 Not Found: File not found"),
            (409, "Conflict here", "409 Conflict: Conflict here"),
            # Server text is printed literally, not read as Rich markup.
            (
                400,
                "Unsupported [bold]x[/bold]",
                "400 Bad Request: Unsupported [bold]x[/bold]",
            ),
        ],
    )
    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_http_error_shows_server_detail(
        self, mock_batch, tmp_path, capsys, status, detail, expected
    ):
        """Regression test for #99: show the server's reason, not httpx's text."""
        mock_batch.return_value = [
            FileResult(
                filename="nope.msz",
                error=_status_error(status, json={"detail": detail}),
            ),
        ]

        args = self._make_args(["http://host/nope.msz"], output_dir=str(tmp_path))
        with pytest.raises(SystemExit, match="1"):
            cmd_download(args)

        out = " ".join(capsys.readouterr().out.split())
        assert f"- nope.msz: {expected}" in out
        assert "developer.mozilla.org" not in out
        assert "Client error" not in out

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_skip_existing_counts_skips(self, mock_batch, tmp_path, capsys):
        """Skipped files are counted and shown as skipped, not as downloaded."""
        seen = {}

        async def _batch(requests, *, progress, **kwargs):
            seen["display"] = progress
            results = []
            for req in requests:
                progress.on_file_start(req.dest.name, None)
                skipped = req.dest.name != "new.msz"
                if not skipped:
                    progress.on_file_total(req.dest.name, 10)
                    progress.on_file_progress(req.dest.name, 10)
                progress.on_file_complete(req.dest.name)
                results.append(
                    FileResult(
                        filename=req.dest.name,
                        response=DownloadResult(
                            request=req, path=req.dest, skipped=skipped
                        ),
                    )
                )
            return results

        mock_batch.side_effect = _batch

        args = self._make_args(
            [
                "http://host/new.msz",
                "http://host/old1.msz",
                "http://host/old2.msz",
            ],
            output_dir=str(tmp_path),
            skip_existing=True,
        )
        cmd_download(args)  # a skip is not a failure: no SystemExit

        out = capsys.readouterr().out
        assert "1 downloaded, 2 skipped (already exist)" in out
        assert "successfully" not in out
        display = seen["display"]
        new = display.files.tasks[display._task_ids["new.msz"]]
        assert new.description == "[green]new.msz"
        for name in ("old1.msz", "old2.msz"):
            task = display.files.tasks[display._task_ids[name]]
            assert task.description == f"[yellow]{name} (skipped)"
            assert task.finished

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_skip_with_failure(self, mock_batch, tmp_path, capsys):
        """Downloaded, skipped and failed files are all counted."""

        async def _batch(requests, *, progress, **kwargs):
            for name in ("a.msz", "b.msz"):
                progress.on_file_start(name, None)
                progress.on_file_complete(name)
            progress.on_file_start("c.msz", None)
            progress.on_file_error("c.msz", RuntimeError("boom"))
            return [
                _ok_result(requests[0].dest),
                FileResult(
                    filename="b.msz",
                    response=DownloadResult(
                        request=requests[1], path=requests[1].dest, skipped=True
                    ),
                ),
                FileResult(filename="c.msz", error=RuntimeError("boom")),
            ]

        mock_batch.side_effect = _batch

        args = self._make_args(
            ["http://host/a.msz", "http://host/b.msz", "http://host/c.msz"],
            output_dir=str(tmp_path),
            skip_existing=True,
        )
        with pytest.raises(SystemExit, match="1"):
            cmd_download(args)

        out = capsys.readouterr().out
        assert "1 downloaded, 1 skipped (already exist), 1 failed" in out
        assert "c.msz: boom" in out

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_passes_store_as(self, mock_batch, tmp_path):
        mock_batch.return_value = [_ok_result(tmp_path / "file.mzML")]

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
            store_as="mzml",
        )
        cmd_download(args)

        call_kwargs = mock_batch.call_args[1]
        assert call_kwargs["store_as"] == "mzml"

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_passes_parallel_and_chunk_size(self, mock_batch, tmp_path):
        mock_batch.return_value = [_ok_result(tmp_path / "file.msz")]

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
            parallel=8,
            chunk_size=4_194_304,
        )
        cmd_download(args)

        call_kwargs = mock_batch.call_args[1]
        assert call_kwargs["parallel"] == 8
        assert call_kwargs["chunk_size"] == 4_194_304

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_passes_connections(self, mock_batch, tmp_path):
        mock_batch.return_value = []

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
            connections=8,
        )
        cmd_download(args)

        call_kwargs = mock_batch.call_args[1]
        assert call_kwargs["connections"] == 8
        assert call_kwargs["parallel"] == 4

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_passes_skip_existing_and_force(self, mock_batch, tmp_path):
        mock_batch.return_value = []

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
            skip_existing=True,
            force=True,
        )
        cmd_download(args)

        call_kwargs = mock_batch.call_args[1]
        assert call_kwargs["skip_existing"] is True
        assert call_kwargs["force"] is True

    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_passes_api_key(self, mock_batch, tmp_path):
        mock_batch.return_value = [_ok_result(tmp_path / "file.msz")]

        args = self._make_args(
            ["http://host/file.msz"],
            output_dir=str(tmp_path),
            api_key="secret",
        )
        cmd_download(args)

        assert mock_batch.call_args[1]["api_key"] == "secret"

    @pytest.mark.parametrize(
        ("no_resume", "hint"),
        [(False, True), (True, False)],
    )
    @patch("mstransfer.cli.async_download_batch", new_callable=AsyncMock)
    def test_ctrl_c_exits_130_without_traceback(
        self, mock_batch, tmp_path, cli_console, no_resume, hint
    ):
        """Ctrl-C cancels the downloads, exits 130 and says how to resume."""
        cancelled: list[bool] = []
        mock_batch.side_effect = _interrupted_batch(
            cancelled, lambda p: p.on_file_start("file.msz", None)
        )

        args = self._make_args(
            ["http://host/file.msz"], output_dir=str(tmp_path), no_resume=no_resume
        )
        with pytest.raises(SystemExit) as exc_info:
            cmd_download(args)

        assert exc_info.value.code == 130
        assert cancelled == [True]
        message = "Interrupted." + (
            " Run the same command again to resume." if hint else ""
        )
        # The message follows the progress rows on a line of its own.
        before, last = _last_lines(cli_console)
        assert "file.msz" in before
        assert last == message

    def test_ctrl_c_keeps_resumable_partial(self, tmp_path):
        """A real Ctrl-C mid-download keeps the .part and its .part.json."""
        body = bytes(range(256)) * 40

        class Stalls(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield body[:3000]
                signal.raise_signal(signal.SIGINT)
                await asyncio.Event().wait()

        def handler(request: httpx.Request) -> httpx.Response:
            headers = {"etag": '"v1"', "content-length": str(len(body))}
            return httpx.Response(200, headers=headers, stream=Stalls())

        real_client = httpx.AsyncClient
        args = self._make_args(
            ["http://host/file.bin"], output_dir=str(tmp_path), chunk_size=1000
        )
        with (
            patch(
                "mstransfer.cli.httpx.AsyncClient",
                lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw),
            ),
            pytest.raises(SystemExit) as exc_info,
        ):
            cmd_download(args)

        assert exc_info.value.code == 130
        assert (tmp_path / "file.bin.part").read_bytes() == body[:3000]
        meta = json.loads((tmp_path / "file.bin.part.json").read_text())
        assert meta == {
            "url": "http://host/file.bin",
            "etag": '"v1"',
            "total": len(body),
        }


# ---------------------------------------------------------------------------
# DownloadProgressDisplay tests
# ---------------------------------------------------------------------------


class TestDownloadProgressDisplay:
    def test_on_file_start_adds_task(self):
        display = DownloadProgressDisplay(total_files=2)
        display.on_file_start("a.msz", total_bytes=1000)

        assert "a.msz" in display._task_ids
        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.description == "a.msz"
        assert task.total == 1000

    def test_on_file_total_sets_total(self):
        display = DownloadProgressDisplay(total_files=1)
        display.on_file_start("a.msz", total_bytes=None)
        display.on_file_total("a.msz", 1000)

        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.total == 1000

    def test_on_file_progress_advances(self):
        display = DownloadProgressDisplay(total_files=1)
        display.on_file_start("a.msz", total_bytes=1000)
        display.on_file_progress("a.msz", 500)

        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.completed == 500

    def test_on_file_complete_marks_green(self):
        display = DownloadProgressDisplay(total_files=1)
        display.on_file_start("a.msz", total_bytes=1000)
        display.on_file_complete("a.msz")

        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.description == "[green]a.msz"

    def test_on_file_error_marks_red(self):
        display = DownloadProgressDisplay(total_files=1)
        display.on_file_start("a.msz", total_bytes=1000)
        display.on_file_error("a.msz", RuntimeError("boom"))

        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.description == "[red]a.msz"

    def test_overall_advances_on_complete(self):
        display = DownloadProgressDisplay(total_files=2)
        display.on_file_start("a.msz", total_bytes=100)
        display.on_file_complete("a.msz")

        overall_task = display.overall.tasks[display.overall_task]
        assert overall_task.completed == 1

    def test_overall_advances_on_error(self):
        display = DownloadProgressDisplay(total_files=2)
        display.on_file_start("a.msz", total_bytes=100)
        display.on_file_error("a.msz", RuntimeError("fail"))

        overall_task = display.overall.tasks[display.overall_task]
        assert overall_task.completed == 1

    def test_none_total_bytes(self):
        display = DownloadProgressDisplay(total_files=1)
        display.on_file_start("a.msz", total_bytes=None)

        task = display.files.tasks[display._task_ids["a.msz"]]
        assert task.total is None


# ---------------------------------------------------------------------------
# main() entry point tests
# ---------------------------------------------------------------------------


class TestMain:
    @patch("mstransfer.cli.cmd_serve")
    def test_main_dispatches_serve(self, mock_cmd_serve):
        with patch("sys.argv", ["mstransfer", "serve"]):
            main()
        mock_cmd_serve.assert_called_once()

    @patch("mstransfer.cli.cmd_upload")
    def test_main_dispatches_upload(self, mock_cmd_upload):
        with patch("sys.argv", ["mstransfer", "upload", "file.mzML", "host"]):
            main()
        mock_cmd_upload.assert_called_once()

    @patch("mstransfer.cli.cmd_download")
    def test_main_dispatches_download(self, mock_cmd_download):
        with patch("sys.argv", ["mstransfer", "download", "http://host/f.msz"]):
            main()
        mock_cmd_download.assert_called_once()

    @patch("mstransfer.cli.cmd_download")
    def test_main_download_accepts_api_key(self, mock_cmd_download):
        argv = ["mstransfer", "download", "http://host/f.msz", "--api-key", "k"]
        with patch("sys.argv", argv):
            main()
        assert mock_cmd_download.call_args[0][0].api_key == "k"

    @pytest.mark.parametrize(
        ("argv", "cmd"),
        [
            (["serve"], "cmd_serve"),
            (["upload", "file.mzML", "host"], "cmd_upload"),
            (["download", "http://host/f.msz"], "cmd_download"),
        ],
    )
    @pytest.mark.parametrize(
        ("env", "flag", "expected"),
        [
            ("from-env", [], "from-env"),
            ("from-env", ["--api-key", "from-flag"], "from-flag"),
            (None, [], None),
            ("", [], ""),
        ],
    )
    def test_api_key_from_env(self, monkeypatch, argv, cmd, env, flag, expected):
        """--api-key falls back to $MS_API_KEY; the flag wins over it."""
        if env is None:
            monkeypatch.delenv("MS_API_KEY", raising=False)
        else:
            monkeypatch.setenv("MS_API_KEY", env)
        with (
            patch(f"mstransfer.cli.{cmd}") as mock_cmd,
            patch("sys.argv", ["mstransfer", *argv, *flag]),
        ):
            main()
        assert mock_cmd.call_args[0][0].api_key == expected

    def test_main_no_command_prints_help(self, capsys):
        with patch("sys.argv", ["mstransfer"]), pytest.raises(SystemExit) as exc_info:
            main()
        assert exc_info.value.code == 0
        captured = capsys.readouterr()
        assert "usage: mstransfer" in captured.out
        assert "{serve,upload,download}" in captured.out

    @pytest.mark.parametrize("flag", ["--version", "-V"])
    def test_main_version_flag(self, capsys, flag):
        with patch("sys.argv", ["mstransfer", flag]), pytest.raises(SystemExit) as exc:
            main()
        assert exc.value.code == 0
        assert capsys.readouterr().out == f"mstransfer {__version__}\n"
