"""Run strict MongoDB tests against an owned, temporary local server.

Usage: python scripts/run_mongodb_tests.py integration|full
Only the local runner requires POSIX process groups; importing it needs no driver.
"""

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
READY_TIMEOUT = 30.0
STOP_TIMEOUT = 5.0
LOG_TAIL_BYTES = 8192


class RunnerError(RuntimeError):
    """A local run cannot safely continue."""


def _posix_available() -> bool:
    return (os.name == "posix" and callable(getattr(os, "killpg", None))
            and all(hasattr(signal, name) for name in ("SIGINT", "SIGTERM", "SIGKILL")))


def _require_posix() -> None:
    if not _posix_available():
        raise RunnerError(
            "Local MongoDB tests require POSIX process groups (Linux/WSL). "
            "Use Linux/WSL or the configured-server 'make test-integration' "
            "and 'make test-full' targets."
        )


def _show_startup_log(path: Path) -> None:
    try:
        with path.open("rb") as stream:
            stream.seek(0, os.SEEK_END)
            size = stream.tell()
            stream.seek(max(0, size - LOG_TAIL_BYTES))
            tail = stream.read(LOG_TAIL_BYTES).decode("utf-8", errors="replace")
        sys.stderr.write(f"mongod startup log (last {LOG_TAIL_BYTES} bytes):\n{tail}\n")
    except OSError as error:
        sys.stderr.write(f"Cannot read owned mongod startup log: {error}\n")


def _finish_log(log: Any, path: Path, show: bool) -> Sequence[str]:
    errors = []
    if log is not None:
        try:
            log.close()
        except OSError as error:
            errors.append(str(error))
    try:
        if show:
            _show_startup_log(path)
    except OSError as error:
        errors.append(f"report owned mongod startup log: {error}")
    return errors


def _load_driver() -> Any:
    try:
        from pymongo import MongoClient
    except ImportError as error:
        raise RunnerError("PyMongo is unavailable. Run 'make install-integration'.") from error
    return MongoClient


def _environment(uri: str) -> Dict[str, str]:
    env = os.environ.copy()
    # A nested make otherwise restores command-line assignments over this env,
    # or loads an inherited MAKEFILES file that can override exported values.
    for name in ("MAKEFLAGS", "GNUMAKEFLAGS", "MAKEFILES", "MFLAGS", "MAKEOVERRIDES", "MAKELEVEL"):
        env.pop(name, None)
    env.update({
        "MONGODB_TEST_URI": uri,
        "MONGODB_TEST_USERNAME": "",
        "MONGODB_TEST_PASSWORD": "",
        "MONGODB_TEST_DB_NAME": "",
        "MONGODB_TEST_DB_PREFIX": f"mpb_local_{uuid.uuid4().hex}",
        "MONGODB_TEST_TIMEOUT": "2000",
        "MONGODB_TEST_REQUIRED": "1",
        "PYTHON_DOTENV_DISABLED": "1",
    })
    return env


def _port() -> int:
    # Closing this reservation introduces a race; the PID check rejects its loser.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reservation:
        reservation.bind(("127.0.0.1", 0))
        return int(reservation.getsockname()[1])


class _Cancellation:
    def __init__(self) -> None:
        self.signum = 0

    def handle(self, signum: int, frame: Any) -> None:
        # Never raise here: Popen must return and register its child before cleanup.
        if not self.signum:
            self.signum = signum

    def check(self) -> None:
        if self.signum:
            raise RunnerError(f"Interrupted by signal {self.signum}.")


def _wait_ready(process: Any, uri: str, driver: Any, cancel: _Cancellation) -> None:
    deadline = time.monotonic() + READY_TIMEOUT
    last_error = "no response"
    while time.monotonic() < deadline:
        cancel.check()
        if process.poll() is not None:
            raise RunnerError(f"mongod exited before readiness (exit {process.returncode}).")
        # A fresh client bounds each selection and command, including PyMongo 4.0.
        remaining = max(1, min(500, int((deadline - time.monotonic()) * 1000)))
        try:
            with driver(
                uri, serverSelectionTimeoutMS=remaining,
                connectTimeoutMS=remaining, socketTimeoutMS=remaining,
                directConnection=True,
            ) as client:
                status = client.admin.command("serverStatus")
        except Exception as error:
            last_error = type(error).__name__
            time.sleep(min(0.05, max(0, deadline - time.monotonic())))
            continue
        cancel.check()
        if process.poll() is not None:
            raise RunnerError("mongod exited during its PID readiness check.")
        if time.monotonic() >= deadline:
            break
        if status.get("pid") != process.pid:
            raise RunnerError("MongoDB PID mismatch; refusing to run tests on an unowned server.")
        return
    raise RunnerError(f"mongod readiness timed out after {READY_TIMEOUT:g}s ({last_error}).")


def _signal_group(process: Any, signum: int) -> None:
    # Only Popen.pid is used; never a PID supplied by a responding MongoDB server.
    try:
        os.killpg(process.pid, signum)
    except ProcessLookupError:
        pass


def _stop_process(process: Any) -> None:
    errors = []
    try:
        _signal_group(process, signal.SIGTERM)
    except OSError as error:
        errors.append(f"TERM group {process.pid}: {error}")
    try:
        process.wait(timeout=STOP_TIMEOUT)
    except subprocess.TimeoutExpired:
        pass
    except OSError as error:
        errors.append(f"wait for {process.pid}: {error}")
    # The leader may have exited while descendants still live in its group.
    try:
        _signal_group(process, signal.SIGKILL)
    except OSError as error:
        errors.append(f"KILL group {process.pid}: {error}")
    try:
        process.wait(timeout=STOP_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired) as error:
        errors.append(f"reap {process.pid}: {error}")
    if errors:
        raise RunnerError("; ".join(errors))


def _wait_tests(tests: Any, server: Any, cancel: _Cancellation) -> int:
    while True:
        cancel.check()
        if server.poll() is not None:
            raise RunnerError(f"mongod exited while tests were running (exit {server.returncode}).")
        try:
            return int(tests.wait(timeout=0.1))
        except subprocess.TimeoutExpired:
            continue


def _run(mode: str, cancel: _Cancellation) -> int:
    _require_posix()
    driver = _load_driver()
    executable = shutil.which("mongod")
    if executable is None:
        raise RunnerError("mongod is missing from PATH. Install MongoDB before running local tests.")
    cancel.check()
    directory = Path(tempfile.mkdtemp(prefix="mongo-pipebuilder-mongodb-"))
    server: Optional[Any] = None
    tests: Optional[Any] = None
    result = 1
    log = None
    ready = False
    try:
        port = _port()
        uri = f"mongodb://127.0.0.1:{port}/?directConnection=true"
        data = directory / "data"
        data.mkdir()
        log = (directory / "mongod.log").open("wb")
        server = subprocess.Popen(
            [executable, "--bind_ip", "127.0.0.1", "--port", str(port),
             "--dbpath", str(data), "--nounixsocket"],
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        cancel.check()
        sys.stdout.write(f"Temporary mongod: pid={server.pid} port={port} data={data}\n")
        sys.stdout.flush()
        _wait_ready(server, uri, driver, cancel)
        ready = True
        cancel.check()
        tests = subprocess.Popen(
            ["make", f"test-{'integration' if mode == 'integration' else 'full'}"],
            cwd=ROOT, env=_environment(uri), start_new_session=True,
        )
        cancel.check()
        result = _wait_tests(tests, server, cancel)
        if result:
            sys.stderr.write(f"MongoDB tests failed (exit {result}).\n")
    except (OSError, RunnerError) as error:
        sys.stderr.write(f"MongoDB test runner failed: {error}\n")
    finally:
        cleanup_errors = []
        for process in (tests, server):
            if process is not None:
                try:
                    _stop_process(process)
                except (OSError, RunnerError) as error:
                    cleanup_errors.append(str(error))
        cleanup_errors.extend(_finish_log(log, directory / "mongod.log", server is not None and not ready))
        try:
            shutil.rmtree(directory)
        except OSError as error:
            cleanup_errors.append(f"remove temporary directory {directory}: {error}")
        for error in cleanup_errors:
            sys.stderr.write(f"Cleanup failed: {error}\n")
        if cleanup_errors:
            result = 1
    return 128 + cancel.signum if cancel.signum else (result if result >= 0 else 1)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run a local strict test target and clean up its owned resources.

    Args:
        argv: Optional command-line arguments; defaults to sys.argv.

    Returns:
        Zero on success, a nonzero status on failure or interruption.

    Example:
        main(["integration"])
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("integration", "full"))
    arguments = parser.parse_args(argv)
    try:
        _require_posix()
    except RunnerError as error:
        sys.stderr.write(f"MongoDB test runner failed: {error}\n")
        return 1
    cancel = _Cancellation()
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        for sig in previous:
            signal.signal(sig, cancel.handle)
        return _run(arguments.mode, cancel)
    except (OSError, RunnerError) as error:
        sys.stderr.write(f"MongoDB test runner failed: {error}\n")
        return 1
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    raise SystemExit(main())
