"""Offline safety checks for the temporary MongoDB test runner."""

import builtins
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("mongodb_runner", ROOT / "scripts" / "run_mongodb_tests.py")
runner = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(runner)


def test_driver_is_lazy_and_missing_dependency_is_actionable(monkeypatch):
    original = builtins.__import__

    def without_driver(name, *args, **kwargs):
        if name == "pymongo" or name.startswith("pymongo."):
            raise ModuleNotFoundError("controlled missing driver", name="pymongo")
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_driver)
    SPEC.loader.exec_module(runner)
    with pytest.raises(runner.RunnerError, match="make install-integration"):
        runner._load_driver()


def test_environment_overrides_every_mongodb_setting_without_mutating_parent(monkeypatch):
    settings = {
        "MONGODB_TEST_URI": "mongodb://controlled.invalid/",
        "MONGODB_TEST_USERNAME": "controlled-user",
        "MONGODB_TEST_PASSWORD": "controlled-password",
        "MONGODB_TEST_DB_NAME": "controlled-persistent-db",
        "MONGODB_TEST_DB_PREFIX": "controlled-prefix",
        "MONGODB_TEST_TIMEOUT": "999999",
        "MONGODB_TEST_REQUIRED": "0",
        "PYTHON_DOTENV_DISABLED": "0",
    }
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    before = os.environ.copy()
    first = runner._environment("mongodb://127.0.0.1:12345/")
    second = runner._environment("mongodb://127.0.0.1:54321/")
    assert os.environ == before
    assert first["MONGODB_TEST_URI"] == "mongodb://127.0.0.1:12345/"
    assert first["MONGODB_TEST_DB_NAME"] == ""
    assert first["MONGODB_TEST_USERNAME"] == first["MONGODB_TEST_PASSWORD"] == ""
    assert first["MONGODB_TEST_REQUIRED"] == first["PYTHON_DOTENV_DISABLED"] == "1"
    assert first["MONGODB_TEST_TIMEOUT"] == "2000"
    assert first["MONGODB_TEST_DB_PREFIX"] != second["MONGODB_TEST_DB_PREFIX"]
    assert first["MONGODB_TEST_DB_PREFIX"].startswith("mpb_local_")


def test_database_name_fits_mongodb_limit_with_fixture_suffix():
    env = runner._environment("mongodb://127.0.0.1:12345/")
    # The integration fixture appends an underscore and eight UUID hex digits.
    database_name = f"{env['MONGODB_TEST_DB_PREFIX']}_01234567"
    assert len(database_name.encode("utf-8")) <= 63


class Process:
    pid = 1234
    returncode = None

    def __init__(self, returncode=None):
        self.returncode = returncode
        self.waited = []

    def poll(self):
        return self.returncode

    def wait(self, timeout):
        self.waited.append(timeout)
        return self.returncode or 0


class Client:
    def __init__(self, pid):
        self.pid = pid
        self.admin = self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def command(self, command):
        assert command == "serverStatus"
        return {"pid": self.pid}


def test_ready_requires_exact_spawned_pid():
    runner._wait_ready(Process(), "mongodb://controlled/", lambda *a, **kw: Client(1234),
                       runner._Cancellation())
    with pytest.raises(runner.RunnerError, match="PID mismatch"):
        runner._wait_ready(Process(), "mongodb://controlled/", lambda *a, **kw: Client(9999),
                           runner._Cancellation())


def test_dead_server_cannot_be_ready():
    with pytest.raises(runner.RunnerError, match="exited before readiness"):
        runner._wait_ready(Process(7), "mongodb://controlled/", None, runner._Cancellation())


def test_exit_during_pid_check_cannot_be_ready():
    process = Process()

    def dying_driver(*args, **kwargs):
        process.returncode = 7
        return Client(1234)

    with pytest.raises(runner.RunnerError, match="exited during"):
        runner._wait_ready(process, "mongodb://controlled/", dying_driver, runner._Cancellation())


def test_readiness_timeout_is_bounded(monkeypatch):
    clock = iter([0, 0, 0, 31, 31])
    monkeypatch.setattr(runner.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(runner.time, "sleep", lambda seconds: None)

    def unavailable(*args, **kwargs):
        assert 0 < kwargs["serverSelectionTimeoutMS"] <= 500
        raise OSError("controlled unavailable")

    with pytest.raises(runner.RunnerError, match="timed out.*OSError"):
        runner._wait_ready(Process(), "mongodb://controlled/", unavailable, runner._Cancellation())


def test_stop_signals_only_owned_group_even_if_leader_exited(monkeypatch):
    monkeypatch.setattr(runner.signal, "SIGKILL", 9, raising=False)
    calls = []
    monkeypatch.setattr(runner.os, "killpg", lambda pid, sig: calls.append((pid, sig)), raising=False)
    process = Process(0)
    runner._stop_process(process)
    assert calls == [(1234, runner.signal.SIGTERM), (1234, runner.signal.SIGKILL)]
    assert process.waited == [runner.STOP_TIMEOUT, runner.STOP_TIMEOUT]


def test_cleanup_reports_errors_and_still_attempts_kill_and_reap(monkeypatch):
    monkeypatch.setattr(runner.signal, "SIGKILL", 9, raising=False)
    calls = []

    def denied(pid, sig):
        calls.append(sig)
        raise PermissionError("controlled denied")

    monkeypatch.setattr(runner.os, "killpg", denied, raising=False)
    process = Process()
    with pytest.raises(runner.RunnerError, match="TERM group.*KILL group"):
        runner._stop_process(process)
    assert calls == [runner.signal.SIGTERM, runner.signal.SIGKILL]
    assert len(process.waited) == 2


def test_repeated_signals_only_latch_until_explicit_check():
    cancel = runner._Cancellation()
    cancel.handle(runner.signal.SIGINT, None)
    cancel.handle(runner.signal.SIGINT, None)
    cancel.handle(runner.signal.SIGTERM, None)
    assert cancel.signum == runner.signal.SIGINT
    with pytest.raises(runner.RunnerError, match="Interrupted"):
        cancel.check()


@pytest.fixture
def fake_run(monkeypatch, tmp_path):
    processes = []
    commands = []
    stopped = []
    directory = tmp_path / "owned"
    directory.mkdir()
    monkeypatch.setattr(runner, "_require_posix", lambda: None)
    monkeypatch.setattr(runner, "_load_driver", lambda: object())
    monkeypatch.setattr(runner.shutil, "which", lambda name: "/controlled/mongod")
    monkeypatch.setattr(runner.tempfile, "mkdtemp", lambda **kw: str(directory))
    monkeypatch.setattr(runner, "_port", lambda: 12345)
    monkeypatch.setattr(runner, "_wait_ready", lambda *args: None)
    monkeypatch.setattr(runner, "_stop_process", lambda process: stopped.append(process))

    def spawn(command, **kwargs):
        process = Process()
        commands.append((command, kwargs))
        processes.append(process)
        return process

    monkeypatch.setattr(runner.subprocess, "Popen", spawn)
    return directory, processes, commands, stopped


@pytest.mark.parametrize("mode,target", [("integration", "test-integration"), ("full", "test-full")])
def test_success_uses_strict_target_and_cleans_own_resources(fake_run, mode, target):
    directory, processes, commands, stopped = fake_run
    assert runner._run(mode, runner._Cancellation()) == 0
    assert commands[1][0] == ["make", target]
    assert commands[0][1]["start_new_session"] is True
    assert commands[1][1]["start_new_session"] is True
    assert "--fork" not in commands[0][0]
    assert commands[0][0][1:3] == ["--bind_ip", "127.0.0.1"]
    assert commands[1][1]["env"]["MONGODB_TEST_DB_NAME"] == ""
    assert stopped == list(reversed(processes))
    assert not directory.exists()


def test_missing_server_refuses_to_spawn(monkeypatch, capsys):
    monkeypatch.setattr(runner, "_require_posix", lambda: None)
    monkeypatch.setattr(runner, "_load_driver", lambda: object())
    monkeypatch.setattr(runner.shutil, "which", lambda name: None)
    assert runner.main(["integration"]) != 0
    assert "mongod is missing from PATH" in capsys.readouterr().err


def test_spawn_failure_removes_temporary_files(fake_run, monkeypatch, capsys):
    def fail(*args, **kwargs):
        raise OSError("controlled spawn failure")

    monkeypatch.setattr(runner.subprocess, "Popen", fail)
    assert runner._run("full", runner._Cancellation()) != 0
    assert not fake_run[0].exists()
    assert "controlled spawn failure" in capsys.readouterr().err


def test_pid_refusal_never_starts_tests_and_stops_only_owned_server(fake_run, monkeypatch):
    def mismatch(*args):
        raise runner.RunnerError("PID mismatch")

    monkeypatch.setattr(runner, "_wait_ready", mismatch)
    assert runner._run("full", runner._Cancellation()) != 0
    assert len(fake_run[1]) == 1
    assert fake_run[3] == fake_run[1]
    assert not fake_run[0].exists()


def test_failure_status_propagates_and_cleans(fake_run, monkeypatch, capsys):
    monkeypatch.setattr(runner, "_wait_tests", lambda *args: 7)
    assert runner._run("full", runner._Cancellation()) == 7
    assert not fake_run[0].exists()
    assert len(fake_run[3]) == 2
    assert "tests failed (exit 7)" in capsys.readouterr().err


def test_signal_during_popen_registers_child_before_cleanup(fake_run, monkeypatch):
    cancel = runner._Cancellation()
    original = runner.subprocess.Popen

    def interrupted(*args, **kwargs):
        process = original(*args, **kwargs)
        cancel.handle(runner.signal.SIGINT, None)
        return process

    monkeypatch.setattr(runner.subprocess, "Popen", interrupted)
    assert runner._run("full", cancel) == 130
    assert len(fake_run[1]) == 1
    assert fake_run[3] == fake_run[1]
    assert not fake_run[0].exists()


def test_cleanup_failure_changes_success_to_nonzero(fake_run, monkeypatch, capsys):
    def fail(process):
        raise runner.RunnerError("controlled cleanup failure")

    monkeypatch.setattr(runner, "_stop_process", fail)
    assert runner._run("full", runner._Cancellation()) != 0
    assert capsys.readouterr().err.count("Cleanup failed: controlled cleanup failure") == 2
    assert not fake_run[0].exists()


def test_stop_escalates_after_timeout_and_reaps(monkeypatch):
    monkeypatch.setattr(runner.signal, "SIGKILL", 9, raising=False)
    calls = []
    monkeypatch.setattr(runner.os, "killpg", lambda pid, sig: calls.append(sig), raising=False)
    process = Process()

    def wait(timeout):
        process.waited.append(timeout)
        if len(process.waited) == 1:
            raise runner.subprocess.TimeoutExpired("controlled", timeout)
        return -9

    process.wait = wait
    runner._stop_process(process)
    assert calls == [runner.signal.SIGTERM, runner.signal.SIGKILL]
    assert process.waited == [runner.STOP_TIMEOUT, runner.STOP_TIMEOUT]


def test_signal_during_test_spawn_registers_both_children(fake_run, monkeypatch):
    cancel = runner._Cancellation()
    original = runner.subprocess.Popen

    def interrupted(command, **kwargs):
        process = original(command, **kwargs)
        if command[0] == "make":
            cancel.handle(runner.signal.SIGINT, None)
        return process

    monkeypatch.setattr(runner.subprocess, "Popen", interrupted)
    assert runner._run("full", cancel) == 130
    assert len(fake_run[1]) == 2
    assert fake_run[3] == list(reversed(fake_run[1]))
    assert not fake_run[0].exists()


def test_temporary_file_cleanup_error_is_visible(fake_run, monkeypatch, capsys):
    original = runner.shutil.rmtree

    def denied(path):
        raise PermissionError("controlled directory denial")

    monkeypatch.setattr(runner.shutil, "rmtree", denied)
    assert runner._run("full", runner._Cancellation()) != 0
    assert "Cleanup failed: remove temporary directory" in capsys.readouterr().err
    original(fake_run[0])


@pytest.mark.parametrize("entry", ["main", "_run"])
def test_unsupported_platform_fails_before_any_resources(monkeypatch, capsys, entry):
    monkeypatch.setattr(runner, "_posix_available", lambda: False)

    def forbidden(*args, **kwargs):
        pytest.fail("Unsupported platform touched a resource")

    for obj, name in [(runner, "_load_driver"), (runner.subprocess, "Popen"),
                      (runner.socket, "socket"), (runner.tempfile, "mkdtemp"),
                      (runner.signal, "signal"), (runner.signal, "getsignal")]:
        monkeypatch.setattr(obj, name, forbidden)
    if entry == "main":
        assert runner.main(["full"]) == 1
        error = capsys.readouterr().err
        assert "POSIX" in error and "Linux/WSL" in error
        assert "make test-integration" in error and "make test-full" in error
    else:
        with pytest.raises(runner.RunnerError, match="POSIX"):
            runner._run("full", runner._Cancellation())


@pytest.mark.parametrize("platform,killpg,sigkill,expected", [
    ("nt", True, True, False), ("posix", False, True, False),
    ("posix", True, False, False), ("posix", True, True, True),
])
def test_capability_detection_without_changing_global_os(
        monkeypatch, platform, killpg, sigkill, expected):
    fake_os = SimpleNamespace(name=platform)
    if killpg:
        fake_os.killpg = lambda *args: None
    fake_signal = SimpleNamespace(SIGINT=2, SIGTERM=15)
    if sigkill:
        fake_signal.SIGKILL = 9
    monkeypatch.setattr(runner, "os", fake_os)
    monkeypatch.setattr(runner, "signal", fake_signal)
    assert runner._posix_available() is expected


def test_readiness_failure_prints_bounded_owned_log_before_removal(fake_run, monkeypatch, capsys):
    marker = "CONTROLLED-OWN-STARTUP-FAILURE"

    def fail(*args):
        (fake_run[0] / "mongod.log").write_bytes(b"discard-me" * 3000 + marker.encode())
        raise runner.RunnerError("controlled readiness failure")

    monkeypatch.setattr(runner, "_wait_ready", fail)
    assert runner._run("full", runner._Cancellation()) == 1
    stderr = capsys.readouterr().err
    assert marker in stderr and "discard-me" * 1000 not in stderr
    assert len(stderr.encode()) < runner.LOG_TAIL_BYTES + 250
    assert not fake_run[0].exists()


def test_startup_log_read_error_does_not_prevent_cleanup(fake_run, monkeypatch, capsys):
    original = Path.open

    def denied(path, mode="r", *args, **kwargs):
        if mode == "rb" and path.name == "mongod.log":
            raise PermissionError("controlled log denial")
        return original(path, mode, *args, **kwargs)

    def fail(*args):
        raise runner.RunnerError("controlled readiness failure")

    monkeypatch.setattr(Path, "open", denied)
    monkeypatch.setattr(runner, "_wait_ready", fail)
    assert runner._run("full", runner._Cancellation()) == 1
    assert "Cannot read owned mongod startup log: controlled log denial" in capsys.readouterr().err
    assert not fake_run[0].exists()


def test_startup_log_output_error_does_not_prevent_cleanup(fake_run, monkeypatch, capsys):
    original = runner.sys.stderr.write

    def denied(message):
        if message.startswith(("mongod startup log", "Cannot read owned")):
            raise BrokenPipeError("controlled stderr failure")
        return original(message)

    def fail(*args):
        raise runner.RunnerError("controlled readiness failure")

    monkeypatch.setattr(runner.sys.stderr, "write", denied)
    monkeypatch.setattr(runner, "_wait_ready", fail)
    assert runner._run("full", runner._Cancellation()) == 1
    assert not fake_run[0].exists()
    assert "Cleanup failed: report owned mongod startup log" in capsys.readouterr().err


@pytest.mark.skipif(not runner._posix_available(), reason="Requires POSIX executable/process groups")
def test_cli_real_failed_child_reports_marker_after_cleanup(tmp_path):
    executable = tmp_path / "mongod"
    executable.write_text(f"#!{sys.executable}\nprint('REAL-OWN-MONGOD-MARKER', flush=True)\nexit(42)\n")
    executable.chmod(0o755)
    # Use a controlled port without reserving a socket or contacting any server.
    bootstrap = (
        "import importlib.util, sys; "
        "s=importlib.util.spec_from_file_location('r', sys.argv[1]); "
        "r=importlib.util.module_from_spec(s); s.loader.exec_module(r); "
        "r._port=lambda: 1; r._load_driver=lambda: None; "
        "sys.exit(r.main(['full']))"
    )
    env = os.environ.copy()
    env["PATH"] = str(tmp_path)
    env["TMPDIR"] = str(tmp_path)
    result = subprocess.run([sys.executable, "-c", bootstrap, str(ROOT / "scripts/run_mongodb_tests.py")],
                            env=env, capture_output=True, text=True, timeout=15)
    assert result.returncode == 1
    assert "exit 42" in result.stderr and "REAL-OWN-MONGOD-MARKER" in result.stderr
    assert not list(tmp_path.glob("mongo-pipebuilder-mongodb-*"))


@pytest.mark.skipif(not runner._posix_available() or shutil.which("make") is None,
                    reason="Requires POSIX process groups and make")
@pytest.mark.parametrize("mode", ["integration", "full"])
@pytest.mark.parametrize("channel", ["command-line", "outer-env", "direct-env"])
def test_nested_make_cannot_restore_foreign_mongodb_settings(tmp_path, monkeypatch, mode, channel):
    # A disposable public harness executes the real runner, outer/nested make,
    # and pytest config reader. The server is a sleeping owned child, never a DB.
    root = tmp_path / "project"
    scripts = root / "scripts"
    integration = root / "tests" / "integration"
    scripts.mkdir(parents=True)
    integration.mkdir(parents=True)
    shutil.copyfile(ROOT / "Makefile", root / "Makefile")
    for name in ("conftest.py", "factories.py", "__init__.py"):
        shutil.copyfile(ROOT / "tests/integration" / name, integration / name)
    (root / "tests/__init__.py").touch()
    controlled = {
        "MONGODB_TEST_URI": "mongodb://127.0.0.1:2/",
        "MONGODB_TEST_USERNAME": "controlled-user",
        "MONGODB_TEST_PASSWORD": "controlled-password",
        "MONGODB_TEST_DB_NAME": "controlled_db",
        "MONGODB_TEST_DB_PREFIX": "controlled_prefix",
        "MONGODB_TEST_REQUIRED": "0",
        "MONGODB_TEST_TIMEOUT": "9999",
        "PYTHON_DOTENV_DISABLED": "0",
    }
    dotenv = integration / ".env.testing"
    dotenv_contents = "\n".join(f"{name}={value}" for name, value in controlled.items()) + "\n"
    dotenv.write_text(dotenv_contents)
    capture = tmp_path / "capture.json"
    (integration / "test_capture.py").write_text(
        "import json, os\nfrom pathlib import Path\nimport pytest\n"
        "from .conftest import get_mongodb_config\n"
        "@pytest.mark.integration\ndef test_capture():\n"
        "    config = get_mongodb_config()\n"
        "    config['raw'] = {k: os.getenv(k) for k in " + repr(list(controlled)) + "}\n"
        "    Path(os.environ['CAPTURE_PATH']).write_text(json.dumps(config))\n"
    )
    wrapper = scripts / "run_mongodb_tests.py"
    source = ROOT / "scripts/run_mongodb_tests.py"
    wrapper.write_text(
        "import importlib.util, sys\nfrom pathlib import Path\n"
        f"s=importlib.util.spec_from_file_location('runner', {str(source)!r})\n"
        "r=importlib.util.module_from_spec(s)\ns.loader.exec_module(r)\n"
        "r.ROOT=Path(__file__).resolve().parents[1]\n"
        "r._port=lambda: 12345\nr._load_driver=lambda: None\n"
        "r._wait_ready=lambda *args: None\nsys.exit(r.main())\n"
    )
    executable = tmp_path / "mongod"
    executable.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(60)\n")
    executable.chmod(0o755)
    overlay = tmp_path / "override.mk"
    overlay.write_text("\n".join(f"override export {k} := {v}" for k, v in controlled.items()))
    monkeypatch.setenv("PYTEST_ADDOPTS", "-k nested_make")
    env = os.environ.copy()
    env.pop("PYTEST_ADDOPTS", None)
    for name in ("MAKEFLAGS", "MFLAGS", "MAKEOVERRIDES", "GNUMAKEFLAGS", "MAKEFILES", "MAKELEVEL"):
        env.pop(name, None)
    env.update(controlled)
    env.update(PATH=str(tmp_path) + os.pathsep + env["PATH"], CAPTURE_PATH=str(capture))
    assignments = [f"{k}={v}" for k, v in controlled.items()]
    if channel != "command-line":
        env.update(MAKEFLAGS="e -- " + " ".join(assignments),
                   GNUMAKEFLAGS="e -- " + " ".join(assignments),
                   MFLAGS="-e", MAKEOVERRIDES=" ".join(assignments), MAKEFILES=str(overlay), MAKELEVEL="7")
    command = ([sys.executable, str(wrapper), mode] if channel == "direct-env" else
               ["make", *(["-e"] if channel == "outer-env" else []),
                f"test-{mode}-local", *assignments])
    before = os.environ.copy()
    result = subprocess.run(command, cwd=root, env=env, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr
    config = json.loads(capture.read_text())
    assert config["uri"] == "mongodb://127.0.0.1:12345/?directConnection=true"
    assert config["db_name"] == "" and config["db_prefix"].startswith("mpb_local_")
    assert config["timeout"] == 2000
    raw = config["raw"]
    assert raw["MONGODB_TEST_USERNAME"] == raw["MONGODB_TEST_PASSWORD"] == ""
    assert raw["MONGODB_TEST_REQUIRED"] == raw["PYTHON_DOTENV_DISABLED"] == "1"
    assert dotenv.read_text() == dotenv_contents and os.environ == before
