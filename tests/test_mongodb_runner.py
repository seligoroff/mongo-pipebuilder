"""Offline safety checks for the temporary MongoDB test runner."""

import builtins
import importlib.util
import os
from pathlib import Path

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
    calls = []
    monkeypatch.setattr(runner.os, "killpg", lambda pid, sig: calls.append((pid, sig)), raising=False)
    process = Process(0)
    runner._stop_process(process)
    assert calls == [(1234, runner.signal.SIGTERM), (1234, runner.signal.SIGKILL)]
    assert process.waited == [runner.STOP_TIMEOUT, runner.STOP_TIMEOUT]


def test_cleanup_reports_errors_and_still_attempts_kill_and_reap(monkeypatch):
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
