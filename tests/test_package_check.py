"""Check the wheel probe against controlled clean installations and failures."""

import importlib.util
import io
import shutil
import subprocess
import sys
import tarfile
import venv
from pathlib import Path

import pytest

from mongo_pipebuilder import __version__

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "test_package.py"
spec = importlib.util.spec_from_file_location("package_check", SCRIPT)
package_check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package_check)


@pytest.fixture
def installation(tmp_path):
    """Model an installed artifact without pip, a network or development packages."""
    environment = tmp_path / "venv"
    venv.EnvBuilder(with_pip=False).create(environment)
    python = environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    site = Path(subprocess.check_output(
        [str(python), "-I", "-c", "import sysconfig; print(sysconfig.get_path('purelib'))"], text=True,
    ).strip())
    shutil.copytree(ROOT / "src" / "mongo_pipebuilder", site / "mongo_pipebuilder")
    metadata = site / f"mongo_pipebuilder-{__version__}.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: mongo-pipebuilder\nVersion: {__version__}\n"
        "Requires-Dist: typing_extensions>=4.0.0; python_version < '3.11'\n", encoding="utf-8",
    )
    if sys.version_info < (3, 11):
        # Older interpreters need the real declared dependency, copied from the test venv.
        import typing_extensions
        shutil.copy2(typing_extensions.__file__, site / "typing_extensions.py")
        dist = site / "typing_extensions-4.0.0.dist-info"
        dist.mkdir()
        (dist / "METADATA").write_text("Name: typing_extensions\nVersion: 4.0.0\n", encoding="utf-8")
    probe = tmp_path / "probe.py"
    shutil.copy2(SCRIPT, probe)
    return python, site, metadata, probe


def _probe(installation, version=__version__):
    python, _, _, probe = installation
    return subprocess.run(
        [str(python), "-I", str(probe), "--probe", version],
        cwd=probe.parent, capture_output=True, text=True,
    )


def test_probe_accepts_clean_installed_package(installation):
    result = _probe(installation)
    assert result.returncode == 0, result.stderr
    assert "Installed wheel check passed" in result.stdout


@pytest.mark.parametrize("module", ["pymongo", "bson", "typing_extensions"])
def test_probe_rejects_forbidden_importable_modules(installation, module):
    if module == "typing_extensions" and sys.version_info < (3, 11):
        pytest.skip("typing_extensions is required on Python < 3.11")
    (installation[1] / f"{module}.py").write_text("", encoding="utf-8")
    result = _probe(installation)
    assert result.returncode != 0
    assert module in result.stderr


@pytest.mark.parametrize("requirement", ["setuptools", "unexpected-package; python_version < '2'"])
def test_probe_rejects_unexpected_declared_dependencies(installation, requirement):
    with (installation[2] / "METADATA").open("a", encoding="utf-8") as stream:
        stream.write(f"Requires-Dist: {requirement}\n")
    result = _probe(installation)
    assert result.returncode != 0
    assert "Unexpected declared dependencies" in result.stderr


@pytest.mark.parametrize("name", ["surprise", "wheel"])
def test_probe_rejects_unexpected_installed_distribution(installation, name):
    dist = installation[1] / f"{name}-1.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(f"Name: {name}\nVersion: 1.0\n", encoding="utf-8")
    result = _probe(installation)
    assert result.returncode != 0
    assert "Unexpected installed distributions" in result.stderr


def test_probe_rejects_wrong_version(installation):
    result = _probe(installation, "99.0")
    assert result.returncode != 0
    assert "versions do not match" in result.stderr


def test_probe_rejects_source_origin(installation):
    with (installation[1] / "mongo_pipebuilder" / "__init__.py").open("a", encoding="utf-8") as stream:
        stream.write(f"\n__file__ = {str(ROOT / 'src/mongo_pipebuilder/__init__.py')!r}\n")
    result = _probe(installation)
    assert result.returncode != 0
    assert "not imported from the installed wheel" in result.stderr


def test_probe_rejects_broken_copy_behavior(installation):
    with (installation[1] / "mongo_pipebuilder" / "__init__.py").open("a", encoding="utf-8") as stream:
        stream.write("\nPipelineBuilder.copy = lambda self: self\n")
    result = _probe(installation)
    assert result.returncode != 0
    assert "independent fluent builder" in result.stderr


def test_failed_build_propagates_and_cleans_temporary_directory(monkeypatch, tmp_path):
    roots = []
    source = tmp_path / "project"
    source.mkdir()
    for name in ("pyproject.toml", "MANIFEST.in", "LICENSE", "README.md", "Makefile",
                 "requirements-dev.txt", "requirements-integration.txt"):
        shutil.copy2(ROOT / name, source / name)
    for name in ("src", "scripts"):
        shutil.copytree(ROOT / name, source / name, ignore=shutil.ignore_patterns("__pycache__"))
    (source / "tests").mkdir()
    (source / "tests/integration").mkdir()
    for module in (ROOT / "tests/integration").glob("*.py"):
        shutil.copy2(module, source / "tests/integration" / module.name)
    (source / "tests/integration/test_distribution_sentinel.py").write_text("def test_sentinel(): pass\n")
    (source / "tests/integration/.env.testing").write_text("CONTROLLED_NOT_FOR_DISTRIBUTION=1\n")
    (source / "tests/integration/notes.txt").write_text("not a build input\n")
    (source / "tests/integration/__pycache__").mkdir()
    (source / "tests/integration/__pycache__/sentinel.pyc").write_bytes(b"not a build input")
    shutil.copy2(ROOT / "tests" / "test_package_check.py", source / "tests")
    (source / "unrelated-notes").mkdir()
    (source / "unrelated-notes" / "sentinel.txt").write_text("not a build input", encoding="utf-8")

    def fail_build(command, cwd, env):
        roots.append(cwd)
        assert (cwd / "source" / "pyproject.toml").is_file()
        assert not (cwd / "source" / "unrelated-notes").exists()
        assert (cwd / "source" / "scripts" / "test_package.py").is_file()
        assert (cwd / "source" / "scripts" / "run_mongodb_tests.py").is_file()
        assert (cwd / "source" / "Makefile").is_file()
        for name in ("requirements-dev.txt", "requirements-integration.txt"):
            assert (cwd / "source" / name).read_bytes() == (source / name).read_bytes()
        expected = {module.name for module in (source / "tests/integration").glob("*.py")}
        staged = cwd / "source" / "tests/integration"
        assert {module.name for module in staged.iterdir()} == expected
        assert {"test_integration.py", "test_empty_input_policy.py", "test_factories.py"} <= expected
        assert (cwd / "source" / "tests" / "test_package_check.py").is_file()
        assert "PYTHONPATH" not in env
        assert "PYTHONHOME" not in env
        raise subprocess.CalledProcessError(7, command)

    monkeypatch.setenv("PYTHONPATH", "/untrusted")
    monkeypatch.setenv("PYTHONHOME", "/untrusted")
    monkeypatch.setattr(package_check, "_run", fail_build)
    with pytest.raises(subprocess.CalledProcessError):
        package_check._test_package(source)
    assert roots and all(not path.exists() for path in roots)


def test_missing_sdist_helper_fails_and_cleans_temporary_directory(monkeypatch):
    roots = []

    def build_without_helper(command, cwd, env):
        roots.append(cwd)
        artifacts = cwd / "dist"
        artifacts.mkdir()
        (artifacts / "package.whl").touch()
        with tarfile.open(artifacts / "package.tar.gz", "w:gz") as archive:
            content = b"# test included without its helper\n"
            member = tarfile.TarInfo("package/tests/test_package_check.py")
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))

    monkeypatch.setattr(package_check, "_run", build_without_helper)
    with pytest.raises(RuntimeError, match="sdist must contain scripts/test_package.py"):
        package_check._test_package(ROOT)
    assert roots and all(not path.exists() for path in roots)


def test_sdist_probe_is_the_shipped_helper(tmp_path):
    archive = tmp_path / "package.tar.gz"
    content = b"# helper from the archive, not the checkout\n"
    with tarfile.open(archive, "w:gz") as stream:
        member = tarfile.TarInfo("package/scripts/test_package.py")
        member.size = len(content)
        stream.addfile(member, io.BytesIO(content))
    assert package_check._read_sdist_probe(archive) == content


def test_temporary_directory_inside_checkout_is_rejected(monkeypatch, tmp_path):
    monkeypatch.setattr(package_check.tempfile, "tempdir", str(tmp_path))
    with pytest.raises(RuntimeError, match="outside the source checkout"):
        package_check._test_package(tmp_path)
    assert list(tmp_path.iterdir()) == []
