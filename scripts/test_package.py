"""Build and verify the installed distribution without development dependencies."""

import importlib.metadata
import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import venv
from pathlib import Path
from typing import Dict, Optional, Sequence


def _clean_environment() -> Dict[str, str]:
    """Prevent Python path and user-site settings from leaking into subprocesses."""
    env = dict(os.environ)
    for key in ("PYTHONPATH", "PYTHONHOME"):
        env.pop(key, None)
    env["PYTHONNOUSERSITE"] = "1"
    return env


def _check_dependencies() -> importlib.metadata.Distribution:
    """Enforce this project's explicit runtime dependency policy."""
    if sys.prefix == sys.base_prefix:
        raise RuntimeError("Package check must run in a clean virtual environment")
    for module in ("pymongo", "bson"):
        if importlib.util.find_spec(module) is not None:
            raise RuntimeError(f"Unexpected module: {module}")
    if sys.version_info >= (3, 11) and importlib.util.find_spec("typing_extensions") is not None:
        raise RuntimeError("typing_extensions must be absent on Python 3.11+")

    distribution = importlib.metadata.distribution("mongo-pipebuilder")
    # This project permits exactly this conditional dependency, not arbitrary PEP 508 input.
    requirements = {
        re.sub(r"\s+", "", value).replace('"', "'")
        for value in distribution.requires or []
    }
    if requirements != {"typing_extensions>=4.0.0;python_version<'3.11'"}:
        raise RuntimeError(f"Unexpected declared dependencies: {sorted(requirements)}")

    allowed = {"pip", "setuptools", "mongo-pipebuilder"}
    if sys.version_info < (3, 11):
        allowed.add("typing-extensions")
        importlib.metadata.version("typing_extensions")
    installed = {
        re.sub(r"[-_.]+", "-", dist.metadata["Name"]).lower()
        for dist in importlib.metadata.distributions()
    }
    unexpected = installed - allowed
    if unexpected:
        raise RuntimeError(f"Unexpected installed distributions: {sorted(unexpected)}")
    return distribution


def _check_installed(expected_version: str) -> None:
    """Check the installed package's origin, dependencies and functional behavior."""
    distribution = _check_dependencies()

    import mongo_pipebuilder
    from mongo_pipebuilder import PipelineBuilder

    origin = Path(mongo_pipebuilder.__file__).resolve()
    expected_origin = Path(distribution.locate_file("mongo_pipebuilder/__init__.py")).resolve()
    if origin != expected_origin or Path(sys.prefix).resolve() not in origin.parents:
        raise RuntimeError(f"Package was not imported from the installed wheel: {origin}")
    if distribution.version != expected_version or mongo_pipebuilder.__version__ != expected_version:
        raise RuntimeError("Installed distribution and package versions do not match the wheel")

    builder = PipelineBuilder()
    if builder.match({"active": True}).limit(3) is not builder:
        raise RuntimeError("Stage methods must return the same builder")
    expected = [{"$match": {"active": True}}, {"$limit": 3}]
    if builder.build() != expected or builder.validate() is not True:
        raise RuntimeError("Unexpected pipeline construction or validation result")
    snapshot = builder.build()
    snapshot[0]["$match"]["active"] = False
    copied = builder.copy()
    if copied is builder or copied.limit(1) is not copied:
        raise RuntimeError("copy() must return an independent fluent builder")
    if copied.build() != expected + [{"$limit": 1}] or builder.build() != expected:
        raise RuntimeError("build()/copy() did not preserve independent pipeline state")
    try:
        PipelineBuilder().validate()
    except ValueError:
        pass
    else:
        raise RuntimeError("validate() accepted an empty pipeline")
    sys.stdout.write(f"Installed wheel check passed: {distribution.version}, imported from {origin}\n")


def _run(command: Sequence[str], cwd: Path, env: Dict[str, str]) -> None:
    subprocess.run(command, cwd=cwd, env=env, check=True)


def _read_sdist_probe(archive: Path) -> bytes:
    """Read the shipped check rather than silently using a checkout-only helper."""
    with tarfile.open(archive) as source:
        members = [
            member for member in source.getmembers()
            if member.name.partition("/")[2] == "scripts/test_package.py" and member.isfile()
        ]
        if len(members) != 1:
            raise RuntimeError("The sdist must contain scripts/test_package.py")
        stream = source.extractfile(members[0])
        if stream is None:
            raise RuntimeError("Cannot read scripts/test_package.py from the sdist")
        return stream.read()


def _test_package(source: Optional[Path] = None) -> None:
    source = source or Path(__file__).resolve().parents[1]
    env = _clean_environment()
    with tempfile.TemporaryDirectory(prefix="mongo-pipebuilder-package-") as directory:
        root = Path(directory)
        if source.resolve() == root.resolve() or source.resolve() in root.resolve().parents:
            raise RuntimeError("Temporary directory must be outside the source checkout; change TMPDIR")
        staging = root / "source"
        staging.mkdir()
        for name in ("pyproject.toml", "MANIFEST.in", "LICENSE", "README.md", "Makefile",
                     "requirements-dev.txt", "requirements-integration.txt"):
            shutil.copy2(source / name, staging / name)
        shutil.copytree(
            source / "src", staging / "src",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.egg-info"),
        )
        (staging / "scripts").mkdir()
        shutil.copy2(source / "scripts" / "test_package.py", staging / "scripts" / "test_package.py")
        shutil.copy2(
            source / "scripts" / "run_mongodb_tests.py", staging / "scripts" / "run_mongodb_tests.py",
        )
        (staging / "tests").mkdir()
        for test in (source / "tests").glob("test_*.py"):
            shutil.copy2(test, staging / "tests" / test.name)
        integration = staging / "tests" / "integration"
        integration.mkdir()
        for module in (source / "tests" / "integration").glob("*.py"):
            shutil.copy2(module, integration / module.name)
        artifacts = root / "dist"
        _run([sys.executable, "-m", "build", str(staging), "--outdir", str(artifacts)], root, env)
        wheels = list(artifacts.glob("*.whl"))
        sdists = list(artifacts.glob("*.tar.gz"))
        if len(wheels) != 1 or len(sdists) != 1:
            raise RuntimeError("Expected exactly one sdist and one wheel")
        probe_source = _read_sdist_probe(sdists[0])
        # Read the built artifact, rather than the editable checkout's metadata.
        from email.parser import Parser
        from zipfile import ZipFile

        with ZipFile(wheels[0]) as archive:
            metadata_names = [name for name in archive.namelist() if name.endswith(".dist-info/METADATA")]
            if len(metadata_names) != 1:
                raise RuntimeError("Expected exactly one wheel METADATA file")
            metadata = Parser().parsestr(archive.read(metadata_names[0]).decode("utf-8"))
            version = metadata["Version"]
        environment = root / "venv"
        venv.EnvBuilder(with_pip=True).create(environment)
        executable = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        _run([str(executable), "-I", "-m", "pip", "--isolated", "install", str(wheels[0])], root, env)
        # Run the helper shipped in the sdist; import the package from the wheel.
        probe = root / "probe.py"
        probe.write_bytes(probe_source)
        _run([str(executable), "-I", str(probe), "--probe", version], root, env)


if __name__ == "__main__":
    try:
        if len(sys.argv) == 3 and sys.argv[1] == "--probe":
            _check_installed(sys.argv[2])
        elif len(sys.argv) == 1:
            _test_package()
        else:
            raise RuntimeError("Usage: python scripts/test_package.py")
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.stderr.write(f"Package check failed: {error}\n")
        raise SystemExit(1) from error
