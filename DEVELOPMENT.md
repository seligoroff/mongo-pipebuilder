# Development Guide

This document provides guidelines for developing and contributing to `mongo-pipebuilder`.

## Development Setup

### Prerequisites

- Python 3.9 or higher
- pip
- (Optional) virtual environment

### Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/seligoroff/mongo-pipebuilder.git
   cd mongo-pipebuilder
   ```

2. **Create and activate a virtual environment** (recommended):
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # On Windows: .venv\Scripts\activate
   ```

3. **Install the package in editable mode:**
   ```bash
   pip install -e .
   ```
   
   This installs the package in development mode, so changes to the source code are immediately available without reinstalling.

4. **Install development dependencies:**
   ```bash
   pip install -r requirements-dev.txt
   ```
   
   Or use the Makefile:
   ```bash
   make install-dev
   ```

   This base development environment does not install PyMongo or BSON. It is
   sufficient for unit tests, linting, type checking, and package checks.
   To run MongoDB integration tests, install the additional dependencies:

   ```bash
   make install-integration
   ```

   This installs `requirements-integration.txt`, which includes the base
   `requirements-dev.txt` and adds `pymongo>=4.0.0`. Installing the library itself
   does not require PyMongo or a MongoDB server.

### Running Tests

After installing the package and development dependencies, choose a test command.

| Command | Tests | Missing PyMongo or unreachable MongoDB |
| --- | --- | --- |
| `make test-unit` | All tests without the `integration` marker, including factory tests | No connection needed |
| `make test` or `make test-cov` | All tests | Reports skipped integration tests and the reason |
| `make test-integration` | Only tests marked `integration` | Fails |
| `make test-full` | All tests | Fails |
| `make test-integration-local` | Only tests marked `integration`, on a new temporary local server | Fails |
| `make test-full-local` | All tests, on a new temporary local server | Fails |

The local commands require a POSIX environment with process-group support, such
as Linux or WSL; native Windows is unsupported. Run `make install-integration`
and install MongoDB Server separately so that `mongod` is on `PATH`.
The runner does not install MongoDB.
Use these commands when you do not have a dedicated test server:

```bash
make test-integration-local
make test-full-local
```

Each command starts its own temporary server and invokes the corresponding strict
target, `make test-integration` or `make test-full`. Those existing targets still
use your configured server; check that it is dedicated to testing and pass
`MONGODB_TEST_DB_NAME=''` to select temporary databases. See
[Integration Tests](#integration-tests) for isolation, errors, and cleanup.
If PyMongo is missing, the error directs you to `make install-integration`.
Coverage is enabled by default in `pyproject.toml`.

### Checking the Installed Package

```bash
make test-package
# Equivalent release-check alias:
make smoke
```

This check builds an sdist and a wheel in a temporary directory, installs the
wheel with its declared dependencies in a fresh virtual environment, and runs
outside the source checkout without inheriting `PYTHONPATH`. It confirms that
the imported package and version match the installed wheel, PyMongo and BSON are absent, and
chaining, `build()`, `copy()`, and `validate()` produce the expected results.
On Python 3.11+, `typing_extensions` must also be absent; on Python 3.9–3.10,
it is the only permitted external runtime dependency.

Build or installation errors, unexpected dependencies, import errors, and failed
functional checks return a nonzero exit code. Temporary build and virtual
environment files are removed after the check, including on failure. The check
needs the build tools from `make install-dev`; package installation may require
access to your configured package index. It does not need a MongoDB server.
The active environment's Python runs the check. If you set `TMPDIR`, point it
outside the checkout; a temporary directory inside the source tree is rejected.
Run both `make test-full-local` and `make smoke` before a release: they verify MongoDB
execution and the installed package independently.

**Coverage Reports Generated:**

After running tests, you'll get coverage reports in multiple formats:

1. **Terminal output** - shows coverage summary with missing lines marked
2. **HTML report** - `tests/htmlcov/index.html` - interactive web interface
   - Open in browser: `open tests/htmlcov/index.html` (macOS) or `xdg-open tests/htmlcov/index.html` (Linux)
3. **JSON report** - `tests/coverage.json` - machine-readable format for CI/CD
4. **XML report** - `tests/coverage.xml` - for tools like SonarQube, Codecov

**Example commands:**

```bash
# Run a specific test file
pytest tests/test_builder.py -vv

# Run a specific test
pytest tests/test_builder.py::TestPipelineBuilder::test_match_stage -vv

# Run without coverage (faster)
pytest -vv --no-cov

# Require MongoDB when running a subset directly
MONGODB_TEST_REQUIRED=1 python -m pytest -m integration -k group
```

### Quick Verification

After installation, verify everything works:

```bash
python -c "from mongo_pipebuilder import PipelineBuilder; builder = PipelineBuilder(); pipeline = builder.match({'test': 1}).build(); print('✅ Setup successful!', pipeline)"
```

**Note:** If you see `ModuleNotFoundError: No module named 'mongo_pipebuilder'`, make sure you've run `pip install -e .` from the project root directory.

## Design Philosophy

The Builder Pattern provides:

1. **Type safety**: Full type hints for IDE support and static analysis
2. **Maintainability**: Explicit, readable code instead of template-based generation
3. **Testability**: Easy to unit test pipeline construction
4. **Flexibility**: Extensible API for adding new stages

## Current Implementation

The `PipelineBuilder` class provides a fluent interface for building MongoDB aggregation pipelines. It currently supports:

- Basic stages: `match`, `project`, `group`, `sort`, `limit`, `skip`
- Join operations: `lookup` (with optional nested pipelines)
- Array operations: `unwind`
- Field manipulation: `add_fields`
- Custom stages: `add_stage` for advanced use cases

## Architecture Decisions

### Why Builder Pattern?

- **Fluent interface**: Enables readable, chainable method calls
- **Mutable fluent stages**: Stage methods return the same builder for chaining. Use `copy()` for an independent builder and `build()` for a deep copy of the pipeline.
- **Type safety**: Full type hints for IDE support and static analysis
- **Extensibility**: Easy to add new stages without breaking existing code

### Why Minimal Dependencies?

The package keeps external dependencies as small as possible:

- **Python 3.11+**: no runtime dependencies (`Self` from `typing`)
- **Python 3.9–3.10**: optional `typing_extensions` only (for `Self`)

This helps keep the package lightweight, avoid version conflicts, and make integration easy.

### Design Principles

1. **Explicit over implicit**: All stages are explicitly added via methods
2. **Explicit empty-input rules**: Skip supported empty values after type validation; preserve meaningful empty branches and reject invalid empty arguments as described below
3. **Flexibility**: `add_stage()` allows any MongoDB stage for advanced use cases
4. **Pythonic**: Follows Python conventions and type hints

### Exception Strategy (Validation Policy)

For public API methods, use a consistent exception policy:

- **TypeError**: argument type is invalid (e.g., expected `dict`, got `str`).
- **ValueError**: argument type is valid, but value/composition is invalid
  (e.g., empty string, negative number, invalid argument combination).
- **IndexError**: index is out of valid range.

This policy should be applied to all new methods and used to gradually align
older methods where behavior is still inconsistent.

### Empty Input Policy

Do not use a blanket truthiness check to skip invalid arguments. For example, `match()` and `match_expr()` require dictionaries and raise `TypeError` for `None`, `[]`, `False`, or `0` before deciding whether to skip `{}`.

| Input | Stage output or validation |
| --- | --- |
| `match({})`, `match_expr({})` | No stage; return the same builder without changing existing stages. |
| `facet({"x": []})` | Preserve `{"$facet": {"x": []}}`; the named empty branch collects all input documents in `x`. |
| `facet({})`, `facet(None)` | `ValueError` and `TypeError`, respectively. Do not suggest `{}` as a way to skip `facet()`. |
| `lookup(..., pipeline=[])` | Keep the equality join and omit only the optional `pipeline` key, as with `pipeline=None`. |
| Supplied empty `pipeline` in `lookup_let()` or `lookup_hybrid()` | `ValueError` for `[]` and for builders that build to `[]`, including builders containing only skipped calls. Use valid argument combinations (`lookup_hybrid()` requires `let` with `pipeline`). |
| `limit(0)`, `skip(0)` | No stage; preserve the builder and every previous stage, including any earlier `$limit`. |

`limit(0)` means an omitted limit, not zero results. Without an earlier limit it can return all matching documents. MongoDB accepts only a [positive aggregation limit](https://www.mongodb.com/docs/manual/reference/operator/aggregation/limit/). For `limit()` and `skip()`, positive integers add stages, negative integers raise `ValueError`, and booleans and non-integers raise `TypeError`.

```python
builder = PipelineBuilder().match({"active": True}).limit(5)
assert builder.match_expr({}).limit(0).skip(0) is builder
assert builder.build() == [{"$match": {"active": True}}, {"$limit": 5}]
```

Replacing the previous emitted empty `$expr` stage with a skipped call changes stage counts. A builder containing only skipped calls now builds to `[]`, so `validate()` and required lookup subpipelines reject it. To preserve a literal empty expression stage, use `add_stage({"$match": {"$expr": {}}})`.

Test stage output, chaining, validation before emptiness, and preservation of existing stages after skipped or rejected calls. Verify `facet({"x": []})` against MongoDB as well: an empty named branch is meaningful and must not be rejected or discarded.

## Extending the Package

### Adding New Stage Methods

To add a new MongoDB aggregation stage:

1. Add a method to `PipelineBuilder` class in `src/mongo_pipebuilder/builder.py`:

```python
def facet(self, facets: Dict[str, List[Dict[str, Any]]]) -> Self:
    """Add a $facet stage, preserving named empty branches.

    Args:
        facets: Output names mapped to lists of pipeline stages.

    Returns:
        Self for method chaining.

    Example:
        >>> builder.facet({"x": []})
    """
    if not isinstance(facets, dict):
        raise TypeError("facets must be a dict")
    if not facets:
        raise ValueError("facets cannot be empty")
    for key, stages in facets.items():
        if not isinstance(stages, list):
            raise TypeError(f"facet '{key}' must be a list")
        if not all(isinstance(stage, dict) for stage in stages):
            raise TypeError(f"all stages in facet '{key}' must be dictionaries")
    self._stages.append({"$facet": facets})
    return self
```

2. Add tests in `tests/test_builder.py`
3. Update README.md with documentation
4. Add example usage if applicable

### Testing Strategy

- **Unit tests**: Test each method independently
- **Integration tests**: Test complete pipelines
- **Edge cases**: Empty inputs, None values, etc.
- **Type checking**: Run `mypy` to ensure type safety
- **Coverage**: Aim for >90% code coverage

### Coverage Analysis

Coverage reports are automatically generated in multiple formats:

**1. Terminal Report** (`term-missing`)
- Shows coverage percentage per file
- Highlights missing lines with line numbers
- Quick overview during development

**2. HTML Report** (`tests/htmlcov/index.html`)
- Interactive web interface
- Click on files to see covered/uncovered lines
- Line-by-line highlighting
- Best for detailed analysis

**3. JSON Report** (`tests/coverage.json`)
- Machine-readable format
- Structure: `{meta, files, totals}`
- Useful for CI/CD pipelines and automated analysis
- Contains detailed per-file statistics

**4. XML Report** (`tests/coverage.xml`)
- Standard format for CI/CD tools
- Compatible with SonarQube, Codecov, etc.

For the current coverage, see the `TOTAL` row after `make test-full` or the
`totals` object in `tests/coverage.json`.

**Analyzing JSON Coverage Report:**

The JSON report (`tests/coverage.json`) is structured for easy programmatic analysis:

```python
import json

# Load coverage report
with open('tests/coverage.json') as f:
    coverage = json.load(f)

# Overall statistics
totals = coverage['totals']
print(f"Total coverage: {totals['percent_covered']:.2f}%")
print(f"Statements: {totals['num_statements']}")
print(f"Missing lines: {totals['missing_lines']}")

# Per-file analysis
for filepath, file_data in coverage['files'].items():
    summary = file_data['summary']
    if summary['missing_lines'] > 0:
        missing_lines = file_data.get('missing_lines', [])
        print(f"\n{filepath}:")
        print(f"  Coverage: {summary['percent_covered']:.2f}%")
        print(f"  Missing lines: {missing_lines[:10]}")  # First 10
```

**Structure of `tests/coverage.json`:**

```json
{
  "meta": {
    "version": "7.12.0",
    "timestamp": "2025-11-23T10:27:00.000000",
    "branch_coverage": true,
    ...
  },
  "totals": {
    "percent_covered": 92.41,
    "num_statements": 59,
    "missing_lines": 2,
    "num_branches": 20,
    ...
  },
  "files": {
    "src/mongo_pipebuilder/builder.py": {
      "summary": {
        "num_statements": 56,
        "missing_lines": 2,
        "percent_covered": 92.11,
        ...
      },
      "missing_lines": [14, 15],
      "excluded_lines": [],
      ...
    }
  }
}
```

**Improving Coverage:**
- Check `tests/coverage.json` for `missing_lines` per file
- Review HTML report (`tests/htmlcov/index.html`) to see exact uncovered lines with context
- Add tests for edge cases and error paths
- Use `--cov-branch` flag (already configured) to track branch coverage

### Example Test Structure

```python
def test_match_stage():
    builder = PipelineBuilder()
    pipeline = builder.match({"status": "active"}).build()
    assert pipeline == [{"$match": {"status": "active"}}]

def test_empty_match_skipped():
    builder = PipelineBuilder()
    pipeline = builder.match({}).build()
    assert pipeline == []
```

### Integration Tests

Integration tests execute pipelines against a real MongoDB server.
PyMongo is included in `requirements-integration.txt`, separately from the base
development tools. It is not a runtime dependency of the library.

**Temporary local server:**

Use Linux, WSL, or another POSIX environment with process-group support.
The runner rejects unsupported platforms before loading the driver or creating
processes, sockets, or temporary files. On native Windows, use WSL for the local
runner or the existing configured-server targets. This requirement applies only
to the local runner, not to the library or configured-server commands.

```bash
make install-integration
# Install MongoDB Server separately and ensure mongod is on PATH.
make test-integration-local
# Or run the complete suite:
make test-full-local
```

Both local commands use `scripts/run_mongodb_tests.py`. It starts a foreground
`mongod` on `127.0.0.1`, with a dynamically selected port and a unique temporary
data directory. Before running tests, it waits for readiness with a time limit
and checks that MongoDB's reported PID matches the process it started. A startup
failure, early server exit, timeout, or PID mismatch prevents test execution.

The test subprocess receives an isolated copy of the environment: the local URI,
empty credentials, an empty `MONGODB_TEST_DB_NAME`, a unique temporary database prefix,
and explicit strict-mode and timeout settings. It sets `PYTHON_DOTENV_DISABLED=1`
and explicitly overrides the MongoDB settings even for older dotenv versions.
Before invoking the strict target, it removes inherited `MAKEFLAGS`,
`GNUMAKEFLAGS`, `MFLAGS`, `MAKEOVERRIDES`, `MAKEFILES`, and `MAKELEVEL` from the
child environment. This prevents outer Make options and command-line variable
assignments from restoring connection settings over the runner's values in the
nested Make invocation. These inherited Make controls, including options such as
parallelism, do not apply to that child invocation. Existing connection settings
cannot select another server or a persistent database through these channels.
The caller's environment and configuration files are unchanged.

Missing PyMongo or `mongod`, startup/readiness errors, test failures, and cleanup
errors produce a nonzero exit with a diagnostic. If a started server does not
reach verified readiness, the runner prints up to the last 8192 bytes of its
own `mongod` log before removing temporary files. Log-read and cleanup errors
are also reported. On success, failure, or Ctrl+C, the runner stops and reaps
its own server and test processes and removes its
temporary files. It never stops a process based on a PID returned by another
server. Each invocation has separate server processes, ports, and data directories;
parallel pytest runs must also use separate coverage and cache output paths.

**Configured dedicated server:**

Use the existing targets when you already manage a dedicated test server. They do
not start or stop MongoDB and continue to use the configuration described below.

**Setup:**
```bash
make install-integration

# Optional: Install python-dotenv for .env.testing support
pip install python-dotenv

# Ensure a dedicated test MongoDB is running on localhost:27017
# Or use Docker: docker run -d -p 127.0.0.1:27017:27017 mongo:latest
```

**Configuration:**

MongoDB connection can be configured via:

1. **Environment variables** (highest priority):
   ```bash
   export MONGODB_TEST_URI="mongodb://localhost:27017/"
   export MONGODB_TEST_TIMEOUT=2000
   export MONGODB_TEST_DB_PREFIX="test_pipebuilder"
   ```

2. **`.env.testing` file** (if `python-dotenv` installed):
   ```bash
   # Copy example file
   cp tests/integration/.env.testing.example tests/integration/.env.testing
   
   # Edit tests/integration/.env.testing with your settings
   ```

3. **Defaults** (if nothing configured):
   - URI: `mongodb://localhost:27017/`
   - Timeout: `2000ms`
   - DB prefix: `test_pipebuilder`

**Example `.env.testing`:**
```ini
MONGODB_TEST_URI=mongodb://localhost:27017/
MONGODB_TEST_TIMEOUT=2000
MONGODB_TEST_DB_PREFIX=test_pipebuilder
```

Run `MONGODB_TEST_DB_NAME='' make test-integration` to check the connection and
execute the MongoDB tests with temporary databases.
See the [integration test guide](tests/integration/README.md) for database isolation and cleanup.

**Test Data Factories:**
The `tests/integration/factories.py` module provides factories for generating test data:
- `UserFactory` - Create test user documents
- `OrderFactory` - Create test order documents  
- `ProductFactory` - Create test product documents

These factories can be used independently of MongoDB for generating test data structures.

## Future Enhancements

### High Priority

1. **Additional stages**: `$facet`, `$bucket`, `$bucketAuto`, `$merge`, `$replaceRoot`, `$replaceWith`
2. **Pipeline validation**: Validate pipeline structure before execution
3. **Better error messages**: More descriptive errors for invalid inputs

### Medium Priority

1. **Query helpers**: Convenience methods for common patterns
2. **Pipeline optimization**: Detect and optimize common patterns
3. **Documentation**: More examples and use cases

### Low Priority

1. **Async support**: Async/await patterns (if needed)
2. **Performance profiling**: Benchmark against manual pipeline construction
3. **IDE plugins**: Autocomplete suggestions for MongoDB operators

## Code Style

- Follow PEP 8
- Use type hints for all public methods
- Keep methods focused and single-purpose
- Add docstrings for all public methods
- Use `Self` type for fluent interface methods

## Release Process

1. Set the same version in `pyproject.toml` and `src/mongo_pipebuilder/__init__.py`.
2. Move the unreleased notes in `CHANGELOG.md` to a dated release section.
3. Run `make install-integration`, ensure `mongod` is on `PATH`, then run `make test-full-local`. Alternatively, use `MONGODB_TEST_DB_NAME='' make test-full` against a configured dedicated test server. Run `make lint` and `make type-check`.
4. Set `VERSION` to the release number and build into an empty directory with `python -m build --outdir "dist/$VERSION"`.
5. Check the two artifacts with `python -m twine check --strict "dist/$VERSION"/*`.
6. Run `make smoke` (the same check as `make test-package`) before tagging or publishing. It builds temporary artifacts and checks an installed wheel in a clean virtual environment outside the checkout, without PyMongo or BSON. On Python 3.11+, it also rejects `typing_extensions`. This complements the real-MongoDB test run; it does not publish or retain release artifacts.
7. When ready to publish, upload only the checked release with `python -m twine upload "dist/$VERSION"/*`.

## Questions to Consider

When extending this package, consider:

1. **Should this be a core method or use `add_stage()`?**
   - If it's a common MongoDB stage → core method
   - If it's specialized → use `add_stage()`

2. **Does this break backward compatibility?**
   - Avoid breaking changes in minor versions
   - Use deprecation warnings for major changes

3. **Is this adding unnecessary complexity?**
   - Keep the API simple and focused
   - Don't over-engineer

## Related Resources

- [MongoDB Aggregation Pipeline Documentation](https://www.mongodb.com/docs/manual/core/aggregation-pipeline/)
- [Python Type Hints](https://docs.python.org/3/library/typing.html)
- [Builder Pattern](https://refactoring.guru/design-patterns/builder)

