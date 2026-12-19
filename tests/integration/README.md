# Integration Tests

Integration tests verify that pipelines built with `PipelineBuilder` work correctly with real MongoDB.

## Quick Start

Install the integration dependencies from the project root and start a dedicated MongoDB test server.
The default address is `mongodb://localhost:27017/`.

```bash
make install-integration
make test-integration
make test-full
```

`make test-integration` and `make test-full` set `MONGODB_TEST_REQUIRED=1`.
They fail if PyMongo is missing or the server is unreachable.
The missing-driver message directs you to `make install-integration`.
For a direct pytest run, use `MONGODB_TEST_REQUIRED=1 python -m pytest -m integration`.
The factory tests have no integration marker and run with `make test-unit`.

`make install-dev` installs only the base development tools, without PyMongo or
BSON. `make install-integration` installs `requirements-integration.txt`, which
includes `requirements-dev.txt` and adds `pymongo>=4.0.0`. Installing the library
does not require the driver or a running server.

Use temporary databases for full checks: unset `MONGODB_TEST_DB_NAME` in your
configuration or set it to an empty string in the command environment.

## Configuration

### Option 1: Environment Variables (Recommended for CI/CD)

```bash
export MONGODB_TEST_URI="mongodb://localhost:27017/"
export MONGODB_TEST_TIMEOUT=2000
export MONGODB_TEST_DB_PREFIX="test_pipebuilder"
make test-integration
```

### Option 2: `.env.testing` File (Recommended for Local Development)

```bash
python -m pip install python-dotenv
# Copy example file
cp tests/integration/.env.testing.example tests/integration/.env.testing

# Edit tests/integration/.env.testing with your settings
# Then run tests
make test-integration
```

### Option 3: Defaults

If nothing is configured, tests use:
- URI: `mongodb://localhost:27017/`
- Timeout: `2000ms`
- DB prefix: `test_pipebuilder`

## Configuration Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGODB_TEST_REQUIRED` | `0` | Set to `1` to fail when PyMongo or MongoDB is unavailable |
| `MONGODB_TEST_URI` | `mongodb://localhost:27017/` | MongoDB connection string |
| `MONGODB_TEST_TIMEOUT` | `2000` | Connection timeout in milliseconds |
| `MONGODB_TEST_DB_PREFIX` | `test_pipebuilder` | Prefix for temporary test database names (only if `MONGODB_TEST_DB_NAME` not set) |
| `MONGODB_TEST_DB_NAME` | `None` | **Optional:** Fixed database name. If set, uses this database for all tests (database is NOT dropped) |

## Test Database

**By default**, each test creates a temporary database with a unique name:
- Format: `{prefix}_{random_uuid}`
- Example: `test_pipebuilder_a1b2c3d4`
- Automatically dropped after test completes

**To use a fixed database name**, set `MONGODB_TEST_DB_NAME` in `.env.testing`:
```ini
MONGODB_TEST_DB_NAME=my_test_db
```
- Uses the same database for all tests
- Database is **NOT** dropped after tests (you manage it manually)
- Useful for debugging or when you want to inspect test data

## Examples

### Local MongoDB
```bash
make test-integration
```

### Remote MongoDB
```bash
export MONGODB_TEST_URI="mongodb://user:pass@remote-host:27017/"
make test-integration
```

### MongoDB with Authentication
```bash
export MONGODB_TEST_URI="mongodb://username:password@localhost:27017/?authSource=admin"
make test-integration
```

### Docker MongoDB
```bash
# Start MongoDB in Docker
docker run -d -p 127.0.0.1:27017:27017 --name mongodb-test mongo:latest

# Run tests
make test-integration

# Stop MongoDB
docker stop mongodb-test && docker rm mongodb-test
```

## Local runs without MongoDB

Use `make test-unit` to avoid connecting to MongoDB.
By default, `make test` and `python -m pytest` attempt the integration tests and report
skips if PyMongo is missing or the server cannot be reached.
Invalid connection strings, authentication errors and failed assertions still fail the run.

## Independent Package Check

Run `make test-package`, or its alias `make smoke`, after `make install-dev`.
This builds an sdist and a wheel in temporary storage, installs the wheel with
its declared dependencies in a clean virtual environment, and checks it outside
the checkout without inherited `PYTHONPATH`. The check verifies the installed
import, the absence of PyMongo and BSON, and pipeline construction, copying,
and validation. Python 3.11+ also requires `typing_extensions` to be absent;
on Python 3.9–3.10 it is the only permitted external runtime dependency.
Unexpected dependencies or failed checks cause a nonzero exit code. Temporary
files are removed on completion or failure. Building and installing may need
access to the configured package index; no MongoDB server is needed.

Before a release, run both `make test-full` on a dedicated MongoDB test server
with temporary databases and `make smoke`. The package check complements the
integration tests and does not execute pipelines on MongoDB.
