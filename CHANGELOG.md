# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- Source distributions and package-check build inputs now include all integration test modules and both development requirements files, so `make install-integration` is available and `make test-full-local` from an unpacked sdist runs the integration scenarios as well. The nested Make regression tests now isolate their disposable pytest process from inherited `PYTEST_ADDOPTS`, allowing filtered runs such as `PYTEST_ADDOPTS='-k nested_make'` without changing the runner's handling of user-selected test options.
- The local MongoDB test commands now clear inherited Make controls before invoking their strict test target. Previously, outer Make command-line assignments could override the runner's temporary URI or database settings. To test with configured MongoDB settings, use `make test-integration` or `make test-full` against a dedicated test server instead.
- The temporary MongoDB runner now rejects platforms without POSIX process-group support before allocating resources, rather than failing later during process management. Use Linux/WSL for `make test-integration-local` and `make test-full-local`, or use the existing configured-server targets. Startup/readiness failures now include a bounded excerpt of the owned `mongod` log before temporary files are removed.
- Source distributions now include the helper used by the package-check tests. Package checks include those tests in their build inputs and run the helper shipped in the sdist, rejecting archives that omit it.

### Added

- `make test-integration-local` and `make test-full-local` start an isolated temporary `mongod`, verify its PID before running the existing strict test targets, and clean up their own processes and data after success, failure, or Ctrl+C. Use a POSIX environment with process-group support (such as Linux or WSL), install test dependencies with `make install-integration`, and provide `mongod` on `PATH`. The existing configured-server commands, library API, and runtime dependencies are unchanged.
- `make test-package` builds temporary sdist and wheel artifacts and checks the installed wheel in a clean virtual environment outside the checkout, without PyMongo or BSON. It checks dependency isolation and pipeline construction, copying, and validation; `make smoke` runs the same check before a release.

### Changed

- Base development dependencies no longer include PyMongo. Use `make install-integration` to install `requirements-integration.txt` (the base development tools plus `pymongo>=4.0.0`) for MongoDB integration tests. Missing-driver errors now point to this command. Library runtime dependencies are unchanged.
- Development dependencies constrain mypy to `<2.0` to preserve type checking for the configured Python 3.9 target.

## [0.8.0] - 2026-12-19

### Changed

- `match_expr({})` now skips its stage like `match({})`. This shifts the indexes of subsequent stages. If the pipeline becomes empty, `validate()` raises `ValueError`, as do `lookup_let()` and `lookup_hybrid()` when given that pipeline. To preserve the previous stage, use `add_stage({"$match": {"$expr": {}}})`.
- `facet(None)` now suggests providing a named branch. The previous suggestion, `facet({})`, raised `ValueError`.
- Documented the existing behavior of named empty facet branches, equality lookups with `pipeline=[]`, and `limit(0)`. A zero limit adds no stage, preserves earlier limits, and can return all matching documents.
- Development dependencies now include PyMongo. Runtime dependencies are unchanged.
- `make test` reports why MongoDB tests were skipped. Use `make test-unit` for offline runs and `make test-integration` or `make test-full` to require MongoDB.

### Fixed

- Integration tests now read group keys from `_id` and check order totals, tag counts and sort order against the input documents.

[0.8.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.8.0

## [0.7.0] - 2026-07-17

### Changed

- `add_stage()` now raises `TypeError` when `stage` is `None` or not a dictionary (previously any truthy value was silently appended, producing invalid pipelines). Aligned with `add_stages()`, `prepend()`, and `insert_at()` validation.
- `lookup()` now raises `TypeError` (was `ValueError`) when `from_collection`, `local_field`, `foreign_field`, or `as_field` is not a string, per the documented validation policy (`TypeError` for invalid types, `ValueError` for invalid values). Empty strings still raise `ValueError`. String validation in `lookup()`, `lookup_let()`, and `union_with()` is now routed through the shared `_validate_non_empty_string` helper (no behavior change for `lookup_let`/`union_with`).
- `limit()` and `skip()` now raise `TypeError` for `bool` arguments (previously `limit(True)` passed the `int` check — `bool` is a subclass of `int` — and produced an invalid `{"$limit": true}` stage).
- `group()` now raises `ValueError` when `accumulators` contains an `_id` key (previously it silently overwrote the `group_by` expression in the resulting `$group` stage, producing a wrong pipeline).

### Fixed

- Package failed to import on a clean Python 3.11+ install: `builder.py` imported `typing_extensions` unconditionally while the dependency is declared only for `python_version<'3.11'`. `Self` is now imported from `typing` on Python 3.11+ and from `typing_extensions` on older interpreters.

[0.7.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.7.0

## [0.6.1] - 2026-07-07

### Fixed

- `build()` and `copy()` now return deep copies of stages so nested mutations in the returned pipeline do not affect the builder's internal state (aligned with `get_stage_at()` behavior).
- `unwind()` now auto-prefixes `path` with `$` when missing, producing MongoDB-valid `$unwind` stages (e.g. `unwind("tags")` → `"$tags"`).

### Changed

- README and `DEVELOPMENT.md`: clarified deep-copy semantics for `build()` / `copy()` / `get_stage_at()`, corrected `group()` API signature, updated dependency wording (`typing_extensions` on Python 3.9–3.10 only).

[0.6.1]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.6.1

## [0.6.0] - 2026-02-05

### Added

- `lookup_hybrid(from_collection, as_field, local_field=None, foreign_field=None, let=None, pipeline=None)` - Add a combined `$lookup` stage for hybrid join cases using `localField/foreignField` together with `let` and `pipeline`. Supports `pipeline` as list of stages or `PipelineBuilder`, with validation for argument types/combinations; README API Reference and migration example updated.

### Changed

- Validation policy documented in `DEVELOPMENT.md`: `TypeError` for invalid types, `ValueError` for invalid values/combinations, `IndexError` for out-of-range indexes.

## [0.5.0] - 2026-02-05

### Added

- `add_stages(stages)` - Add multiple pipeline stages at once (iterable of dicts; e.g. list or result of `.build()`). Empty dicts skipped. Validation for None and non-dict elements; README API Reference and docstring.

## [0.4.0] - 2026-02-05

### Added
- `lookup_let(from_collection, let, pipeline, as_field)` - Add a `$lookup` stage with `let` and `pipeline` (join by expression; variables from the document available in subpipeline as `$$var`). Accepts `pipeline` as a list of stages or a `PipelineBuilder` (calls `.build()` internally). Full validation and docstring; README API Reference and example.
- `match_expr(expr)` - Add a `$match` stage with `$expr` condition (expression-based filter; for comparing fields or using variables from `let` in subpipelines). Validation for None and non-dict; README API Reference and example with lookup_let.
- `union_with(coll, pipeline=None)` - Add a `$unionWith` stage to combine documents from another collection. Optional subpipeline (list of stages or `PipelineBuilder`). Validation for coll and pipeline; README API Reference and docstring.

### Changed
- Dropped Python 3.8 support; requires Python >=3.9 (3.8 reached end-of-life in October 2024).

## [0.3.1] - 2025-12-17

### Added
- `compare_with()` - Generate a unified diff between two pipelines (useful for legacy vs builder migrations)
- `pretty_print_stage()` - Pretty-print a single stage by index or by dict

### Changed
- `group()` now rejects `group_by={"_id": ...}` with a helpful `ValueError` explaining the correct usage (prevents nested `_id` mistakes)
- `get_stage_at()` now returns a deep copy of the stage to avoid accidental mutation of builder internals

### Fixed
- Updated README examples to reflect correct `group(group_by=...)` usage
- Added best practice docs for array `_id` after `$group` (prefer `$arrayElemAt` and materialize fields)

[0.6.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.6.0
[0.5.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.5.0
[0.4.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.4.0
[0.3.1]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.3.1

## [0.3.0] - 2025-12-16

### Added
- Debug and inspection methods (Phase 1):
  - `get_stage_at(index)` - Get a specific stage from the pipeline by index
  - `pretty_print()` - Return formatted JSON string representation of the pipeline
  - `to_json_file()` - Save the pipeline to a JSON file with optional metadata
- Comprehensive tests for new debug methods (18 new test cases)

### Changed
- Added `json` and `pathlib` imports to support debug methods
- Updated documentation with examples for new debug methods

[0.3.0]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.3.0

## [0.2.3] - 2025-11-23

### Changed
- Improved code quality and maintainability:
  - Simplified `validate()` method by removing code duplication for `$out`/`$merge` validation
  - Optimized `get_stage_types()` method to use `next(iter())` instead of `list().keys()[0]` for better performance
  - Fixed docstring in `match()` method to correctly document `TypeError` instead of `ValueError`

[0.2.3]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.2.3

## [0.2.2] - 2025-11-23

### Fixed
- `group()` method now accepts string field paths for `group_by` parameter
  - Previously only accepted dictionaries, but MongoDB allows strings (e.g., `"$categoryType"`)
  - This fixes compatibility with existing code that uses string field paths in `$group` stages
  - Both string paths and dictionary expressions are now supported

### Changed
- Updated `group()` method signature to accept `Union[str, Dict[str, Any], Any]` for `group_by`
- Improved validation to handle both string and dictionary `group_by` values correctly

[0.2.2]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.2.2

## [0.2.1] - 2025-11-23

### Added
- Enhanced `validate()` method with critical MongoDB rule validation:
  - Validates that `$out` and `$merge` stages are the last stages in pipeline
  - Validates that `$out` and `$merge` are not used together
  - Provides clear error messages with stage positions

### Changed
- Improved `validate()` method to check pipeline structure beyond empty check

[0.2.1]: https://github.com/seligoroff/mongo-pipebuilder/releases/tag/v0.2.1

## [0.2.0] - 2025-11-22

### Added
- `prepend()` - Add stage at the beginning of pipeline
- `insert_at()` - Insert stage at specific position (0-based index)
- Debug and analysis methods:
  - `__len__()` - Get number of stages
  - `__repr__()` - String representation for debugging
  - `clear()` - Clear all stages
  - `copy()` - Create independent copy of builder
  - `validate()` - Validate pipeline before execution
  - `get_stage_types()` - Get list of stage types
  - `has_stage()` - Check if stage type exists
- Additional MongoDB aggregation stages:
  - `unset()` - Remove fields from documents
  - `replace_root()` / `replace_with()` - Replace root document
  - `facet()` - Parallel execution of sub-pipelines
  - `count()` - Count documents
  - `set_field()` - Alias for `$addFields`
- Comprehensive validation for all methods (fail-fast approach)
- Full test coverage (96.58%)
- Updated documentation with new methods and examples



## [0.1.0] - 2025-11-21

### Added
- Initial release
- `PipelineBuilder` class with fluent interface
- Support for core MongoDB aggregation stages:
  - `match()` - Filter documents
  - `lookup()` - Join collections (with optional nested pipelines)
  - `add_fields()` - Add or modify fields
  - `project()` - Reshape documents
  - `group()` - Group documents
  - `unwind()` - Deconstruct arrays
  - `sort()` - Sort documents
  - `limit()` - Limit results
  - `skip()` - Skip documents
  - `add_stage()` - Add custom stages
- Full type hints support
- Comprehensive test suite
- Examples and documentation



