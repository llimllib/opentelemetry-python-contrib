# clickhouse-connect OpenTelemetry Instrumentation — Implementation Notes

## Repository & Location

- **Repo**: `opentelemetry-python-contrib` monorepo
- **Package path**: `instrumentation/opentelemetry-instrumentation-clickhouse-connect/`
- **Reference library**: `~/jellyfish/tmp/clickhouse-connect` (local copy of the `clickhouse-connect` source)

## Current State

The initial implementation is complete and syntactically valid but **untested** (can't install dependencies due to network restrictions in this environment). The next session should:

1. Install deps and run the tests
2. Fix any issues that arise
3. Potentially lint with `uv run pre-commit run ruff --all-files`

## Architecture

### How `clickhouse-connect` works (relevant parts)

```
clickhouse_connect.get_client(host=...) → HttpClient (subclass of Client)
clickhouse_connect.get_async_client(host=...) → AsyncClient (subclass of Client)
```

**Class hierarchy:**
```
Client (ABC)
├── query()          ← CONCRETE (calls create_query_context → _query_with_context)
├── insert()         ← CONCRETE (calls create_insert_context → data_insert)
├── command()        ← ABSTRACT
└── ...

HttpClient(Client)
├── command()        ← CONCRETE (the real implementation; calls bind_query → _raw_request)
└── _query_with_context(), data_insert(), etc.

AsyncClient(Client)
├── query()          ← CONCRETE OVERRIDE (async version)
├── command()        ← CONCRETE OVERRIDE (async version)
├── insert()         ← CONCRETE OVERRIDE (async version)
└── ...
```

### What we wrap and why

| Target | Reason |
|--------|--------|
| `Client.query` | Concrete; inherited by `HttpClient` via MRO |
| `Client.insert` | Concrete; inherited by `HttpClient` via MRO |
| `HttpClient.command` | `Client.command` is abstract; this is the real implementation |
| `AsyncClient.query` | Overrides `Client.query` with async version |
| `AsyncClient.command` | Overrides abstract with async implementation |
| `AsyncClient.insert` | Overrides `Client.insert` with async version |

**We do NOT wrap `Client.command`** because it's abstract and never called directly. The concrete implementation lives on `HttpClient.command`.

### MRO implications for testing

When `wrapt.wrap_function_wrapper` patches a method on a class, it replaces the entry in that class's `__dict__`. Instance method calls resolve via MRO:

- `http_client.query(...)` → MRO finds `Client.query` (wrapped) ✓
- `http_client.command(...)` → MRO finds `HttpClient.command` (wrapped) ✓
- `http_client.insert(...)` → MRO finds `Client.insert` (wrapped) ✓

**If a test subclass overrides a method, the wrapper is bypassed.** This is why:
- `MockHttpClient` does NOT override `query()` or `insert()` — they work via the wrapped `Client` methods
- `MockHttpClient` does NOT override `command()` — it stubs `_raw_request()` instead so the real `HttpClient.command` (wrapped) runs but doesn't hit the network

### Known double-span behavior

If a user calls `client.query("CREATE TABLE ...")`:
1. `Client.query` wrapper fires → span created
2. Internal logic detects it's a command → calls `self.command(...)`
3. `HttpClient.command` wrapper fires → second span created

This is acceptable for now. Could be addressed later with a context variable to suppress nested instrumentation.

## File-by-file Guide

### `src/.../clickhouse_connect/__init__.py`

The main module. Key components:

- `_extract_query_text(method_name, args, kwargs)` — pulls the SQL string from positional/keyword args
- `_parse_operation(method_name, query_text)` — extracts the SQL verb (SELECT, INSERT, etc.), strips leading `/* comments */`
- `_build_span_attributes(client, query_text, operation, semconv_mode)` — builds the attribute dict using semconv helpers
- `_build_span_name(operation, client)` — returns `"SELECT default"` or just `"SELECT"` if no database
- `ClickHouseConnectInstrumentor` — the `BaseInstrumentor` subclass
- `_make_traced_sync` / `_make_traced_async` — factory functions returning wrapt wrapper callables

### `tests/test_clickhouse_connect.py`

Uses `MockHttpClient(HttpClient)` that:
- Skips `__init__` (no network)
- Sets minimal attributes: `database`, `uri`, `server_tz`, `tz_mode`, `_apply_server_tz`, `server_settings`, `query_limit`
- Stubs: `_query_with_context`, `create_insert_context`, `data_insert`, `_raw_request`, `_summary`, and all remaining abstract methods
- Does NOT override `query`, `insert`, or `command` — so wrapt wrappers are hit via MRO

Async tests define `FakeAsyncClient(AsyncClient)` inline with the same pattern.

## Semantic Conventions

Uses the `_set_db_*` helpers from `opentelemetry.instrumentation._semconv` which handle both old and new semconv based on the `OTEL_SEMCONV_STABILITY_OPT_IN` env var:

| Old attribute | New attribute | Value |
|---|---|---|
| `db.system` | `db.system.name` | `"clickhouse"` |
| `db.name` | `db.namespace` | `client.database` |
| `db.statement` | `db.query.text` | The SQL string |
| `db.operation` | `db.operation.name` | Parsed SQL verb |
| `net.peer.name` | `server.address` | From `urlparse(client.uri).hostname` |
| `net.peer.port` | `server.port` | From `urlparse(client.uri).port` |

On error, sets `Status(ERROR)` and (with new semconv) `error.type` = exception class qualname.

## Connection info

`HttpClient` stores `self.url = f"{interface}://{host}:{port}{proxy_path}"` and passes it to `Client.__init__` as `uri`. The instrumentation parses `client.uri` with `urlparse` to extract host/port.

## Things that might need fixing

1. **`QueryResult` constructor signature** — `QueryResult([[1]], None, ("result",), None)` in the mock might not match the actual signature if it changed. Check the import and constructor args in `clickhouse_connect.driver.query`.

2. **`QuerySummary()` constructor** — the mock calls it with no args. Verify that works.

3. **`InsertContext` mock** — we `mock.MagicMock(spec=InsertContext)` with `ctx.empty = True`. The real `Client.insert` does `context.data = data` on it — MagicMock allows arbitrary attribute assignment, so this should work, but verify.

4. **`_raw_request` signature on HttpClient** — the mock stub uses `(self, data=None, params=None, headers=None, method=None, fields=None, server_wait=True, retries=-1)`. If the real signature differs, tests will fail with unexpected keyword args.

5. **Async tests and ABC** — `AsyncClient` inherits from `Client` (ABC). Our `FakeAsyncClient` must implement all abstract methods. We provide stubs for `set_client_setting`, `get_client_setting`, `set_access_token`, `ping`, `_query_with_context`, `data_insert`, `raw_insert`. If `Client` has additional abstract methods we missed, instantiation will fail with `TypeError`.

6. **`bind_query` import** — `HttpClient.command` imports `bind_query` from `clickhouse_connect.driver.binding`. This runs during the test, so the module must be importable. Since we install `clickhouse-connect` as a test dependency, this should be fine.

## Running Tests

```sh
# Install all packages and dev tools
uv sync --frozen --all-packages

# Run the clickhouse-connect tests
uv run tox -e py312-test-instrumentation-clickhouse-connect

# Or directly with pytest
uv run pytest instrumentation/opentelemetry-instrumentation-clickhouse-connect/tests -v

# Lint
uv run pre-commit run ruff --all-files
```

## Monorepo integration points

- `pyproject.toml` (root): Added to `[project.optional-dependencies]` dev deps and `[tool.uv.sources]`
- `tox.ini`: Added envlist entry, deps factor, and test/lint commands
- Workspace: Auto-included via `"instrumentation/*"` glob in `[tool.uv.workspace] members`

## What's NOT implemented (future work)

- `insert_df`, `query_df`, `query_arrow`, `query_np` — convenience wrappers; add in follow-up
- Streaming methods (`query_row_block_stream`, etc.) — instrument initiation only
- DBAPI sub-module (`clickhouse_connect.dbapi`) — could hook into `opentelemetry-instrumentation-dbapi` for SQLAlchemy users
- Query sanitization / `capture_parameters` option
- Suppressing double-span when `query()` internally routes to `command()`
