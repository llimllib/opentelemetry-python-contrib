# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import asyncio
import contextlib
from unittest import mock

from opentelemetry import trace as trace_api
from opentelemetry.instrumentation._semconv import (
    OTEL_SEMCONV_STABILITY_OPT_IN,
    _OpenTelemetrySemanticConventionStability,
)
from opentelemetry.instrumentation.clickhouse_connect import (
    ClickHouseConnectInstrumentor,
)
from opentelemetry.semconv._incubating.attributes.db_attributes import (
    DB_NAME,
    DB_OPERATION,
    DB_STATEMENT,
    DB_SYSTEM,
)
from opentelemetry.semconv.attributes.db_attributes import (
    DB_NAMESPACE,
    DB_OPERATION_NAME,
    DB_QUERY_TEXT,
    DB_SYSTEM_NAME,
)
from opentelemetry.semconv.attributes.error_attributes import ERROR_TYPE
from opentelemetry.test.test_base import TestBase
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import StatusCode

from clickhouse_connect.driver.client import Client
from clickhouse_connect.driver.httpclient import HttpClient


@contextlib.contextmanager
def use_semconv_opt_in(sem_conv_mode):
    env_patch = mock.patch.dict(
        "os.environ",
        {OTEL_SEMCONV_STABILITY_OPT_IN: sem_conv_mode},
    )
    _OpenTelemetrySemanticConventionStability._initialized = False
    env_patch.start()
    try:
        yield
    finally:
        env_patch.stop()
        _OpenTelemetrySemanticConventionStability._initialized = False


class MockHttpClient(HttpClient):
    """A concrete HttpClient subclass that skips all server initialization.

    We override __init__ to avoid network calls, and override the abstract
    methods that HttpClient doesn't already implement.
    """

    def __init__(self, database="default", uri="http://localhost:8123"):
        # Skip the real __init__ entirely — just set what the instrumentation needs
        self.database = database
        self.uri = uri
        self.url = uri
        # Attributes needed by Client.query / Client.insert internals
        from datetime import timezone

        self.server_tz = timezone.utc
        self.tz_mode = "naive_utc"
        self._apply_server_tz = False
        self.server_settings = {}
        self.query_limit = 0

    def _query_with_context(self, context):
        from clickhouse_connect.driver.query import QueryResult

        return QueryResult([[1]], None, ("result",), None)

    def raw_query(self, *args, **kwargs):
        return b""

    def raw_stream(self, *args, **kwargs):
        return mock.MagicMock()

    def data_insert(self, context):
        from clickhouse_connect.driver.summary import QuerySummary

        return QuerySummary()

    def create_insert_context(self, table, column_names=None, database=None,
                              column_types=None, column_type_names=None,
                              column_oriented=False, settings=None, data=None,
                              transport_settings=None):
        from clickhouse_connect.driver.insert import InsertContext

        ctx = mock.MagicMock(spec=InsertContext)
        ctx.empty = True
        return ctx

    def _raw_request(self, data=None, params=None, headers=None, method=None,
                     fields=None, server_wait=True, retries=-1):
        """Stub _raw_request to avoid network calls."""
        response = mock.MagicMock()
        response.data = b"Ok\n"
        return response

    def _summary(self, response):
        return {}

    def ping(self):
        return True

    def set_client_setting(self, key, value):
        pass

    def get_client_setting(self, key):
        return None

    def set_access_token(self, access_token):
        pass

    def raw_insert(self, *args, **kwargs):
        return mock.MagicMock()

    def close(self):
        pass


class TestClickHouseConnectInstrumentation(TestBase):
    def setUp(self):
        super().setUp()

    def tearDown(self):
        super().tearDown()
        ClickHouseConnectInstrumentor().uninstrument()

    def _instrument(self, **kwargs):
        kwargs.setdefault("tracer_provider", self.tracer_provider)
        ClickHouseConnectInstrumentor().instrument(**kwargs)

    def _make_client(self, **kwargs):
        return MockHttpClient(**kwargs)

    def test_instrument_query(self):
        """Test that Client.query creates a span with correct attributes."""
        self._instrument()
        client = self._make_client()
        client.query("SELECT 1")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "SELECT default")
        self.assertEqual(span.kind, SpanKind.CLIENT)
        self.assertEqual(span.attributes[DB_SYSTEM], "clickhouse")
        self.assertEqual(span.attributes[DB_NAME], "default")
        self.assertEqual(span.attributes[DB_STATEMENT], "SELECT 1")
        self.assertEqual(span.attributes[DB_OPERATION], "SELECT")
        self.assertTrue(span.status.is_ok)

    def test_instrument_command(self):
        """Test that HttpClient.command creates a span with correct attributes."""
        self._instrument()
        client = self._make_client()
        client.command("CREATE TABLE test (id UInt32) ENGINE = Memory")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "CREATE default")
        self.assertEqual(span.attributes[DB_OPERATION], "CREATE")
        self.assertIn("CREATE TABLE test", span.attributes[DB_STATEMENT])

    def test_instrument_insert(self):
        """Test that Client.insert creates a span with correct attributes."""
        self._instrument()
        client = self._make_client()
        client.insert("test_table", data=[[1, 2, 3]])

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "INSERT default")
        self.assertEqual(span.attributes[DB_OPERATION], "INSERT")
        self.assertEqual(span.attributes[DB_STATEMENT], "INSERT INTO test_table")

    def test_exception_recorded_and_reraised(self):
        """Test that exceptions are recorded on the span and re-raised."""
        self._instrument()
        client = self._make_client()
        # Patch _query_with_context to raise (query() calls it internally)
        client._query_with_context = mock.MagicMock(
            side_effect=RuntimeError("Connection refused")
        )

        with self.assertRaises(RuntimeError) as ctx:
            client.query("SELECT 1")
        self.assertEqual(str(ctx.exception), "Connection refused")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.status.status_code, StatusCode.ERROR)

    def test_command_exception_recorded_and_reraised(self):
        """Test that exceptions in command are recorded and re-raised."""
        self._instrument()
        client = self._make_client()
        # Make _raw_request raise to simulate a network/server error
        client._raw_request = mock.MagicMock(
            side_effect=RuntimeError("Syntax error")
        )

        with self.assertRaises(RuntimeError):
            client.command("INVALID SQL")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0].status.status_code, StatusCode.ERROR)

    def test_uninstrument_removes_spans(self):
        """Test that uninstrument() stops creating spans."""
        self._instrument()
        client = self._make_client()
        client.query("SELECT 1")
        self.assertEqual(len(self.memory_exporter.get_finished_spans()), 1)

        ClickHouseConnectInstrumentor().uninstrument()
        self.memory_exporter.clear()

        client.query("SELECT 2")
        self.assertEqual(len(self.memory_exporter.get_finished_spans()), 0)

    def test_query_with_leading_comment(self):
        """Test that SQL operation is correctly parsed from queries with leading comments."""
        self._instrument()
        client = self._make_client()
        client.query("/* trace_id=abc */ SELECT count() FROM events")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "SELECT default")
        self.assertEqual(span.attributes[DB_OPERATION], "SELECT")

    def test_no_database(self):
        """Test span name when no database is set on the client."""
        self._instrument()
        client = self._make_client(database=None)
        client.query("SELECT 1")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "SELECT")

    def test_request_hook(self):
        """Test that request_hook is called with correct arguments."""
        hook_calls = []

        def request_hook(span, method_name, args, kwargs):
            hook_calls.append((method_name, args))
            if span.is_recording():
                span.set_attribute("custom.hook", "called")

        self._instrument(request_hook=request_hook)
        client = self._make_client()
        client.query("SELECT 1")

        self.assertEqual(len(hook_calls), 1)
        self.assertEqual(hook_calls[0][0], "query")
        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(spans[0].attributes["custom.hook"], "called")

    def test_response_hook(self):
        """Test that response_hook is called with the method result."""
        hook_calls = []

        def response_hook(span, method_name, response):
            hook_calls.append((method_name, response))

        self._instrument(response_hook=response_hook)
        client = self._make_client()
        client.query("SELECT 1")

        self.assertEqual(len(hook_calls), 1)
        self.assertEqual(hook_calls[0][0], "query")

    def test_hook_exception_does_not_propagate(self):
        """Test that exceptions in hooks don't break the instrumented call."""
        def bad_hook(span, method_name, args, kwargs):
            raise ValueError("hook error")

        self._instrument(request_hook=bad_hook)
        client = self._make_client()
        # Should not raise despite the hook error
        client.query("SELECT 1")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        self.assertTrue(spans[0].status.is_ok)

    def test_semconv_new_attributes(self):
        """Test that new semconv attributes are set when opted in."""
        with use_semconv_opt_in("database"):
            self._instrument()
            client = self._make_client()
            client.query("SELECT 1")

            spans = self.memory_exporter.get_finished_spans()
            self.assertEqual(len(spans), 1)
            span = spans[0]
            self.assertEqual(span.attributes[DB_SYSTEM_NAME], "clickhouse")
            self.assertEqual(span.attributes[DB_NAMESPACE], "default")
            self.assertEqual(span.attributes[DB_QUERY_TEXT], "SELECT 1")
            self.assertEqual(span.attributes[DB_OPERATION_NAME], "SELECT")

    def test_semconv_error_type_new(self):
        """Test that error.type attribute is set with new semconv."""
        with use_semconv_opt_in("database"):
            self._instrument()
            client = self._make_client()
            client._query_with_context = mock.MagicMock(
                side_effect=RuntimeError("fail")
            )

            with self.assertRaises(RuntimeError):
                client.query("SELECT 1")

            spans = self.memory_exporter.get_finished_spans()
            self.assertEqual(len(spans), 1)
            span = spans[0]
            self.assertEqual(span.attributes[ERROR_TYPE], "RuntimeError")

    def test_insert_with_kwarg_table(self):
        """Test that insert with table as keyword argument works."""
        self._instrument()
        client = self._make_client()
        client.insert(table="my_table", data=[[1]])

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.attributes[DB_STATEMENT], "INSERT INTO my_table")

    def test_server_address_from_uri(self):
        """Test that server address and port are extracted from client URI."""
        self._instrument()
        client = self._make_client(uri="https://clickhouse.example.com:8443")
        client.query("SELECT 1")

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        attrs = dict(span.attributes)
        # Old semconv uses net.peer.name / net.peer.port
        has_address = any(
            k in attrs for k in ("net.peer.name", "server.address")
        )
        self.assertTrue(has_address)


class TestClickHouseConnectAsyncInstrumentation(TestBase):
    def setUp(self):
        super().setUp()
        try:
            from clickhouse_connect.driver.asyncclient import AsyncClient  # noqa: F401
        except (ImportError, ModuleNotFoundError):
            self.skipTest("aiohttp not installed, async client unavailable")

    def tearDown(self):
        super().tearDown()
        ClickHouseConnectInstrumentor().uninstrument()

    def _instrument(self, **kwargs):
        kwargs.setdefault("tracer_provider", self.tracer_provider)
        ClickHouseConnectInstrumentor().instrument(**kwargs)

    def test_async_query(self):
        """Test that AsyncClient.query creates a span."""
        from clickhouse_connect.driver.asyncclient import AsyncClient

        self._instrument()

        class FakeAsyncClient(AsyncClient):
            """AsyncClient subclass that stubs out network access."""

            def __init__(self):
                from datetime import timezone

                self.database = "analytics"
                self.uri = "http://localhost:8123"
                self.server_tz = timezone.utc
                self.tz_mode = "naive_utc"
                self._apply_server_tz = False
                self.server_settings = {}
                self.query_limit = 0

            async def _query_with_context(self, context):
                from clickhouse_connect.driver.query import QueryResult

                return QueryResult([[1]], None, ("result",), None)

            async def command(self, cmd=None, **kwargs):
                return "Ok"

            async def ping(self):
                return True

            def set_client_setting(self, key, value):
                pass

            def get_client_setting(self, key):
                return None

            def set_access_token(self, access_token):
                pass

            async def data_insert(self, context):
                from clickhouse_connect.driver.summary import QuerySummary

                return QuerySummary()

            async def raw_insert(self, *args, **kwargs):
                return mock.MagicMock()

        client = FakeAsyncClient()

        asyncio.run(client.query("SELECT count() FROM events"))

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        span = spans[0]
        self.assertEqual(span.name, "SELECT analytics")
        self.assertEqual(span.kind, SpanKind.CLIENT)
        self.assertEqual(span.attributes[DB_SYSTEM], "clickhouse")
        self.assertEqual(span.attributes[DB_NAME], "analytics")

    def test_async_exception_recorded_and_reraised(self):
        """Test that async exceptions are recorded and re-raised."""
        from clickhouse_connect.driver.asyncclient import AsyncClient

        self._instrument()

        class FakeAsyncClient(AsyncClient):
            def __init__(self):
                from datetime import timezone

                self.database = "default"
                self.uri = "http://localhost:8123"
                self.server_tz = timezone.utc
                self.tz_mode = "naive_utc"
                self._apply_server_tz = False
                self.server_settings = {}
                self.query_limit = 0

            async def _query_with_context(self, context):
                raise ConnectionError("timeout")

            async def command(self, cmd=None, **kwargs):
                return "Ok"

            async def ping(self):
                return True

            def set_client_setting(self, key, value):
                pass

            def get_client_setting(self, key):
                return None

            def set_access_token(self, access_token):
                pass

            async def data_insert(self, context):
                return mock.MagicMock()

            async def raw_insert(self, *args, **kwargs):
                return mock.MagicMock()

        client = FakeAsyncClient()

        with self.assertRaises(ConnectionError):
            asyncio.run(client.query("SELECT 1"))

        spans = self.memory_exporter.get_finished_spans()
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0].status.status_code, StatusCode.ERROR)
