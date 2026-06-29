# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""
Instrument `clickhouse-connect`_ to report ClickHouse queries.

.. _clickhouse-connect: https://pypi.org/project/clickhouse-connect/

Usage
-----

.. code-block:: python

    import clickhouse_connect
    from opentelemetry.instrumentation.clickhouse_connect import ClickHouseConnectInstrumentor

    ClickHouseConnectInstrumentor().instrument()

    client = clickhouse_connect.get_client(host="localhost")
    result = client.query("SELECT 1")

The instrumentation automatically creates spans for ``query()``, ``command()``,
and ``insert()`` calls on both the sync ``Client`` and async ``AsyncClient``.

Request/Response Hooks
----------------------

Optional hooks allow adding custom attributes to spans:

.. code-block:: python

    def request_hook(span, method_name, args, kwargs):
        if span and span.is_recording():
            span.set_attribute("custom.attr", "value")

    def response_hook(span, method_name, response):
        if span and span.is_recording():
            span.set_attribute("custom.response_attr", "value")

    ClickHouseConnectInstrumentor().instrument(
        request_hook=request_hook,
        response_hook=response_hook,
    )

API
---
"""

from __future__ import annotations

import logging
import re
from typing import Any, Callable, Collection
from urllib.parse import urlparse

import wrapt

from opentelemetry import trace
from opentelemetry.instrumentation._semconv import (
    _OpenTelemetrySemanticConventionStability,
    _OpenTelemetryStabilitySignalType,
    _StabilityMode,
    _get_schema_url_for_signal_types,
    _report_new,
    _set_db_name,
    _set_db_operation,
    _set_db_statement,
    _set_db_system,
    _set_http_net_peer_name_client,
    _set_http_peer_port_client,
)
from opentelemetry.instrumentation.clickhouse_connect.package import _instruments
from opentelemetry.instrumentation.clickhouse_connect.version import __version__
from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.instrumentation.utils import is_instrumentation_enabled, unwrap
from opentelemetry.semconv.attributes.error_attributes import ERROR_TYPE
from opentelemetry.trace import SpanKind
from opentelemetry.trace.status import Status, StatusCode

_logger = logging.getLogger(__name__)

_DB_SYSTEM_NAME = "clickhouse"

_LEADING_COMMENT_RE = re.compile(r"^/\*.*?\*/\s*", re.DOTALL)

# Methods to instrument.
# On the sync side, Client.query and Client.insert are concrete and inherited
# by HttpClient. However, Client.command is abstract — the concrete implementation
# lives on HttpClient.command, so we wrap that separately.
_CLIENT_WRAPPED_METHODS = ("query", "insert")


def _extract_query_text(method_name: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> str | None:
    """Extract the query/command text from method arguments."""
    if method_name == "insert":
        table = args[0] if args else kwargs.get("table")
        return f"INSERT INTO {table}" if table else "INSERT"
    if method_name == "query":
        return args[0] if args else kwargs.get("query")
    if method_name == "command":
        return args[0] if args else kwargs.get("cmd")
    return None


def _parse_operation(method_name: str, query_text: str | None) -> str:
    """Parse the SQL operation from the query text."""
    if method_name == "insert":
        return "INSERT"
    if query_text:
        # Strip leading comments
        cleaned = _LEADING_COMMENT_RE.sub("", query_text).strip()
        if cleaned:
            return cleaned.split()[0].upper()
    return method_name.upper()


def _build_span_attributes(
    client: Any,
    query_text: str | None,
    operation: str,
    semconv_opt_in_mode: _StabilityMode,
) -> dict[str, Any]:
    """Build span attributes from client state and query info."""
    attributes: dict[str, Any] = {}

    _set_db_system(attributes, _DB_SYSTEM_NAME, semconv_opt_in_mode)

    database = getattr(client, "database", None)
    if database:
        _set_db_name(attributes, database, semconv_opt_in_mode)

    if query_text is not None:
        _set_db_statement(attributes, query_text, semconv_opt_in_mode)

    _set_db_operation(attributes, operation, semconv_opt_in_mode)

    # Extract server address/port from client.uri (e.g. "http://localhost:8123")
    uri = getattr(client, "uri", None)
    if uri:
        parsed = urlparse(uri)
        if parsed.hostname:
            _set_http_net_peer_name_client(attributes, parsed.hostname, semconv_opt_in_mode)
        if parsed.port:
            _set_http_peer_port_client(attributes, parsed.port, semconv_opt_in_mode)

    return attributes


def _build_span_name(operation: str, client: Any) -> str:
    """Build a span name from the operation and database."""
    database = getattr(client, "database", None)
    if database:
        return f"{operation} {database}"
    return operation


def _execute_hook(hook: Callable[..., None] | None, *args: Any) -> None:
    """Safely execute a user-provided hook."""
    if hook is None:
        return
    try:
        hook(*args)
    except Exception:  # noqa: BLE001
        _logger.warning("Exception raised by hook %r", hook, exc_info=True)


class ClickHouseConnectInstrumentor(BaseInstrumentor):
    """Instrumentor for clickhouse-connect."""

    def instrumentation_dependencies(self) -> Collection[str]:
        return _instruments

    def _instrument(self, **kwargs: Any) -> None:
        tracer_provider = kwargs.get("tracer_provider")
        request_hook = kwargs.get("request_hook")
        response_hook = kwargs.get("response_hook")

        _OpenTelemetrySemanticConventionStability._initialize()
        semconv_opt_in_mode = (
            _OpenTelemetrySemanticConventionStability._get_opentelemetry_stability_opt_in_mode(
                _OpenTelemetryStabilitySignalType.DATABASE,
            )
        )

        tracer = trace.get_tracer(
            __name__,
            __version__,
            tracer_provider,
            schema_url=_get_schema_url_for_signal_types(
                [_OpenTelemetryStabilitySignalType.DATABASE]
            ),
        )

        for method_name in _CLIENT_WRAPPED_METHODS:
            wrapt.wrap_function_wrapper(
                "clickhouse_connect.driver.client",
                f"Client.{method_name}",
                _make_traced_sync(tracer, method_name, semconv_opt_in_mode, request_hook, response_hook),
            )

        # Client.command is abstract; the concrete implementation is HttpClient.command
        wrapt.wrap_function_wrapper(
            "clickhouse_connect.driver.httpclient",
            "HttpClient.command",
            _make_traced_sync(tracer, "command", semconv_opt_in_mode, request_hook, response_hook),
        )

        # Wrap async client methods. The async client module may not be importable
        # if aiohttp is not installed, so guard gracefully.
        try:
            for method_name in ("query", "command", "insert"):
                wrapt.wrap_function_wrapper(
                    "clickhouse_connect.driver.asyncclient",
                    f"AsyncClient.{method_name}",
                    _make_traced_async(tracer, method_name, semconv_opt_in_mode, request_hook, response_hook),
                )
        except (ImportError, ModuleNotFoundError):
            _logger.debug("clickhouse_connect async client not available, skipping async instrumentation")

    def _uninstrument(self, **kwargs: Any) -> None:
        from clickhouse_connect.driver.client import Client
        from clickhouse_connect.driver.httpclient import HttpClient

        for method_name in _CLIENT_WRAPPED_METHODS:
            unwrap(Client, method_name)
        unwrap(HttpClient, "command")

        try:
            from clickhouse_connect.driver.asyncclient import AsyncClient

            for method_name in ("query", "command", "insert"):
                unwrap(AsyncClient, method_name)
        except (ImportError, ModuleNotFoundError):
            pass


def _make_traced_sync(
    tracer: trace.Tracer,
    method_name: str,
    semconv_opt_in_mode: _StabilityMode,
    request_hook: Callable[..., None] | None,
    response_hook: Callable[..., None] | None,
) -> Callable[..., Any]:
    """Create a sync wrapper for a Client method."""

    def _traced(func: Callable[..., Any], instance: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        if not is_instrumentation_enabled():
            return func(*args, **kwargs)

        query_text = _extract_query_text(method_name, args, kwargs)
        operation = _parse_operation(method_name, query_text)
        span_name = _build_span_name(operation, instance)
        attributes = _build_span_attributes(instance, query_text, operation, semconv_opt_in_mode)

        with tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT, attributes=attributes) as span:
            _execute_hook(request_hook, span, method_name, args, kwargs)
            try:
                result = func(*args, **kwargs)
            except Exception as exc:
                if span.is_recording():
                    span.set_status(Status(StatusCode.ERROR))
                    if _report_new(semconv_opt_in_mode):
                        span.set_attribute(ERROR_TYPE, type(exc).__qualname__)
                raise
            _execute_hook(response_hook, span, method_name, result)
            return result

    return _traced


def _make_traced_async(
    tracer: trace.Tracer,
    method_name: str,
    semconv_opt_in_mode: _StabilityMode,
    request_hook: Callable[..., None] | None,
    response_hook: Callable[..., None] | None,
) -> Callable[..., Any]:
    """Create an async wrapper for an AsyncClient method."""

    async def _traced(func: Callable[..., Any], instance: Any, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
        if not is_instrumentation_enabled():
            return await func(*args, **kwargs)

        query_text = _extract_query_text(method_name, args, kwargs)
        operation = _parse_operation(method_name, query_text)
        span_name = _build_span_name(operation, instance)
        attributes = _build_span_attributes(instance, query_text, operation, semconv_opt_in_mode)

        with tracer.start_as_current_span(span_name, kind=SpanKind.CLIENT, attributes=attributes) as span:
            _execute_hook(request_hook, span, method_name, args, kwargs)
            try:
                result = await func(*args, **kwargs)
            except Exception as exc:
                if span.is_recording():
                    span.set_status(Status(StatusCode.ERROR))
                    if _report_new(semconv_opt_in_mode):
                        span.set_attribute(ERROR_TYPE, type(exc).__qualname__)
                raise
            _execute_hook(response_hook, span, method_name, result)
            return result

    return _traced
