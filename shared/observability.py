"""Production 3-Pillar Observability SDK: OpenTelemetry OTLP, Prometheus RED Metrics & Trace-Correlated JSON Logs."""

from __future__ import annotations

import os
import time
from typing import Any

from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import SpanKind, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest, start_http_server

from shared.logging_utils import get_logger, get_trace_id, set_trace_id

_PROPAGATOR = TraceContextTextMapPropagator()
_INITIALIZED_SERVICES: set[str] = set()

HTTP_REQUESTS = Counter(
    "http_requests_total",
    "Total HTTP requests processed",
    ["service", "method", "route", "status"],
)
HTTP_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["service", "route"],
)
EVENTS_PROCESSED = Counter(
    "async_events_processed_total",
    "Total Redpanda/async worker events processed",
    ["service", "topic", "status"],
)


def init_tracer(service_name: str) -> trace.Tracer:
    """Initialize OTel TracerProvider exporting OTLP HTTP spans to Jaeger."""
    if service_name not in _INITIALIZED_SERVICES:
        endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318/v1/traces")
        resource = Resource.create({"service.name": service_name})
        provider = TracerProvider(resource=resource)
        if os.getenv("OTEL_SDK_DISABLED", "false").lower() != "true":
            exporter = OTLPSpanExporter(endpoint=endpoint, timeout=2.0)
            provider.add_span_processor(
                BatchSpanProcessor(
                    exporter,
                    schedule_delay_millis=250,
                    max_export_batch_size=64,
                )
            )
        trace.set_tracer_provider(provider)
        _INITIALIZED_SERVICES.add(service_name)
    return trace.get_tracer(service_name)


def get_outgoing_headers() -> dict[str, str]:
    """Return W3C traceparent + X-Trace-Id headers for downstream HTTP calls."""
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier)
    span = trace.get_current_span()
    ctx = span.get_span_context()
    if ctx and ctx.is_valid:
        carrier["X-Trace-Id"] = format(ctx.trace_id, "032x")
    else:
        carrier["X-Trace-Id"] = get_trace_id()
    return carrier


def inject_trace_carrier(payload: dict[str, Any]) -> dict[str, Any]:
    """Embed active trace context inside async Kafka/Redpanda event payload."""
    enriched = dict(payload)
    carrier: dict[str, str] = {}
    _PROPAGATOR.inject(carrier)
    if carrier:
        enriched["_trace"] = carrier
    return enriched


def extract_trace_context(payload: dict[str, Any]):
    """Extract parent OTel context from Kafka/Redpanda event payload."""
    carrier = payload.get("_trace") or {}
    return _PROPAGATOR.extract(carrier=carrier)


def start_worker_observability(service_name: str, metrics_port: int = 9100) -> tuple[trace.Tracer, Any]:
    """Start Prometheus /metrics endpoint + OTel tracer + JSON logger for background workers."""
    tracer = init_tracer(service_name)
    logger = get_logger(service_name)
    try:
        start_http_server(metrics_port)
    except OSError:
        pass
    logger.info("Worker observability initialized", extra={"extra_fields": {"metrics_port": metrics_port}})
    return tracer, logger


def instrument_fastapi(app: Any, service_name: str) -> trace.Tracer:
    """Attach OTel tracing, Prometheus RED metrics, /metrics route, and JSON logs to FastAPI."""
    from fastapi import Request, Response

    tracer = init_tracer(service_name)
    logger = get_logger(service_name)

    existing_paths = {getattr(r, "path", None) for r in app.routes}
    if "/metrics" not in existing_paths:
        @app.get("/metrics")
        def _prometheus_metrics() -> Response:
            return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.middleware("http")
    async def _observability_middleware(request: Request, call_next):
        path = request.url.path
        if path in ("/metrics", "/healthz"):
            return await call_next(request)

        parent_ctx = _PROPAGATOR.extract(carrier=dict(request.headers))
        started = time.perf_counter()
        with tracer.start_as_current_span(
            f"{request.method} {path}",
            context=parent_ctx,
            kind=SpanKind.SERVER,
        ) as span:
            span_ctx = span.get_span_context()
            trace_hex = format(span_ctx.trace_id, "032x") if span_ctx and span_ctx.is_valid else get_trace_id()
            set_trace_id(trace_hex)

            try:
                response = await call_next(request)
            except Exception as exc:
                span.record_exception(exc)
                span.set_status(Status(StatusCode.ERROR, str(exc)))
                HTTP_REQUESTS.labels(service=service_name, method=request.method, route=path, status="500").inc()
                logger.exception("Unhandled exception", extra={"extra_fields": {"method": request.method, "path": path}})
                raise

            elapsed_s = time.perf_counter() - started
            matched_route = request.scope.get("route")
            route_tmpl = getattr(matched_route, "path", path) if matched_route else path
            # Collapse dynamic single-segment short_code redirects to avoid label cardinality explosion
            if route_tmpl == "/{short_code}":
                route_label = "/{short_code}"
            else:
                route_label = route_tmpl

            status_str = str(response.status_code)
            span.set_attribute("http.method", request.method)
            span.set_attribute("http.route", route_label)
            span.set_attribute("http.status_code", response.status_code)
            if response.status_code >= 500:
                span.set_status(Status(StatusCode.ERROR))

            HTTP_REQUESTS.labels(
                service=service_name,
                method=request.method,
                route=route_label,
                status=status_str,
            ).inc()
            HTTP_LATENCY.labels(service=service_name, route=route_label).observe(elapsed_s)

            response.headers["X-Trace-Id"] = trace_hex
            logger.info(
                "http_request",
                extra={
                    "extra_fields": {
                        "method": request.method,
                        "route": route_label,
                        "status": response.status_code,
                        "latency_ms": round(elapsed_s * 1000.0, 2),
                    }
                },
            )
            return response

    return tracer
