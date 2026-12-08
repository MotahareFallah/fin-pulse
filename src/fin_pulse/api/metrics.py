"""Prometheus metrics of the API.

Labels stay low-cardinality on purpose: event type, outcome, route template and status.
Never label by event_id or account, or the number of series grows without bound.
"""

import time

from prometheus_client import Counter, Histogram

INGESTED = Counter(
    "fin_pulse_ingest",
    "Events received on POST /events, by what happened to them.",
    ["event_type", "outcome"],
)

HTTP_SECONDS = Histogram(
    "fin_pulse_http_request_duration_seconds",
    "HTTP request duration in seconds.",
    ["route", "method", "status"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)


class HttpMetricsMiddleware:
    """Time every HTTP request.

    A plain ASGI middleware: it adds less overhead than BaseHTTPMiddleware, which
    matters because this sits on the hot path that the benchmarks measure.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        start = time.perf_counter()
        status = 500  # what the client gets if the app raises before responding

        async def send_and_remember_status(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_and_remember_status)
        finally:
            route = scope.get("route")
            HTTP_SECONDS.labels(
                route=route.path if route else "unmatched",
                method=scope["method"],
                status=str(status),
            ).observe(time.perf_counter() - start)
