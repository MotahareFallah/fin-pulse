"""Prometheus metrics of the worker.

Labels stay low-cardinality on purpose: event type, outcome, kind of retry, DLQ reason
and partition number. Never label by event_id or account.
"""

from prometheus_client import Counter, Gauge, Histogram

EVENTS_PROCESSED = Counter(
    "fin_pulse_events_processed",
    "Events handled by the worker, by outcome (applied, rejected or duplicate).",
    ["event_type", "outcome"],
)

PROCESSING_SECONDS = Histogram(
    "fin_pulse_event_processing_seconds",
    "Time to apply one event in PostgreSQL, successful attempts only.",
    ["event_type"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5),
)

RETRIES = Counter(
    "fin_pulse_retries",
    "Failed attempts that are retried: infrastructure outages, or any other error.",
    ["kind"],
)

DLQ_MESSAGES = Counter(
    "fin_pulse_dlq_messages",
    "Messages parked in the dead letter queue: invalid, or persistent_error.",
    ["reason"],
)

CONSUMER_LAG = Gauge(
    "fin_pulse_consumer_lag",
    "Messages not yet read from a partition owned by this worker.",
    ["partition"],
)
