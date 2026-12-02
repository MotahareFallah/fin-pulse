# fin-pulse

Distributed event processing engine for financial transactions.

Accepts deposit, withdrawal and transfer events over HTTP, queues them in Kafka,
applies them in parallel workers, and guarantees each event takes effect exactly
once under duplicates, crashes and load.

## Architecture

    client -> FastAPI -> Kafka -> workers -> PostgreSQL (ledger)

Redis speeds up duplicate detection and rate limiting. Idempotency is enforced in
PostgreSQL, never in Redis.

## Stack

Python, FastAPI, Kafka, PostgreSQL, Redis, Prometheus, Grafana, k6, Docker Compose

## Quick start

Requires Docker and [uv](https://docs.astral.sh/uv/).

    make up         # Kafka, PostgreSQL, Redis
    make topics     # create the Kafka topics
    make app-up     # build and start the API (:8010) and a worker

    curl -X POST localhost:8010/events -H 'content-type: application/json' \
      -d '{"event_id":"evt_demo_0001","type":"deposit.requested","timestamp":"2026-12-01T10:00:00Z","payload":{"account_id":"acc_00001","amount":1000,"currency":"IRR"}}'

    make reconcile  # ledger check, must print 0 rows
    make down       # stop everything, data is kept

Scale workers with `docker compose --profile app up -d --scale worker=3`.

## Status

Under construction.
