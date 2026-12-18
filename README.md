# Real-Time E-Commerce Lakehouse

A runnable Medallion-architecture pipeline (bronze → silver → gold) for e-commerce
clickstream events, built to demonstrate the patterns used in production data
engineering: idempotent loads, deduplication, late-arriving data, quarantine of
invalid records, data-quality gates, and analytics-ready gold marts.

## Architecture

```mermaid
flowchart LR
    A[Event stream<br/>page_view · cart · checkout · purchase · refund] --> B[Bronze<br/>raw events, append-only]
    B --> C{Validation}
    C -->|invalid| Q[Quarantine<br/>counted, never silently dropped]
    C -->|valid| S[Silver<br/>deduped by event_id, idempotent]
    S --> G1[Gold: daily net revenue]
    S --> G2[Gold: customer 360]
    S --> G3[Gold: conversion funnel]
    S --> DQ[Quality gates<br/>fail the run, don't publish bad marts]
```

The same layering maps directly to a cloud stack:
Kafka → Spark Structured Streaming → Delta Lake (bronze/silver) → dbt (gold) → Snowflake/BigQuery.
This repo runs on the Python standard library so the logic is reproducible anywhere.

## Run it

```bash
python src/pipeline.py          # generates data, loads silver, builds gold, runs quality gates
python src/pipeline.py          # run again: 0 new rows inserted (idempotent)
python -m unittest discover -s tests -v
```

## Verified results (seeded run)

| Metric | Value |
|---|---|
| Bronze events processed | 122,400 |
| Silver rows after dedupe | 119,715 |
| Duplicates skipped | 2,385 |
| Invalid rows quarantined | 300 |
| Customers in Customer 360 mart | 8,000 |
| Days in daily revenue mart | 33 |
| Quality gates | All passed (0 null customers, 0 duplicate event IDs) |

## Design decisions

- **Idempotency first:** silver is keyed by `event_id` with insert-or-ignore, so
  reprocessing a batch — the most common production failure — changes nothing.
- **Bad data is counted, not hidden:** invalid events go to a quarantine table
  with a reason; duplicates and late arrivals are reported in run stats.
- **Gold is derived, never edited:** marts rebuild from silver only, so any
  correction flows through by re-running one command.
- **Quality gates block publishing:** null-customer or duplicate-ID checks fail
  the run with a non-zero exit instead of shipping wrong revenue numbers.

## Stack

Python · SQL · Medallion architecture · data-quality gates · unit tests · GitHub Actions CI
