# Record-to-Record Synchronization Service Exercise

## Problem Framing

This repository implements one practical slice of the larger synchronization problem:

- record-by-record contact synchronization
- bi-directional flows between an internal system and multiple CRM providers
- CRUD decisioning from preconfigured triggers
- schema validation, transformation, idempotency, conflict handling, retrying, and rate limiting

I kept the scope intentionally small and realistic for a take-home. The code focuses on one entity, `contact`, and one important piece of the system: taking a single change event and turning it into the right write on the target system.

## Design Summary

The processor works like this:

1. Validate a sync envelope and provider-native payload.
2. Convert the source payload into a canonical contact model.
3. Resolve the action from trigger rules and record state.
4. Read the target side first to avoid blind writes and support `Read` in CRUD.
5. Apply conflict policy, transform to the target object model, and execute the target operation.
6. Enforce provider-specific rate limits and retry retryable failures.
7. Use idempotency keys to suppress duplicates.

## Production Shape

In production, I would put this behind a real event pipeline instead of calling the sync service directly from application code.

The flow would look like this:

1. A record changes in the source system.
2. The source system publishes a change event to Kafka.
3. A sync consumer reads the event from a Kafka topic.
4. The consumer validates the payload, maps it into the canonical model, and decides the CRUD action.
5. The consumer calls the target provider API.
6. Retries, dead-letter handling, and provider-specific throttling are handled around that consumer flow.

A production version would typically include:

- Kafka topics for change events and retry/dead-letter flows
- partitioning by tenant and record id to preserve ordering where needed
- durable idempotency storage
- real database repositories
- real CRM API clients
- worker processes scaling horizontally

## What Is Implemented In This Take-Home

For the take-home, I intentionally did not implement a real Kafka setup.

Instead:

- `producer.py` and `consumer.py` model the event-driven flow in a lightweight way
- events are stored in an in-memory queue
- persistence is in-memory
- external systems are mocked with in-memory gateways

That keeps the code focused on the sync execution logic itself:

- validation
- mapping
- CRUD decisioning
- idempotency
- retries
- rate limiting
- conflict handling

## Assumptions

- This uses in-memory stores instead of real APIs and databases.
- Matching prefers provider ids when available, then falls back to email.
- `last_write_wins` skips an update when the target copy is newer.
- `source_of_truth` allows the source event to overwrite the target.
- In production this would sit behind a queue and use a distributed idempotency store.

## Repository Layout

- `record_sync/service.py`: main orchestration logic
- `record_sync/producer.py`: simple event producer used by the demo
- `record_sync/consumer.py`: simple consumer that pulls events and calls the sync service
- `record_sync/adapters.py`: provider-specific mapping code
- `record_sync/models.py`: canonical contact model
- `record_sync/db.py`: in-memory persistence used for the exercise
- `record_sync/helpers.py`: validation, datetime helpers, and rate limiting
- `record_sync/constants.py`: trigger to action mapping
- `tests/`: unit tests
- `demo.py`: runnable demo flow

## Run

```bash
cd /Users/ashwiniwarang/record-sync-python-exercise
python3 -m unittest discover -s tests -v
python3 demo.py
```

## What Is Implemented

- adapters for `internal`, `salesforce`, and `hubspot`
- a canonical contact model used internally
- sync envelope validation
- rule-based action resolution
- in-memory idempotency
- fixed-window rate limiting
- a simple producer/consumer flow to make the event-driven intent explicit
- retries for retryable upstream failures
- conflict detection
- bidirectional sync tests

## Scaling Notes

- 300 million requests per day is about 3,472 requests per second on average, and peak traffic will be higher.
- In production I would partition work by `tenant + object_type + record_id` on a durable bus.
- Provider rate limits should be tracked per tenant and provider account in a distributed limiter.
- Failed events should go to a dead-letter queue with replay support.
