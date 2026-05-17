from .constants import TRIGGER_TO_ACTION
from .db import InMemoryIdempotencyStore
from .helpers import Clock, FixedWindowRateLimiter, SyncError, ValidationError, parse_time


class SyncService:
    def __init__(
        self,
        adapters,
        idempotency_store=None,
        rate_limiter=None,
        clock=None,
        retry_policy=None,
    ):
        self.adapters = {adapter.system_name: adapter for adapter in adapters}
        self.idempotency_store = idempotency_store or InMemoryIdempotencyStore()
        self.clock = clock or Clock()
        self.rate_limiter = rate_limiter or FixedWindowRateLimiter(clock=self.clock)
        self.retry_policy = retry_policy or {"max_attempts": 3, "base_delay_ms": 50}

    def process(self, event):
        event = self._validate_event(event)
        metadata = event.get("metadata") or {}
        idempotency_key = metadata.get("idempotencyKey") or f'{event["tenantId"]}:{event["eventId"]}'

        started, reason = self.idempotency_store.start(idempotency_key)
        if not started:
            return {
                "status": "skipped",
                "reason": reason,
                "action": "NOOP",
                "idempotencyKey": idempotency_key,
            }

        try:
            source = self.adapters[event["sourceSystem"]]
            target = self.adapters[event["targetSystem"]]
            contact = source.to_contact(event["payload"])
            requested_action = self._resolve_action(event, contact)

            lookup = self._run_with_retry(target, lambda: target.find_existing(contact))
            existing = lookup["result"]

            if requested_action == "DELETE":
                result = self._handle_delete(
                    event, target, contact, existing, lookup, idempotency_key
                )
                self.idempotency_store.done(idempotency_key)
                return result

            if (
                existing
                and self._conflict_policy(event) == "last_write_wins"
                and target.to_contact(existing).updated_at > contact.updated_at
            ):
                result = {
                    "status": "skipped",
                    "reason": "conflict_target_newer",
                    "action": "NOOP",
                    "idempotencyKey": idempotency_key,
                    "canonicalRecord": contact.as_dict(),
                    "targetRecordId": target.record_id(existing),
                }
                self.idempotency_store.done(idempotency_key)
                return result

            if existing:
                write = self._run_with_retry(target, lambda: target.update(existing, contact))
                action = "UPDATE"
            else:
                write = self._run_with_retry(target, lambda: target.create(contact))
                action = "CREATE"

            saved = write["result"]
            result = {
                "status": "success",
                "action": action,
                "idempotencyKey": idempotency_key,
                "attempts": lookup["attempts"] + write["attempts"],
                "totalWaitMs": lookup["waited_ms"] + write["waited_ms"],
                "canonicalRecord": contact.as_dict(),
                "targetCanonicalRecord": target.to_contact(saved).as_dict(),
                "targetRecordId": target.record_id(saved),
            }
            self.idempotency_store.done(idempotency_key)
            return result
        except Exception:
            self.idempotency_store.clear(idempotency_key)
            raise

    def _handle_delete(self, event, target, contact, existing, lookup, idempotency_key):
        if not existing:
            return {
                "status": "skipped",
                "reason": "target_missing",
                "action": "DELETE",
                "idempotencyKey": idempotency_key,
                "canonicalRecord": contact.as_dict(),
            }

        write = self._run_with_retry(target, lambda: target.delete(existing, event))
        return {
            "status": "success",
            "action": "DELETE",
            "idempotencyKey": idempotency_key,
            "attempts": lookup["attempts"] + write["attempts"],
            "totalWaitMs": lookup["waited_ms"] + write["waited_ms"],
            "canonicalRecord": contact.as_dict(),
            "targetRecordId": target.record_id(existing),
        }

    def _resolve_action(self, event, contact):
        if contact.deleted:
            return "DELETE"
        return event.get("operationHint") or TRIGGER_TO_ACTION[event["trigger"]]

    def _conflict_policy(self, event):
        metadata = event.get("metadata") or {}
        return metadata.get("conflictPolicy") or "last_write_wins"

    def _validate_event(self, event):
        if not isinstance(event, dict):
            raise ValidationError("event must be an object")

        required = [
            "eventId",
            "tenantId",
            "entityType",
            "sourceSystem",
            "targetSystem",
            "trigger",
            "occurredAt",
            "payload",
        ]
        for field_name in required:
            if field_name not in event:
                raise ValidationError(f"missing {field_name}")

        if event["entityType"] != "contact":
            raise ValidationError("only contact events are supported")
        if event["sourceSystem"] == event["targetSystem"]:
            raise ValidationError("sourceSystem and targetSystem must differ")
        if event["trigger"] not in TRIGGER_TO_ACTION:
            raise ValidationError("unsupported trigger")
        if event["sourceSystem"] not in self.adapters:
            raise ValidationError("unsupported sourceSystem")
        if event["targetSystem"] not in self.adapters:
            raise ValidationError("unsupported targetSystem")

        event = dict(event)
        event["occurredAt"] = parse_time(event["occurredAt"])
        return event

    def _run_with_retry(self, adapter, fn):
        attempts = 0
        waited_ms = 0
        max_attempts = self.retry_policy["max_attempts"]
        base_delay_ms = self.retry_policy["base_delay_ms"]

        while attempts < max_attempts:
            attempts += 1
            waited_ms += self.rate_limiter.acquire(
                adapter.system_name,
                adapter.rate_limit["limit"],
                adapter.rate_limit["window_ms"],
            )
            try:
                return {
                    "result": fn(),
                    "attempts": attempts,
                    "waited_ms": waited_ms,
                }
            except SyncError as exc:
                if not self._should_retry(exc) or attempts >= max_attempts:
                    raise

                backoff_ms = base_delay_ms * (2 ** (attempts - 1))
                waited_ms += backoff_ms
                self.clock.sleep(backoff_ms)

        raise SyncError("retry limit reached")

    def _should_retry(self, error):
        return error.retryable or error.status_code == 429 or (
            isinstance(error.status_code, int) and error.status_code >= 500
        )
