import unittest

from record_sync import (
    FixedWindowRateLimiter,
    InMemoryGateway,
    InMemoryIdempotencyStore,
    InternalAdapter,
    SalesforceAdapter,
    SyncService,
)
from record_sync.helpers import ValidationError


class FakeClock:
    def __init__(self):
        self.time_ms = 0

    def now_ms(self):
        return self.time_ms

    def sleep(self, ms):
        self.time_ms += ms


def sample_event(**overrides):
    event = {
        "eventId": "evt-1",
        "tenantId": "tenant-1",
        "entityType": "contact",
        "sourceSystem": "internal",
        "targetSystem": "salesforce",
        "trigger": "record.created",
        "occurredAt": "2026-05-17T10:00:00Z",
        "payload": {
            "internalId": "int-1",
            "email": "alice@example.com",
            "firstName": "Alice",
            "lastName": "Johnson",
            "phone": "+919999999999",
            "updatedAt": "2026-05-17T10:00:00Z",
            "version": 2,
            "externalRefs": {},
        },
        "metadata": {
            "idempotencyKey": "tenant-1:evt-1",
            "conflictPolicy": "last_write_wins",
        },
    }
    event.update(overrides)
    return event


def build_service(salesforce_records=None, salesforce_rate_limit=None):
    internal_gateway = InMemoryGateway("internalId", "int")
    salesforce_gateway = InMemoryGateway("Id", "sf", salesforce_records or [])
    service = SyncService(
        [
            InternalAdapter(internal_gateway),
            SalesforceAdapter(
                salesforce_gateway,
                rate_limit=salesforce_rate_limit or {"limit": 5, "window_ms": 1000},
            ),
        ]
    )
    return service, internal_gateway, salesforce_gateway


class SyncServiceTests(unittest.TestCase):
    def test_create_to_salesforce(self):
        clock = FakeClock()
        service, _, salesforce_gateway = build_service()
        service.clock = clock
        service.rate_limiter = FixedWindowRateLimiter(clock)

        result = service.process(sample_event())

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["action"], "CREATE")
        self.assertEqual(result["targetRecordId"], "sf-1")
        self.assertEqual(len(salesforce_gateway.all()), 1)

    def test_duplicate_event_is_skipped(self):
        clock = FakeClock()
        service, _, salesforce_gateway = build_service()
        service.clock = clock
        service.rate_limiter = FixedWindowRateLimiter(clock)
        service.idempotency_store = InMemoryIdempotencyStore()

        service.process(sample_event())
        result = service.process(sample_event())

        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "duplicate")
        self.assertEqual(len(salesforce_gateway.all()), 1)

    def test_salesforce_webhook_creates_internal_record(self):
        clock = FakeClock()
        internal_gateway = InMemoryGateway("internalId", "int")
        salesforce_gateway = InMemoryGateway("Id", "sf")
        service = SyncService(
            [
                InternalAdapter(internal_gateway),
                SalesforceAdapter(salesforce_gateway),
            ],
            rate_limiter=FixedWindowRateLimiter(clock),
            idempotency_store=InMemoryIdempotencyStore(),
            clock=clock,
        )

        result = service.process(
            {
                "eventId": "evt-2",
                "tenantId": "tenant-1",
                "entityType": "contact",
                "sourceSystem": "salesforce",
                "targetSystem": "internal",
                "trigger": "crm.webhook.created",
                "occurredAt": "2026-05-17T11:00:00Z",
                "payload": {
                    "Id": "sf-42",
                    "FirstName": "Maya",
                    "LastName": "Singh",
                    "Email": "maya@example.com",
                    "Phone": "+918888888888",
                    "LastModifiedDate": "2026-05-17T11:00:00Z",
                    "IsDeleted": False,
                },
                "metadata": {"idempotencyKey": "tenant-1:evt-2"},
            }
        )

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["action"], "CREATE")
        self.assertEqual(internal_gateway.all()[0]["externalRefs"]["salesforce"], "sf-42")

    def test_newer_target_wins_in_last_write_wins_mode(self):
        clock = FakeClock()
        service, _, salesforce_gateway = build_service(
            salesforce_records=[
                {
                    "Id": "sf-9",
                    "FirstName": "Alice",
                    "LastName": "Johnson",
                    "Email": "alice@example.com",
                    "Phone": "+919999999999",
                    "LastModifiedDate": "2026-05-17T12:05:00Z",
                    "IsDeleted": False,
                }
            ]
        )
        service.clock = clock
        service.rate_limiter = FixedWindowRateLimiter(clock)

        result = service.process(
            sample_event(
                trigger="record.updated",
                metadata={
                    "idempotencyKey": "tenant-1:evt-3",
                    "conflictPolicy": "last_write_wins",
                },
            )
        )

        self.assertEqual(result["status"], "skipped")
        self.assertEqual(result["reason"], "conflict_target_newer")
        self.assertEqual(result["targetRecordId"], "sf-9")
        self.assertEqual(salesforce_gateway.all()[0]["LastModifiedDate"], "2026-05-17T12:05:00Z")

    def test_retryable_failure_is_retried(self):
        clock = FakeClock()
        service, _, salesforce_gateway = build_service()
        service.clock = clock
        service.rate_limiter = FixedWindowRateLimiter(clock)
        service.retry_policy = {"max_attempts": 3, "base_delay_ms": 25}
        salesforce_gateway.queue_failure("rate limited", status_code=429, retryable=True)

        result = service.process(
            sample_event(
                metadata={
                    "idempotencyKey": "tenant-1:evt-4",
                    "conflictPolicy": "source_of_truth",
                }
            )
        )

        self.assertEqual(result["status"], "success")
        self.assertEqual(result["attempts"], 3)
        self.assertEqual(result["totalWaitMs"], 25)

    def test_rate_limit_wait_is_counted(self):
        clock = FakeClock()
        service, _, _ = build_service(salesforce_rate_limit={"limit": 2, "window_ms": 1000})
        service.clock = clock
        service.rate_limiter = FixedWindowRateLimiter(clock)

        first = service.process(
            sample_event(
                metadata={
                    "idempotencyKey": "tenant-1:evt-5",
                    "conflictPolicy": "source_of_truth",
                }
            )
        )
        second = service.process(
            sample_event(
                eventId="evt-6",
                payload={
                    "internalId": "int-2",
                    "email": "bob@example.com",
                    "firstName": "Bob",
                    "lastName": "Lee",
                    "phone": "+917777777777",
                    "updatedAt": "2026-05-17T10:01:00Z",
                    "version": 1,
                    "externalRefs": {},
                },
                metadata={
                    "idempotencyKey": "tenant-1:evt-6",
                    "conflictPolicy": "source_of_truth",
                },
            )
        )

        self.assertEqual(first["totalWaitMs"], 0)
        self.assertEqual(second["totalWaitMs"], 1000)

    def test_invalid_payload_raises_validation_error(self):
        service, _, _ = build_service()

        with self.assertRaises(ValidationError):
            service.process(
                sample_event(
                    payload={
                        "internalId": "int-bad",
                        "firstName": "Broken",
                        "lastName": "Record",
                        "updatedAt": "2026-05-17T10:00:00Z",
                    }
                )
            )


if __name__ == "__main__":
    unittest.main()
