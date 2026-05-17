import json

from record_sync import (
    EventProducer,
    FixedWindowRateLimiter,
    InMemoryGateway,
    InMemoryIdempotencyStore,
    InternalAdapter,
    SalesforceAdapter,
    SyncConsumer,
    SyncService,
)


def main():
    internal_gateway = InMemoryGateway(id_field="internalId", id_prefix="int")
    salesforce_gateway = InMemoryGateway(id_field="Id", id_prefix="sf")

    service = SyncService(
        [
            InternalAdapter(gateway=internal_gateway),
            SalesforceAdapter(gateway=salesforce_gateway),
        ],
        rate_limiter=FixedWindowRateLimiter(),
        idempotency_store=InMemoryIdempotencyStore(),
    )
    queue = []
    producer = EventProducer(queue)
    consumer = SyncConsumer(queue, service)

    producer.publish(
        {
            "eventId": "demo-1",
            "tenantId": "demo-tenant",
            "entityType": "contact",
            "sourceSystem": "internal",
            "targetSystem": "salesforce",
            "trigger": "record.created",
            "occurredAt": "2026-05-17T10:00:00Z",
            "payload": {
                "internalId": "int-101",
                "email": "demo@example.com",
                "firstName": "Demo",
                "lastName": "User",
                "phone": "+911111111111",
                "updatedAt": "2026-05-17T10:00:00Z",
                "version": 1,
                "externalRefs": {},
            },
        }
    )
    outbound_result = consumer.consume_one()

    producer.publish(
        {
            "eventId": "demo-2",
            "tenantId": "demo-tenant",
            "entityType": "contact",
            "sourceSystem": "salesforce",
            "targetSystem": "internal",
            "trigger": "crm.webhook.updated",
            "occurredAt": "2026-05-17T10:05:00Z",
            "payload": {
                "Id": outbound_result["targetRecordId"],
                "FirstName": "Demo",
                "LastName": "User-Updated",
                "Email": "demo@example.com",
                "Phone": "+912222222222",
                "LastModifiedDate": "2026-05-17T10:05:00Z",
                "IsDeleted": False,
            },
        }
    )
    inbound_result = consumer.consume_one()

    print(
        json.dumps(
            {
                "outboundResult": outbound_result,
                "inboundResult": inbound_result,
                "internalRecords": internal_gateway.all(),
                "salesforceRecords": salesforce_gateway.all(),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
