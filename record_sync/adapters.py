from .helpers import ValidationError, parse_time, to_time_string
from .models import Contact


class InternalAdapter:
    system_name = "internal"

    def __init__(self, gateway, rate_limit=None):
        self.gateway = gateway
        self.rate_limit = rate_limit or {"limit": 1000, "window_ms": 1000}

    def validate(self, payload):
        if not isinstance(payload, dict):
            raise ValidationError("internal payload must be an object")

        email = payload.get("email")
        if not isinstance(email, str) or "@" not in email:
            raise ValidationError("internal payload must include a valid email")

        if not payload.get("firstName") or not payload.get("lastName"):
            raise ValidationError("internal payload must include firstName and lastName")

        return payload

    def to_contact(self, payload):
        payload = self.validate(payload)
        return Contact(
            internal_id=payload.get("internalId"),
            email=payload["email"],
            first_name=payload["firstName"],
            last_name=payload["lastName"],
            phone=payload.get("phone"),
            deleted=bool(payload.get("deleted", False)),
            updated_at=parse_time(payload["updatedAt"]),
            version=payload.get("version", 1),
            external_refs=dict(payload.get("externalRefs", {})),
        )

    def find_existing(self, contact):
        if contact.internal_id:
            record = self.gateway.get(contact.internal_id)
            if record:
                return record

        for provider, external_id in contact.external_refs.items():
            record = self.gateway.find(
                lambda row: row.get("externalRefs", {}).get(provider) == external_id
            )
            if record:
                return record

        return self.gateway.find(lambda row: row["email"].lower() == contact.email.lower())

    def create(self, contact):
        return self.gateway.create(self._to_record(contact))

    def update(self, existing, contact):
        return self.gateway.update(existing["internalId"], self._to_record(contact, existing))

    def delete(self, existing, event):
        updated = dict(existing)
        updated["deleted"] = True
        updated["updatedAt"] = to_time_string(event["occurredAt"])
        return self.gateway.update(existing["internalId"], updated)

    def record_id(self, record):
        return record.get("internalId")

    def _to_record(self, contact, existing=None):
        return {
            "internalId": (existing or {}).get("internalId") or contact.internal_id,
            "email": contact.email,
            "firstName": contact.first_name,
            "lastName": contact.last_name,
            "phone": contact.phone,
            "deleted": contact.deleted,
            "updatedAt": to_time_string(contact.updated_at),
            "version": contact.version,
            "externalRefs": {
                **((existing or {}).get("externalRefs") or {}),
                **contact.external_refs,
            },
        }


class SalesforceAdapter:
    system_name = "salesforce"

    def __init__(self, gateway, rate_limit=None):
        self.gateway = gateway
        self.rate_limit = rate_limit or {"limit": 5, "window_ms": 1000}

    def validate(self, payload):
        if not isinstance(payload, dict):
            raise ValidationError("salesforce payload must be an object")

        email = payload.get("Email")
        if not isinstance(email, str) or "@" not in email:
            raise ValidationError("salesforce payload must include a valid Email")

        if not payload.get("FirstName") or not payload.get("LastName"):
            raise ValidationError("salesforce payload must include FirstName and LastName")

        if not payload.get("LastModifiedDate"):
            raise ValidationError("salesforce payload must include LastModifiedDate")

        return payload

    def to_contact(self, payload):
        payload = self.validate(payload)
        external_refs = {}
        if payload.get("Id"):
            external_refs["salesforce"] = payload["Id"]
        return Contact(
            email=payload["Email"],
            first_name=payload["FirstName"],
            last_name=payload["LastName"],
            phone=payload.get("Phone"),
            deleted=bool(payload.get("IsDeleted", False)),
            updated_at=parse_time(payload["LastModifiedDate"]),
            external_refs=external_refs,
        )

    def find_existing(self, contact):
        salesforce_id = contact.external_refs.get("salesforce")
        if salesforce_id:
            record = self.gateway.get(salesforce_id)
            if record:
                return record

        return self.gateway.find(lambda row: row["Email"].lower() == contact.email.lower())

    def create(self, contact):
        return self.gateway.create(self._to_record(contact))

    def update(self, existing, contact):
        return self.gateway.update(existing["Id"], self._to_record(contact, existing))

    def delete(self, existing, event):
        return self.gateway.delete(existing["Id"])

    def record_id(self, record):
        return record.get("Id")

    def _to_record(self, contact, existing=None):
        return {
            "Id": (existing or {}).get("Id"),
            "FirstName": contact.first_name,
            "LastName": contact.last_name,
            "Email": contact.email,
            "Phone": contact.phone,
            "LastModifiedDate": to_time_string(contact.updated_at),
            "IsDeleted": contact.deleted,
        }


class HubspotAdapter:
    system_name = "hubspot"

    def __init__(self, gateway, rate_limit=None):
        self.gateway = gateway
        self.rate_limit = rate_limit or {"limit": 8, "window_ms": 1000}

    def validate(self, payload):
        if not isinstance(payload, dict) or not isinstance(payload.get("properties"), dict):
            raise ValidationError("hubspot payload must include properties")

        props = payload["properties"]
        email = props.get("email")
        if not isinstance(email, str) or "@" not in email:
            raise ValidationError("hubspot payload must include a valid email")

        if not props.get("firstname") or not props.get("lastname"):
            raise ValidationError("hubspot payload must include firstname and lastname")

        if not props.get("hs_lastmodifieddate"):
            raise ValidationError("hubspot payload must include hs_lastmodifieddate")

        return payload

    def to_contact(self, payload):
        payload = self.validate(payload)
        props = payload["properties"]
        external_refs = {}
        if payload.get("id"):
            external_refs["hubspot"] = payload["id"]
        return Contact(
            email=props["email"],
            first_name=props["firstname"],
            last_name=props["lastname"],
            phone=props.get("phone"),
            deleted=bool(props.get("archived", False)),
            updated_at=parse_time(props["hs_lastmodifieddate"]),
            external_refs=external_refs,
        )

    def find_existing(self, contact):
        hubspot_id = contact.external_refs.get("hubspot")
        if hubspot_id:
            record = self.gateway.get(hubspot_id)
            if record:
                return record

        return self.gateway.find(
            lambda row: row["properties"]["email"].lower() == contact.email.lower()
        )

    def create(self, contact):
        return self.gateway.create(self._to_record(contact))

    def update(self, existing, contact):
        return self.gateway.update(existing["id"], self._to_record(contact, existing))

    def delete(self, existing, event):
        return self.gateway.delete(existing["id"])

    def record_id(self, record):
        return record.get("id")

    def _to_record(self, contact, existing=None):
        return {
            "id": (existing or {}).get("id"),
            "properties": {
                "email": contact.email,
                "firstname": contact.first_name,
                "lastname": contact.last_name,
                "phone": contact.phone,
                "hs_lastmodifieddate": to_time_string(contact.updated_at),
                "archived": contact.deleted,
            },
        }
