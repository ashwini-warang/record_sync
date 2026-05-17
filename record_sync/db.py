from copy import deepcopy

from .helpers import SyncError


class InMemoryGateway:
    def __init__(self, id_field, id_prefix, records=None):
        self.id_field = id_field
        self.id_prefix = id_prefix
        self.records = {}
        self.next_id = 1
        self.failures = []

        for record in records or []:
            record = deepcopy(record)
            record_id = record.get(self.id_field) or self._new_id()
            record[self.id_field] = record_id
            self.records[record_id] = record

    def _new_id(self):
        value = f"{self.id_prefix}-{self.next_id}"
        self.next_id += 1
        return value

    def queue_failure(self, message, status_code=None, retryable=False):
        self.failures.append(
            {
                "message": message,
                "status_code": status_code,
                "retryable": retryable,
            }
        )

    def _raise_if_needed(self):
        if not self.failures:
            return

        failure = self.failures.pop(0)
        raise SyncError(
            failure["message"],
            retryable=failure["retryable"],
            status_code=failure["status_code"],
        )

    def create(self, record):
        self._raise_if_needed()
        record = deepcopy(record)
        record_id = record.get(self.id_field) or self._new_id()
        record[self.id_field] = record_id
        self.records[record_id] = record
        return deepcopy(record)

    def update(self, record_id, record):
        self._raise_if_needed()
        if record_id not in self.records:
            return None
        record = deepcopy(record)
        record[self.id_field] = record_id
        self.records[record_id] = record
        return deepcopy(record)

    def delete(self, record_id):
        self._raise_if_needed()
        record = self.records.pop(record_id, None)
        return deepcopy(record) if record else None

    def get(self, record_id):
        record = self.records.get(record_id)
        return deepcopy(record) if record else None

    def find(self, predicate):
        for record in self.records.values():
            record_copy = deepcopy(record)
            if predicate(record_copy):
                return record_copy
        return None

    def all(self):
        return [deepcopy(record) for record in self.records.values()]


class InMemoryIdempotencyStore:
    def __init__(self):
        self.entries = {}

    def start(self, key):
        current = self.entries.get(key)
        if current == "done":
            return False, "duplicate"
        if current == "running":
            return False, "in_progress"
        self.entries[key] = "running"
        return True, None

    def done(self, key):
        self.entries[key] = "done"

    def clear(self, key):
        self.entries.pop(key, None)
