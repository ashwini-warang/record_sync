from dataclasses import dataclass, field

from .helpers import to_time_string


@dataclass
class Contact:
    email: str
    first_name: str
    last_name: str
    updated_at: object
    internal_id: str = None
    phone: str = None
    deleted: bool = False
    version: int = 1
    external_refs: dict = field(default_factory=dict)

    def as_dict(self):
        data = {
            "email": self.email,
            "firstName": self.first_name,
            "lastName": self.last_name,
            "phone": self.phone,
            "deleted": self.deleted,
            "updatedAt": to_time_string(self.updated_at),
            "version": self.version,
            "externalRefs": dict(self.external_refs),
        }
        if self.internal_id:
            data["internalId"] = self.internal_id
        return data
