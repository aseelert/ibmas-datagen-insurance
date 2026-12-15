from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass
class WriteResult:
    sink: str
    ok: bool
    customers: int = 0
    policies: int = 0
    message: str = ""
    errors: list[str] = field(default_factory=list)
    blocked: int = 0                # rows the Avro schema refused on purpose (planted wrong type), not counted as errors
    blocked_reason: str = ""
    blocked_record: dict | None = None
    verify: dict | None = None      # read-back check of what a Kafka send put on the topic
    notes: list[str] = field(default_factory=list)      # remarks on a send that worked (the read-back found something to look at)

    def as_dict(self) -> dict[str, Any]:
        return {"sink": self.sink, "ok": self.ok, "customers": self.customers, "policies": self.policies,
                "message": self.message, "errors": self.errors[:10], "blocked": self.blocked, "blocked_reason": self.blocked_reason, **({"blocked_record": self.blocked_record} if self.blocked_record else {}),
                **({"verify": self.verify} if self.verify else {}), **({"notes": self.notes[:6]} if self.notes else {})}


class Sink(Protocol):
    name: str
    enabled: bool

    def test_connection(self) -> tuple[bool, str]: ...
    def write(self, customers: list[dict], policies: list[dict], locale: str) -> WriteResult: ...
