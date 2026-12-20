"""Strict educational reservation-message contract; not a CloudEvents validator."""
from dataclasses import dataclass
import json

@dataclass(frozen=True)
class Message:
    source: str
    id: str
    kind: str
    type: str
    version: int
    correlation_id: str
    causation_id: str | None
    sku: str
    quantity: int

    @property
    def identity(self) -> tuple[str, str]:
        return (self.source, self.id)

def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON property: {key}")
        result[key] = value
    return result

def _reject_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")

def decode(raw: str) -> Message:
    obj = json.loads(raw, object_pairs_hook=_unique_pairs,
                     parse_constant=_reject_constant)
    required = {"source", "id", "kind", "type", "version",
                "correlation_id", "causation_id", "data"}
    if not isinstance(obj, dict) or set(obj) != required:
        raise ValueError("Unexpected envelope fields")
    for name in ("source", "id", "kind", "type", "correlation_id"):
        if not isinstance(obj[name], str) or not obj[name].strip():
            raise ValueError(f"Invalid {name}")
    if obj["causation_id"] is not None and (
        not isinstance(obj["causation_id"], str)
        or not obj["causation_id"].strip()
    ):
        raise ValueError("Invalid causation_id")
    if type(obj["version"]) is not int or obj["version"] != 1:
        raise ValueError("Unsupported version")
    allowed = {
        ("command", "ReserveStock"),
        ("event", "StockReserved"),
    }
    if (obj["kind"], obj["type"]) not in allowed:
        raise ValueError("Unknown contract")
    data = obj["data"]
    if not isinstance(data, dict) or set(data) != {"sku", "quantity"}:
        raise ValueError("Unexpected payload fields")
    if not isinstance(data["sku"], str) or not data["sku"].strip():
        raise ValueError("Invalid SKU")
    if type(data["quantity"]) is not int or data["quantity"] <= 0:
        raise ValueError("Invalid quantity")
    return Message(**{k: obj[k] for k in required - {"data"}},
                   sku=data["sku"], quantity=data["quantity"])

def require_reservation_command(message: Message, trusted_source: str) -> None:
    """The caller must obtain trusted_source from an authenticated boundary."""
    if message.source != trusted_source:
        raise PermissionError("Source mismatch")
    if (message.kind, message.type) != ("command", "ReserveStock"):
        raise ValueError("Not a reservation command")
