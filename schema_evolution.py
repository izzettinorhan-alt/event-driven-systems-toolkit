"""Restricted StockReserved reader adapters, not a registry or Avro engine."""
from dataclasses import dataclass
from pathlib import Path
import json
from contracts import decode, _unique_pairs, _reject_constant


@dataclass(frozen=True)
class Reservation:
    source: str
    event_id: str
    sku: str
    quantity: int
    warehouse: str | None


def read_event(raw: str, reader_version: int) -> Reservation:
    if type(reader_version) is not int or reader_version not in (1, 2):
        raise ValueError("unknown reader")
    obj = json.loads(raw, object_pairs_hook=_unique_pairs,
                     parse_constant=_reject_constant)
    if not isinstance(obj, dict) or type(obj.get("version")) is not int:
        raise ValueError("invalid event envelope")
    writer = obj["version"]
    if writer not in (1, 2) or writer > reader_version:
        raise ValueError("unsupported writer version")
    warehouse = None
    if writer == 2:
        data = obj.get("data")
        if not isinstance(data, dict) or "warehouse" not in data:
            raise ValueError("warehouse field required in v2")
        warehouse = data.pop("warehouse")
        if warehouse is not None and (
            not isinstance(warehouse, str) or not warehouse.strip()
        ):
            raise ValueError("invalid warehouse")
        obj["version"] = 1
    m = decode(json.dumps(obj))
    if (m.kind, m.type) != ("event", "StockReserved"):
        raise ValueError("StockReserved event required")
    return Reservation(m.source, m.id, m.sku, m.quantity, warehouse)


def validate_writer(raw: str):
    """Actual JSON Schema validation; semantic reader rules remain separate."""
    from jsonschema import Draft202012Validator
    obj = json.loads(raw, object_pairs_hook=_unique_pairs,
                     parse_constant=_reject_constant)
    if not isinstance(obj, dict) or type(obj.get("version")) is not int:
        raise ValueError("invalid writer version")
    v = obj["version"]
    if v not in (1, 2):
        raise ValueError("unknown writer")
    path = Path(__file__).parent / "schemas" / f"stock_reserved_v{v}.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(obj)
    return obj
