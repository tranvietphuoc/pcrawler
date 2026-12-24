"""Pure record operations for filter / transform / dedupe / split / follow-template nodes."""

import json
import re
from typing import Dict, List, Optional
from urllib.parse import quote

from app.flow.extract import apply_transforms
from app.flow.schema import Condition, FilterConfig, SplitConfig, TransformConfig

Record = Dict[str, object]

_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _as_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def fill_template(template: str, record: Record, url_encode: bool = False) -> Optional[str]:
    """Replace {field} with record values. Returns None if a referenced field is empty."""
    missing = False

    def _sub(match: re.Match) -> str:
        nonlocal missing
        value = record.get(match.group(1))
        if value in (None, "", []):
            missing = True
            return ""
        text = _as_text(value)
        return quote(text, safe="") if url_encode else text

    result = _PLACEHOLDER_RE.sub(_sub, template)
    return None if missing else result


def _to_number(value: object) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return float(str(value).replace(",", "").strip())
    except ValueError:
        return None


def _check(cond: Condition, record: Record) -> bool:
    value = record.get(cond.field)
    empty = value in (None, "", [])
    if cond.op == "exists":
        return not empty
    if cond.op == "not_exists":
        return empty
    target = cond.value or ""
    values = value if isinstance(value, list) else [value]
    texts = [_as_text(v) for v in values]

    if cond.op == "equals":
        return any(t == target for t in texts)
    if cond.op == "not_equals":
        return all(t != target for t in texts)
    if cond.op == "contains":
        return any(target.lower() in t.lower() for t in texts)
    if cond.op == "not_contains":
        return all(target.lower() not in t.lower() for t in texts)
    if cond.op == "regex":
        return any(re.search(target, t) for t in texts)

    left, right = _to_number(values[0] if values else None), _to_number(target)
    if left is None or right is None:
        return False
    return {
        "gt": left > right,
        "gte": left >= right,
        "lt": left < right,
        "lte": left <= right,
    }[cond.op]


def passes_filter(config: FilterConfig, record: Record) -> bool:
    results = (_check(c, record) for c in config.conditions)
    return all(results) if config.match == "all" else any(results)


def apply_transform_ops(config: TransformConfig, record: Record, base_url: str) -> Record:
    out = dict(record)  # records are shared between branches: never mutate in place
    for op in config.operations:
        if op.op == "set":
            template = op.template or ""
            if _PLACEHOLDER_RE.search(template):
                filled = fill_template(template, out)
                # keep partially-filled text rather than dropping the value
                out[op.field] = filled if filled is not None else _PLACEHOLDER_RE.sub(
                    lambda m: _as_text(out.get(m.group(1))), template
                ).strip()
            else:
                out[op.field] = template
        elif op.op == "rename":
            if op.field in out:
                out[op.to] = out.pop(op.field)
        elif op.op == "delete":
            out.pop(op.field, None)
        elif op.op == "apply":
            out[op.field] = apply_transforms(out.get(op.field), op.transforms, base_url)
    return out


def dedupe_key(keys: List[str], record: Record) -> str:
    return json.dumps([_as_text(record.get(k)) for k in keys], ensure_ascii=False)


def split_record(config: SplitConfig, record: Record) -> List[Record]:
    value = record.get(config.field)
    if isinstance(value, str):
        parsed = None
        if value.strip().startswith("["):
            try:
                parsed = json.loads(value)
            except ValueError:
                parsed = None
        if isinstance(parsed, list):
            value = parsed
        elif config.separator:
            value = [part.strip() for part in value.split(config.separator)]
    if not isinstance(value, list):
        return [record]
    target = config.as_field or config.field
    out = []
    for element in value:
        if element in (None, ""):
            continue
        row = dict(record)
        row[target] = element if not isinstance(element, (dict, list)) else _as_text(element)
        out.append(row)
    return out
