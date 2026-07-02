"""
LivenDB Python Client — DSL String Builders.

Mirrors the to_dsl_string() logic in liven/src/types.rs so the server
receives standard LIVEN DSL strings over the wire.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Union

# ─── Query constructors ─────────────────────────────────────────────


def insert(stream: str, key: str, value: Any) -> str:
    val = json.dumps(value)
    return f'from("{stream}").insert("{key}", {val})'


def upsert(stream: str, key: str, value: Any) -> str:
    val = json.dumps(value)
    return f'from("{stream}").upsert("{key}", {val})'


def update(stream: str, key: str, value: Any) -> str:
    val = json.dumps(value)
    return f'from("{stream}").update("{key}", {val})'


def delete(stream: str, key: str) -> str:
    return f'from("{stream}").delete("{key}")'


def clear(stream: str) -> str:
    return f'from("{stream}").empty()'


def drop(stream: str) -> str:
    return f'from("{stream}").drop()'


def insert_batch(stream: str, batch: List[tuple]) -> str:
    items = ", ".join(f'("{k}", {json.dumps(v)})' for k, v in batch)
    return f'from("{stream}").insert_batch([{items}])'


def upsert_batch(stream: str, batch: List[tuple]) -> str:
    items = ", ".join(f'("{k}", {json.dumps(v)})' for k, v in batch)
    return f'from("{stream}").upsert_batch([{items}])'


def list_streams() -> str:
    return "streams()"


def status() -> str:
    return "status()"


# ─── Filter builder ─────────────────────────────────────────────────


class FieldFilter:
    """Intermediate builder returned by Filter.field()."""

    def __init__(self, field: str):
        self._field = field

    def _make(self, op: str, value: Any) -> "Filter":
        return Filter(
            {"kind": "Simple", "field": self._field, "operator": op, "value": value}
        )

    def eq(self, value: Any) -> "Filter":
        return self._make("==", value)

    def ne(self, value: Any) -> "Filter":
        return self._make("!=", value)

    def gt(self, value: float) -> "Filter":
        return self._make(">", value)

    def lt(self, value: float) -> "Filter":
        return self._make("<", value)

    def gte(self, value: float) -> "Filter":
        return self._make(">=", value)

    def lte(self, value: float) -> "Filter":
        return self._make("<=", value)

    def contains(self, value: str) -> "Filter":
        return self._make("contains", value)

    def starts_with(self, value: str) -> "Filter":
        return self._make("startsWith", value)

    def ends_with(self, value: str) -> "Filter":
        return self._make("endsWith", value)

    def between(self, low: float, high: float) -> "Filter":
        return self._make("between", [low, high])

    def in_(self, values: List[Any]) -> "Filter":
        return self._make("in", values)


class Filter:
    """Typed filter expression builder."""

    def __init__(self, expr: dict):
        self._expr = expr

    @staticmethod
    def field(name: str) -> FieldFilter:
        return FieldFilter(name)

    @staticmethod
    def and_(*filters: "Filter") -> "Filter":
        if not filters:
            raise ValueError("Filter.and_ requires at least one filter")
        expr = filters[0]._expr
        for f in filters[1:]:
            expr = {"kind": "And", "left": expr, "right": f._expr}
        return Filter(expr)

    @staticmethod
    def or_(*filters: "Filter") -> "Filter":
        if not filters:
            raise ValueError("Filter.or_ requires at least one filter")
        expr = filters[0]._expr
        for f in filters[1:]:
            expr = {"kind": "Or", "left": expr, "right": f._expr}
        return Filter(expr)

    @staticmethod
    def not_(filter: "Filter") -> "Filter":
        return Filter({"kind": "Not", "expr": filter._expr})

    def build(self) -> dict:
        return self._expr


# ─── Pipeline builder ───────────────────────────────────────────────


class Pipeline:
    """Typed builder for constructing pipeline DSL strings."""

    def __init__(self, stages: Optional[List[dict]] = None):
        self._stages: List[dict] = stages or []

    @staticmethod
    def from_stream(stream: str) -> "Pipeline":
        return Pipeline([{"kind": "From", "stream_name": stream}])

    def filter(self, filter: Filter) -> "Pipeline":
        self._stages.append({"kind": "Filter", "expr": filter.build()})
        return self

    def get(self, key: str) -> "Pipeline":
        self._stages.append({"kind": "Get", "key": key})
        return self

    def map(self, fields: List[str]) -> "Pipeline":
        self._stages.append({"kind": "Map", "projections": fields})
        return self

    def window(self, duration_ms: int, strategy: str) -> "Pipeline":
        self._stages.append(
            {"kind": "Window", "duration_ms": duration_ms, "strategy": strategy}
        )
        return self

    def limit(self, count: int) -> "Pipeline":
        self._stages.append({"kind": "Limit", "count": count})
        return self

    def sort(self, field: str, descending: bool = False) -> "Pipeline":
        self._stages.append({"kind": "Sort", "field": field, "descending": descending})
        return self

    def page(self, page_number: int, page_size: int) -> "Pipeline":
        self._stages.append(
            {"kind": "Page", "page_number": page_number, "page_size": page_size}
        )
        return self

    def page_cursor(self, cursor: str, page_size: int) -> "Pipeline":
        self._stages.append(
            {"kind": "PageCursor", "cursor": cursor, "page_size": page_size}
        )
        return self

    def count(self) -> "Pipeline":
        self._stages.append({"kind": "Count"})
        return self

    def group(self, field: str, aggregations: List[str]) -> "Pipeline":
        self._stages.append(
            {"kind": "Group", "field": field, "aggregations": aggregations}
        )
        return self

    def correlate(
        self, source_stream: str, join_key: str, within_ms: int
    ) -> "Pipeline":
        self._stages.append(
            {
                "kind": "Correlate",
                "source_stream": source_stream,
                "join_key": join_key,
                "within_ms": within_ms,
            }
        )
        return self

    def sequence(self, steps: List[Filter], within_ms: int) -> "Pipeline":
        self._stages.append(
            {
                "kind": "Sequence",
                "steps": [f.build() for f in steps],
                "within_ms": within_ms,
            }
        )
        return self

    def chain(self, target_stream: str, join_key: str) -> "Pipeline":
        self._stages.append(
            {
                "kind": "Chain",
                "target_stream": target_stream,
                "join_key": join_key,
            }
        )
        return self

    def distinct(self, field: str) -> "Pipeline":
        self._stages.append({"kind": "Distinct", "field": field})
        return self

    def enrich(self, source_stream: str, join_key: str) -> "Pipeline":
        self._stages.append(
            {
                "kind": "Enrich",
                "source_stream": source_stream,
                "join_key": join_key,
            }
        )
        return self

    def vector_filter(
        self, field: str, query_vector: List[int], threshold: float
    ) -> "Pipeline":
        self._stages.append(
            {
                "kind": "VectorFilter",
                "field": field,
                "query_vector": query_vector,
                "threshold": threshold,
            }
        )
        return self

    # ─── Build variants ────────────────────────────────────────────

    def build(self) -> str:
        if not self._stages:
            return ""
        parts = [self._stage_to_dsl(s) for s in self._stages]
        return " | ".join(parts)

    def build_listen(self) -> str:
        return self.build() + " .listen()"

    def build_update(self, update_value: Any) -> str:
        val = json.dumps(update_value)
        return f"{self.build()} | update({val})"

    def build_delete(self) -> str:
        return f"{self.build()} | delete()"

    # ─── DSL serialization ─────────────────────────────────────────

    @staticmethod
    def _stage_to_dsl(stage: dict) -> str:
        kind = stage.get("kind", "")
        if kind == "From":
            return f'from("{stage["stream_name"]}")'
        elif kind == "Filter":
            return f"filter({Pipeline._filter_expr_to_dsl(stage['expr'])})"
        elif kind == "VectorFilter":
            vec = ", ".join(str(v) for v in stage["query_vector"])
            return f'vector_filter("{stage["field"]}", [{vec}], {stage["threshold"]})'
        elif kind == "Get":
            return f'get("{stage["key"]}")'
        elif kind == "Map":
            return f"map({', '.join(stage['projections'])})"
        elif kind == "Window":
            return f"window({stage['duration_ms']}, {stage['strategy']})"
        elif kind == "Limit":
            return f"limit({stage['count']})"
        elif kind == "Count":
            return "count()"
        elif kind == "Sort":
            direction = "desc" if stage.get("descending") else "asc"
            return f"sort({stage['field']} {direction})"
        elif kind == "Page":
            return f"page({stage['page_number']}, {stage['page_size']})"
        elif kind == "PageCursor":
            return f'page_cursor("{stage["cursor"]}", {stage["page_size"]})'
        elif kind == "Group":
            return f"group({stage['field']}, {', '.join(stage['aggregations'])})"
        elif kind == "Correlate":
            return f'correlate("{stage["source_stream"]}", {stage["join_key"]}, {stage["within_ms"]})'
        elif kind == "Chain":
            return f'chain("{stage["target_stream"]}", {stage["join_key"]})'
        elif kind == "Distinct":
            return f"distinct({stage['field']})"
        elif kind == "Enrich":
            return f'enrich("{stage["source_stream"]}", {stage["join_key"]})'
        elif kind == "Sequence":
            steps = ", ".join(Pipeline._filter_expr_to_dsl(s) for s in stage["steps"])
            return f"sequence([{steps}], {stage['within_ms']})"
        else:
            return f"{kind}()"

    @staticmethod
    def _filter_expr_to_dsl(expr: dict) -> str:
        kind = expr.get("kind", "")
        if kind == "Simple":
            return f"{expr['field']} {expr['operator']} {Pipeline._value_to_dsl(expr['value'])}"
        elif kind == "And":
            return f"{Pipeline._filter_expr_to_dsl(expr['left'])} and {Pipeline._filter_expr_to_dsl(expr['right'])}"
        elif kind == "Or":
            return f"{Pipeline._filter_expr_to_dsl(expr['left'])} or {Pipeline._filter_expr_to_dsl(expr['right'])}"
        elif kind == "Not":
            return f"not({Pipeline._filter_expr_to_dsl(expr['expr'])})"
        return ""

    @staticmethod
    def _value_to_dsl(v: Any) -> str:
        if v is None:
            return "null"
        if isinstance(v, str):
            return f'"{v}"'
        if isinstance(v, (int, float, bool)):
            return str(v).lower() if isinstance(v, bool) else str(v)
        if isinstance(v, (list, tuple)):
            return f"[{', '.join(Pipeline._value_to_dsl(item) for item in v)}]"
        return json.dumps(v)
