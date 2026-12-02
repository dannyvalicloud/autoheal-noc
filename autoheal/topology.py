"""Network topology: 5G cores -> aggregation routers -> cell sites.

The same graph is used by the simulator (to model impact) and by the
correlator (to find the common parent of many alarms).
"""
from __future__ import annotations

from dataclasses import dataclass, field

CORES = ["CORE-1", "CORE-2"]
AGGS = {"AGG-N": "CORE-1", "AGG-E": "CORE-1", "AGG-S": "CORE-2", "AGG-W": "CORE-2"}  # agg -> primary core
SITES_PER_AGG = 5


@dataclass
class Element:
    id: str
    kind: str  # core | agg | site
    parent: str | None = None
    children: list[str] = field(default_factory=list)


class Topology:
    def __init__(self) -> None:
        self.elements: dict[str, Element] = {}
        for core in CORES:
            self.elements[core] = Element(core, "core")
        for agg in AGGS:
            self.elements[agg] = Element(agg, "agg")
            for i in range(1, SITES_PER_AGG + 1):
                self.add_site(agg, site_name(agg, i))

    def add_site(self, agg: str, site_id: str) -> None:
        self.elements[site_id] = Element(site_id, "site", parent=agg)
        self.elements[agg].children.append(site_id)

    def kind(self, element_id: str) -> str | None:
        e = self.elements.get(element_id)
        return e.kind if e else None

    def parent(self, element_id: str) -> str | None:
        e = self.elements.get(element_id)
        return e.parent if e else None

    def sites_of(self, agg: str) -> list[str]:
        return list(self.elements[agg].children)

    def ids(self, kind: str | None = None) -> list[str]:
        return [e.id for e in self.elements.values() if kind is None or e.kind == kind]

    def next_site_id(self, agg: str) -> str:
        return site_name(agg, len(self.elements[agg].children) + 1)

    def snapshot(self) -> dict:
        return {e.id: {"kind": e.kind, "parent": e.parent} for e in self.elements.values()}


def site_name(agg: str, i: int) -> str:
    return f"DEN-{agg.split('-')[1]}{i:02d}"
