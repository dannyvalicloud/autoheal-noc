"""Zero-touch provisioning.

A new cell site router powers on and calls home with its serial number. This
service checks the serial against inventory, renders the day-0 config from a
golden template, validates it, pushes it and onboards the site into monitoring.
"""
from __future__ import annotations

import hashlib
import ipaddress
import re
from pathlib import Path
from string import Template

from autoheal import events as T
from autoheal.services.base import Service
from autoheal.topology import AGGS, Topology

TEMPLATE = Path(__file__).resolve().parents[2] / "config" / "templates" / "site_day0.cfg"
REQUIRED = ["hostname ", "interface uplink0", "ntp server", "logging host", "aaa authentication"]
SERIAL_RE = re.compile(r"^SN-[A-Z0-9]{6,}$")


class ZTP(Service):
    name = "ztp"
    subscribes = (T.ZTP_REQUEST, T.NETWORK_COMMAND_RESULT, T.TOPOLOGY_SNAPSHOT)

    def __init__(self, bus, clock=None) -> None:
        super().__init__(bus, clock)
        self.topo = Topology()
        self.reserved: set[str] = set()
        self.inflight: dict[str, dict] = {}

    def handle(self, topic: str, event: dict) -> None:
        d = event["data"]
        if topic == T.TOPOLOGY_SNAPSHOT:
            for e, v in d["elements"].items():
                if e not in self.topo.elements and v["kind"] == "site":
                    self.topo.add_site(v["parent"], e)
        elif topic == T.ZTP_REQUEST:
            self.provision(d.get("agg") or min(AGGS, key=lambda a: len(self.topo.sites_of(a))), d.get("serial", ""))
        elif topic == T.NETWORK_COMMAND_RESULT and d.get("action") == "add_site" and d.get("target") in self.inflight:
            job = self.inflight.pop(d["target"])
            if d.get("ok"):
                self.emit(T.ZTP_COMPLETED, element=d["target"], agg=job["agg"], serial=job["serial"],
                          duration_s=round(self.clock() - job["started"], 1), config_sha=job["sha"])
            else:
                self.emit(T.ZTP_FAILED, element=d["target"], reason="push failed")

    def render(self, agg: str, site: str) -> str:
        n = int(site[-2:])
        agg_idx = list(AGGS).index(agg) + 1
        return Template(TEMPLATE.read_text()).substitute(
            hostname=site, agg=agg, mgmt_ip=f"10.20.{agg_idx}.{10 + n}", backhaul_vlan=200 + agg_idx,
            ntp_server="10.0.0.10", syslog_server="10.0.0.20", collector="telemetry.autoheal.svc:57400",
            location=f"Metro {agg.split('-')[1]} sector")

    @staticmethod
    def validate(cfg: str) -> list[str]:
        errors = [f"missing '{r.strip()}'" for r in REQUIRED if r not in cfg]
        m = re.search(r"ip address ([\d.]+)/", cfg)
        if not m or ipaddress.ip_address(m.group(1)) not in ipaddress.ip_network("10.20.0.0/16"):
            errors.append("management IP outside the 10.20.0.0/16 pool")
        if "${" in cfg:
            errors.append("unrendered template variable")
        return errors

    def provision(self, agg: str, serial: str) -> None:
        if agg not in AGGS:
            self.emit(T.ZTP_FAILED, serial=serial, reason=f"unknown aggregation router {agg}")
            return
        if not SERIAL_RE.match(serial):  # stands in for device-certificate checks in secure ZTP
            self.emit(T.ZTP_FAILED, serial=serial, reason="serial not in approved inventory")
            return
        site = self.topo.next_site_id(agg)
        while site in self.reserved:
            site = site[:-2] + f"{int(site[-2:]) + 1:02d}"
        cfg = self.render(agg, site)
        errors = self.validate(cfg)
        if errors:
            self.emit(T.ZTP_FAILED, element=site, serial=serial, reason="; ".join(errors))
            return
        sha = hashlib.sha256(cfg.encode()).hexdigest()[:12]
        self.reserved.add(site)
        self.inflight[site] = {"agg": agg, "serial": serial, "started": self.clock(), "sha": sha}
        self.emit(T.NETWORK_COMMAND, action="add_site", target=site, params={"agg": agg, "config_sha": sha})
