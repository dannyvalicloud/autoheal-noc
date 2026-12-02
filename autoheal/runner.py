"""Run one service (production: one process / pod each) or everything at once.

    python -m autoheal.runner all                 # every service in one process, no Kafka needed
    python -m autoheal.runner all --bus kafka     # every service in one process, over Kafka
    python -m autoheal.runner detector --bus kafka

Environment: KAFKA_BOOTSTRAP (default localhost:9092), LOG_LEVEL, AUTOHEAL_API_PORT.
(Not API_PORT: Kubernetes injects <SERVICE>_PORT variables for every Service, including one named 'api'.)
"""
from __future__ import annotations

import argparse
import logging
import os
import threading
import time

from autoheal.bus import KafkaBus, MemoryBus
from autoheal.services.copilot import Copilot
from autoheal.services.correlator import Correlator
from autoheal.services.detector import Detector
from autoheal.services.remediator import Remediator
from autoheal.services.simulator import Simulator
from autoheal.services.state import StateStore
from autoheal.services.verifier import Verifier
from autoheal.services.ztp import ZTP

SERVICES = {c.name: c for c in (Simulator, Detector, Correlator, Remediator, Verifier, Copilot, ZTP, StateStore)}
log = logging.getLogger("autoheal.runner")


def run_memory(services, bus: MemoryBus, stop: threading.Event) -> None:
    last = {s.name: 0.0 for s in services}
    while not stop.is_set():
        now = time.time()
        for s in services:
            if now - last[s.name] >= s.tick_interval:
                last[s.name] = now
                s.tick(now)
        bus.drain(services)
        time.sleep(0.05)


def run_kafka(service, bus: KafkaBus, stop: threading.Event) -> None:
    last = 0.0
    try:
        while not stop.is_set():
            msg = bus.poll(0.2)
            if msg:
                service.handle(*msg)
            now = time.time()
            if now - last >= service.tick_interval:
                last = now
                service.tick(now)
    finally:
        bus.close()


def serve_api(store: StateStore, publish, port: int) -> None:
    try:
        import uvicorn

        from autoheal.api import create_app
    except ImportError:
        log.error("FastAPI/uvicorn not installed: pip install -r requirements.txt")
        raise
    uvicorn.run(create_app(store, publish), host="0.0.0.0", port=port, log_level="warning")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("service", choices=[*SERVICES, "all"])
    p.add_argument("--bus", choices=["memory", "kafka"], default=None)
    p.add_argument("--port", type=int, default=int(os.environ.get("AUTOHEAL_API_PORT", 8080)))
    args = p.parse_args()
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(name)s %(levelname)s %(message)s")
    bus_kind = args.bus or ("memory" if args.service == "all" else "kafka")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    names = list(SERVICES) if args.service == "all" else [args.service]
    stop = threading.Event()

    if bus_kind == "memory":
        if args.service != "all":
            raise SystemExit("--bus memory only makes sense with 'all'")
        bus = MemoryBus()
        services = [SERVICES[n](bus) for n in names]
        threading.Thread(target=run_memory, args=(services, bus, stop), daemon=True).start()
        store = next(s for s in services if s.name == "api")
        log.info("all services running in-process; API on http://localhost:%d/docs", args.port)
        serve_api(store, bus.publish, args.port)
        stop.set()
        return

    threads, store, store_bus = [], None, None
    for n in names:
        svc_bus = KafkaBus(bootstrap, group_id=f"autoheal-{n}", topics=list(SERVICES[n].subscribes))
        svc = SERVICES[n](svc_bus)
        if n == "api":
            store, store_bus = svc, svc_bus
        t = threading.Thread(target=run_kafka, args=(svc, svc_bus, stop), daemon=True, name=n)
        t.start()
        threads.append(t)
        log.info("%s connected to %s", n, bootstrap)
    try:
        if store:
            serve_api(store, store_bus.publish, args.port)
        else:
            while all(t.is_alive() for t in threads):
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()


if __name__ == "__main__":
    main()
