"""Run from the repository root with python -B tests/verify-monitoring-api.py."""

import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "deploy" / "scripts"))
import monitoring

target = "kafka-main-3:9404"
labels = {"alertname": "KafkaBrokerDown", "job": "fsp-final-kafka", "instance": target}
prom = {"status": "success", "data": {"alerts": []}}
am = []


def probe(state, prometheus, manager):
    with patch.object(monitoring, "get", side_effect=[prometheus, manager]):
        return monitoring.check(state, target, "prom", "am", "grafana")


assert probe("resolved", prom, am)
down = ConnectionRefusedError()
for pair in ((down, am), (prom, down), (down, down), ({"status": "error"}, am), (prom, {})):
    try:
        probe("resolved", *pair)
    except (ConnectionRefusedError, ValueError):
        continue
    raise AssertionError("API error treated as a valid alert state")

prom["data"]["alerts"].append({"labels": labels, "state": "firing"})
assert not probe("resolved", prom, am)
am.append({"labels": labels, "status": {"state": "active"}})
assert probe("firing", prom, am)
prom["data"]["alerts"].clear()
assert not probe("resolved", prom, am)
assert not probe("firing", prom, am)
print("PASS monitoring API checks")
