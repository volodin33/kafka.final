"""One monitoring probe. Exit 0 for a match, 1 while waiting, 2 for an API error."""

import json
import sys
from http.client import HTTPException
from urllib.parse import urlencode
from urllib.request import urlopen


def get(url):
    with urlopen(url, timeout=5) as response:
        return json.load(response)


def prometheus(base, path):
    doc = get(base + "/api/v1/" + path)
    if doc["status"] != "success":
        raise ValueError("Prometheus query failed")
    return doc["data"]


def series(base, metric):
    query = urlencode({"query": metric + '{job="fsp-final-kafka"}'})
    rows = prometheus(base, "query?" + query)["result"]
    return {row["metric"]["instance"]: row["value"][1] for row in rows}


def target_states(alerts, target, manager=False):
    if not isinstance(alerts, list):
        raise ValueError("Expected an alert list")
    states = set()
    for alert in alerts:
        labels = alert["labels"]
        if labels["alertname"] == "KafkaBrokerDown" and labels["instance"] == target and labels["job"] == "fsp-final-kafka":
            states.add(alert["status"]["state"] if manager else alert["state"])
    return states


def check(state, target, prom, am, grafana):
    if state in ("up", "down"):
        return series(prom, "up").get(target) == ("1" if state == "up" else "0")
    if state == "ready":
        expected = {f"kafka-{host}:9404" for host in ("main-1", "main-2", "main-3", "secondary")}
        proxy = grafana + "/api/datasources/proxy/uid/prometheus"
        rules = prometheus(prom, "rules")["groups"]
        return (series(prom, "up") == dict.fromkeys(expected, "1")
                and any(rule["name"] == "KafkaBrokerDown" and rule["duration"] == 30
                        for group in rules for rule in group["rules"])
                and get(grafana + "/api/dashboards/uid/fsp-final-kafka")["dashboard"]["uid"] == "fsp-final-kafka"
                and series(proxy, "kafka_server_replicamanager_underreplicatedpartitions").keys() == expected
                and check("resolved", target, prom, am, grafana))

    # A failed request must never turn into an empty set of alerts.
    firing = target_states(prometheus(prom, "alerts")["alerts"], target)
    active = target_states(get(am + "/api/v2/alerts"), target, manager=True)
    if state == "firing":
        return "firing" in firing and "active" in active
    return state == "resolved" and not firing and not active


if __name__ == "__main__":
    try:
        sys.exit(0 if check(*sys.argv[1:]) else 1)
    except (OSError, HTTPException, ValueError, KeyError, TypeError, IndexError) as error:
        print(f"Monitoring API error: {error}", file=sys.stderr)
        sys.exit(2)
