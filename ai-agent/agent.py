"""Correlate IBM MQ evidence and run a bounded workload remediation graph."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import fcntl
import json
import logging
import math
import os
from pathlib import Path
import time
from typing import TypedDict
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from langgraph.graph import END, START, StateGraph
from langsmith import traceable


HERE = Path(__file__).resolve().parent
INVENTORY = json.loads((HERE / "prompt_inventory.json").read_text())
SIGNATURES = {item["id"]: item for item in INVENTORY["signatures"]}
VERIFY_SECONDS = 15
COOLDOWN_SECONDS = 60

QUERIES = {
    "app_up": 'up{job="golang-mq-app"}',
    "mq_up": 'up{job="ibmmq"}',
    "probe": "mq_queue_probe_success",
    "depth": "mq_queue_depth",
    "max_depth": "mq_queue_max_depth",
    "backlog_delta": "mq_pharma_queue_backlog_delta",
    "backlog_floor": "min_over_time(mq_queue_depth[20s])",
    "memory_ratio": "mq_container_memory_usage_bytes / mq_container_memory_limit_bytes",
    "stress": "mq_pharma_stress_oom_active",
    "revision": "mq_pharma_control_revision",
    "received": "mq_pharma_messages_received_total",
    "receive_rate": "rate(mq_pharma_messages_received_total[20s])",
    "consumers": 'mq_pharma_active_workers{role="consumer"}',
    "full_rate": 'rate(mq_pharma_errors_total{code="MQRC_2053_Q_FULL"}[15s])',
    "connection_rate": 'sum(rate(mq_pharma_errors_total{code=~"CONN_ERR|MQRC_2059_Q_MGR_NOT_AVAILABLE"}[15s]))',
    "log_error_rate": 'rate(mq_pharma_errors_total{code="AMQ7469"}[15s])',
}
METRIC_QUERY = " or ".join(
    f'label_replace(({expression}), "signal", "{name}", "__name__", ".*")'
    for name, expression in QUERIES.items()
)
LOG_QUERY = (
    '{job="docker-logs",service=~"go-app|ibmmq"} '
    '|~ "(?i)AMQ[0-9]{4}|MQRC_|CONN_ERR|OOM_PRESSURE|exception|log full|out of memory|starvation|stack trace"'
)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = build_opener(NoRedirect())


def get_json(base, path, *, query=None, payload=None, method="GET", headers=None, timeout=6):
    uri = base.rstrip("/") + path
    if query:
        uri += "?" + urlencode(query)
    request_headers = {"Accept": "application/json", **(headers or {})}
    data = None
    if payload is not None:
        data = json.dumps(payload, allow_nan=False).encode()
        request_headers["Content-Type"] = "application/json"
    req = Request(uri, data=data, headers=request_headers, method=method)
    with OPENER.open(req, timeout=timeout) as response:
        body = response.read(2 * 1024 * 1024 + 1)
        if len(body) > 2 * 1024 * 1024:
            raise ValueError("response exceeds size limit")
        return json.loads(body)


def metrics():
    response = get_json(
        os.getenv("PROMETHEUS_URL", "http://localhost:9091"),
        "/api/v1/query", query={"query": METRIC_QUERY},
    )
    if response["status"] != "success":
        raise ValueError("Prometheus query was unsuccessful")
    values = {}
    for series in response["data"]["result"]:
        name = series["metric"]["signal"]
        value = float(series["value"][1])
        if name in values:
            raise ValueError(f"multiple targets returned for signal {name}")
        if math.isfinite(value):
            values[name] = value
    return values


def logs(start_ns):
    response = get_json(
        os.getenv("LOKI_URL", "http://localhost:3101"),
        "/loki/api/v1/query_range",
        query={"query": LOG_QUERY, "start": start_ns, "end": time.time_ns(), "limit": 100},
    )
    if response["status"] != "success":
        raise ValueError("Loki query was unsuccessful")
    evidence = []
    for stream in response["data"]["result"]:
        source = stream["stream"].get("service", "unknown")
        for timestamp, line in stream["values"]:
            matches = [
                key for key, signature in SIGNATURES.items()
                if any(pattern.lower() in line.lower() for pattern in signature["patterns"])
            ]
            evidence.append({"time_ns": int(timestamp), "service": source, "matches": matches, "line": line[:2500]})
    return sorted(evidence, key=lambda entry: entry["time_ns"], reverse=True)


def capture(start_ns):
    with ThreadPoolExecutor(max_workers=2) as executor:
        metric_job = executor.submit(metrics)
        log_job = executor.submit(logs, start_ns)
        snapshot = {"observed_at": datetime.now(UTC).isoformat(), "metrics": metric_job.result()}
        try:
            snapshot["logs"] = log_job.result()
        except (OSError, ValueError, KeyError) as exc:
            snapshot["logs"] = []
            snapshot["loki_error"] = type(exc).__name__
            logging.warning("Loki observation failed: %s", type(exc).__name__)
    return snapshot


class Incident(TypedDict, total=False):
    before: dict
    after: dict
    signature: str
    source: str
    action: dict
    outcome: str
    verification: str
    error: str
    report_path: str


def detect(snapshot):
    m = snapshot["metrics"]
    if m.get("app_up") != 1 or "revision" not in m:
        return None
    signatures = {match for entry in snapshot["logs"] for match in entry["matches"]}
    if "AMQ7469" in signatures and (m.get("log_error_rate", 0) > 0 or m.get("full_rate", 0) > 0):
        return "AMQ7469"
    if m.get("stress") == 1 or m.get("memory_ratio", 0) >= 0.85:
        return "AMQ6119"
    if m.get("connection_rate", 0) > 0 and (
        "MQRC_2059" in signatures or m.get("probe") == 0 or m.get("mq_up") == 0
    ):
        return "MQRC_2059"
    if m.get("probe") != 1:
        return None
    if m.get("depth", 0) >= 0.95 * m.get("max_depth", math.inf) and (
        m.get("full_rate", 0) > 0 or "MQRC_2053" in signatures
    ):
        return "MQRC_2053"
    if m.get("backlog_floor", 0) >= 5 and m.get("receive_rate", math.inf) < 0.1 and (
        m.get("consumers") == 0 or m.get("backlog_delta", 0) > 0
    ):
        return "CONSUMER_STARVATION"
    return None


def model_choice(signature, snapshot, tool):
    key = os.getenv("GROQ_API_KEY")
    if not key:
        return "deterministic"
    # Only bounded numeric evidence and inventory keys are sent to the model.
    evidence = {
        "signature": signature["id"],
        "metrics": snapshot["metrics"],
        "matching_logs": sum(signature["id"] in event["matches"] for event in snapshot["logs"]),
    }
    try:
        response = get_json(
            os.getenv("LLM_BASE_URL", "https://api.groq.com/openai/v1"),
            "/chat/completions", method="POST", timeout=8,
            headers={"Authorization": f"Bearer {key}"},
            payload={
                "model": os.getenv("LLM_MODEL", "llama-3.3-70b-versatile"),
                "messages": [
                    {"role": "system", "content": INVENTORY["system_prompt"]},
                    {"role": "user", "content": signature["diagnostic_prompt"] + "\n" + json.dumps(evidence)},
                ],
                "tools": [{"type": "function", "function": {
                    "name": tool,
                    "description": "Apply the inventory-defined workload configuration.",
                    "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
                }}],
                "tool_choice": {"type": "function", "function": {"name": tool}},
                "temperature": 0,
            },
        )
        calls = response["choices"][0]["message"]["tool_calls"]
        if len(calls) == 1 and calls[0]["function"]["name"] == tool and json.loads(calls[0]["function"]["arguments"]) == {}:
            return "llm_tool_call"
    except (OSError, ValueError, KeyError, IndexError, TypeError) as exc:
        logging.warning("LLM tool selection failed: %s", type(exc).__name__)
    return "deterministic_fallback"


def remediate(state):
    signature = SIGNATURES[state["signature"]]
    plan = signature["remediation"]
    tool, arguments = plan["tool"], plan["arguments"]
    if tool not in {"heal", "scale"}:
        raise ValueError("invalid inventory tool")
    source = model_choice(signature, state["before"], tool)
    headers = {"If-Match": f'"{int(state["before"]["metrics"]["revision"])}"'}
    token = os.getenv("MQ_CONTROL_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    action = {"tool": tool, "arguments": arguments}
    try:
        action["response"] = get_json(
            os.getenv("MQ_APP_URL", "http://localhost:8080"),
            "/" + tool, query=arguments, method="POST", headers=headers,
        )
    except (OSError, ValueError) as exc:
        return {"action": action, "source": source, "outcome": "action_failed", "error": str(exc)}
    return {"action": action, "source": source}


def verify_recovery(signature, before, after):
    old, new = before["metrics"], after["metrics"]
    healthy = new.get("mq_up") == 1 and new.get("probe") == 1 and new.get("app_up") == 1
    drained = (
        healthy and "depth" in new and (
            old.get("depth", 0) == 0
            or (new["depth"] <= max(1, old["depth"] * 0.1) and new.get("received", -1) > old.get("received", math.inf))
        )
    )
    if signature == "MQRC_2053":
        return drained and new.get("full_rate") == 0 and old.get("full_rate", 0) > new["full_rate"]
    if signature == "AMQ6119":
        return drained and new.get("stress") == 0 and new.get("memory_ratio", math.inf) < 0.85
    if signature == "MQRC_2059":
        return healthy and new.get("connection_rate") == 0
    if signature == "AMQ7469":
        return (
            healthy and "loki_error" not in after and new.get("log_error_rate") == 0
            and not any("AMQ7469" in entry["matches"] for entry in after["logs"])
        )
    return drained


def verify(state):
    if state.get("outcome") == "action_failed":
        return {"verification": "Control call failed or worker state changed before remediation."}
    action_time = time.time_ns()
    last = {}
    error = None
    for delay in (VERIFY_SECONDS, 5, 5, 5):
        time.sleep(delay)
        try:
            last = capture(action_time)
            error = None
            revision = last["metrics"].get("revision")
            if revision is not None and revision != state["action"]["response"]["revision"]:
                return {"outcome": "unverified", "after": last, "verification": "Worker configuration changed during verification."}
            if revision is not None and verify_recovery(state["signature"], state["before"], last):
                return {"outcome": "recovered", "after": last, "verification": SIGNATURES[state["signature"]]["verification"]}
        except (OSError, ValueError, KeyError) as exc:
            error = str(exc)
    result = {"outcome": "unverified", "after": last, "verification": "Recovery criteria were not met within 30 seconds. Escalate to an operator."}
    if error:
        result["error"] = error
    return result


def atomic_write(path, body):
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("x", encoding="utf-8") as file:
        file.write(body)
    temporary.replace(path)


def emit_report(state, reports):
    timestamp = datetime.now(UTC)
    stem = "incident-" + timestamp.strftime("%Y%m%dT%H%M%S.%fZ")
    path = reports / (stem + ".json")
    details = SIGNATURES[state["signature"]]
    report = {"reported_at": timestamp.isoformat(), "severity": details["severity"], **state}
    atomic_write(path, json.dumps(report, indent=2, allow_nan=False) + "\n")
    lines = [
        "# IBM MQ incident", "", f"**Reported** {report['reported_at']}",
        f"**Signature** {state['signature']} · {details['title']}", f"**Severity** {details['severity']}",
        f"**Outcome** {state['outcome']}", "", details["diagnostic_prompt"], "",
        f"**Remediation** {state['action']['tool']} via {state['source']}.", "",
        state["verification"], "",
        "| Metric | Before | After |", "| --- | ---: | ---: |",
    ]
    before, after = (state.get(side, {}).get("metrics", {}) for side in ("before", "after"))
    for key in sorted(before.keys() | after.keys()):
        lines.append(f"| {key} | {before.get(key, '—')} | {after.get(key, '—')} |")
    lines += ["", f"[Timestamped Loki evidence and control response]({path.name})", ""]
    atomic_write(path.with_suffix(".md"), "\n".join(lines))
    logging.info("%s %s %s", state["signature"], state["outcome"], path)
    return {"report_path": str(path)}


def graph_for(reports):
    graph = StateGraph(Incident)
    graph.add_node("remediate", remediate)
    graph.add_node("verify", verify)
    graph.add_node("report", lambda state: emit_report(state, reports))
    graph.add_edge(START, "remediate")
    graph.add_edge("remediate", "verify")
    graph.add_edge("verify", "report")
    graph.add_edge("report", END)
    return graph.compile()


def monitor(args):
    args.reports_dir.mkdir(mode=0o750, parents=True, exist_ok=True)
    with (args.reports_dir / ".agent.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            logging.error("Another agent already holds the incident directory lock.")
            return 1
        workflow = graph_for(args.reports_dir)
        last_handled = {}
        while True:
            try:
                before = capture(time.time_ns() - 60_000_000_000)
                incident = detect(before)
                if incident and time.monotonic() >= last_handled.get(incident, 0):
                    result = workflow.invoke({"before": before, "signature": incident})
                    last_handled[incident] = time.monotonic() + COOLDOWN_SECONDS
                    if args.once:
                        return 0 if result["outcome"] == "recovered" else 1
                elif args.once:
                    logging.info("No actionable incident found.")
                    return 2
            except (OSError, ValueError, KeyError) as exc:
                logging.error("Poll failed: %s", exc)
                if args.once:
                    return 1
            time.sleep(args.poll_interval)


@traceable(run_type="chain", name="IBM-MQ-SRE-Agent-Run")
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="Run one poll and verify a detected incident.")
    parser.add_argument("--poll-interval", type=float, default=5)
    parser.add_argument("--reports-dir", type=Path, default=HERE / "reports")
    args = parser.parse_args()
    if not math.isfinite(args.poll_interval) or args.poll_interval <= 0:
        parser.error("--poll-interval must be finite and positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return monitor(args)


if __name__ == "__main__":
    raise SystemExit(main())
