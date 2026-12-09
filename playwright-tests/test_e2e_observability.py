"""Run against the local Compose stack with the continuous agent stopped."""

from datetime import UTC, datetime
import json
import os
import re
from pathlib import Path
import subprocess
import sys
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from playwright.sync_api import expect
import pytest


ROOT = Path(__file__).resolve().parents[1]
APP = os.getenv("MQ_APP_URL", "http://localhost:8080")
PROMETHEUS = os.getenv("PROMETHEUS_URL", "http://localhost:9091")
LOKI = os.getenv("LOKI_URL", "http://localhost:3101")
GRAFANA = os.getenv("GRAFANA_URL", "http://localhost:3000")
MQ_CONSOLE = os.getenv("MQ_CONSOLE_URL", "https://localhost:9443/ibmmq/console/")
FULL_RATE = 'rate(mq_pharma_errors_total{code="MQRC_2053_Q_FULL"}[15s])'


def http_json(base, path, params=None, *, method="GET", headers=None):
    query = "?" + urlencode(params) if params else ""
    request = Request(base + path + query, method=method, headers=headers or {})
    with urlopen(request, timeout=6) as response:
        return json.load(response)


def control(path):
    token = os.getenv("MQ_CONTROL_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return http_json(APP, path, method="POST", headers=headers)


def series(expression):
    result = http_json(PROMETHEUS, "/api/v1/query", {"query": expression})
    assert result["status"] == "success", result
    return result["data"]["result"]


def number(expression):
    result = series(expression)
    return float(result[0]["value"][1]) if result else None


def wait_for(check, description, timeout=60):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            if result := check():
                return result
        except OSError as exc:
            last = repr(exc)
        time.sleep(1)
    pytest.fail(f"Timed out waiting for {description}. Last request error: {last}")


def targets_healthy():
    targets = http_json(PROMETHEUS, "/api/v1/targets")["data"]["activeTargets"]
    healthy = {target["labels"]["job"] for target in targets if target["health"] == "up"}
    return {"ibmmq", "ibmmq-container", "golang-mq-app"} <= healthy


def matching_logs(expression, start_ns):
    response = http_json(LOKI, "/loki/api/v1/query_range", {
        "query": expression, "start": start_ns, "end": time.time_ns(), "limit": 20,
    })
    assert response["status"] == "success", response
    return response["data"]["result"]


def export_agent_report(scenario, artifacts, expected):
    reports = artifacts / scenario
    reports.mkdir()
    env = os.environ.copy()
    env.pop("GROQ_API_KEY", None)
    result = subprocess.run(
        [sys.executable, str(ROOT / "ai-agent/agent.py"), "--once", "--reports-dir", str(reports)],
        env=env, capture_output=True, text=True, timeout=65, check=False,
    )
    (reports / "agent-output.log").write_text(result.stdout + result.stderr)
    assert result.returncode == 0, result.stdout + result.stderr
    (path,) = reports.glob("incident-*.json")
    report = json.loads(path.read_text())
    assert path.with_suffix(".md").is_file()
    assert report["signature"] == expected
    assert report["source"] == "deterministic"
    assert report["outcome"] == "recovered"
    assert report["action"]["tool"] == "heal"
    return report


@pytest.fixture(scope="session")
def browser_type_launch_args(browser_type_launch_args):
    # Use the installed Chrome binary when supplied, otherwise Playwright Chromium.
    if executable := os.getenv("PLAYWRIGHT_CHROMIUM_EXECUTABLE"):
        return {**browser_type_launch_args, "executable_path": executable}
    return browser_type_launch_args


@pytest.fixture
def artifacts():
    target = ROOT / "playwright-tests/artifacts" / datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    target.mkdir(parents=True)
    return target


def capture_queue(browser, artifacts, depth):
    with browser.new_context(ignore_https_errors=True) as context:
        page = context.new_page()
        try:
            page.goto(MQ_CONSOLE, wait_until="domcontentloaded")
            page.locator('input[name="j_username"]').fill(os.getenv("MQ_ADMIN_USER", "admin"))
            password = page.locator('input[name="j_password"]')
            password.fill(os.getenv("MQ_ADMIN_PASSWORD", "passw0rd"))
            password.press("Enter")
            page.get_by_role("link", name=re.compile(r"Manage QM1")).click(timeout=30_000)
            queue_link = page.get_by_role("link", name="DEV.QUEUE.1", exact=True)
            queue_card = page.locator(".mqdash-tile--item--title-row").filter(has=queue_link)
            expect(queue_card.get_by_text(f"{depth} / {depth}", exact=True)).to_be_visible(timeout=30_000)
            page.screenshot(path=artifacts / "mq-console-saturation.png", full_page=True)
        except Exception:
            page.screenshot(path=artifacts / "mq-console-failure.png", full_page=True)
            raise


def grafana_dashboard(page, start_ns):
    page.set_viewport_size({"width": 1440, "height": 1680})
    page.goto(GRAFANA + "/login", wait_until="domcontentloaded")
    page.locator('input[name="user"]').fill(os.getenv("GRAFANA_ADMIN_USER", "admin"))
    page.locator('input[name="password"]').fill(os.getenv("GRAFANA_ADMIN_PASSWORD", "admin"))
    page.get_by_role("button", name="Log in").click()
    page.wait_for_function("""() => location.pathname !== "/login" ||
        Array.from(document.querySelectorAll("button,a")).some(el => el.textContent.trim() === "Skip")
    """, timeout=20_000)
    skip = page.get_by_text("Skip", exact=True)
    if skip.is_visible():
        skip.click()
        page.wait_for_url(lambda value: "/login" not in value, timeout=20_000)
    # Reserve a short baseline window while excluding unrelated previous runs.
    start_ms = start_ns // 1_000_000 - 15_000
    page.goto(GRAFANA + f"/d/ibm-mq-pharma/ibm-mq-pharma-observability?from={start_ms}&to=now",
              wait_until="domcontentloaded")
    dashboard_ready(page)


def dashboard_ready(page):
    expect(page.get_by_text("Message Throughput", exact=True)).to_be_visible(timeout=30_000)
    expect(page.get_by_text("IBM MQ Container Memory Usage", exact=True)).to_be_visible()
    expect(page.get_by_text("Live Filtered Loki Error Logs", exact=True)).to_be_visible()
    expect(page.get_by_text("Charged cgroup memory", exact=True)).to_be_visible(timeout=30_000)
    expect(page.get_by_text("Current depth", exact=True)).to_be_visible(timeout=30_000)


def test_ibm_mq_observability_and_autoheal(browser, page, artifacts):
    wait_for(targets_healthy, "all three Prometheus targets")
    wait_for(lambda: number("mq_queue_probe_success") == 1, "MQ telemetry probe")
    assert number("mq_queue_max_depth") == 100
    assert number("mq_container_memory_limit_bytes") == 768 * 1024 * 1024
    assert number("mq_container_memory_usage_bytes") > 0
    rules = http_json(PROMETHEUS, "/api/v1/rules")["data"]["groups"]
    assert {"QueueOverflowCritical", "MQMemoryPressureHigh"} <= {
        rule["name"] for group in rules for rule in group["rules"]
    }

    configuration = control("/scale?producers=0&consumers=3")
    assert (configuration["producers"], configuration["consumers"]) == (0, 3)
    wait_for(lambda: number('mq_pharma_active_workers{role="consumer"}') == 3, "scaled consumers")
    control("/heal")
    wait_for(lambda: number("mq_queue_depth") == 0, "initial queue drain", timeout=180)
    try:
        start_ns = time.time_ns()
        assert control("/flood")["mode"] == "flood"
        wait_for(lambda: number("mq_queue_depth") == 100, "queue saturation")
        wait_for(lambda: (number(FULL_RATE) or 0) > 0, "MQRC 2053 rate")
        wait_for(lambda: number('ALERTS{alertname="QueueOverflowCritical",alertstate="firing"}') == 1,
                 "firing queue saturation alert")
        wait_for(lambda: matching_logs(
            '{job="docker-logs",service="go-app"} | json | mqrc="MQRC_2053_Q_FULL"', start_ns
        ), "Loki queue-full log")
        capture_queue(browser, artifacts, 100)
        grafana_dashboard(page, start_ns)
        page.screenshot(path=artifacts / "grafana-saturation.png", full_page=True)

        flood_report = export_agent_report("flood", artifacts, "MQRC_2053")
        before, after = (flood_report[side]["metrics"] for side in ("before", "after"))
        assert after["full_rate"] == 0 < before["full_rate"]
        assert after["depth"] < before["depth"]
        assert after["received"] > before["received"]
        assert number("mq_queue_depth") == 0

        start_ns = time.time_ns()
        sent = number("mq_pharma_messages_sent_total")
        assert control("/stress-oom")["mode"] == "stress"
        wait_for(lambda: number("mq_pharma_stress_oom_active") == 1 and
                 (number("mq_pharma_messages_sent_total") or 0) > sent and
                 (number("mq_queue_depth") or 0) > 0, "large payload burst")
        wait_for(lambda: matching_logs(
            '{job="docker-logs",service="go-app"} | json | mqrc="OOM_PRESSURE" | synthetic="true"', start_ns
        ), "Loki synthetic pressure log")
        page.reload(wait_until="domcontentloaded")
        dashboard_ready(page)
        page.screenshot(path=artifacts / "grafana-stress.png", full_page=True)
        stress_report = export_agent_report("stress-oom", artifacts, "AMQ6119")
        assert stress_report["before"]["metrics"]["stress"] == 1
        assert stress_report["after"]["metrics"]["stress"] == 0
        wait_for(lambda: number("mq_queue_depth") == 0, "post-stress queue drain")
        assert number("mq_pharma_processing_seconds_count") > 0

        page.reload(wait_until="domcontentloaded")
        dashboard_ready(page)
        expect(page.get_by_text("Processing Latency (p95 / p99)", exact=True)).to_be_visible(timeout=30_000)
        page.screenshot(path=artifacts / "grafana-recovery.png", full_page=True)
    finally:
        control("/heal")
