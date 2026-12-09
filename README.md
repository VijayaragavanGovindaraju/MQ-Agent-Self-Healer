<div align="center">

[![Typing SVG](https://demolab.com)](https://git.io)

![IBM MQ](https://shields.io)
![Golang](https://shields.io)
![Prometheus](https://shields.io)
![Grafana](https://shields.io)
![LangGraph](https://shields.io)
![Playwright](https://shields.io)

**An end-to-end distributed messaging observability, chaos engineering, and autonomous self-healing platform built on IBM MQ, Golang, Prometheus, Grafana, Loki, Playwright, and LangGraph.**

</div>

---

## Live Architecture & Self-Healing Loop

```mermaid
flowchart LR
    CSV[(Kaggle Pharma Dataset\n253,973 Records)] --> GO[Golang Producer & Consumer\nConcurrent Workers :8080]
    GO -->|REST Messaging| MQ[[IBM MQ QM1\nDEV.QUEUE.1 :9443]]
    MQ -->|Drain / Consume| GO
    
    GO -->|/metrics| PROM[Prometheus :9091\nAlert Rules]
    MQ -->|/metrics| PROM
    GO & MQ -->|Docker Logs| TAIL[Promtail] --> LOKI[Loki :3101]
    
    PROM & LOKI --> GRAF[Grafana Dashboard :3000]
    PROM & LOKI --> AGENT{LangGraph + Groq\nAI SRE Agent}
    AGENT -->|Prompt Inventory| INV[(prompt_inventory.json)]
    AGENT -->|POST /heal & /scale| GO
    AGENT -->|Traces| SMITH[LangSmith Tracing]
    PW[Playwright E2E Suite] -.->|Validates & Captures| MQ & GRAF
```

---

## Key Capabilities & Verified Results

| Component | Implementation | Verified Outcome |
| :--- | :--- | :--- |
| **Workload Generator (`go-app`)** | Multi-worker Golang producer/consumer ingesting **253,973** Indian Pharmaceutical records with `/flood`, `/stress-oom`, `/scale`, and `/heal` APIs | Simulated realistic `MQRC_2053_Q_FULL` queue overflows and memory pressure bursts |
| **Observability Stack** | Auto-provisioned **Grafana** dashboards, **Prometheus** alert rules (`QueueOverflowCritical`, `MQMemoryPressureHigh`), and **Loki + Promtail** log aggregation | Real-time tracking of throughput, queue depth saturation, and error reason codes |
| **Autonomous AI SRE Agent** | **LangGraph** stateful workflow paired with an IBM MQ **Prompt Inventory**, **Groq LLM (`llama-3.3-70b-versatile`)** tool calling, and **LangSmith** tracing | Detected queue overflow (`5,927` sent, `175` `MQRC 2053` errors) and drained queue back to `0%` with **zero message loss** |
| **E2E Verification (`playwright-tests`)** | Automated browser & API test suite validating queue saturation, dashboard rendering, and post-heal recovery | Auto-captured visual artifacts and Markdown/JSON incident reports |

---

## Project Structure

```text
ibm-mq-project/
├── docker-compose.yml          # Full 6-service stack (IBM MQ, Go App, Prometheus, Loki, Promtail, Grafana)
├── mq-config/                  # IBM MQ MQSC queue & channel definitions
├── go-app/                     # Golang concurrent Pharma producer, consumer & control APIs
├── monitoring/                 # Prometheus scrape configs, alert rules, Promtail & Grafana provisioning
├── ai-agent/                   # LangGraph SRE agent, IBM MQ prompt inventory & incident reports
├── playwright-tests/           # Automated E2E verification tests & visual artifacts
└── docs/                       # 8-slide executive presentation outline & runbook
```

---

## Quick Start

### 1. Launch the Infrastructure
```bash
docker compose up -d --build
```

### 2. Start the Autonomous AI SRE Agent
```bash
export GROQ_API_KEY="your_groq_api_key"
export LANGSMITH_TRACING=true
export LANGSMITH_API_KEY="your_langsmith_api_key"
export LANGSMITH_PROJECT="IBM-MQ-Pharma-AutoHeal"

python3 ai-agent/agent.py
```

### 3. Trigger Load & Chaos Scenarios
```bash
# Trigger high-concurrency Pharma queue overflow
curl -X POST http://localhost:8080/flood

# Trigger large-payload memory pressure stress test
curl -X POST http://localhost:8080/stress-oom

# Scale balanced continuous throughput (zero-loss forwarding)
curl -X POST "http://localhost:8080/scale?producers=1&consumers=4"
```

### 4. Service Endpoints
* **Grafana Dashboards:** `http://localhost:3000` (`admin` / `admin`)
* **IBM MQ Web Console:** `https://localhost:9443/ibmmq/console/` (`admin` / `passw0rd`)
* **Prometheus Targets & Alerts:** `http://localhost:9091`
* **Golang Control & Metrics API:** `http://localhost:8080/metrics`
