<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=Fira+Code&weight=700&size=26&duration=3000&pause=1000&color=052ADA&center=true&vCenter=true&width=820&height=55&lines=IBM+MQ+Autonomous+SRE+%26+Self-Healing;Golang+Pharma+Load+%26+Chaos+Engineering;Prometheus+%2B+Grafana+%2B+Loki+Observability;LangGraph+%2B+Groq+AI+Auto-Heal+Agent" alt="Typing SVG" />

<p>
  <img src="https://img.shields.io/badge/IBM_MQ-9.4_Advanced-052ADA?style=for-the-badge&logo=ibm&logoColor=white" alt="IBM MQ" />
  <img src="https://img.shields.io/badge/Golang-1.22-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Golang" />
  <img src="https://img.shields.io/badge/Prometheus-E6522C?style=for-the-badge&logo=prometheus&logoColor=white" alt="Prometheus" />
  <img src="https://img.shields.io/badge/Grafana-F46800?style=for-the-badge&logo=grafana&logoColor=white" alt="Grafana" />
  <img src="https://img.shields.io/badge/LangGraph-AI_SRE-1C3C3C?style=for-the-badge&logo=langchain&logoColor=white" alt="LangGraph" />
  <img src="https://img.shields.io/badge/Playwright-E2E-2EAD33?style=for-the-badge&logo=playwright&logoColor=white" alt="Playwright" />
</p>

<p><strong>An end-to-end distributed messaging observability, chaos engineering, and autonomous self-healing platform built on IBM MQ, Golang, Prometheus, Grafana, Loki, Playwright, and LangGraph.</strong></p>

</div>

---

## Live Architecture & Self-Healing Loop

```mermaid
flowchart LR
    CSV[("Kaggle Pharma Dataset<br/>253,973 Records")] --> GO["Golang Producer & Consumer<br/>Concurrent Workers :8080"]
    GO -->|"REST Messaging"| MQ[["IBM MQ QM1<br/>DEV.QUEUE.1 :9443"]]
    MQ -->|"Drain / Consume"| GO

    GO -->|"/metrics"| PROM["Prometheus :9091<br/>Alert Rules"]
    MQ -->|"/metrics"| PROM
    GO -->|"Container Logs"| TAIL["Promtail"]
    MQ -->|"Container Logs"| TAIL
    TAIL --> LOKI["Loki :3101"]

    PROM --> GRAF["Grafana Dashboard :3000"]
    LOKI --> GRAF
    PROM --> AGENT{"LangGraph + Groq<br/>AI SRE Agent"}
    LOKI --> AGENT
    AGENT -->|"Prompt Inventory"| INV[("prompt_inventory.json")]
    AGENT -->|"POST /heal & /scale"| GO
    AGENT -->|"Traces"| SMITH["LangSmith Tracing"]
    PW["Playwright E2E Suite"] -.->|"Validates & Captures"| MQ
    PW -.->|"Validates & Captures"| GRAF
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
ibm-mq-autonomous-sre/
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

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Grafana Dashboards** | `http://localhost:3000` | `admin` / `admin` |
| **IBM MQ Web Console** | `https://localhost:9443/ibmmq/console/` | `admin` / `passw0rd` |
| **Prometheus Targets & Alerts** | `http://localhost:9091` | — |
| **Golang Control & Metrics API** | `http://localhost:8080/metrics` | — |
