# Executive presentation outline

## Slide 1 · From queue saturation to verified recovery

- IBM MQ carries pharmaceutical product records between producers and consumers.
- The demonstration ties a queue-full incident to its control action and measured recovery.

**Speaker notes** Frame the operational risk as a growing backlog that blocks new writes. The goal is to restore flow and leave evidence an operator can review.

**Visual placeholder** Architecture excerpt from the README.

## Slide 2 · One operational view of the pipeline

- Prometheus tracks throughput, queue capacity, processing latency, and broker memory.
- Grafana aligns metrics with timestamped application and MQ logs.

**Speaker notes** Explain where each signal originates. The broker reports queue depth and Linux cgroups report container memory. Logs explain which operations failed.

**Visual placeholder** `grafana-saturation.png`, throughput and memory panels.

## Slide 3 · Queue saturation is reproducible

- The flood starts eight producers and pauses consumers.
- The broker reaches its 100-message limit and returns reason code 2053.

**Speaker notes** Show the console row for DEV.QUEUE.1 and the corresponding queue-full counter and Prometheus alert. The same queue depth drives the console evidence and the recovery decision.

**Visual placeholder** `mq-console-saturation.png`.

## Slide 4 · Payload bursts test the pressure response

- The burst sends batches of pharmaceutical product records in large messages.
- A synthetic pressure signal exercises the remediation path with a time limit.

**Speaker notes** Distinguish the exercise signal from an actual memory event. The measured 768 MiB container limit remains visible throughout.

**Visual placeholder** `grafana-stress.png`, memory panel, with the pressure event from the stress incident JSON.

## Slide 5 · The agent changes workload through a narrow control surface

- LangGraph applies a bounded workload action based on metrics and recent log signatures.
- The optional model calls an approved tool. The local policy also runs with no API key.

**Speaker notes** Walk through how the agent checks queue depth, errors, and the worker configuration revision before pausing puts and adding drain capacity. Broker and storage changes remain operator tasks.

**Visual placeholder** The control call and diagnostic signature from the flood incident report.

## Slide 6 · Recovery is measured after the action

- The first verification starts 15 seconds after the control call.
- The agent checks queue depth, successful receives, the error rate, and applicable pressure signals.

**Speaker notes** Read the before-and-after values from the report. Explain that an accepted HTTP response records the action, while telemetry determines the recovery outcome.

**Visual placeholder** `grafana-recovery.png` and the before-and-after table from the Markdown report.

## Slide 7 · Evidence can be regenerated on demand

- Playwright exercises the broker, Prometheus, Loki, Grafana, and the agent together.
- Each run stores timestamped screenshots and both incident report formats.

**Speaker notes** Show the artifact directory for one run. Point out how the MQ console screenshot, error-rate samples, and agent logs can be reviewed independently.

**Visual placeholder** Playwright artifacts directory and the test result.

## Slide 8 · Pilot rollout and success criteria

- Pilot with a representative workload, trusted TLS, owned credentials, and agreed escalation paths.
- Measure detection time, verified recovery time, queue-full error rate, and the number of unverified actions.

**Speaker notes** Ask the pilot owners to agree on recovery targets and when to escalate. Use captured incidents to validate the control policy before enabling automatic remediation in a shared environment.

**Visual placeholder** Pilot scorecard with owners, targets, and observed values.
