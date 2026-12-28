---
name: doctor
description: >-
  Static parity and fairness auditor for the 6 distributed communication technologies
  (gRPC, Redpanda, RabbitMQ, ZeroMQ, Cyclone DDS, FastAPI) across Java and Python.
  Use when the user asks to run "doctor", audit parity or fairness across technologies,
  check Java vs Python alignment, verify benchmark equality, or detect unintended
  behavioral or configuration asymmetries before running TFG experiments.
---

# Doctor — Cross-Technology Parity & Fairness Audit

Perform a **read-only static audit** verifying that all six distributed communication technologies (`cyclonedds`, `fastapi`, `grpc`, `rabbitmq`, `redpanda`, `zmq`) operate on fair, comparable terms across **Java 21** and **Python 3.13**, while respecting legitimate protocol-specific differences.

## Rules

- **Read-only on code & infra:** Never edit source code, schemas, dependencies, or Docker/broker files during an audit. Only write the audit report file (`reports/doctor-report.md`).
- **Static analysis only:** Do not start Docker containers, brokers, or full benchmarks.
- **Scoped or full audits:** By default, audit **all 6 technologies × Java & Python** across all 4 dimensions. If the user narrows the scope (e.g., a single technology, Java vs Python only, or a specific dimension like QoS/security), restrict the audit accordingly and state the scope at the top of the report.
- **Consult the checklist:** Always read [parity-checklist.md](./references/parity-checklist.md) before inspecting code so severities and `EXPECTED` architectural differences are applied consistently.

## Audit Workflow

1. **Determine scope:**
   - Full audit (default): all 6 technologies, both Java and Python, shared schemas (`src/proto/`, `src/idl/`), and broker configs (`src/docker/`).
   - Scoped audit: only the technologies, stacks, or dimensions requested by the user.
2. **Load criteria & baseline:**
   - Read [parity-checklist.md](./references/parity-checklist.md) for the exact per-dimension checklist and the `EXPECTED` differences whitelist.
3. **Inspect strategy contracts & shared wire schemas:**
   - Java contracts: `src/java/tfg_comparativa/src/main/java/es/unileon/tfg/communications/strategies/`
   - Python contracts: `src/python/src/communications/Strategies.py`
   - Shared schemas: `src/proto/test.proto`, `src/idl/test.idl`
4. **Inspect each in-scope technology across both stacks:**
   - Java implementations: `src/java/tfg_comparativa/src/main/java/es/unileon/tfg/communications/<tech>/`
   - Python implementations: `src/python/src/communications/<tech>/`
   - Broker / runtime configs: `src/docker/<tech>/` (when applicable)
5. **Evaluate across the 4 audit dimensions:**
   - **Contract & Lifecycle:** `SenderStrategy` / `ReceiverStrategy` parity, `EndpointConfig`, `start()` / `flush()` / `close()`, `AutoCloseable` / context managers, thread-safety, error handling.
   - **Java ↔ Python & Wire Format:** 20-byte big-endian `MessageEnvelope` (`!QQI`), proto/IDL usage, routing conventions, `extraParams` key parity.
   - **Features & Topologies:** `UNICAST`, `MULTICAST`, `BROADCAST`, `PUBSUB`, declared `capabilities` vs actual behavior, TTL, priority.
   - **Performance / QoS & Security Fairness:** `TransmissionMode`, `Reliability`, `persistent`, implicit client defaults (e.g., `linger.ms`, batching, thread pools, sync vs async sends), max message size, timeouts, TLS/mTLS/CurveZMQ/DDS Security, and broker configs.
6. **Classify every finding into 4 levels:**
   - `CRITICAL`: Breaks Java ↔ Python interoperability, violates strategy contracts, drops/corrupts messages, or invalidates TFG benchmark fairness.
   - `WARNING`: Behavioral or configuration asymmetry (including differing library defaults) that may skew latency/throughput/reliability measurements.
   - `MINOR`: Non-blocking contract, naming, or convention mismatch.
   - `EXPECTED`: Legitimate protocol or architectural difference documented in [parity-checklist.md](./references/parity-checklist.md) (never report as a bug).
7. **Write the report & summarize:**
   - Overwrite `reports/doctor-report.md` (in **English**) using the template below.
   - Reply in the chat with a concise summary (in the **user's language**) highlighting counts by severity, top `CRITICAL`/`WARNING` items, and a clickable link to `reports/doctor-report.md`. Ask if the user wants to fix any specific findings.

## Report Format (`reports/doctor-report.md`)

Write the file in **English** with this exact structure:

```markdown
# Doctor Parity & Fairness Report

- **Date:** YYYY-MM-DD
- **Scope:** Full (6 technologies × Java & Python) | <Scoped description>

## Executive Summary

| Technology | CRITICAL | WARNING | MINOR | EXPECTED | Status |
| :--- | :---: | :---: | :---: | :---: | :--- |
| Contracts (Shared) | 0 | 0 | 0 | 0 | OK / WARN / FAIL |
| Cyclone DDS | ... | ... | ... | ... | ... |
| FastAPI | ... | ... | ... | ... | ... |
| gRPC | ... | ... | ... | ... | ... |
| RabbitMQ | ... | ... | ... | ... | ... |
| Redpanda | ... | ... | ... | ... | ... |
| ZeroMQ | ... | ... | ... | ... | ... |

## Findings by Severity

### CRITICAL
- **[TECH / SCOPE] Short title** (`Dimension`)
  - **Where:** `relative/path/to/File.java` (L10-L25), `relative/path/to/file.py` (L15-L30)
  - **Asymmetry:** Exact factual difference observed.
  - **Benchmark / Interop Impact:** Why this compromises fairness or Java ↔ Python interop.
  - **Suggested Fix:** Concrete, minimal fix preserving protocol semantics.

### WARNING
...

### MINOR
...

### EXPECTED (Legitimate Protocol Differences)
- **[TECH]** Brief note confirming the difference is intentional and accounted for.
```

## Validation

Before finishing:
- Confirm no source code, schema, dependency, or Docker file was modified.
- Confirm every finding cites exact file paths and concrete evidence (no guesswork).
- Confirm `reports/doctor-report.md` was written/overwritten cleanly and its summary matches the chat response.
