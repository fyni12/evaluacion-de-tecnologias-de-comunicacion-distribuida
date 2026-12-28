# Doctor Parity & Fairness Checklist

Reference criteria for `.agents/skills/doctor/SKILL.md`. Use this checklist to systematically compare all 6 technologies (`cyclonedds`, `fastapi`, `grpc`, `rabbitmq`, `redpanda`, `zmq`) across **Java 21** and **Python 3.13**.

---

## 1. Contract & Lifecycle Parity

Verify symmetry between Java (`src/java/tfg_comparativa/src/main/java/es/unileon/tfg/communications/strategies/`) and Python (`src/python/src/communications/Strategies.py`), plus every concrete implementation:

- **Base contracts & enums:** `Topology`, `TransmissionMode`, `Capability`, `Reliability`, `EndpointConfig`, `MessageEnvelope`, `SenderStrategy`, `ReceiverStrategy` define identical values, defaults, and method signatures in both languages.
- **Method signature compliance:** Concrete `send_unicast` / `send_multicast` / `send_broadcast` / `send_topic` / `flush` / `close` methods strictly match base class signatures (no extra positional parameters or missing default values that break polymorphic callers).
- **Non-blocking `ReceiverStrategy.start()`:** `doStart()` initializes background reception and returns so `isReady()` becomes `true` consistently across all technologies (flag blocking loops inside `doStart()` as `CRITICAL` or `WARNING`).
- **`flush()` semantics:** `flush(timeout)` drains pending buffers without permanently tearing down the channel/stream or throwing unexpected `UnsupportedOperationException` on one stack while acting as a no-op on the other.
- **`close()` & resource cleanup:** All strategies implement `AutoCloseable` (Java) and context manager `__enter__`/`__exit__` (Python), release underlying sockets/producers/participants cleanly, and avoid self-join deadlocks on receiver threads.
- **Thread-safety:** Sequence counter (`seqCounter` / `_seq_counter`), `ready` flag visibility, and `onMessage` callback invocation safety.
- **Startup & error handling:** Consistent startup retry behavior (e.g., fail-fast vs infinite retry loops) and consistent handling of missing/null `extraParams`.

---

## 2. Java ↔ Python Interoperability & Wire Format

- **20-byte binary `MessageEnvelope` (`!QQI`):** Every technology wraps and unwraps `uint64 seq_id` + `uint64 timestamp_ns` + `uint32 priority` + raw `payload` in big-endian order, with consistent bounds validation (`len >= 20`).
- **Shared schemas:**
  - gRPC uses `src/proto/test.proto` consistently in both stacks.
  - CycloneDDS uses `src/idl/test.idl` consistently in both stacks.
- **Routing & addressing conventions:**
  - Check naming patterns for `UNICAST`, `MULTICAST`, `BROADCAST`, and `PUBSUB` between Java and Python (e.g., `unicastName` vs `targetId`, `multicast.<group>`, `broadcast`, `topic.<topic>`).
  - Check whether routing heuristics (e.g., distinguishing unicast vs pubsub by presence of `"."`) can misroute valid topic names.
- **`extraParams` keys:** Same key names, types, and default values in Java and Python for each technology (and between sender and receiver of the same technology).

---

## 3. Features, Capabilities & Topologies

- **Declared vs actual `capabilities`:**
  - Every `Capability` returned by `getCapabilities()` / `capabilities` must actually be implemented and wired to `EndpointConfig`.
  - Every implemented topology or QoS feature should be accurately declared in both Java and Python (flag mismatches between Java and Python capability sets).
- **Topology coverage:** `UNICAST`, `MULTICAST`, `BROADCAST`, `PUBSUB` behavior, including whether receivers auto-subscribe to `BROADCAST` consistently or document why not.
- **TTL (`defaultTtlMs`):** If `QOS_TTL` is declared, verify `defaultTtlMs` is actually applied on send/topic (not hardcoded or ignored) and uses matching units (ms vs seconds).
- **Priority:** If `QOS_PRIORITY` is declared, verify priority is forwarded to the transport/broker AND that receiver queues/subscriptions are configured to honor it (e.g., `x-max-priority` in RabbitMQ).

---

## 4. Performance / QoS & Security Fairness

Compare settings that can silently skew latency, throughput, CPU/memory, or reliability benchmarks:

- **`TransmissionMode` (`UNARY` vs `STREAM`):** Verify whether `config.mode` is respected symmetrically across Java and Python (e.g., synchronous per-message flush vs pipelined/streaming sends).
- **`Reliability` (`NONE`, `AT_MOST_ONE`, `AT_LEAST_ONE`, `YES`):** Verify identical mapping of each enum level across Java and Python (especially `acks`, retries, manual vs auto commit order, DDS `RELIABLE` vs `BEST_EFFORT`).
- **`persistent` (`PERSISTENCE`):** Verify whether `config.persistent` controls message durability AND queue/topic/writer durability consistently (rather than hardcoding durability on one side or ignoring the flag).
- **Implicit library defaults:** Watch closely for hidden Java vs Python client defaults that skew benchmarks:
  - Batching & linger (e.g., Kafka `linger.ms=0` in Java `kafka-clients` vs `linger.ms=5` in Python `librdkafka`).
  - Async pipelining vs serialized blocking publish loops (e.g., RabbitMQ Java async publish vs Python single-thread blocking publish).
  - Server concurrency limits (e.g., gRPC Python `ThreadPoolExecutor(max_workers=10)` vs Java Netty executor).
  - History/buffer/HWM/drain batch sizes (e.g., CycloneDDS `KEEP_LAST`, `take(N)`, `waitForMatch`; ZeroMQ HWM and poll timeout).
- **Message size limits & timeouts:** Compare max payload/frame limits (e.g., 16 MB in gRPC/Redpanda vs 128 KB `RMQ_FRAME_MAX` in RabbitMQ), keepalive intervals, and send/request timeouts across client code and `src/docker/`.
- **Security parity (TLS / mTLS / Auth):**
  - When `useEncryption` is enabled, verify `caPath`, `certPath`, `keyPath`, and `authToken` are handled symmetrically in Java and Python (e.g., no stack silently ignoring cert paths or misusing a path as a password).

---

## 5. Whitelist of `EXPECTED` Differences (Not Bugs)

Classify the following architectural traits as `EXPECTED` when observed—do **not** flag them as `CRITICAL` or `WARNING` unless an implementation breaks parity *within* its own design:

1. **Broker architecture:**
   - **Brokerless / P2P:** Cyclone DDS (direct participant discovery).
   - **External Docker broker:** Redpanda (`src/docker/redpanda/`), RabbitMQ (`src/docker/rabbitMQ/`).
   - **Custom in-repo broker/server:** gRPC (`GRPCServer` / `GRPCServiceImpl`), ZeroMQ (`ZmqBroker`), FastAPI (`FastApiServer`).
2. **Python-only `FastApiServer`:** FastAPI is a Python framework; having the server exclusively in Python (`src/python/src/communications/fastApi/FastApiServer.py`) while Java implements only `FastApiSender` and `FastApiReceiver` (via OkHttp) is intentional.
3. **No native `UNICAST` in Redpanda/Kafka:** Kafka's log/topic model does not provide native point-to-point unicast; throwing unsupported for `UNICAST` in Redpanda is expected (as long as Java and Python behave identically).
4. **Protocol-native encryption mechanisms:**
   - TLS / mTLS over TCP/HTTP2/AMQP for gRPC, FastAPI, RabbitMQ, and Redpanda.
   - CurveZMQ (Z85 keypairs) for ZeroMQ.
   - DDS Security plugins (`dds_security_auth` / `dds_security_crypto` / `dds_security_ac`) for Cyclone DDS.
