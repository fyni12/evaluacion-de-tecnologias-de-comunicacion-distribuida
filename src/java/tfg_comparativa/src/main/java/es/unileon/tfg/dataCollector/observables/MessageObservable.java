package es.unileon.tfg.dataCollector.observables;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;

/**
 * Event-driven observable that emits an InfluxDB Line Protocol record whenever
 * a message is sent or received.
 */
public class MessageObservable extends AbstractObservable {
    public static final String DEFAULT_TYPE = "messages";
    public static final String DEFAULT_MEASUREMENT = "messages";
    public static final String DIRECTION_SENT = "sent";
    public static final String DIRECTION_RECEIVED = "received";

    public MessageObservable(String equipment) {
        this(equipment, DEFAULT_MEASUREMENT, Map.of());
    }

    public MessageObservable(String equipment, String measurement) {
        this(equipment, measurement, Map.of());
    }

    public MessageObservable(String equipment, String measurement, Map<String, String> extraTags) {
        super(equipment, DEFAULT_TYPE, measurement, extraTags);
    }

    public MessageObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags) {
        super(equipment, type, measurement, extraTags);
    }

    public void recordSent(MessageEnvelope envelope) {
        Objects.requireNonNull(envelope, "envelope");
        long payloadBytes = envelope.payload() != null ? envelope.payload().length : 0L;
        recordSent(envelope.seqId(), payloadBytes, envelope.timestampNs(), envelope.priority());
    }

    public void recordSent(long seqId, long payloadBytes, long sentTimestampNs, int priority) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("seq_id", seqId);
        fields.put("payload_bytes", payloadBytes);
        fields.put("sent_timestamp_ns", sentTimestampNs);
        fields.put("priority", priority);

        String record = formatLineProtocol(Map.of("direction", DIRECTION_SENT), fields);
        notifyObservers(record);
    }

    public void recordReceived(MessageEnvelope envelope) {
        recordReceived(envelope, currentEpochNanos());
    }

    public void recordReceived(MessageEnvelope envelope, long receivedTimestampNs) {
        Objects.requireNonNull(envelope, "envelope");
        long payloadBytes = envelope.payload() != null ? envelope.payload().length : 0L;
        recordReceived(envelope.seqId(), payloadBytes, envelope.timestampNs(), envelope.priority(), receivedTimestampNs);
    }

    public void recordReceived(
            long seqId,
            long payloadBytes,
            long sentTimestampNs,
            int priority,
            long receivedTimestampNs) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("seq_id", seqId);
        fields.put("payload_bytes", payloadBytes);
        fields.put("sent_timestamp_ns", sentTimestampNs);
        fields.put("priority", priority);
        if (sentTimestampNs > 0 && receivedTimestampNs >= sentTimestampNs) {
            fields.put("latency_ns", receivedTimestampNs - sentTimestampNs);
        } else {
            fields.put("latency_ns", null);
        }

        String record = formatLineProtocol(Map.of("direction", DIRECTION_RECEIVED), fields, receivedTimestampNs);
        notifyObservers(record);
    }
}
