package es.unileon.tfg.dataCollector.observables;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Event-driven observable that emits an InfluxDB Line Protocol record
 * capturing a start timestamp in epoch nanoseconds.
 */
public class StartTimeObservable extends AbstractObservable {
    public static final String DEFAULT_TYPE = "start_time";
    public static final String DEFAULT_MEASUREMENT = "start_time";

    public StartTimeObservable(String equipment) {
        this(equipment, DEFAULT_MEASUREMENT, Map.of());
    }

    public StartTimeObservable(String equipment, String measurement) {
        this(equipment, measurement, Map.of());
    }

    public StartTimeObservable(String equipment, String measurement, Map<String, String> extraTags) {
        super(equipment, DEFAULT_TYPE, measurement, extraTags);
    }

    public StartTimeObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags) {
        super(equipment, type, measurement, extraTags);
    }

    public void recordStart() {
        recordStart(currentEpochNanos(), null);
    }

    public void recordStart(long startTimeNs) {
        recordStart(startTimeNs, null);
    }

    public void recordStart(Map<String, String> additionalTags) {
        recordStart(currentEpochNanos(), additionalTags);
    }

    public void recordStart(long startTimeNs, Map<String, String> additionalTags) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("start_time_ns", startTimeNs);

        String record = formatLineProtocol(additionalTags, fields, startTimeNs);
        notifyObservers(record);
    }

    public void recordStartTimeMs(double startTimeMs) {
        recordStartTimeMs(startTimeMs, null);
    }

    public void recordStartTimeMs(double startTimeMs, Map<String, String> additionalTags) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("start_time_ms", startTimeMs);

        String record = formatLineProtocol(additionalTags, fields);
        notifyObservers(record);
    }
}
