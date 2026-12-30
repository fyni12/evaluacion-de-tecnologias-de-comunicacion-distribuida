package es.unileon.tfg.dataCollector.observables;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.dataCollector.Observer;

/**
 * Base {@link Observable} providing thread-safe observer management, common
 * metadata ({@code equipment}, {@code type}, {@code measurement}, optional
 * extra tags), and InfluxDB Line Protocol formatting with nanosecond timestamps.
 */
public abstract class AbstractObservable implements Observable {
    private static final Logger logger = LogManager.getLogger(AbstractObservable.class);

    private final String equipment;
    private final String type;
    private final String measurement;
    private final Map<String, String> extraTags;
    private final List<Observer> observers = new CopyOnWriteArrayList<>();

    protected AbstractObservable(String equipment, String type, String measurement) {
        this(equipment, type, measurement, Map.of());
    }

    protected AbstractObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags) {
        this.equipment = requireNonBlank(equipment, "equipment");
        this.type = requireNonBlank(type, "type");
        this.measurement = requireNonBlank(measurement, "measurement");
        if (extraTags == null || extraTags.isEmpty()) {
            this.extraTags = Map.of();
        } else {
            Map<String, String> copy = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : extraTags.entrySet()) {
                String key = requireNonBlank(entry.getKey(), "extraTags key");
                String value = requireNonBlank(entry.getValue(), "extraTags value for " + key);
                copy.put(key, value);
            }
            this.extraTags = Collections.unmodifiableMap(copy);
        }
    }

    public String getEquipment() {
        return equipment;
    }

    public String getType() {
        return type;
    }

    public String getMeasurement() {
        return measurement;
    }

    public Map<String, String> getExtraTags() {
        return extraTags;
    }

    @Override
    public void addObserver(Observer observer) {
        Objects.requireNonNull(observer, "observer");
        observers.add(observer);
    }

    @Override
    public void removeObserver(Observer observer) {
        if (observer != null) {
            observers.remove(observer);
        }
    }

    protected void notifyObservers(String record) {
        if (record == null || record.isBlank()) {
            return;
        }
        for (Observer observer : observers) {
            try {
                observer.onChange(record);
            } catch (Exception ex) {
                logger.error("Failed to notify observer {} for measurement '{}' (type='{}', equipment='{}')",
                        observer.getClass().getSimpleName(), measurement, type, equipment, ex);
            }
        }
    }

    /**
     * Formats a single InfluxDB Line Protocol record using the current instant
     * in epoch nanoseconds. Fields with {@code null} values or non-finite
     * floating-point numbers are omitted so InfluxDB stores them as NULL.
     *
     * @param additionalTags optional per-event tags merged after common tags
     * @param fields         ordered map of field names to typed values
     *                       ({@link Integer}, {@link Long}, {@link Float},
     *                       {@link Double}, {@link Boolean}, or {@link String})
     * @return formatted record, or {@code null} if no valid fields remain
     */
    protected String formatLineProtocol(Map<String, String> additionalTags, Map<String, Object> fields) {
        return formatLineProtocol(additionalTags, fields, currentEpochNanos());
    }

    /**
     * Formats a single InfluxDB Line Protocol record with an explicit epoch
     * nanosecond timestamp.
     */
    protected String formatLineProtocol(
            Map<String, String> additionalTags,
            Map<String, Object> fields,
            long timestampNanos) {
        if (fields == null || fields.isEmpty()) {
            return null;
        }

        StringBuilder fieldSet = new StringBuilder();
        for (Map.Entry<String, Object> entry : fields.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            if (key == null || key.isBlank() || value == null) {
                continue;
            }
            String formattedValue = formatFieldValue(value);
            if (formattedValue == null) {
                continue;
            }
            if (fieldSet.length() > 0) {
                fieldSet.append(',');
            }
            fieldSet.append(escapeTagOrFieldKey(key)).append('=').append(formattedValue);
        }

        if (fieldSet.length() == 0) {
            return null;
        }

        StringBuilder line = new StringBuilder();
        line.append(escapeMeasurement(measurement));

        Map<String, String> tags = new LinkedHashMap<>();
        tags.put("equipment", equipment);
        tags.put("type", type);
        tags.putAll(extraTags);
        if (additionalTags != null) {
            for (Map.Entry<String, String> entry : additionalTags.entrySet()) {
                if (entry.getKey() != null && !entry.getKey().isBlank()
                        && entry.getValue() != null && !entry.getValue().isBlank()) {
                    tags.put(entry.getKey(), entry.getValue());
                }
            }
        }

        for (Map.Entry<String, String> entry : tags.entrySet()) {
            line.append(',')
                    .append(escapeTagOrFieldKey(entry.getKey()))
                    .append('=')
                    .append(escapeTagValue(entry.getValue()));
        }

        line.append(' ').append(fieldSet).append(' ').append(timestampNanos);
        return line.toString();
    }

    protected static long currentEpochNanos() {
        Instant now = Instant.now();
        return Math.addExact(Math.multiplyExact(now.getEpochSecond(), 1_000_000_000L), now.getNano());
    }

    protected static String requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be null or blank");
        }
        return value;
    }

    static String formatFieldValue(Object value) {
        if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte) {
            return value + "i";
        }
        if (value instanceof Double d) {
            if (!Double.isFinite(d)) {
                return null;
            }
            return Double.toString(d);
        }
        if (value instanceof Float f) {
            if (!Float.isFinite(f)) {
                return null;
            }
            return Float.toString(f);
        }
        if (value instanceof Boolean b) {
            return b ? "true" : "false";
        }
        if (value instanceof String s) {
            return "\"" + escapeFieldString(s) + "\"";
        }
        return "\"" + escapeFieldString(value.toString()) + "\"";
    }

    static String escapeMeasurement(String value) {
        return value.replace("\\", "\\\\")
                .replace(",", "\\,")
                .replace(" ", "\\ ")
                .replace("\n", "")
                .replace("\r", "");
    }

    static String escapeTagOrFieldKey(String value) {
        return value.replace("\\", "\\\\")
                .replace(",", "\\,")
                .replace("=", "\\=")
                .replace(" ", "\\ ")
                .replace("\n", "")
                .replace("\r", "");
    }

    static String escapeTagValue(String value) {
        return escapeTagOrFieldKey(value);
    }

    static String escapeFieldString(String value) {
        return value.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", " ")
                .replace("\r", " ");
    }
}
