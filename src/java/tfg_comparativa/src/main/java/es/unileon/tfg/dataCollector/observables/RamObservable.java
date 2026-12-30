package es.unileon.tfg.dataCollector.observables;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import oshi.SystemInfo;
import oshi.hardware.GlobalMemory;

/**
 * Periodically measures host/container RAM utilization using OSHI, emitting
 * {@code usage_pct}, {@code used_bytes}, {@code total_bytes}, and
 * {@code available_bytes} in InfluxDB Line Protocol format.
 */
public class RamObservable extends AbstractPeriodicObservable {
    public static final String DEFAULT_TYPE = "ram";
    public static final String DEFAULT_MEASUREMENT = "ram";
    public static final long DEFAULT_INTERVAL_MILLIS = 1000L;

    @FunctionalInterface
    public interface RamSnapshotProvider {
        RamSnapshot read();
    }

    public record RamSnapshot(Double usagePct, Long usedBytes, Long totalBytes, Long availableBytes) {
    }

    private final RamSnapshotProvider snapshotProvider;

    public RamObservable(String equipment) {
        this(equipment, DEFAULT_MEASUREMENT, DEFAULT_INTERVAL_MILLIS, Map.of());
    }

    public RamObservable(String equipment, String measurement, long intervalMillis) {
        this(equipment, measurement, intervalMillis, Map.of());
    }

    public RamObservable(
            String equipment,
            String measurement,
            long intervalMillis,
            Map<String, String> extraTags) {
        this(equipment, DEFAULT_TYPE, measurement, extraTags, intervalMillis,
                createOshiProvider(new SystemInfo().getHardware().getMemory()));
    }

    public RamObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags,
            long intervalMillis,
            RamSnapshotProvider snapshotProvider) {
        super(equipment, type, measurement, extraTags, intervalMillis);
        this.snapshotProvider = Objects.requireNonNull(snapshotProvider, "snapshotProvider");
    }

    private static RamSnapshotProvider createOshiProvider(GlobalMemory memory) {
        return () -> {
            long total = memory.getTotal();
            long available = memory.getAvailable();
            if (total <= 0) {
                return new RamSnapshot(null, null, null, null);
            }
            long used = Math.max(0L, total - available);
            double usagePct = (used * 100.0) / total;
            return new RamSnapshot(usagePct, used, total, available);
        };
    }

    @Override
    protected void sample() {
        RamSnapshot snapshot = snapshotProvider.read();
        if (snapshot == null) {
            return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("usage_pct", snapshot.usagePct());
        fields.put("used_bytes", snapshot.usedBytes());
        fields.put("total_bytes", snapshot.totalBytes());
        fields.put("available_bytes", snapshot.availableBytes());
        String record = formatLineProtocol(Map.of(), fields);
        notifyObservers(record);
    }
}
