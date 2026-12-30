package es.unileon.tfg.dataCollector.observables;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import oshi.SystemInfo;
import oshi.hardware.CentralProcessor;

/**
 * Periodically measures host/container CPU utilization percentage and logical
 * core count using OSHI, emitting InfluxDB Line Protocol records.
 */
public class CpuObservable extends AbstractPeriodicObservable {
    public static final String DEFAULT_TYPE = "cpu";
    public static final String DEFAULT_MEASUREMENT = "cpu";
    public static final long DEFAULT_INTERVAL_MILLIS = 1000L;

    @FunctionalInterface
    public interface CpuSnapshotProvider {
        CpuSnapshot read();
    }

    public record CpuSnapshot(Double usagePct, int cores) {
    }

    private final CpuSnapshotProvider snapshotProvider;

    public CpuObservable(String equipment) {
        this(equipment, DEFAULT_MEASUREMENT, DEFAULT_INTERVAL_MILLIS, Map.of());
    }

    public CpuObservable(String equipment, String measurement, long intervalMillis) {
        this(equipment, measurement, intervalMillis, Map.of());
    }

    public CpuObservable(
            String equipment,
            String measurement,
            long intervalMillis,
            Map<String, String> extraTags) {
        this(equipment, DEFAULT_TYPE, measurement, extraTags, intervalMillis,
                createOshiProvider(new SystemInfo().getHardware().getProcessor()));
    }

    public CpuObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags,
            long intervalMillis,
            CpuSnapshotProvider snapshotProvider) {
        super(equipment, type, measurement, extraTags, intervalMillis);
        this.snapshotProvider = Objects.requireNonNull(snapshotProvider, "snapshotProvider");
    }

    private static CpuSnapshotProvider createOshiProvider(CentralProcessor processor) {
        long[][] prevTicksHolder = new long[][] { processor.getSystemCpuLoadTicks() };
        int logicalCores = processor.getLogicalProcessorCount();
        return () -> {
            long[] currentTicks = processor.getSystemCpuLoadTicks();
            double load = processor.getSystemCpuLoadBetweenTicks(prevTicksHolder[0]);
            prevTicksHolder[0] = currentTicks;
            Double usagePct = (Double.isFinite(load) && load >= 0.0) ? load * 100.0 : null;
            return new CpuSnapshot(usagePct, logicalCores);
        };
    }

    @Override
    protected void sample() {
        CpuSnapshot snapshot = snapshotProvider.read();
        if (snapshot == null) {
            return;
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("usage_pct", snapshot.usagePct());
        fields.put("cores", snapshot.cores());
        String record = formatLineProtocol(Map.of(), fields);
        notifyObservers(record);
    }
}
