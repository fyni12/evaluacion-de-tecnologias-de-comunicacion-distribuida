package es.unileon.tfg.dataCollector.observables;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import oshi.SystemInfo;
import oshi.hardware.NetworkIF;

/**
 * Periodically measures network throughput (bps) and percentage utilization
 * for a selected network interface using OSHI. If link speed cannot be
 * determined ({@code speedBps <= 0}), percentage fields are omitted so
 * InfluxDB stores them as NULL.
 */
public class NetworkObservable extends AbstractPeriodicObservable {
    private static final Logger logger = LogManager.getLogger(NetworkObservable.class);

    public static final String DEFAULT_TYPE = "network";
    public static final String DEFAULT_MEASUREMENT = "network";
    public static final long DEFAULT_INTERVAL_MILLIS = 1000L;

    @FunctionalInterface
    public interface NetworkSnapshotProvider {
        NetworkCounters read();
    }

    public record NetworkCounters(
            String interfaceName,
            long bytesRecv,
            long bytesSent,
            long speedBps,
            long timestampNanos) {
    }

    private final NetworkSnapshotProvider countersProvider;
    private NetworkCounters previousCounters;

    public NetworkObservable(String equipment) {
        this(equipment, DEFAULT_MEASUREMENT, DEFAULT_INTERVAL_MILLIS, null, Map.of());
    }

    public NetworkObservable(String equipment, String interfaceName, long intervalMillis) {
        this(equipment, DEFAULT_MEASUREMENT, intervalMillis, interfaceName, Map.of());
    }

    public NetworkObservable(
            String equipment,
            String measurement,
            long intervalMillis,
            String interfaceName,
            Map<String, String> extraTags) {
        this(equipment, DEFAULT_TYPE, measurement, extraTags, intervalMillis,
                createOshiProvider(new SystemInfo().getHardware().getNetworkIFs(true), interfaceName));
    }

    public NetworkObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags,
            long intervalMillis,
            NetworkSnapshotProvider countersProvider) {
        super(equipment, type, measurement, extraTags, intervalMillis);
        this.countersProvider = Objects.requireNonNull(countersProvider, "countersProvider");
    }

    private static NetworkSnapshotProvider createOshiProvider(List<NetworkIF> interfaces, String interfaceName) {
        NetworkIF selected = selectInterface(interfaces, interfaceName);
        if (selected == null) {
            logger.warn("No suitable network interface found for name='{}'", interfaceName);
            return () -> null;
        }
        return () -> {
            if (!selected.updateAttributes()) {
                return null;
            }
            return new NetworkCounters(
                    selected.getName(),
                    selected.getBytesRecv(),
                    selected.getBytesSent(),
                    selected.getSpeed(),
                    System.nanoTime());
        };
    }

    static NetworkIF selectInterface(List<NetworkIF> interfaces, String interfaceName) {
        if (interfaces == null || interfaces.isEmpty()) {
            return null;
        }
        if (interfaceName != null && !interfaceName.isBlank()) {
            for (NetworkIF netIf : interfaces) {
                if (interfaceName.equals(netIf.getName())) {
                    return netIf;
                }
            }
            return null;
        }
        for (NetworkIF netIf : interfaces) {
            boolean loopback = netIf.queryNetworkInterface() != null && safeIsLoopback(netIf);
            if (!loopback && netIf.getIfOperStatus() == NetworkIF.IfOperStatus.UP) {
                return netIf;
            }
        }
        for (NetworkIF netIf : interfaces) {
            if (!safeIsLoopback(netIf)) {
                return netIf;
            }
        }
        return interfaces.get(0);
    }

    private static boolean safeIsLoopback(NetworkIF netIf) {
        try {
            return netIf.queryNetworkInterface() != null && netIf.queryNetworkInterface().isLoopback();
        } catch (Exception ex) {
            return false;
        }
    }

    @Override
    protected void sample() {
        NetworkCounters current = countersProvider.read();
        if (current == null) {
            return;
        }

        if (previousCounters == null
                || current.timestampNanos() <= previousCounters.timestampNanos()
                || current.bytesRecv() < previousCounters.bytesRecv()
                || current.bytesSent() < previousCounters.bytesSent()) {
            previousCounters = current;
            return;
        }

        double elapsedSeconds = (current.timestampNanos() - previousCounters.timestampNanos()) / 1_000_000_000.0;
        double rxBps = ((current.bytesRecv() - previousCounters.bytesRecv()) * 8.0) / elapsedSeconds;
        double txBps = ((current.bytesSent() - previousCounters.bytesSent()) * 8.0) / elapsedSeconds;
        previousCounters = current;

        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("rx_bps", rxBps);
        fields.put("tx_bps", txBps);

        if (current.speedBps() > 0) {
            double speed = current.speedBps();
            fields.put("rx_pct", (rxBps * 100.0) / speed);
            fields.put("tx_pct", (txBps * 100.0) / speed);
            fields.put("total_pct", ((rxBps + txBps) * 100.0) / speed);
        } else {
            fields.put("rx_pct", null);
            fields.put("tx_pct", null);
            fields.put("total_pct", null);
        }

        Map<String, String> additionalTags = (current.interfaceName() != null && !current.interfaceName().isBlank())
                ? Map.of("interface", current.interfaceName())
                : Map.of();

        String record = formatLineProtocol(additionalTags, fields);
        notifyObservers(record);
    }
}
