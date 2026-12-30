package es.unileon.tfg.dataCollector.observables;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Base class for observables that sample metrics periodically on a dedicated
 * daemon {@link ScheduledExecutorService}. Call {@link #start()} to begin
 * scheduling and {@link #close()} to stop it cleanly.
 */
public abstract class AbstractPeriodicObservable extends AbstractObservable implements AutoCloseable {
    private static final Logger logger = LogManager.getLogger(AbstractPeriodicObservable.class);

    private final long intervalMillis;
    private ScheduledExecutorService scheduler;
    private boolean started;
    private boolean closed;

    protected AbstractPeriodicObservable(
            String equipment,
            String type,
            String measurement,
            Map<String, String> extraTags,
            long intervalMillis) {
        super(equipment, type, measurement, extraTags);
        if (intervalMillis <= 0) {
            throw new IllegalArgumentException("intervalMillis must be positive");
        }
        this.intervalMillis = intervalMillis;
    }

    public long getIntervalMillis() {
        return intervalMillis;
    }

    /**
     * Starts periodic sampling. Calling this more than once while active is a no-op.
     */
    public synchronized void start() {
        if (closed) {
            throw new IllegalStateException(getClass().getSimpleName() + " is already closed");
        }
        if (started) {
            return;
        }
        String threadName = "observable-" + getType() + "-" + getEquipment();
        scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, threadName);
            thread.setDaemon(true);
            return thread;
        });
        started = true;
        scheduler.scheduleAtFixedRate(this::safeSample, 0, intervalMillis, TimeUnit.MILLISECONDS);
        logger.debug("Started {} with interval {} ms", threadName, intervalMillis);
    }

    private void safeSample() {
        try {
            sample();
        } catch (Exception ex) {
            logger.error("Sampling failed for {} (equipment='{}', measurement='{}')",
                    getType(), getEquipment(), getMeasurement(), ex);
        }
    }

    /**
     * Collects a single measurement snapshot and notifies observers.
     */
    protected abstract void sample();

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (scheduler != null) {
            scheduler.shutdownNow();
            try {
                if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                    logger.warn("Scheduler for observable '{}' did not terminate within 2s", getType());
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            scheduler = null;
        }
    }
}
