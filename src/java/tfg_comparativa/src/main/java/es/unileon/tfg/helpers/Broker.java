package es.unileon.tfg.helpers;

/** Common lifecycle of the brokers implemented in this project. */
public interface Broker extends AutoCloseable {
    void start() throws Exception;
    void close() throws Exception;
}
