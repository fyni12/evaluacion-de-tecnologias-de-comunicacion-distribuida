package es.unileon.tfg.communications.strategies.dataObject;

import java.util.HashMap;
import java.util.Map;

import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.TransmissionMode;

public class EndpointConfig {
    private String host;
    private int port;
    private TransmissionMode mode = TransmissionMode.STREAM;

    private boolean useEncryption = false;
    private String certPath;
    private String keyPath;
    private String caPath;
    private String authToken;

    private Reliability reliable = Reliability.NONE;
    private boolean persistent = false;
    private Integer defaultTtlMs;
    private Map<String, Object> extraParams = new HashMap<>();

    public EndpointConfig() {}

    public EndpointConfig(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public TransmissionMode getMode() { return mode; }
    public void setMode(TransmissionMode mode) { this.mode = mode; }
    public boolean isUseEncryption() { return useEncryption; }
    public void setUseEncryption(boolean useEncryption) { this.useEncryption = useEncryption; }
    public String getCertPath() { return certPath; }
    public void setCertPath(String certPath) { this.certPath = certPath; }
    public String getKeyPath() { return keyPath; }
    public void setKeyPath(String keyPath) { this.keyPath = keyPath; }
    public String getCaPath() { return caPath; }
    public void setCaPath(String caPath) { this.caPath = caPath; }
    public String getAuthToken() { return authToken; }
    public void setAuthToken(String authToken) { this.authToken = authToken; }
    public Reliability getReliability() { return reliable; }
    public void setReliablability(Reliability reliable) { this.reliable = reliable; }
    public boolean isPersistent() { return persistent; }
    public void setPersistent(boolean persistent) { this.persistent = persistent; }
    public Integer getDefaultTtlMs() { return defaultTtlMs; }
    public void setDefaultTtlMs(Integer defaultTtlMs) { this.defaultTtlMs = defaultTtlMs; }
    public Map<String, Object> getExtraParams() { return extraParams; }
    public void setExtraParams(Map<String, Object> extraParams) { this.extraParams = extraParams; }
}