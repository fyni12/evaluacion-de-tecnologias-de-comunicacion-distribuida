package es.unileon.tfg.helpers;

import java.util.HashMap;
import java.util.Map;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.enums.Reliability;

/** Fluent builder for {@link EndpointConfig}. */
public class EndpointConfigBuilder {
    private String host = "localhost";
    private int port;
    private Reliability reliability = Reliability.NONE;
    private boolean persistent;
    private Integer ttlMs;
    private boolean encryption;
    private String certPath;
    private String keyPath;
    private String caPath;
    private String authToken;
    private final Map<String, Object> extraParams = new HashMap<>();

    public EndpointConfigBuilder host(String host) {
        this.host = host;
        return this;
    }

    public EndpointConfigBuilder port(int port) {
        this.port = port;
        return this;
    }

    public EndpointConfigBuilder reliability(Reliability reliability) {
        this.reliability = reliability;
        return this;
    }

    public EndpointConfigBuilder persistent(boolean persistent) {
        this.persistent = persistent;
        return this;
    }

    public EndpointConfigBuilder ttlMs(Integer ttlMs) {
        this.ttlMs = ttlMs;
        return this;
    }

    /** Enables encryption; the credentials are ignored unless this is called. */
    public EndpointConfigBuilder security(String certPath, String keyPath, String caPath, String authToken) {
        this.encryption = true;
        this.certPath = certPath;
        this.keyPath = keyPath;
        this.caPath = caPath;
        this.authToken = authToken;
        return this;
    }

    /** Name of the unicast receiver, under the keys read by the strategies. */
    public EndpointConfigBuilder unicastName(String name) {
        extraParams.put("unicastName", name);
        extraParams.put("targetId", name); // ZeroMQ
        return this;
    }

    /** Adds the entries of a flat JSON object. Values are kept as strings, which every strategy accepts. */
    public EndpointConfigBuilder extraParamsJson(String json) {
        JsonObject object = JsonParser.parseString(json).getAsJsonObject();
        object.entrySet().forEach(entry -> extraParams.put(entry.getKey(), entry.getValue().getAsString()));
        return this;
    }

    public EndpointConfig build() {
        EndpointConfig config = new EndpointConfig(host, port);
        config.setReliability(reliability);
        config.setPersistent(persistent);
        config.setDefaultTtlMs(ttlMs);
        config.setUseEncryption(encryption);
        config.setCertPath(certPath);
        config.setKeyPath(keyPath);
        config.setCaPath(caPath);
        config.setAuthToken(authToken);
        config.setExtraParams(new HashMap<>(extraParams));
        return config;
    }
}
