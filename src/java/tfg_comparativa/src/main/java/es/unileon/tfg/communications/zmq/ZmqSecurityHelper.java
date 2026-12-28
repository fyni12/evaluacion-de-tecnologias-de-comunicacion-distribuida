package es.unileon.tfg.communications.zmq;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import org.zeromq.ZMQ.Socket;

/**
 * Configures CurveZMQ encryption and ZAP (RFC 27) domain enforcement for ZeroMQ sockets.
 */
public final class ZmqSecurityHelper {

    public static final String EXTRA_SERVER_SECRET_KEY = "curveServerSecretKey";
    public static final String EXTRA_SERVER_PUBLIC_KEY = "curveServerPublicKey";
    public static final String EXTRA_CLIENT_PUBLIC_KEY = "curveClientPublicKey";
    public static final String EXTRA_CLIENT_SECRET_KEY = "curveClientSecretKey";
    public static final String EXTRA_CLIENT_KEYS_DIR = "curveClientKeysDir";
    public static final String ZAP_DOMAIN = "global";

    private static final int Z85_KEY_LENGTH = 40;

    private ZmqSecurityHelper() {
    }

    /**
     * Configures CurveZMQ server encryption and ZAP domain on bound broker sockets.
     */
    public static void configureBindSocket(Socket socket, EndpointConfig config) {
        if (config == null || !config.isUseEncryption()) {
            return;
        }
        String secretKey = requireZ85Key(config.getExtraParams(), EXTRA_SERVER_SECRET_KEY);

        socket.setZAPDomain(ZAP_DOMAIN);
        socket.setCurveServer(true);
        socket.setCurveSecretKey(secretKey.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Configures CurveZMQ client encryption with persistent client identity keys on connect sockets.
     */
    public static void configureConnectSocket(Socket socket, EndpointConfig config) {
        if (config == null || !config.isUseEncryption()) {
            return;
        }
        Map<String, Object> extra = config.getExtraParams();
        String serverPublicKey = requireZ85Key(extra, EXTRA_SERVER_PUBLIC_KEY);
        String clientPublicKey = requireZ85Key(extra, EXTRA_CLIENT_PUBLIC_KEY);
        String clientSecretKey = requireZ85Key(extra, EXTRA_CLIENT_SECRET_KEY);

        socket.setCurveServerKey(serverPublicKey.getBytes(StandardCharsets.UTF_8));
        socket.setCurvePublicKey(clientPublicKey.getBytes(StandardCharsets.UTF_8));
        socket.setCurveSecretKey(clientSecretKey.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Validates and returns the directory containing authorized CurveZMQ client public key certificates.
     */
    public static String requireClientKeysDir(EndpointConfig config) {
        Map<String, Object> extra = config != null ? config.getExtraParams() : null;
        Object raw = extra != null ? extra.get(EXTRA_CLIENT_KEYS_DIR) : null;
        String dir = raw != null ? raw.toString().trim() : "";
        if (dir.isEmpty()) {
            throw new IllegalArgumentException(
                    EXTRA_CLIENT_KEYS_DIR + " is required for ZeroMQ ZAP client authentication when useEncryption=true");
        }
        Path path = Path.of(dir);
        if (!Files.isDirectory(path)) {
            throw new IllegalArgumentException(
                    EXTRA_CLIENT_KEYS_DIR + " does not exist or is not a directory: " + dir);
        }
        return dir;
    }

    private static String requireZ85Key(Map<String, Object> extra, String paramName) {
        Object raw = extra != null ? extra.get(paramName) : null;
        String key = raw != null ? raw.toString().trim() : "";
        if (key.length() != Z85_KEY_LENGTH) {
            throw new IllegalArgumentException(
                    paramName + " must be a 40-character Z85 CurveZMQ key when useEncryption=true");
        }
        return key;
    }
}