package es.unileon.tfg.communications.zmq;

import java.nio.charset.StandardCharsets;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import org.zeromq.ZMQ;
import org.zeromq.ZMQ.Curve.KeyPair;
import org.zeromq.ZMQ.Socket;

public final class ZmqSecurityHelper {

    // Par de claves Z85 (40 caracteres) por defecto para pruebas/benchmarks si no se pasan por config
    public static final String DEFAULT_SERVER_PUBLIC_KEY = "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID";
    public static final String DEFAULT_SERVER_SECRET_KEY = "D:)Q[IlAW!ahhC2ac:9*A}h:p?([4%wOTJ%JR%cs";

    private ZmqSecurityHelper() {
    }

    /**
     * Configura cifrado CurveZMQ en sockets que hacen BIND (ZmqRouter).
     */
    public static void configureBindSocket(Socket socket, EndpointConfig config) {
        if (config == null || !config.isUseEncryption()) {
            return;
        }
        String secretKey = (String) config.getExtraParams()
                .getOrDefault("curveServerSecretKey", DEFAULT_SERVER_SECRET_KEY);

        socket.setCurveServer(true);
        socket.setCurveSecretKey(secretKey.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Configura cifrado CurveZMQ en sockets que hacen CONNECT (ZmqClient y Receiver).
     */
    public static void configureConnectSocket(Socket socket, EndpointConfig config) {
        if (config == null || !config.isUseEncryption()) {
            return;
        }
        String serverPublicKey = (String) config.getExtraParams()
                .getOrDefault("curveServerPublicKey", DEFAULT_SERVER_PUBLIC_KEY);

        // Cada cliente genera su propio par de claves efímero en formato Z85
        KeyPair clientKeys = ZMQ.Curve.generateKeyPair();
        socket.setCurveServerKey(serverPublicKey.getBytes(StandardCharsets.UTF_8));
        socket.setCurvePublicKey(clientKeys.publicKey.getBytes(StandardCharsets.UTF_8));
        socket.setCurveSecretKey(clientKeys.secretKey.getBytes(StandardCharsets.UTF_8));
    }
}