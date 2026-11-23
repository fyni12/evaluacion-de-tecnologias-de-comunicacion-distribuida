package es.unileon.tfg.communications.grpc;

import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.google.protobuf.ByteString;

import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

public class GRPCServiceImpl extends GrpcTestServiceGrpc.GrpcTestServiceImplBase {

    private static final Logger LOGGER = LogManager.getLogger(GRPCServiceImpl.class.getName());
    private static final String BROADCAST_TARGET = "ALL";

    private final Consumer<MessageEnvelope> onMessage;
    private final ConcurrentHashMap<String, StreamObserver<VarPackage>> forwardHashMap;

    public GRPCServiceImpl(Consumer<MessageEnvelope> onMessage) {
        this.onMessage = onMessage;
        this.forwardHashMap = new ConcurrentHashMap<>();
    }

    @Override
    public void unidirectionalRPC(VarPackage request, StreamObserver<EmptyMsg> responseObserver) {
        try {
            MessageEnvelope envelope = MessageEnvelope.unpack(request.getData().toByteArray());
            onMessage.accept(envelope);

            responseObserver.onNext(EmptyMsg.getDefaultInstance());
            responseObserver.onCompleted();
        } catch (Exception e) {
            LOGGER.error("Error procesando unidirectionalRPC", e);
            responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
        }
    }

    @Override
    public StreamObserver<VarPackage> clientStreamingRPC(StreamObserver<VarPackage> responseObserver) {
        return new StreamObserver<>() {
            private long receivedCount = 0;

            @Override
            public void onNext(VarPackage request) {
                try {
                    MessageEnvelope envelope = MessageEnvelope.unpack(request.getData().toByteArray());
                    onMessage.accept(envelope);
                    receivedCount++;
                } catch (Exception e) {
                    LOGGER.error("Error procesando mensaje en clientStreamingRPC", e);
                    responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
                }
            }

            @Override
            public void onError(Throwable t) {
                LOGGER.error("Error recibido en stream de cliente: " + t.getMessage(), t);
            }

            @Override
            public void onCompleted() {
                VarPackage ack = VarPackage.newBuilder()
                        .setData(ByteString.copyFromUtf8("ACK:" + receivedCount))
                        .build();
                responseObserver.onNext(ack);
                responseObserver.onCompleted();
            }
        };
    }

    @Override
    public void subscribe(Test.Suscription request, StreamObserver<Test.VarPackage> responseObserver) {
        String host = request.getId();
        this.forwardHashMap.put(host, responseObserver);
        LOGGER.info("Cliente suscrito: " + host);
    }

    private void safeSend(String receiverId, StreamObserver<VarPackage> observer, VarPackage payload) {
        if (observer == null) {
            return;
        }
        try {
            synchronized (observer) {
                observer.onNext(payload);
            }
        } catch (Exception e) {
            LOGGER.warn("No se pudo enviar mensaje a " + receiverId + " (cliente desconectado). Eliminando entrada.");
            forwardHashMap.remove(receiverId, observer);
        }
    }

    private void dispatchMessage(String target, VarPackage payload) {
        if (BROADCAST_TARGET.equals(target)) {
            forwardHashMap.forEach((id, observer) -> safeSend(id, observer, payload));
            return;
        }

        // Búsqueda directa O(1) para unicast
        StreamObserver<VarPackage> exactObserver = forwardHashMap.get(target);
        if (exactObserver != null) {
            safeSend(target, exactObserver, payload);
        } else {
            // Multicast por prefijo de grupo (ej: target="grupoA" envía a "grupoA:nodo1", "grupoA:nodo2")
            String groupPrefix = target + ":";
            forwardHashMap.forEach((id, observer) -> {
                if (id.startsWith(groupPrefix)) {
                    safeSend(id, observer, payload);
                }
            });
        }
    }

    @Override
    public StreamObserver<VarPackageEnvelope> forwardMessage(StreamObserver<Test.EmptyMsg> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(VarPackageEnvelope envelope) {
                try {
                    VarPackage payload = envelope.getData();
                    String target = envelope.getReceiverOrGroup();
                    dispatchMessage(target, payload);
                } catch (Exception e) {
                    LOGGER.error("Error reenviando mensaje en forwardMessage", e);
                    responseObserver.onError(Status.INTERNAL.withDescription(e.getMessage()).asRuntimeException());
                }
            }

            @Override
            public void onError(Throwable t) {
                LOGGER.error("Error en stream forwardMessage: " + t.getMessage(), t);
            }

            @Override
            public void onCompleted() {
                responseObserver.onNext(Test.EmptyMsg.getDefaultInstance());
                responseObserver.onCompleted();
            }
        };
    }
}