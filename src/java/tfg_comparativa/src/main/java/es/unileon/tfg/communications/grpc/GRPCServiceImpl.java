package es.unileon.tfg.communications.grpc;

import java.util.HashMap;
import java.util.List;
import java.util.function.Consumer;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.google.protobuf.ByteString;

import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

public class GRPCServiceImpl extends GrpcTestServiceGrpc.GrpcTestServiceImplBase {

    private static final Logger LOGGER = LogManager.getLogger(GRPCServiceImpl.class.getName());
    private final Consumer<MessageEnvelope> onMessage;

    private HashMap<String, StreamObserver<VarPackage>> forwardHashMap;

    public GRPCServiceImpl(Consumer<MessageEnvelope> onMessage) {
        this.onMessage = onMessage;
        this.forwardHashMap=new HashMap<String, StreamObserver<VarPackage>>();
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
                MessageEnvelope envelope = MessageEnvelope.unpack(request.getData().toByteArray());
                onMessage.accept(envelope);
                receivedCount++;
            }

            @Override
            public void onError(Throwable t) {
                LOGGER.error("Error recibido en stream de cliente: " + t.getMessage());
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
    public void suscribe(Test.Suscription request, StreamObserver<Test.VarPackage> responseObserver) {
        String host = request.getId();
        this.forwardHashMap.put(host, responseObserver);
    }

    @Override
    public StreamObserver<VarPackageEnvelope> forwardMessage(StreamObserver<Test.EmptyMsg> responseObserver) {
        return new StreamObserver<>() {
            @Override
            public void onNext(VarPackageEnvelope envelope) {

                VarPackage payload= envelope.getData();
                String[] receivers = envelope.getReceiversList().toArray(new String[0]);

                //TODO HACER BROADCAST CON PALABRA CLAVE 

                //TODO REVISAR MUCHO

                for (String receiver : receivers) {
                    forwardHashMap.get(receiver).onNext(payload);
                }
            }

            @Override
            public void onError(Throwable t) {
                LOGGER.error("Error en stream forwardMessage: " + t.getMessage());
            }

            @Override
            public void onCompleted() {
                responseObserver.onNext(Test.EmptyMsg.getDefaultInstance());
                responseObserver.onCompleted();
            }
        };
    }
}