package es.unileon.tfg.communications.grpc;

import java.util.function.Consumer;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;

import com.google.protobuf.ByteString;

import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.VarPackage;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

public class GRPCServiceImpl extends GrpcTestServiceGrpc.GrpcTestServiceImplBase {

    private static final Logger LOGGER = LogManager.getLogger(GRPCServiceImpl.class.getName());
    private final Consumer<MessageEnvelope> onMessage;

    public GRPCServiceImpl(Consumer<MessageEnvelope> onMessage) {
        this.onMessage = onMessage;
    }

    @Override
    public void unidirectionalRPC(VarPackage request, StreamObserver<EmptyMsg> responseObserver) {
        try {
            MessageEnvelope envelope = MessageEnvelope.unpack(request.getData().toByteArray());
            onMessage.accept(envelope);

            responseObserver.onNext(EmptyMsg.getDefaultInstance());
            responseObserver.onCompleted();
        } catch (Exception e) {
            LOGGER.error( "Error procesando unidirectionalRPC", e);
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
}