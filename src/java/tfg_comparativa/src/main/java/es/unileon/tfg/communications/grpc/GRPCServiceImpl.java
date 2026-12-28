package es.unileon.tfg.communications.grpc;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import es.unileon.tfg.communications.grpc.Test.EmptyMsg;
import es.unileon.tfg.communications.grpc.Test.Subscription;
import es.unileon.tfg.communications.grpc.Test.VarPackageEnvelope;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

public class GRPCServiceImpl extends GrpcTestServiceGrpc.GrpcTestServiceImplBase {

    public static final String BROADCAST_DIRECTION = "broadcast";
    private static final Logger LOGGER = LogManager.getLogger(GRPCServiceImpl.class);

    private final Object lock = new Object();
    private final Map<String, Set<StreamObserver<VarPackageEnvelope>>> topicSubscribers = new HashMap<>();
    private final Map<StreamObserver<VarPackageEnvelope>, Set<String>> observerTopics = new IdentityHashMap<>();

    public GRPCServiceImpl() {
    }

    @Override
    public void subscribe(Subscription request, StreamObserver<VarPackageEnvelope> responseObserver) {
        List<String> rawTopics = request.getTopicsList();
        if (rawTopics.isEmpty()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("Subscription must include at least one topic")
                    .asRuntimeException());
            return;
        }

        Set<String> topics = new LinkedHashSet<>();
        for (String topic : rawTopics) {
            if (topic == null || topic.isBlank()) {
                responseObserver.onError(Status.INVALID_ARGUMENT
                        .withDescription("Subscription topics must not be blank")
                        .asRuntimeException());
                return;
            }
            topics.add(topic);
        }

        if (responseObserver instanceof ServerCallStreamObserver<VarPackageEnvelope> serverObserver) {
            Runnable cleanup = () -> removeSubscriber(responseObserver);
            serverObserver.setOnCancelHandler(cleanup);
            serverObserver.setOnCloseHandler(cleanup);
            if (serverObserver.isCancelled()) {
                return;
            }
        }

        List<StreamObserver<VarPackageEnvelope>> replacedObservers = new ArrayList<>();
        synchronized (lock) {
            if (isCancelled(responseObserver)) {
                return;
            }

            for (String topic : topics) {
                if (isUnicastTopic(topic)) {
                    Set<StreamObserver<VarPackageEnvelope>> previousSet = topicSubscribers.get(topic);
                    if (previousSet != null) {
                        for (StreamObserver<VarPackageEnvelope> previous : new ArrayList<>(previousSet)) {
                            if (previous != responseObserver) {
                                removeSubscriberLocked(previous);
                                replacedObservers.add(previous);
                            }
                        }
                    }
                    Set<StreamObserver<VarPackageEnvelope>> single = Collections.newSetFromMap(new IdentityHashMap<>());
                    single.add(responseObserver);
                    topicSubscribers.put(topic, single);
                } else {
                    topicSubscribers
                            .computeIfAbsent(topic, ignored -> Collections.newSetFromMap(new IdentityHashMap<>()))
                            .add(responseObserver);
                }
            }

            observerTopics.put(responseObserver, new LinkedHashSet<>(topics));
        }

        for (StreamObserver<VarPackageEnvelope> previous : replacedObservers) {
            safeComplete(previous);
        }

        LOGGER.info("Suscriptor gRPC conectado a topics {}", topics);
    }

    @Override
    public StreamObserver<VarPackageEnvelope> send(StreamObserver<EmptyMsg> responseObserver) {
        return new StreamObserver<VarPackageEnvelope>() {
            private boolean terminated = false;

            @Override
            public void onNext(VarPackageEnvelope request) {
                if (terminated) {
                    return;
                }

                String topic = request.getTopic();
                if (topic == null || topic.isBlank()) {
                    LOGGER.warn("Mensaje sin topic válido recibido en send()");
                    terminated = true;
                    responseObserver.onError(Status.INVALID_ARGUMENT
                            .withDescription("Topic must not be blank")
                            .asRuntimeException());
                    return;
                }

                if (!request.hasData() || request.getData().getData().size() < MessageEnvelope.HEADER_SIZE) {
                    LOGGER.warn("Malformed package sent to {}", topic);
                    terminated = true;
                    responseObserver.onError(Status.INVALID_ARGUMENT
                            .withDescription("Malformed package")
                            .asRuntimeException());
                    return;
                }

                List<StreamObserver<VarPackageEnvelope>> recipients;
                synchronized (lock) {
                    Set<StreamObserver<VarPackageEnvelope>> uniqueRecipients =
                            Collections.newSetFromMap(new IdentityHashMap<>());

                    if (BROADCAST_DIRECTION.equals(topic)) {
                        uniqueRecipients.addAll(observerTopics.keySet());
                    } else {
                        Set<StreamObserver<VarPackageEnvelope>> subscribers = topicSubscribers.get(topic);
                        if (subscribers != null) {
                            uniqueRecipients.addAll(subscribers);
                        }
                    }
                    recipients = new ArrayList<>(uniqueRecipients);
                }

                if (recipients.isEmpty()) {
                    terminated = true;
                    responseObserver.onError(Status.NOT_FOUND
                            .withDescription("Receiver '" + topic + "' not connected")
                            .asRuntimeException());
                    return;
                }

                boolean failed = false;
                for (StreamObserver<VarPackageEnvelope> recipient : recipients) {
                    if (!safeSend(topic, recipient, request)) {
                        failed = true;
                    }
                }

                if (failed) {
                    terminated = true;
                    responseObserver.onError(Status.UNAVAILABLE
                            .withDescription("One or more receivers for '" + topic + "' disconnected; delivery may be partial")
                            .asRuntimeException());
                }
            }

            @Override
            public void onError(Throwable t) {
                terminated = true;
                LOGGER.warn("Error en el stream de envío gRPC: {}", t.getMessage());
            }

            @Override
            public void onCompleted() {
                if (!terminated) {
                    terminated = true;
                    responseObserver.onNext(EmptyMsg.getDefaultInstance());
                    responseObserver.onCompleted();
                }
            }
        };
    }

    private boolean isUnicastTopic(String topic) {
        return !topic.contains(".") && !BROADCAST_DIRECTION.equals(topic);
    }

    private boolean isCancelled(StreamObserver<VarPackageEnvelope> observer) {
        return observer instanceof ServerCallStreamObserver<VarPackageEnvelope> serverObserver
                && serverObserver.isCancelled();
    }

    private boolean safeSend(String topic, StreamObserver<VarPackageEnvelope> observer, VarPackageEnvelope payload) {
        if (observer == null || isCancelled(observer)) {
            removeSubscriber(observer);
            LOGGER.warn("Receiver for '{}' disconnected during send", topic);
            return false;
        }
        try {
            synchronized (observer) {
                if (isCancelled(observer)) {
                    removeSubscriber(observer);
                    LOGGER.warn("Receiver for '{}' disconnected during send", topic);
                    return false;
                }
                observer.onNext(payload);
            }
            return true;
        } catch (RuntimeException e) {
            removeSubscriber(observer);
            LOGGER.warn("Receiver for '{}' disconnected during send: {}", topic, e.getMessage());
            return false;
        }
    }

    private void safeComplete(StreamObserver<VarPackageEnvelope> observer) {
        if (observer == null) {
            return;
        }
        try {
            synchronized (observer) {
                if (!isCancelled(observer)) {
                    observer.onCompleted();
                }
            }
        } catch (RuntimeException e) {
            LOGGER.warn("Previous unicast receiver was already disconnected: {}", e.getMessage());
        }
    }

    private void removeSubscriber(StreamObserver<VarPackageEnvelope> observer) {
        if (observer == null) {
            return;
        }
        Set<String> removedTopics;
        synchronized (lock) {
            removedTopics = removeSubscriberLocked(observer);
        }
        if (removedTopics != null) {
            LOGGER.info("Suscriptor gRPC desconectado de topics {}", removedTopics);
        }
    }

    private Set<String> removeSubscriberLocked(StreamObserver<VarPackageEnvelope> observer) {
        Set<String> topics = observerTopics.remove(observer);
        if (topics == null) {
            return null;
        }
        for (String topic : topics) {
            Set<StreamObserver<VarPackageEnvelope>> subscribers = topicSubscribers.get(topic);
            if (subscribers != null) {
                subscribers.remove(observer);
                if (subscribers.isEmpty()) {
                    topicSubscribers.remove(topic);
                }
            }
        }
        return topics;
    }
}
