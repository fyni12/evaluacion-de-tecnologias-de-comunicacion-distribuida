package es.unileon.tfg.communications.cyclonedds;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.eclipse.cyclonedds.core.policy.Property;
import org.eclipse.cyclonedds.omg.CyclonePolicyFactory;

import org.omg.dds.core.QosProvider;
import org.omg.dds.core.ServiceEnvironment;
import org.omg.dds.core.policy.PolicyFactory;
import org.omg.dds.domain.DomainParticipant;
import org.omg.dds.domain.DomainParticipantFactory;
import org.omg.dds.domain.DomainParticipantQos;
import org.omg.dds.pub.DataWriter;
import org.omg.dds.pub.DataWriterQos;
import org.omg.dds.pub.Publisher;
import org.omg.dds.pub.PublisherQos;
import org.omg.dds.topic.Topic;

import es.unileon.tfg.communications.dds.VarPackage;
import es.unileon.tfg.communications.strategies.SenderStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Capability;
import es.unileon.tfg.communications.strategies.enums.Reliability;

public class CycloneDDSPublisher extends SenderStrategy {
    private static final long MATCH_TIMEOUT_MS = 2000L;
    private DomainParticipant domainParticipant;
    private DomainParticipantFactory domainParticipantFactory;
    private PolicyFactory policyFactory;
    private Topic<VarPackage> sharedTopic;
    private DataWriterQos defaultWriterQos;
    private final Map<String, DataWriter<VarPackage>> partitionWriters = new ConcurrentHashMap<>();
    private ServiceEnvironment env;

    public CycloneDDSPublisher(EndpointConfig config) {
        super(config);

    }

    @Override
    public Set<Capability> getCapabilities() {
        return Set.of(
                Capability.UNICAST,
                Capability.MULTICAST,
                Capability.BROADCAST,
                Capability.PUBSUB,
                Capability.STREAMING,
                Capability.NATIVE_ENCRYPTION,
                Capability.PERSISTENCE,
                Capability.QOS_TTL);
    }

    private void waitForMatch(DataWriter<VarPackage> writer, String partitionName) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MATCH_TIMEOUT_MS);
        while (System.nanoTime() < deadline) {
            if (!writer.getMatchedSubscriptions().isEmpty()) {
                return;
            }
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.warn("Espera de emparejamiento interrumpida en la partición '{}'", partitionName);
                return;
            }
        }
        LOGGER.warn("No se detectó ningún DataReader emparejado en la partición '{}' tras {} ms",
                partitionName, MATCH_TIMEOUT_MS);
    }

    private DataWriter<VarPackage> getDataWriter(String partitionName) {
        DataWriter<VarPackage> existing = partitionWriters.get(partitionName);
        if (existing != null) {
            return existing;
        }
        PublisherQos pubQos = this.domainParticipant.getDefaultPublisherQos()
                .withPolicy(policyFactory.Partition().withName(List.of(partitionName)));
        Publisher partitionPublisher = this.domainParticipant.createPublisher(pubQos);

        DataWriter<VarPackage> writer = partitionPublisher.createDataWriter(sharedTopic, defaultWriterQos);
        waitForMatch(writer, partitionName);
        DataWriter<VarPackage> previous = partitionWriters.putIfAbsent(partitionName, writer);
        return previous != null ? previous : writer;
    }

    private String buildHistoryXmlFromConfig() {
        String historyKind = "KEEP_LAST";
        int historyDepth = 10;

        Map<String, Object> extra = (this.config != null) ? this.config.getExtraParams() : null;
        if (extra != null) {
            Object rawKind = extra.get("historyKind");
            if (rawKind != null && !rawKind.toString().isBlank()) {
                historyKind = rawKind.toString().trim().toUpperCase();
            }

            Object rawDepth = extra.get("historyDepth");
            if (rawDepth instanceof Number num) {
                if (num.intValue() > 0) {
                    historyDepth = num.intValue();
                }
            } else if (rawDepth != null && !rawDepth.toString().isBlank()) {
                try {
                    int parsed = Integer.parseInt(rawDepth.toString().trim());
                    if (parsed > 0) {
                        historyDepth = parsed;
                    }
                } catch (NumberFormatException e) {
                    LOGGER.warn("Valor inválido para historyDepth '{}'; usando {}", rawDepth, historyDepth);
                }
            }
        }

        if ("KEEP_ALL".equals(historyKind)
                || "KEEP_ALL_HISTORY_QOS".equals(historyKind)
                || "KEEPALL".equals(historyKind)) {
            return """
                                    <history>
                                      <kind>KEEP_ALL_HISTORY_QOS</kind>
                                    </history>""";
        }
        return """
                                <history>
                                  <kind>KEEP_LAST_HISTORY_QOS</kind>
                                  <depth>%d</depth>
                                </history>""".formatted(historyDepth);
    }

    private DataWriterQos buildWriterQosFromConfig() {
        String reliabilityXml = """
                        <reliability>
                          <kind>BEST_EFFORT_RELIABILITY_QOS</kind>
                        </reliability>""";
        String durabilityKind = (this.config != null && this.config.isPersistent())
                ? "TRANSIENT_LOCAL_DURABILITY_QOS"
                : "VOLATILE_DURABILITY_QOS";
        String lifespanXml = "";

        if (this.config != null) {
            Reliability reliability = this.config.getReliability();
            if (reliability == Reliability.AT_LEAST_ONE || reliability == Reliability.YES) {
                reliabilityXml = """
                        <reliability>
                          <kind>RELIABLE_RELIABILITY_QOS</kind>
                          <max_blocking_time>
                            <sec>10</sec>
                            <nanosec>0</nanosec>
                          </max_blocking_time>
                        </reliability>""";
            }

            if (this.config.getDefaultTtlMs() != null && this.config.getDefaultTtlMs() > 0) {
                long ttlMs = this.config.getDefaultTtlMs();
                long sec = ttlMs / 1000L;
                long nanosec = (ttlMs % 1000L) * 1_000_000L;
                lifespanXml = """
                            <lifespan>
                              <duration>
                                <sec>%d</sec>
                                <nanosec>%d</nanosec>
                              </duration>
                            </lifespan>
                        """.formatted(sec, nanosec);
            }
        }

        String inlineXml = """
                <dds>
                  <qos_library name="tfg">
                    <qos_profile name="tfg_profile">
                      <datawriter_qos>
                %s
                        <durability>
                          <kind>%s</kind>
                        </durability>
                %s
                %s      </datawriter_qos>
                    </qos_profile>
                  </qos_library>
                </dds>
                """.formatted(reliabilityXml, durabilityKind, buildHistoryXmlFromConfig(), lifespanXml);

        QosProvider qosProvider = QosProvider.newQosProvider(inlineXml, "tfg::tfg_profile", this.env);
        return qosProvider.getDataWriterQos();
    }

    private static String toDdsFileUri(String path) {
        if (path.startsWith("file:") || path.startsWith("data:") || path.startsWith("pkcs11:")) {
            return path;
        }
        return "file:" + path;
    }

    private static String requireSecurityFileUri(String rawPath, String paramName) {
        if (rawPath == null || rawPath.isBlank()) {
            throw new IllegalArgumentException(
                    paramName + " is required for Cyclone DDS security when useEncryption=true");
        }
        String trimmed = rawPath.trim();
        if (!trimmed.startsWith("data:") && !trimmed.startsWith("pkcs11:")) {
            String localPath = trimmed.startsWith("file:") ? trimmed.substring("file:".length()) : trimmed;
            if (!Files.isRegularFile(Path.of(localPath))) {
                throw new IllegalArgumentException(
                        "Cyclone DDS security file for " + paramName + " not found: " + localPath);
            }
        }
        return toDdsFileUri(trimmed);
    }

    private DomainParticipantQos buildParticipantQosFromConfig() {
        DomainParticipantQos participantQos = this.domainParticipantFactory.getDefaultParticipantQos();
        if (this.config == null || !this.config.isUseEncryption()) {
            return participantQos;
        }

        String identityCa = requireSecurityFileUri(this.config.getCaPath(), "caPath");
        String identityCert = requireSecurityFileUri(this.config.getCertPath(), "certPath");
        String privateKey = requireSecurityFileUri(this.config.getKeyPath(), "keyPath");

        Map<String, Object> extra = this.config.getExtraParams();
        Object rawGovernance = extra != null ? extra.get("governancePath") : null;
        Object rawPermissions = extra != null ? extra.get("permissionsPath") : null;
        Object rawPermissionsCa = (extra != null && extra.get("permissionsCaPath") != null)
                ? extra.get("permissionsCaPath")
                : this.config.getCaPath();

        String governanceUri = requireSecurityFileUri(
                rawGovernance != null ? rawGovernance.toString() : null, "governancePath");
        String permissionsUri = requireSecurityFileUri(
                rawPermissions != null ? rawPermissions.toString() : null, "permissionsPath");
        String permissionsCaUri = requireSecurityFileUri(
                rawPermissionsCa != null ? rawPermissionsCa.toString() : null, "permissionsCaPath");

        if (!governanceUri.endsWith(".p7s") && !governanceUri.endsWith(".smime")) {
            LOGGER.warn("governancePath '{}' does not have a .p7s/.smime extension; ensure it is S/MIME signed",
                    governanceUri);
        }
        if (!permissionsUri.endsWith(".p7s") && !permissionsUri.endsWith(".smime")) {
            LOGGER.warn("permissionsPath '{}' does not have a .p7s/.smime extension; ensure it is S/MIME signed",
                    permissionsUri);
        }

        CyclonePolicyFactory cyclonePolicies = CyclonePolicyFactory.getPolicyFactory(this.env);
        Property securityProps = cyclonePolicies.Property()
                .withValue("dds.sec.auth.library.path", "dds_security_auth", false)
                .withValue("dds.sec.auth.library.init", "init_authentication", false)
                .withValue("dds.sec.auth.library.finalize", "finalize_authentication", false)
                .withValue("dds.sec.auth.identity_ca", identityCa, false)
                .withValue("dds.sec.auth.identity_certificate", identityCert, false)
                .withValue("dds.sec.auth.private_key", privateKey, false)
                .withValue("dds.sec.access.library.path", "dds_security_ac", false)
                .withValue("dds.sec.access.library.init", "init_access_control", false)
                .withValue("dds.sec.access.library.finalize", "finalize_access_control", false)
                .withValue("dds.sec.access.permissions_ca", permissionsCaUri, false)
                .withValue("dds.sec.access.governance", governanceUri, false)
                .withValue("dds.sec.access.permissions", permissionsUri, false)
                .withValue("dds.sec.crypto.library.path", "dds_security_crypto", false)
                .withValue("dds.sec.crypto.library.init", "init_crypto", false)
                .withValue("dds.sec.crypto.library.finalize", "finalize_crypto", false);

        return participantQos.withPolicy(securityProps);
    }

    @Override
    public void doStart() throws Exception {
        LOGGER.info("starting Cyclone DDS publisher ...");

        String targetHost = (this.config != null) ? this.config.getHost() : null;
        if (targetHost != null && !targetHost.isBlank() && System.getenv("CYCLONEDDS_URI") == null) {
            LOGGER.warn(
                    "Se ha configurado host '{}' en EndpointConfig, pero org.eclipse.cyclonedds:11.1.0 no expone "
                            + "createDomain() en Java; para unicast/peers sin multicast configure CYCLONEDDS_URI en el entorno.",
                    targetHost);
        }

        System.setProperty(
                ServiceEnvironment.IMPLEMENTATION_CLASS_NAME_PROPERTY,
                "org.eclipse.cyclonedds.omg.CycloneServiceEnvironment");
        this.env = ServiceEnvironment.createInstance(CycloneDDSPublisher.class.getClassLoader());
        this.domainParticipantFactory = DomainParticipantFactory.getInstance(env);
        DomainParticipantQos participantQos = buildParticipantQosFromConfig();
        this.domainParticipant = this.domainParticipantFactory.createParticipant(
                0, participantQos, null, Collections.emptyList());
        this.policyFactory = PolicyFactory.getPolicyFactory(env);
        this.sharedTopic = domainParticipant.createTopic("VarPackageTopic", VarPackage.class);

        this.defaultWriterQos = buildWriterQosFromConfig();
        LOGGER.info("Cyclone DDS publisher started");

    }

    private void sendMsg(String dest, MessageEnvelope envelope) throws Exception {
        byte[] wrapped = envelope.pack();
        VarPackage msg = new VarPackage();
        msg.get_data().add(wrapped);
        getDataWriter(dest).write(msg);
    }

    @Override
    protected void doSendUnicast(MessageEnvelope envelope) throws Exception {
        Object unicastParam = (this.config != null && this.config.getExtraParams() != null)
                ? this.config.getExtraParams().get("unicastName")
                : null;
        String target = (unicastParam != null && !unicastParam.toString().isBlank())
                ? unicastParam.toString()
                : "receiver-1";
        this.sendMsg(target, envelope);
    }

    @Override
    protected void doSendMulticast(MessageEnvelope envelope, String group) throws Exception {
        this.sendMsg(String.format("multicast.%s", group), envelope);

    }

    @Override
    protected void doSendBroadcast(MessageEnvelope envelope) throws Exception {
        this.sendMsg("broadcast", envelope);

    }

    @Override
    protected void doSendTopic(MessageEnvelope envelope, String topic) throws Exception {
        this.sendMsg(topic, envelope);
    }

    @Override
    public void flush(double timeoutSeconds) throws Exception {
        if (domainParticipant == null || partitionWriters.isEmpty()) {
            return;
        }

        long timeoutNs = Math.max(0L, (long) (timeoutSeconds * 1_000_000_000.0));
        long deadlineNs = System.nanoTime() + timeoutNs;

        for (DataWriter<VarPackage> dw : partitionWriters.values()) {
            long remainingNs = deadlineNs - System.nanoTime();
            if (remainingNs <= 0) {
                LOGGER.warn("El flush excedió el tiempo límite de {} segundos", timeoutSeconds);
                break;
            }
            try {
                dw.waitForAcknowledgments(remainingNs, TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                LOGGER.warn("El flush excedió el tiempo límite de {} segundos", timeoutSeconds);
                break;
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (domainParticipant == null) {
            return;
        }

        try {
            flush(5.0);
            boolean isBestEffort = (this.config == null)
                    || (this.config.getReliability() != Reliability.AT_LEAST_ONE
                            && this.config.getReliability() != Reliability.YES);
            if (isBestEffort && !partitionWriters.isEmpty()) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        } finally {
            partitionWriters.clear();
            domainParticipant.closeContainedEntities();
            domainParticipant.close();
            domainParticipant = null;
            sharedTopic = null;
            defaultWriterQos = null;
            domainParticipantFactory = null;
            policyFactory = null;
            env = null;
        }
    }

}
