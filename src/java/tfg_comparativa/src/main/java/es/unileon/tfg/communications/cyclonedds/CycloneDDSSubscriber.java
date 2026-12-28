package es.unileon.tfg.communications.cyclonedds;

import java.util.ArrayList;
import java.util.Collections;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.eclipse.cyclonedds.core.policy.Property;
import org.eclipse.cyclonedds.omg.CyclonePolicyFactory;
import org.omg.dds.core.QosProvider;
import org.omg.dds.core.ServiceEnvironment;
import org.omg.dds.core.event.DataAvailableEvent;
import org.omg.dds.core.policy.PolicyFactory;
import org.omg.dds.core.status.DataAvailableStatus;
import org.omg.dds.domain.DomainParticipant;
import org.omg.dds.domain.DomainParticipantFactory;
import org.omg.dds.domain.DomainParticipantQos;
import org.omg.dds.sub.DataReaderAdapter;
import org.omg.dds.sub.DataReaderQos;
import org.omg.dds.sub.Sample;
import org.omg.dds.sub.Subscriber;
import org.omg.dds.sub.SubscriberQos;
import org.omg.dds.topic.Topic;

import es.unileon.tfg.communications.dds.VarPackage;
import es.unileon.tfg.communications.strategies.ReceiverStrategy;
import es.unileon.tfg.communications.strategies.dataObject.EndpointConfig;
import es.unileon.tfg.communications.strategies.dataObject.MessageEnvelope;
import es.unileon.tfg.communications.strategies.enums.Reliability;
import es.unileon.tfg.communications.strategies.enums.Topology;

public class CycloneDDSSubscriber extends ReceiverStrategy {

    private static final Logger LOGGER = LogManager.getLogger(CycloneDDSSubscriber.class);
    private static final String BROADCAST_PARTITION = "broadcast";

    private DomainParticipant domainParticipant;
    private DomainParticipantFactory domainParticipantFactory;
    private PolicyFactory policyFactory;
    private Topic<VarPackage> sharedTopic;
    private Subscriber subscriber;
    private ServiceEnvironment env;

    public CycloneDDSSubscriber(EndpointConfig config, Consumer<MessageEnvelope> onMessage) {
        super(config, onMessage);
    }

    private List<String> resolvePartitions(Topology topology, String topicOrGroup) {
        String primary = BROADCAST_PARTITION;
        if (topology != null) {
            primary = switch (topology) {
                case UNICAST -> {
                    Object unicastParam = (this.config != null && this.config.getExtraParams() != null)
                            ? this.config.getExtraParams().get("unicastName")
                            : null;
                    yield (unicastParam != null && !unicastParam.toString().isBlank())
                            ? unicastParam.toString()
                            : "receiver-1";
                }
                case MULTICAST -> {
                    if (topicOrGroup == null || topicOrGroup.isBlank()) {
                        throw new IllegalArgumentException("Se requiere un nombre de grupo para MULTICAST");
                    }
                    yield String.format("multicast.%s", topicOrGroup);
                }
                case BROADCAST -> BROADCAST_PARTITION;
                case PUBSUB -> {
                    if (topicOrGroup == null || topicOrGroup.isBlank()) {
                        throw new IllegalArgumentException("Se requiere un nombre de topic para PUBSUB");
                    }
                    yield topicOrGroup;
                }
            };
        }

        List<String> partitions = new ArrayList<>();
        partitions.add(primary);
        if (!BROADCAST_PARTITION.equals(primary)) {
            partitions.add(BROADCAST_PARTITION);
        }
        return partitions;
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

    private DataReaderQos buildReaderQosFromConfig() {
        String reliabilityKind = "BEST_EFFORT_RELIABILITY_QOS";
        String durabilityKind = (this.config != null && this.config.isPersistent())
                ? "TRANSIENT_LOCAL_DURABILITY_QOS"
                : "VOLATILE_DURABILITY_QOS";

        if (this.config != null) {
            Reliability reliability = this.config.getReliability();
            if (reliability == Reliability.AT_LEAST_ONE || reliability == Reliability.YES) {
                reliabilityKind = "RELIABLE_RELIABILITY_QOS";
            }
        }

        String inlineXml = """
                <dds>
                  <qos_library name="tfg">
                    <qos_profile name="tfg_profile">
                      <datareader_qos>
                        <reliability>
                          <kind>%s</kind>
                        </reliability>
                        <durability>
                          <kind>%s</kind>
                        </durability>
                %s
                      </datareader_qos>
                    </qos_profile>
                  </qos_library>
                </dds>
                """.formatted(reliabilityKind, durabilityKind, buildHistoryXmlFromConfig());

        QosProvider qosProvider = QosProvider.newQosProvider(inlineXml, "tfg::tfg_profile", this.env);
        return qosProvider.getDataReaderQos();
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
    protected void doStart(Topology topology, String topicOrGroup) throws Exception {
        LOGGER.info("Starting Cyclone DDS subscriber...");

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
        this.env = ServiceEnvironment.createInstance(CycloneDDSSubscriber.class.getClassLoader());
        this.domainParticipantFactory = DomainParticipantFactory.getInstance(this.env);
        DomainParticipantQos participantQos = buildParticipantQosFromConfig();
        this.domainParticipant = this.domainParticipantFactory.createParticipant(
                0, participantQos, null, Collections.emptyList());
        this.policyFactory = PolicyFactory.getPolicyFactory(this.env);
        this.sharedTopic = this.domainParticipant.createTopic("VarPackageTopic", VarPackage.class);

        List<String> partitions = resolvePartitions(topology, topicOrGroup);
        SubscriberQos subQos = this.domainParticipant.getDefaultSubscriberQos()
                .withPolicy(this.policyFactory.Partition().withName(partitions));
        this.subscriber = this.domainParticipant.createSubscriber(subQos);

        DataReaderQos readerQos = buildReaderQosFromConfig();
        this.subscriber.createDataReader(
                this.sharedTopic,
                readerQos,
                new DataReaderAdapter<VarPackage>() {
                    @Override
                    public void onDataAvailable(DataAvailableEvent<VarPackage> event) {
                        try (Sample.Iterator<VarPackage> samples = event.getSource().take()) {
                            while (samples.hasNext()) {
                                Sample<VarPackage> sample = samples.next();
                                VarPackage data = sample.getData();
                                if (data == null) {
                                    continue;
                                }
                                byte[] rawBytes = data.get_data().toArray(new byte[data.get_data().size()]);
                                MessageEnvelope envelope = MessageEnvelope.unpack(rawBytes);
                                if (onMessage != null) {
                                    onMessage.accept(envelope);
                                }
                            }
                        } catch (Exception e) {
                            LOGGER.error("Error procesando muestra recibida en CycloneDDS", e);
                        }
                    }
                },
                List.of(DataAvailableStatus.class));

        LOGGER.info("Cyclone DDS subscriber started on partitions {}", partitions);
    }

    @Override
    public void doClose() throws Exception {
        if (this.domainParticipant == null) {
            return;
        }

        try {
            this.domainParticipant.closeContainedEntities();
            this.domainParticipant.close();
        } finally {
            this.subscriber = null;
            this.sharedTopic = null;
            this.domainParticipant = null;
            this.domainParticipantFactory = null;
            this.policyFactory = null;
            this.env = null;
        }
    }

}
