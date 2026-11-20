package es.unileon.tfg.communications.strategies.enums;

public enum Topology {
    UNICAST("unicast"),
    MULTICAST("multicast"),
    BROADCAST("broadcast"),
    PUBSUB("pubsub");

    private final String value;
    Topology(String value) { this.value = value; }
    public String getValue() { return value; }
}