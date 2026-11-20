package es.unileon.tfg.communications.strategies.enums;

public enum TransmissionMode {
    UNARY("unary"),
    STREAM("stream");

    private final String value;
    TransmissionMode(String value) { this.value = value; }
    public String getValue() { return value; }
}