package es.unileon.tfg.communications.strategies.dataObject;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

public record MessageEnvelope(long seqId, long timestampNs, int priority, byte[] payload) {

    public static final int HEADER_SIZE = Long.BYTES + Long.BYTES + Integer.BYTES;

    public byte[] pack() {
        byte[] safePayload = (payload != null) ? payload : new byte[0];
        ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + safePayload.length);
        buffer.order(ByteOrder.BIG_ENDIAN);
        buffer.putLong(seqId);
        buffer.putLong(timestampNs);
        buffer.putInt(priority);
        buffer.put(safePayload);
        return buffer.array();
    }

    public static MessageEnvelope unpack(byte[] rawData) {
        if (rawData == null || rawData.length < HEADER_SIZE) {
            throw new IllegalArgumentException("Datos insuficientes para leer la cabecera de 20 bytes");
        }
        ByteBuffer buffer = ByteBuffer.wrap(rawData);
        buffer.order(ByteOrder.BIG_ENDIAN);
        long seqId = buffer.getLong();
        long timestampNs = buffer.getLong();
        int priority = buffer.getInt();
        byte[] payload = Arrays.copyOfRange(rawData, HEADER_SIZE, rawData.length);
        return new MessageEnvelope(seqId, timestampNs, priority, payload);
    }
}