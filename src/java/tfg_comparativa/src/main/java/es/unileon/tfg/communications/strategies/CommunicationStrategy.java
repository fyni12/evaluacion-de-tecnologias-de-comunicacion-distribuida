package es.unileon.tfg.communications.strategies;


public interface CommunicationStrategy {

    public void start();


    public void sendUnicastMessage(byte[] message); //usado en escenario 4
    public void sendMulticastMessage(byte[] message); //usado en escenario 4
    public void sendBroadcastMessage(byte[] message); //usado en escenario 4
    public void sendTopicMessage(byte[] message, String topic); //usado en escenario 4

    public void sendStream(byte[] message); //usado en escenarios 1, 2, 3, 6
    public void sendEncrypted(byte[] message); //escenario 7

    public void close();
}
