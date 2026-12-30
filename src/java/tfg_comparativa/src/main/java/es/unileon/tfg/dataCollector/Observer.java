package es.unileon.tfg.dataCollector;

public interface Observer {
    public void onChange(String data) throws Exception;
}
