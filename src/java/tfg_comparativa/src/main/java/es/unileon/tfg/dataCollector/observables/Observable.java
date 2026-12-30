package es.unileon.tfg.dataCollector.observables;

import es.unileon.tfg.dataCollector.Observer;

public interface Observable {
    public void addObserver(Observer observer);
    public void removeObserver(Observer observer);
}
