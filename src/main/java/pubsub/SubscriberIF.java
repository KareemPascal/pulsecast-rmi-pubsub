package pubsub;

import java.rmi.Remote;
import java.rmi.RemoteException;

/** Callback interface exported by each subscriber so the broker can push messages. */
public interface SubscriberIF extends Remote {
    void receiveNotification(String topic, String message) throws RemoteException;
}
