package pubsub;

import java.rmi.Remote;
import java.rmi.RemoteException;

/** Remote interface of the notification broker, looked up via the RMI registry. */
public interface NotificationServerIF extends Remote {
    String BINDING_NAME = "NotificationService";
    int DEFAULT_PORT = 1099;

    void registerSubscriber(String topic, SubscriberIF subscriber) throws RemoteException;

    void unregisterSubscriber(String topic, SubscriberIF subscriber) throws RemoteException;

    /** @return how many subscribers the message was delivered to */
    int publishMessage(String topic, String message) throws RemoteException;
}
