package pubsub;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;

class TopicBrokerTest {

    /** In-process subscriber that records what it receives. */
    static class Recorder implements SubscriberIF {
        final List<String> received = new CopyOnWriteArrayList<>();

        @Override
        public void receiveNotification(String topic, String message) {
            received.add(topic + ":" + message);
        }
    }

    /** Simulates a client whose window was closed: every callback fails. */
    static class DeadSubscriber implements SubscriberIF {
        @Override
        public void receiveNotification(String topic, String message) throws RemoteException {
            throw new RemoteException("connection refused");
        }
    }

    private final List<String> log = new ArrayList<>();
    private final TopicBroker broker = new TopicBroker(log::add);

    @Test
    void deliversOnlyToSubscribersOfTheTopic() {
        Recorder a = new Recorder(), b = new Recorder();
        broker.registerSubscriber("TopicA", a);
        broker.registerSubscriber("TopicB", b);

        assertEquals(1, broker.publishMessage("TopicA", "hello"));
        assertEquals(List.of("TopicA:hello"), a.received);
        assertTrue(b.received.isEmpty());
    }

    @Test
    void duplicateRegistrationDeliversOnce() {
        Recorder a = new Recorder();
        broker.registerSubscriber("TopicA", a);
        broker.registerSubscriber("TopicA", a);
        broker.publishMessage("TopicA", "x");
        assertEquals(1, a.received.size());
    }

    @Test
    void unsubscribeStopsDelivery() {
        Recorder a = new Recorder();
        broker.registerSubscriber("TopicC", a);
        broker.unregisterSubscriber("TopicC", a);
        assertEquals(0, broker.publishMessage("TopicC", "x"));
        assertTrue(a.received.isEmpty());
    }

    @Test
    void deadSubscriberIsEvictedAndOthersStillReceive() {
        Recorder before = new Recorder(), after = new Recorder();
        broker.registerSubscriber("TopicA", before);
        broker.registerSubscriber("TopicA", new DeadSubscriber());
        broker.registerSubscriber("TopicA", after);

        assertEquals(2, broker.publishMessage("TopicA", "m1"));
        assertEquals(1, before.received.size());
        assertEquals(1, after.received.size());   // the original version aborted here
        assertEquals(2, broker.subscriberCount("TopicA"));
        assertTrue(log.stream().anyMatch(l -> l.contains("Evicted 1")));
    }

    @Test
    void rejectsUnknownTopicsAndBadMessages() {
        Recorder a = new Recorder();
        assertThrows(IllegalArgumentException.class, () -> broker.registerSubscriber("Admin", a));
        assertThrows(IllegalArgumentException.class, () -> broker.publishMessage("TopicA", "  "));
        assertThrows(IllegalArgumentException.class,
                () -> broker.publishMessage("TopicA", "x".repeat(TopicBroker.MAX_MESSAGE_LENGTH + 1)));
    }

    @Test
    void endToEndOverRealRmi() throws Exception {
        int port = 20000 + (int) (Math.random() * 10000);
        TopicBroker remoteBroker = new TopicBroker(m -> { });
        Registry registry = LocateRegistry.createRegistry(port);
        Recorder recorder = new Recorder();
        try {
            registry.rebind(NotificationServerIF.BINDING_NAME, UnicastRemoteObject.exportObject(remoteBroker, 0));
            NotificationServerIF client = (NotificationServerIF) LocateRegistry.getRegistry("localhost", port)
                    .lookup(NotificationServerIF.BINDING_NAME);
            SubscriberIF callback = (SubscriberIF) UnicastRemoteObject.exportObject(recorder, 0);

            client.registerSubscriber("TopicB", callback);
            assertEquals(1, client.publishMessage("TopicB", "over the wire"));
            assertEquals(List.of("TopicB:over the wire"), recorder.received);
        } finally {
            UnicastRemoteObject.unexportObject(recorder, true);
            UnicastRemoteObject.unexportObject(remoteBroker, true);
            UnicastRemoteObject.unexportObject(registry, true);
        }
    }
}
