package pubsub;

import java.rmi.RemoteException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Consumer;

/**
 * Topic-based publish/subscribe broker.
 *
 * <p>Design choices:
 * <ul>
 *   <li>Concurrent collections instead of a global lock, so a slow or dead
 *       subscriber's network call never blocks registration or other publishers.</li>
 *   <li>Each delivery is independent: an unreachable subscriber is evicted and
 *       the remaining subscribers still receive the message.</li>
 *   <li>Topics come from a fixed allow-list and messages are length-capped,
 *       since any client that can reach the registry can call the broker.</li>
 * </ul>
 */
public class TopicBroker implements NotificationServerIF {
    public static final Set<String> TOPICS = Set.of("TopicA", "TopicB", "TopicC");
    public static final int MAX_MESSAGE_LENGTH = 1000;

    private final Map<String, Set<SubscriberIF>> subscribers = new ConcurrentHashMap<>();
    private final Consumer<String> log;

    public TopicBroker(Consumer<String> log) {
        this.log = log;
    }

    @Override
    public void registerSubscriber(String topic, SubscriberIF subscriber) {
        requireTopic(topic);
        if (subscriber == null) throw new IllegalArgumentException("subscriber is null");
        if (subscribers.computeIfAbsent(topic, t -> new CopyOnWriteArraySet<>()).add(subscriber)) {
            log.accept("Subscriber registered to " + topic);
        }
    }

    @Override
    public void unregisterSubscriber(String topic, SubscriberIF subscriber) {
        requireTopic(topic);
        Set<SubscriberIF> set = subscribers.get(topic);
        if (set != null && set.remove(subscriber)) {
            log.accept("Subscriber unregistered from " + topic);
        }
    }

    @Override
    public int publishMessage(String topic, String message) {
        requireTopic(topic);
        if (message == null || message.isBlank()) throw new IllegalArgumentException("message is empty");
        if (message.length() > MAX_MESSAGE_LENGTH) {
            throw new IllegalArgumentException("message longer than " + MAX_MESSAGE_LENGTH + " characters");
        }

        Set<SubscriberIF> set = subscribers.getOrDefault(topic, Set.of());
        int delivered = 0;
        List<SubscriberIF> dead = new ArrayList<>();
        for (SubscriberIF s : set) {          // CopyOnWriteArraySet: safe snapshot iteration
            try {
                s.receiveNotification(topic, message);
                delivered++;
            } catch (RemoteException e) {
                dead.add(s);                  // client gone: evict, keep delivering to the rest
            }
        }
        if (!dead.isEmpty()) {
            set.removeAll(dead);
            log.accept("Evicted " + dead.size() + " unreachable subscriber(s) from " + topic);
        }
        log.accept("Published to " + topic + " -> " + delivered + " subscriber(s)");
        return delivered;
    }

    public int subscriberCount(String topic) {
        return subscribers.getOrDefault(topic, Set.of()).size();
    }

    private static void requireTopic(String topic) {
        if (!TOPICS.contains(topic)) throw new IllegalArgumentException("unknown topic: " + topic);
    }
}
