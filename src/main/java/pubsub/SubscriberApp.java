package pubsub;

import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.rmi.registry.LocateRegistry;
import java.rmi.server.UnicastRemoteObject;
import java.util.LinkedHashMap;
import java.util.Map;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JFrame;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.WindowConstants;

/**
 * A subscriber window: choose topics, subscribe/unsubscribe, and see pushed
 * notifications. Run several instances with different names.
 *
 * <pre>java -cp target/classes pubsub.SubscriberApp "Subscriber 1" [host]</pre>
 */
public class SubscriberApp extends JFrame {
    private final JTextArea feed = new JTextArea(14, 40);
    private final Map<String, JCheckBox> topicBoxes = new LinkedHashMap<>();
    private NotificationServerIF server;
    private SubscriberIF callback;

    public SubscriberApp(String name, String host) {
        super(name);
        setDefaultCloseOperation(WindowConstants.DISPOSE_ON_CLOSE);
        feed.setEditable(false);

        JPanel top = new JPanel(new FlowLayout(FlowLayout.LEFT));
        TopicBroker.TOPICS.stream().sorted().forEach(t -> {
            JCheckBox box = new JCheckBox(t);
            topicBoxes.put(t, box);
            top.add(box);
        });
        JButton subscribe = new JButton("Subscribe");
        JButton unsubscribe = new JButton("Unsubscribe");
        subscribe.addActionListener(e -> update(true));
        unsubscribe.addActionListener(e -> update(false));
        top.add(subscribe);
        top.add(unsubscribe);

        add(top, BorderLayout.NORTH);
        add(new JScrollPane(feed), BorderLayout.CENTER);
        pack();

        connect(host);
        // Leave cleanly so the broker doesn't have to discover we're gone.
        addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosed(java.awt.event.WindowEvent e) {
                for (String t : topicBoxes.keySet()) {
                    try { server.unregisterSubscriber(t, callback); } catch (Exception ignored) { }
                }
                try { UnicastRemoteObject.unexportObject(callback, true); } catch (Exception ignored) { }
                System.exit(0);
            }
        });
    }

    private void connect(String host) {
        try {
            server = (NotificationServerIF) LocateRegistry.getRegistry(host, NotificationServerIF.DEFAULT_PORT)
                    .lookup(NotificationServerIF.BINDING_NAME);
            SubscriberIF impl = (topic, message) ->
                    SwingUtilities.invokeLater(() -> feed.append("[" + topic + "] " + message + "\n"));
            callback = (SubscriberIF) UnicastRemoteObject.exportObject(impl, 0);
            feed.append("Connected to " + host + "\n");
        } catch (Exception ex) {
            feed.append("Cannot reach the server on " + host + ": " + ex.getClass().getSimpleName() + "\n");
        }
    }

    private void update(boolean subscribe) {
        if (server == null) {
            feed.append("Not connected.\n");
            return;
        }
        topicBoxes.forEach((topic, box) -> {
            if (!box.isSelected()) return;
            try {
                if (subscribe) server.registerSubscriber(topic, callback);
                else server.unregisterSubscriber(topic, callback);
                feed.append((subscribe ? "Subscribed to " : "Unsubscribed from ") + topic + "\n");
            } catch (Exception ex) {
                feed.append("Failed for " + topic + ": " + ex.getClass().getSimpleName() + "\n");
            }
        });
    }

    public static void main(String[] args) {
        String name = args.length > 0 ? args[0] : "Subscriber";
        String host = args.length > 1 ? args[1] : "localhost";
        SwingUtilities.invokeLater(() -> new SubscriberApp(name, host).setVisible(true));
    }
}
