package pubsub;

import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.rmi.registry.LocateRegistry;
import javax.swing.JButton;
import javax.swing.JComboBox;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JPanel;
import javax.swing.JTextField;
import javax.swing.SwingUtilities;
import javax.swing.SwingWorker;
import javax.swing.WindowConstants;

/**
 * Publisher window: pick a topic, type a message, publish.
 *
 * <pre>java -cp target/classes pubsub.PublisherApp [host]</pre>
 */
public class PublisherApp extends JFrame {
    private final JComboBox<String> topic =
            new JComboBox<>(TopicBroker.TOPICS.stream().sorted().toArray(String[]::new));
    private final JTextField message = new JTextField(28);
    private final JLabel status = new JLabel(" ");
    private NotificationServerIF server;

    public PublisherApp(String host) {
        super("Publisher");
        setDefaultCloseOperation(WindowConstants.EXIT_ON_CLOSE);
        JButton publish = new JButton("Publish");
        publish.addActionListener(e -> publish());
        message.addActionListener(e -> publish());

        JPanel row = new JPanel(new FlowLayout(FlowLayout.LEFT));
        row.add(topic);
        row.add(message);
        row.add(publish);
        add(row, BorderLayout.CENTER);
        add(status, BorderLayout.SOUTH);
        pack();

        try {
            server = (NotificationServerIF) LocateRegistry.getRegistry(host, NotificationServerIF.DEFAULT_PORT)
                    .lookup(NotificationServerIF.BINDING_NAME);
            status.setText("Connected to " + host);
        } catch (Exception ex) {
            status.setText("Cannot reach the server on " + host);
        }
    }

    private void publish() {
        String t = (String) topic.getSelectedItem();
        String m = message.getText().trim();
        if (server == null || m.isEmpty()) return;
        // Remote call off the Swing thread so the window never freezes.
        new SwingWorker<Integer, Void>() {
            @Override
            protected Integer doInBackground() throws Exception {
                return server.publishMessage(t, m);
            }

            @Override
            protected void done() {
                try {
                    status.setText("Delivered to " + get() + " subscriber(s) on " + t);
                    message.setText("");
                } catch (Exception ex) {
                    Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                    status.setText("Publish failed: " + cause.getMessage());
                }
            }
        }.execute();
    }

    public static void main(String[] args) {
        String host = args.length > 0 ? args[0] : "localhost";
        SwingUtilities.invokeLater(() -> new PublisherApp(host).setVisible(true));
    }
}
