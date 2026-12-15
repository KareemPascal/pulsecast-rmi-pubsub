package pubsub;

import java.awt.GraphicsEnvironment;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.function.Consumer;
import javax.swing.JFrame;
import javax.swing.JScrollPane;
import javax.swing.JTextArea;
import javax.swing.SwingUtilities;
import javax.swing.WindowConstants;

/**
 * Starts the RMI registry and the broker. Shows a log window when a display is
 * available; pass {@code --headless} to log to stdout only.
 */
public final class ServerMain {
    private ServerMain() {}

    public static void main(String[] args) throws Exception {
        boolean headless = GraphicsEnvironment.isHeadless() || java.util.Arrays.asList(args).contains("--headless");
        Consumer<String> log = headless ? stdoutLog() : windowLog();

        TopicBroker broker = new TopicBroker(log);
        NotificationServerIF stub = (NotificationServerIF) UnicastRemoteObject.exportObject(broker, 0);
        Registry registry = LocateRegistry.createRegistry(NotificationServerIF.DEFAULT_PORT);
        registry.rebind(NotificationServerIF.BINDING_NAME, stub);
        log.accept("Notification server listening on port " + NotificationServerIF.DEFAULT_PORT
                + " (topics: " + String.join(", ", TopicBroker.TOPICS.stream().sorted().toList()) + ")");
    }

    private static String stamp(String msg) {
        return "[" + LocalTime.now().truncatedTo(ChronoUnit.SECONDS) + "] " + msg;
    }

    private static Consumer<String> stdoutLog() {
        return msg -> System.out.println(stamp(msg));
    }

    private static Consumer<String> windowLog() {
        JTextArea area = new JTextArea();
        area.setEditable(false);
        SwingUtilities.invokeLater(() -> {
            JFrame frame = new JFrame("Notification Server");
            frame.setDefaultCloseOperation(WindowConstants.EXIT_ON_CLOSE);
            frame.add(new JScrollPane(area));
            frame.setSize(520, 360);
            frame.setVisible(true);
        });
        // RMI calls arrive on RMI threads: hop to the Swing thread to touch the UI.
        return msg -> SwingUtilities.invokeLater(() -> area.append(stamp(msg) + "\n"));
    }
}
