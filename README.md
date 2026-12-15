# PulseCast: Fault-Tolerant Publish/Subscribe over Java RMI

A distributed notification system: a broker exposes a remote interface
through the RMI registry, subscribers register a **callback stub** for the
topics they care about, and publishers push messages that the broker fans out
to every live subscriber.

```
 PublisherApp ──publishMessage(topic, msg)──▶  TopicBroker (ServerMain, RMI registry :1099)
                                                 │  per-topic subscriber sets
 SubscriberApp ◀──receiveNotification(...)──────┘  (callbacks over RMI)
 SubscriberApp ◀─────────────────────────────────┘
```

## Design

- **Push model with remote callbacks:** each subscriber exports its own
  `SubscriberIF` object, so the broker calls clients directly instead of
  clients polling.
- **Failure isolation:** every delivery is independent. If a subscriber's
  window was closed without unsubscribing, its `RemoteException` evicts it and
  the rest of the fan-out continues. In the first version one dead client
  aborted delivery to everyone after it.
- **No global lock during network I/O:** subscriber sets are
  `ConcurrentHashMap` + `CopyOnWriteArraySet`. The first version held a
  `synchronized` lock while making remote calls, so one slow client stalled
  all publishing and registration.
- **Input validation at the trust boundary:** anyone who can reach the
  registry can call the broker, so topics come from an allow-list and
  messages are capped at 1,000 characters.
- **Swing threading:** callbacks arrive on RMI threads and are handed to the
  Swing thread. Publishing runs in a `SwingWorker`, so the UI never freezes.
- **Clean leave:** a closing subscriber unregisters and unexports its callback.

## Run it

Requires JDK 17+ and Maven.

```bash
mvn -q test                                    # 6 tests incl. an end-to-end RMI round-trip
mvn -q compile
java -cp target/classes pubsub.ServerMain      # broker + log window (--headless for console)
java -cp target/classes pubsub.SubscriberApp "Subscriber 1"
java -cp target/classes pubsub.SubscriberApp "Subscriber 2"
java -cp target/classes pubsub.PublisherApp
```

Pass a host name as the last argument to the clients to connect to a broker
on another machine.

## Layout

```
NotificationServerIF / SubscriberIF   remote interfaces
TopicBroker                           broker logic (testable without RMI)
ServerMain                            registry + export + log window
SubscriberApp / PublisherApp          Swing clients
```

## Licence

© Kareem Zakaria, All Rights Reserved (see [LICENSE](LICENSE)).
