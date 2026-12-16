# Messaging experiments

These are selected screenshots from Hedwig's development, paired with the observations they illustrate. The app evolved from a plain HTML chat to the animated interface; some screenshots show earlier implementations. Images have been cropped and local filesystem paths redacted for the public repository.

Run the app using the [README setup instructions](../README.md#run-locally) unless an experiment explicitly calls for stopping it.

## 1. REST API

Before adding Kafka, I tested the REST endpoints in Swagger UI (`/docs`). Posting a message returned 201 Created with an ID; requesting the history returned 200 OK with the stored messages.

![Early POST response showing 201 Created and a message ID](images/rest-created.png)

After Kafka was integrated, the POST endpoint changed to 202 Accepted because publication and processing are separate steps.

**Try it now:** execute `POST /messages` in Swagger with a nickname and text, then use `GET /messages` after delivery. Expect 202 for a successful publish and 200 from the history endpoint.

## 2. WebSocket delivery

I first verified that a browser could establish a WebSocket connection and receive JSON events, then connected those events to the chat interface. Sending "Hi" from one tab and "Hello" from the other appeared without refreshing.

![Early chat interface displaying messages from two nicknames while connected](images/websocket-chat.png)

**Try it now:** open two tabs at <http://127.0.0.1:8000>, use two nicknames, and send a message from each. Both should display each message.

This illustrates the difference between requesting history with REST and receiving new events over a persistent WebSocket connection.

## 3. Kafka producer, consumer and replay

I used Kafka's command-line tools before wiring the broker into FastAPI. The producer sent two letters to a dedicated demo topic. I stopped the consumer, sent the second letter, then restarted the consumer with `--from-beginning`. Both letters appeared.

![Two terminals showing messages sent by the Kafka producer and replayed by the consumer](images/kafka-replay.png)

With Kafka running, create an isolated topic:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hedwig-demo --partitions 1 --replication-factor 1
```

Terminal A (producer):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic hedwig-demo
```

Terminal B (consumer):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hedwig-demo --from-beginning
```

Type a letter in A. Stop B with Ctrl+C, type another letter in A, then rerun B. Previously retained letters can be read again. This is a demonstration of Kafka's retained log, not a guarantee that every consumer always replays from the beginning: a consumer group's committed offsets determine where it resumes.

## 4. Integrating Kafka into the app

A browser message was successfully published to the application topic, and the consumer processed it. The backend log shows a successful HTTP 202 followed by a consumed message ID and Kafka offset.

![Backend log with WebSocket connections, a 202 response and a consumed Kafka message](images/kafka-consumed.png)

**Try it now:** while the app is running, open a separate console consumer:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hedwig-messages --from-beginning
```

Send a message from the browser. The console consumer should print its JSON event, the application consumer should process it and connected browsers should receive it. Do not use the application's consumer group for this observer.

## 5. Consumer offline and recovery

To test asynchronous processing, I stopped FastAPI while leaving Kafka running and published a valid event directly to the application topic. After starting FastAPI again, its consumer processed the pending message at offset 9, and the message appeared in the chat history.

![FastAPI restart followed by consumption of offline-test-001 at offset 9](images/consumer-recovery.png)

![Hedwig chat displaying the Kafka letter sent while its consumer was offline](images/hedwig.png)

**Try it now:**

1. Send a normal message first so the application consumer has processed at least one record.
2. Stop FastAPI with Ctrl+C, but leave Kafka and Redis running.
3. Start a Kafka console producer:

   ```sh
   docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic hedwig-messages
   ```

4. Enter a valid JSON message (use a different unique ID if repeating the experiment):

   ```json
   {"id":"offline-test-001","sender":"Kafka","text":"A letter sent while the consumer was offline."}
   ```

5. Exit the producer, restart FastAPI using the README instructions, and open the chat.

The recorded message was retained by Kafka while the consumer was unavailable. This does not imply unlimited retention, protection from broker data loss, or exactly-once processing.

## 6. Redis lists and persistence

Before integrating Redis, I experimented with `RPUSH`, `LRANGE`, and `LTRIM` to understand how the app could keep only recent letters in a list. I also confirmed that the list survived a Redis service restart.

After integrating Redis, I inspected the last three actual application messages, including the offline-consumer letter.

**Before restart:**

![Redis list showing the last three stored messages](images/redis-before.png)

**After restart:**

![Redis responds PONG, reports eight stored messages and returns the same last three entries](images/redis-after.png)

The last three message IDs and contents matched, Redis returned PONG, and the list contained eight records after restart. The chat history was still visible when the app was opened again.

**Try it now:** send a few chat messages, then run the following commands. Avoid sending additional messages during the comparison.

```sh
docker compose exec redis redis-cli LLEN hedwig:messages
docker compose exec redis redis-cli LRANGE hedwig:messages -3 -1
docker compose restart redis
docker compose exec redis redis-cli PING
docker compose exec redis redis-cli LLEN hedwig:messages
docker compose exec redis redis-cli LRANGE hedwig:messages -3 -1
```

If the first PING after restarting fails, wait briefly for Redis to become ready and retry. Compare the list length and records before and after the restart, then reload the chat.

This tests persistence across a controlled restart, not all possible failure scenarios. The local Redis configuration enables append-only persistence and mounts a named data volume. The application trims the history to the latest 50 messages.

---

[Back to Hedwig](../README.md)
