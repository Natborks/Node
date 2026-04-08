# Fun with Queues

Small Node.js examples for experimenting with messaging patterns and queue-backed systems. Each folder is a standalone project with its own dependencies and a minimal runnable demo.

This repo is also a place to explore a few enterprise integration patterns in small, runnable examples.
The goal is to compare the same core messaging ideas across different transports and broker models.
Most of the folders focus on one pattern at a time so the moving parts stay easy to inspect.

## What is in this repo

- `real-time-chat`: a single-process WebSocket chat server.
- `real-time-chat-redis`: the same chat flow, but fan-out is delegated to Redis Pub/Sub so multiple app instances can share messages.
- `pubsub-amqp`: a WebSocket chat server backed by RabbitMQ fanout exchange, plus a small history service that persists messages with LevelDB.
- `pubsub-kafka`: a WebSocket chat server backed by a Kafka topic for fan-out across instances.
- `kafka-messages-with-history`: a Kafka-backed chat variant that explores replaying message history for newly connected clients.
- `pubsub-redis-streams`: a chat server backed by Redis Streams, using the stream itself as the message log and replay source.
- `zero-mq-peer-to-peer`: multiple chat nodes that sync messages with ZeroMQ publisher/subscriber sockets.
- `task-distribution-amqp`: a RabbitMQ-backed worker queue that splits a SHA-1 brute-force search into batches, lets workers consume tasks one at a time, and sends matches to a results queue.
- `task-distribution-streams`: the Redis Streams version of the same distributed brute-force demo, using a consumer group for workers and a separate results stream for matches.
- `task-distribution-zmq`: a simple distributed work queue using ZeroMQ push/pull sockets to brute-force a SHA-1 hash.
- `correlation-id`: a local request/reply example over Node child-process messaging, where replies are matched back to callers with correlation IDs.
- `return-addres-amqp`: a RabbitMQ request/reply example that uses `replyTo` and `correlationId` message properties to route responses.
- `return-address-amqp-initialization-queues`: a RabbitMQ request/reply variant that adds a startup delay in the request client and buffers requests in memory until the AMQP connection and temporary reply queue are ready.
