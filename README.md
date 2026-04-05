# Fun with Queues

Small Node.js examples for experimenting with messaging patterns and queue-backed systems. Each folder is a standalone project with its own dependencies and a minimal runnable demo.

## What is in this repo

- `real-time-chat`: a single-process WebSocket chat server.
- `real-time-chat-redis`: the same chat flow, but fan-out is delegated to Redis Pub/Sub so multiple app instances can share messages.
- `pubsub-amqp`: a WebSocket chat server backed by RabbitMQ fanout exchange, plus a small history service that persists messages with LevelDB.
- `pubsub-redis-streams`: a chat server backed by Redis Streams, using the stream itself as the message log and replay source.
- `zero-mq-peer-to-peer`: multiple chat nodes that sync messages with ZeroMQ publisher/subscriber sockets.
- `task-distribution-zmq`: a simple distributed work queue using ZeroMQ push/pull sockets to brute-force a SHA-1 hash.
