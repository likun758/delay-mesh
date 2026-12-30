# Rules for delaymesh-sink-kafka

In addition to the [rules of the repository](../AGENTS.md). The design is in the [technical design, sections 11.3 and 11.5](../docs/init/03-technical-design.md#113-kafka-sink), the details in the [spec of iteration 12](../docs/specs/m3-delivery-and-operations/12-sinks.md).

- This module depends on `spi`, the Kafka client and the SLF4J API only. `Addresses` and `Host` also exist in `delaymesh-sink-http`: change both.
- **Everything of Kafka that can block runs in the threads of one `PooledProducer`**: the lookup of names, the creation and `send`. Closing has a thread of its own. Only the wait for the result happens in the thread of the delivery.
- Callbacks run in the I/O thread of the producer. They never wait and never close it.
- Never create, call or close a producer while holding a lock. `ProducerPool` only counts and chooses under its lock.
- **A producer is in use until the result of its last record is known**, also if nobody waits for it any more. Otherwise it could be closed while it is sending.
- `KafkaResults.breaksProducer` decides when a producer has to be replaced. Replacing it can cost other records an attempt, so an error of a single record is no reason. After an update of the client, read `TransactionManager.maybeTransitionToErrorState` and the message in `Sender.failBatch` again.
- The client connects with `SocketChannel`, which uses no proxy of the system.
- The fixed parameters in `ProducerSettings` keep a delivery below 10 seconds. A parameter that can prolong it, or that weakens idempotence, belongs there as well.
- The client looks up names again, and connects to all addresses that a cluster names. Only the list of allowed servers protects against this.
- Exceptions of Kafka contain servers, topics and the values of parameters. Log only their types, and never attach them to an exception.
- Only `KafkaSinkIT` needs Docker. The other tests use `MockProducer`.
