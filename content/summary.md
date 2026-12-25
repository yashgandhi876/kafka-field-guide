Read this the evening before.
## The big picture
- Kafka is an **append-only log**. Reading takes nothing away.
- **Every group** gets every message. **Inside a group** one reader gets it.
- Order only **within a partition**. The **key** chooses the partition.
- A group has one **bookmark** for each partition. It names the next message.
- Usually: **at least once**, and work that may be done twice.
## Words you must be able to explain
| Word | In one line |
|---|---|
| partition | a part of a topic, unit of order and of parallel work |
| offset | the place of a message in its partition |
| consumer group | readers that share the partitions |
| lag | end of the log minus the bookmark |
| rebalance | the partitions are shared out again |
| ISR | the copies that are up to date |
| high watermark | up to here all of them have it |
| idempotent producer | its own repeats make no doubles |
| tombstone | value null: forget this key |
| poison pill | a message that always fails |
| DLT | the side table for such messages |
| outbox | event and data in one database transaction |
| fencing | the old producer is locked out |
| share group | a queue: many workers per partition, no order |
| KRaft | Kafka runs itself, without ZooKeeper |
## Numbers to know
| Setting | Default |
|---|---|
| `acks` | `all` |
| `enable.idempotence` | `true` |
| `linger.ms`, `batch.size` | 5 ms, 16 KB |
| `delivery.timeout.ms` | 2 minutes |
| `auto.offset.reset` | `latest` |
| `enable.auto.commit` | `true`, every 5 s |
| `max.poll.records` | 500 |
| `max.poll.interval.ms` | 5 minutes |
| `session.timeout.ms` | 45 s |
| `isolation.level` | `read_uncommitted` |
| `min.insync.replicas` | 1 (take 2) |
| `retention.ms` | 7 days |
| biggest message | about 1 MB |
## One-line answers
- **Why fast?** Add at the end, page cache, zero copy, batches, partitions.
- **More readers than partitions?** The rest are idle. Or a share group.
- **Fewer partitions?** Not possible.
- **Safe recipe?** 3 copies, minimum 2, `acks=all`.
- **Exactly once?** Inside Kafka with transactions. Outside: idempotent reader.
- **ZooKeeper?** Gone since 4.0.
- **Thrown out of the group?** No sign of life for 45 s, or 5 minutes without `poll()`.
- **Lag on one partition?** Hot key or poison pill.
- **New field?** With a default value.
- **Kafka or RabbitMQ?** Log for many readers, or jobs with rules.
## The loop to know by heart
```show At least once
records = consumer.poll()
for (record in records)
  in one database transaction:
    insert record.eventId into done   // unique: skip if it is there
    write the result
consumer.commitSync()                 // only now
```
