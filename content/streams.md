= A river of single coins runs past you. “How much is it per hour?” For that you need a **jar for each hour** and must know when to close it. That is stream processing: calculating while the data is still coming in.
## The family around Kafka
| Tool | What for |
|---|---|
| **Kafka Connect** | moves data in and out with ready-made parts, without your own code |
| **Debezium** | a part for Connect: reads the log of a database and makes events out of it |
| **Schema Registry** | keeps the agreed format of messages (chapter 13) |
| **Kafka Streams** | a Java library to calculate inside your own program |
| **Apache Flink** | a system of its own for big calculations, also over many sources |
| **MirrorMaker 2** | copies topics to another cluster |
For the usual jobs, “database to Kafka to S3”, take Connect and don't write anything.
## Stream and table
A **stream** is everything that happened: +100, −30, +50. A **table** is how it stands now: 120. You can turn one into the other: add up the stream, and you have the table. Write down each change of the table, and you have a stream.
@demo table
In Kafka Streams they are called `KStream` and `KTable`. The table lies on the disk of your program, in a small store. Each change also goes to a compacted topic, the **changelog**. If the program moves to another machine, it fills its table again from there.
## Without memory, with memory
- **Stateless:** each message by itself. Filter, change. A normal consumer can do this too.
- **Stateful:** you must remember something. Count, add up, join two streams. This is where Kafka Streams or Flink are worth it.
To count per customer, all messages of a customer must be in the same partition. If the key is a different one, Kafka Streams writes everything to a new topic with the new key first. This is called **repartitioning**, and it costs.
## Windows
“Orders per minute” needs windows of time:
| Window | Picture |
|---|---|
| **Tumbling** | 12:00 to 12:01, 12:01 to 12:02. No gaps, no overlap |
| **Hopping** | the last 5 minutes, new every minute. They overlap |
| **Session** | as long as somebody is active, until a pause of 30 minutes |
## Which time counts?
A phone has no signal in the tunnel. The click from 12:00 arrives at 12:07. Does it belong to 12:00 or 12:07?
- **Event time:** when it happened. Usually the right one.
- **Processing time:** when you see it. Simple, but wrong after every delay.
With event time you have to decide how long to wait for latecomers. This extra time is called the **grace period**. Longer: more correct. Shorter: sooner finished.
@demo window
## Joining streams
| Join | Example |
|---|---|
| stream with table | add the customer's name to each order |
| stream with stream | click and purchase within 10 minutes |
| table with table | customer and address, always the newest state |
Both sides need the same key and the same number of partitions. Otherwise things that belong together never meet.
~ “A stream is the history, a table is the current state. Stateful work keeps local state, backed by a compacted changelog topic. I window by event time and use a grace period for late events.”
```task w1 | The customer names belong into a topic that works as a table: `names`, compacted. It must be possible to join it with `orders` by the key. Look at `orders` first.
given: topic orders --partitions=4 ; send orders asha=tea
hint: Joining needs the same number of partitions on both sides.
sol:
topic names --partitions=4 --cleanup.policy=compact
```
```quiz You count orders per minute by processing time. The program stands still for ten minutes and then catches up. What does the result look like?
* Ten minutes of nothing, then one huge minute | With event time each order would be in its own minute.
- Correct, only later | Only with event time.
- Orders are missing | They are all there, in the wrong minute.
```
?* Kafka Streams or a simple consumer?
A consumer for single messages: filter, store, call something. Kafka Streams when you have to remember: count, windows, joins.
?* What is the difference between `KStream` and `KTable`?
A stream is all events. In a table a new value replaces the old one with the same key.
? What is Kafka Connect?
A service that runs ready-made connectors. Sources bring data into Kafka, sinks take it out. It looks after offsets, retries and the spread over machines.
? What is change data capture?
You read the change log of a database and turn every change into an event. The program that writes to the database needs no change.
? Where does Kafka Streams keep its state?
In a local store on disk, RocksDB by default, and as a backup in a compacted changelog topic.
? What do you do with events that come late?
Event time and a grace period. What comes even later is dropped or corrected separately.
? Kafka Streams or Flink?
Streams is a library in your own Java program and only knows Kafka. Flink is a cluster of its own, with SQL, many sources and more for very big states.
?+ What does co-partitioning mean?
Both topics of a join have the same key, the same number of partitions and the same way of dividing. Then matching keys lie with the same worker.
