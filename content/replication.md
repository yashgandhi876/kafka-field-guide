= Keep an important notebook on three desks. One is the **original**: only here you write. The other two copy line by line. If the original burns, one of the copies takes its place. But only one that was up to date.
## Brokers, leaders, followers
A Kafka server is a **broker**. Several brokers form a **cluster**. Every partition lies on several brokers. The number is the **replication factor**, usually 3.
For each partition one broker is the **leader**. All writing goes there. The **followers** copy.
```kafka Who leads?
topic orders --partitions=3 --replicas=3
describe orders
stop 1
describe orders
```
Every broker leads some partitions and follows in others. So the work is spread. When broker 1 goes down, another one takes over within seconds, and nothing is lost.
## Who is up to date? The ISR
**ISR** stands for in-sync replicas: all copies that keep up, with the leader among them. Whoever hasn't caught up for 30 seconds is taken off the list. Only members of the list can become leader.
Two numbers belong to it:
- **Log end offset:** where the next message will be written.
- **High watermark:** up to here **all** copies in sync have everything. Readers only see messages below it.
So nobody ever reads a message that could vanish with the leader.
@demo replica
## `acks` and `min.insync.replicas`
`acks=all` waits for all copies **in the ISR**. But what if the ISR has shrunk to the leader alone? Then “all” is one. So there is a second setting: `min.insync.replicas` says how many copies there must be at least. Otherwise Kafka refuses to write.
```kafka Rather refuse than lose
topic orders --replicas=3 --min.insync.replicas=2
send orders tea
stop 1
send orders cake
stop 2
send orders milk
read orders
```
> The recipe: **3 copies, `min.insync.replicas=2`, `acks=all`**. One broker may fail and everything goes on. If two fail, you can still read, but not write.
The default of `min.insync.replicas` is 1. You have to set it yourself.
```quiz 3 copies, `min.insync.replicas=3`, `acks=all`. What is wrong with this?
* One broker down, and nobody can write any more | Every update of a broker would be an outage.
- Nothing, it is the safest | Safe against loss, but it falls over at once.
- It is slower than 2 | `acks=all` always waits for the whole ISR, whatever the minimum is.
```
## If no good copy is left
All brokers of the ISR are down. A copy that is behind is still alive. Two choices:
- **Wait** until a good one is back. This is the default. The partition is down until then.
- **Unclean leader election:** take the one that is behind. It goes on at once, but the messages it didn't have are lost.
For payments you wait. For measurements of a thermometer you may prefer to go on.
## Who runs the cluster? KRaft
A few brokers, usually 3, are also **controllers**. They hold the list of all topics, leaders and brokers, and choose new leaders. They agree with a vote, the Raft protocol. In Kafka this is called **KRaft**. It keeps the list in a log of its own, `__cluster_metadata`.
Until version 3.9 a second system was needed for this: ZooKeeper. **Since Kafka 4.0 it is gone.** Whoever still learns ZooKeeper learns history.
Three controllers survive the loss of one, five survive two. There must always be more than half.
## Racks and data centres
Tell each broker with `broker.rack` where it stands. Kafka then puts the copies in different places. In the cloud, these are the availability zones. With `client.rack`, a reader can read from a copy nearby.
~ “Each partition has one leader and followers. The ISR is the set that's caught up. With replication factor 3, min.insync.replicas 2 and acks=all, a write is confirmed only when at least two brokers have it. So one can fail without losing data or stopping writes.”
```task s1 | Create the topic `payments` by the safe recipe: 3 partitions, 3 copies, and writing only if at least 2 copies are in sync.
hint: Three options with --.
sol:
topic payments --partitions=3 --replicas=3 --min.insync.replicas=2
```
```task s2 | Writing to `orders` fails. Look at `describe orders`, repair as little as needed, and then write `asha=tea`.
given: topic orders --min.insync.replicas=2 ; stop 1 ; stop 3
hint: One of its brokers must come back. As small a repair as possible means: only one. Take 1.
sol:
start 1
send orders asha=tea
```
?* What are replication factor and ISR?
The factor is the number of copies. The ISR are those copies that keep up with the leader. Only they can take over.
?* How do `acks=all` and `min.insync.replicas` work together?
`acks=all` waits for all copies in the ISR. The minimum makes sure that these are enough. If there are fewer, the producer gets `NotEnoughReplicasException`.
?* What happens when a broker fails?
The controller chooses a new leader from the ISR for each partition it led. Producers and readers ask who leads now, and go on.
?* What is KRaft, and why did ZooKeeper go?
Kafka keeps its own metadata in a log and votes with Raft. One system instead of two, quicker changes of leader, more partitions. Since 4.0 there is nothing else.
? What are the high watermark and the log end offset?
Up to the high watermark all copies in sync have the data, and readers see it. The log end is the next free place on a copy.
? What is unclean leader election?
A copy that is behind becomes leader. You are back sooner, but you lose messages. It is off by default.
? Can a reader read from a follower?
Yes, from one in the same rack, with `client.rack` and a selector on the brokers. It saves cost between zones. Writing always goes to the leader.
? How many brokers and controllers do you need at least?
Three brokers for three copies. Three controllers, so that one may fail. In production, controllers often run on their own machines.
?+ What are eligible leader replicas?
Since 4.0 the controller also remembers copies that left the ISR but surely have everything up to the high watermark. After several failures one of them can take over safely. New clusters have it switched on since 4.1.
