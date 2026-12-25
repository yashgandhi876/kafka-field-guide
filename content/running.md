= A cluster is like a warehouse with several halls. Somebody must check whether the goods come in faster than they go out, whether each hall has a spare, and who has a key.
## What to look at
| Number | Good | What is wrong otherwise |
|---|---|---|
| consumer lag | stays small, or shrinks | readers too slow or stuck |
| under-replicated partitions | 0 | a broker is down or can't keep up |
| offline partitions | 0 | no leader: neither reading nor writing |
| under min ISR | 0 | `acks=all` is being refused |
| active controllers | exactly 1 | the cluster has no head |
| free disk space | over 20 % | a full disk stops the broker |
| idle time of request threads | over 30 % | the broker is overloaded |
> If you may only have one alarm, take the lag. It shows every fault that customers notice. If you may have two, add under-replicated partitions.
## How much space?
@demo size
**Data per second × time to keep × number of copies**, plus a third as reserve. The network counts as well: every byte comes in once, goes to the other copies and to every group.
## Updating without a break
One broker after the other: stop it, update it, start it, and **wait until all copies are in sync again**. Only then the next one. With 3 copies and a minimum of 2, nobody notices.
```kafka Broker by broker
topic orders --partitions=3 --min.insync.replicas=2
stop 1
send orders asha=tea ben=tea chitra=tea
start 1
stop 2
send orders asha=cake ben=cake chitra=cake
start 2
describe orders
wait 5m
describe orders
```
A broker that comes back doesn't lead anything at first. After a few minutes Kafka gives the leadership back to the preferred ones, so that the load is spread again.
## Security
| Question | Answer |
|---|---|
| Can somebody listen in? | encryption with **TLS** |
| Who are you? | **SASL** (password as SCRAM, OAuth, Kerberos) or certificates (**mTLS**) |
| What may you do? | **ACLs**: “billing may read orders” |
| Who takes too much? | **quotas** for each client |
A fresh Kafka has none of these switched on. It doesn't encrypt what lies on the disk. That is the job of the disk or of the producer.
## Two regions
- **One cluster over three zones** of a region: the usual way. Copies are written at the same time, nothing is lost.
- **Two clusters**, copied with MirrorMaker 2: for a second region. The copy is a little behind, so in a disaster the last seconds are lost.
One cluster over far distances is seldom a good idea: every `acks=all` would wait for the long way.
## Run it yourself?
Amazon MSK, Confluent Cloud, Aiven and others run Kafka for you. You still decide on partitions, keys, retention and groups. Those are the things in this guide.
## The versions
| Version | What it brought |
|---|---|
| 3.9 (Nov 2024) | the last with ZooKeeper, tiered storage ready |
| 4.0 (Mar 2025) | **no more ZooKeeper**, new rebalance protocol ready, `linger.ms` is 5 |
| 4.1 (Sep 2025) | share groups as a preview |
| 4.2 (Feb 2026) | **share groups ready for production** |
| 4.3 (2026) | better limits for share groups, headers in Streams stores |
| 4.4 (Oct 2026) | dead letter topics for share groups |
Whoever is on an older version with ZooKeeper must first go to 3.9 and move to KRaft there. Only then to 4.x.
~ “First I watch consumer lag and under-replicated partitions. I size disk as throughput times retention times replication. Upgrades go broker by broker, and I wait for a full ISR each time. Security is TLS, SASL or mTLS, and ACLs.”
```task o1 | Broker 2 needs an update. Take it down, write `asha=tea` meanwhile, bring it back, and make sure that the leadership is where it was before.
given: topic orders --partitions=3 --min.insync.replicas=2
hint: The preferred leader gets its place back after five minutes.
then: describe orders
sol:
stop 2
send orders asha=tea
start 2
wait 5m
```
```quiz A producer writes 10 MB per second. You keep 7 days, with 3 copies. How much disk space is that, without a reserve?
* About 18 TB | 10 MB × 604,800 s ≈ 6 TB, times 3.
- About 6 TB | That is one copy.
- About 200 GB | That would be less than a day.
```
?* Which numbers do you watch on Kafka?
Consumer lag, under-replicated and offline partitions, partitions under min ISR, disk space, how busy the brokers are, and error rates of the producers.
?* How do you secure a Kafka cluster?
TLS for the way, SASL or certificates for who you are, ACLs for what you may do, and quotas against overload.
? How do you calculate the disk space?
Data per second times retention times copies, plus a reserve. Compression makes it smaller.
? How do you update a cluster without a break?
One broker after the other, and wait each time until nothing is under-replicated. Raise the feature version of the cluster at the very end.
? How do you run Kafka over two regions?
Usually two clusters with MirrorMaker 2. The second is a bit behind. Within one region, one cluster over three zones.
? A disk is getting full. What do you do at once?
Lower the retention of the biggest topic: old segments go within minutes. Never delete files by hand. Then add space or brokers.
? You add a broker. Does it take over work by itself?
No. Only new partitions land on it. Existing ones you must move with a reassignment, or with a tool such as Cruise Control.
?+ How many partitions can a cluster have?
With KRaft, hundreds of thousands and more are possible. A single broker usually has a few thousand. More partitions make failures take longer.
