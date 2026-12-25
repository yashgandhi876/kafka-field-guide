= Four people sort the post, and one goes home. The pigeonholes of that person must be shared out again. In the old days everybody dropped everything and they started from zero. Today only the pigeonholes without an owner move. This sharing out is a **rebalance**.
## When does it happen?
- A reader joins or leaves, for example when you put a new version live.
- A reader crashes or hangs.
- The topic gets more partitions.
```kafka Somebody goes home
topic orders --partitions=4
join billing a orders
join billing b orders
leave billing a
```
```kafka Somebody just vanishes
topic orders --partitions=2
join billing a orders --auto.offset.reset=earliest
join billing b orders --auto.offset.reset=earliest
send orders asha=tea ben=cake
crash billing a
wait 45s
poll billing b
```
Whoever leaves properly says goodbye, and the others go on at once. After a crash the group waits for **45 seconds** first. So shut down properly: call `close()`.
## Two ways to be thrown out
| | Signs of life | Work |
|---|---|---|
| Who watches? | the group coordinator, a broker | the consumer itself |
| What is checked? | a small “I am here” every 3 s | is `poll()` called again in time? |
| Limit | `session.timeout.ms`, 45 s | `max.poll.interval.ms`, 5 min |
| Typical cause | crash, network, memory full | the work for one batch takes too long |
The second one is the classic trap. The reader is healthy, but needs six minutes for 500 messages. The group thinks that it hangs and gives its partitions away. The next one gets the same messages, needs six minutes too, and so on, forever.
**What helps:** fetch fewer at a time (`max.poll.records`), make the work faster, or raise the limit.
## Old way, new way
@demo rebal
| | Eager | Cooperative | New protocol (KIP-848) |
|---|---|---|---|
| What stops? | the whole group | only partitions that move | only partitions that move |
| Who decides? | one of the readers | one of the readers | the **server** |
| Rounds | one, everybody waits | two | step by step, for each reader on its own |
| How | `RangeAssignor` | `CooperativeStickyAssignor` | `group.protocol=consumer` |
The new protocol is finished since Kafka 4.0. On the reader you must still switch it on: the default is `classic`.
! Before a partition is taken away, save the bookmark for it. Otherwise the next reader does the last few messages again.
```kafka What was not saved is done again
topic orders
join billing a orders --auto.offset.reset=earliest
send orders tea
send orders cake
poll billing a
leave billing a
join billing b orders --auto.offset.reset=earliest
poll billing b
```
## A name badge: static membership
In Kubernetes a new version restarts one copy after the other. Every restart means two rebalances: one for going, one for coming. Give each reader a fixed name with `group.instance.id`. If it is back within 45 seconds, it gets its old partitions and nobody else notices.
The other side of it: a reader with a badge that really died is only missed after the 45 seconds, even if it closed properly.
~ “A rebalance redistributes partitions when members or partitions change. Eager rebalancing stops the whole group, cooperative only moves what has to move, and with KIP-848 the broker computes the assignment. For rolling deploys I add static membership.”
```task r1 | `a` has crashed. Let enough time pass for the group to notice, and let `b` fetch and save what `a` left behind.
given: topic orders --partitions=2 ; join billing a orders --auto.offset.reset=earliest ; join billing b orders --auto.offset.reset=earliest ; send orders ben=tea chitra=cake asha=milk ; crash billing a
state: both
hint: The group notices after `session.timeout.ms`. In which second is that?
sol:
wait 45s
poll billing b
commit billing b
```
```task r2 | Reader `a` is to go home now, without messages being handled twice by `b`. `a` has already done what it fetched.
given: topic orders ; join billing a orders --auto.offset.reset=earliest ; join billing b orders --auto.offset.reset=earliest ; send orders tea ; send orders cake ; poll billing a
hint: First save, then say goodbye.
then: poll billing b
sol:
commit billing a
leave billing a
```
```quiz A healthy consumer is thrown out of the group again and again. The log says that the time between two polls was too long. What is the best first step?
* Lower `max.poll.records` | Less work per round, so the next poll comes in time.
- Raise `session.timeout.ms` | That is about signs of life. They come from a different thread and are fine.
- Add partitions | The work for each message stays as slow.
```
?* What is a rebalance, and what starts one?
The partitions are shared out again among the members, because one came, left, crashed or was too slow, or because partitions were added.
?* What is the difference between `session.timeout.ms`, `heartbeat.interval.ms` and `max.poll.interval.ms`?
Heartbeats every 3 s show that the process lives. None for 45 s: thrown out. The poll interval of 5 min finds readers that live but don't get on.
?* Which strategies are there for sharing out partitions?
Range, round robin, sticky and cooperative sticky. Range is what you get by default. Cooperative only moves what has to move. In the new protocol the server decides: `uniform` or `range`.
?* What does KIP-848 change?
The broker computes the target, and every member moves towards it step by step. No common waiting point any more. On since 4.0 on the servers, on the reader with `group.protocol=consumer`.
? What is static membership?
A fixed `group.instance.id`. A reader that is back within the session timeout gets its partitions without a rebalance.
? Your group rebalances every few minutes. Why?
Usually the work takes longer than `max.poll.interval.ms`. Also: crashes from too little memory, long pauses, or an autoscaler that adds and removes readers.
? After every deploy some messages are handled twice. Why?
They were handled but not yet saved when the partition moved. Save when partitions are taken away, shut down cleanly, and make double work harmless.
?+ How do you change a running group from eager to cooperative?
In two rounds: first add the new strategy next to the old one on all readers, then take the old one away. The default list already holds range and cooperative sticky, so one round is enough there.
