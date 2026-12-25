= In the interview nobody asks for commands. They tell you about a fault, or they say “design me something”. Here you practise both.
## Find the fault
**“The lag keeps growing.”** One partition or all?
- One: a hot key, or a poison pill in front.
- All: work too slow, too few readers, or constant rebalances. If 1,000 come in per second and you manage 1,500, a backlog of 1.8 million takes an hour.
```kafka Where does it hang?
topic orders --partitions=3
join billing a orders --auto.offset.reset=earliest
send orders asha=1 asha=2 asha=3 asha=4 asha=5 ben=1 chitra=1
poll billing a --max=2
commit billing a
group billing
```
**“Orders are missing.”** Follow the way: does the producer look at errors? Is it `acks=all`, with a minimum of 2? Is the bookmark saved before the work? Was the group off for longer than the retention time? Did a new group begin at `latest`?
**“Everything comes twice.”** Two groups with different names? No commit? Rebalances because of slow work? A producer that calls `send()` twice?
@demo doctor
## Design: an order system
**Ask first:** how many orders, must the order of events be kept, what may be lost, how late may it be?
1. **Order service:** saves the order and an outbox row in one transaction.
2. **Topic `orders`**, key: the order number. So all steps of an order stay in line. 12 partitions, 3 copies, a minimum of 2.
3. **Payment, stock, mail, statistics:** one group each.
4. **Each reader:** at least once, with a table of handled ids.
5. **Errors:** a few tries, then a dead letter topic for each group, with an alarm.
6. **Payment fails:** the event `PaymentFailed`, and the order is cancelled. That is a saga.
Finish with the weak points: what happens if a broker, a reader or the database fails?
## Design: count clicks
A million clicks a second, and a number per page and minute.
- Key: the page. A very popular page becomes a hot partition, so add a number from 0 to 9 to its key and add up at the end.
- `acks=1` may do: a lost click hurts nobody. Say why you decide so.
- Kafka Streams or Flink with windows of one minute by event time, and a grace period of some seconds.
- Results go to a compacted topic, and from there to a database for the charts.
## Tasks
```task x1 | The reader `a` stands still on a broken message (value `???`, key `ben`). Bring the group on: put the message on `orders-dlt` and save the bookmark behind it.
given: topic orders ; topic orders-dlt ; join billing a orders --auto.offset.reset=earliest ; send orders ben=??? asha=tea
hint: Fetch only one message, so that the bookmark stands just behind it.
sol:
poll billing a --max=1
send orders-dlt ben=???
commit billing a
```
```task x2 | Build the topics for an order system: `orders` with 12 partitions, by the safe recipe (3 copies, 2 of them in sync), and `customers` with the same number of partitions, which keeps the newest state for each customer.
hint: `customers` needs `--cleanup.policy=compact`.
sol:
topic orders --partitions=12 --replicas=3 --min.insync.replicas=2
topic customers --partitions=12 --replicas=3 --cleanup.policy=compact
```
```task x3 | Yesterday's version of `stats` calculated wrongly from offset 2 on. Set the bookmark of the group to 2, and let `s` do the rest again and save it.
given: topic orders ; join stats s orders --auto.offset.reset=earliest ; send orders a b c d ; poll stats s ; commit stats s
other: topic orders ; join stats s orders --auto.offset.reset=earliest ; send orders a b c d e f ; poll stats s ; commit stats s
state: both
hint: The reader has to leave first. `reset stats orders 2`.
then: group stats
sol:
leave stats s
reset stats orders 2
join stats s orders
poll stats s
commit stats s
```
```task x4 | Replace the reader `old` by `new` without a gap and without double work. `old` has done what it fetched. `new` should then fetch and save the rest.
given: topic orders ; join billing old orders --auto.offset.reset=earliest ; send orders 1 2 3 4 5 ; poll billing old --max=3
hint: Save, leave, join, fetch, save.
state: both
then: group billing
sol:
commit billing old
leave billing old
join billing new orders
poll billing new
commit billing new
```
```quiz The interviewer asks: “How do you make sure that no order is lost?” What do you begin with?
* The whole way: outbox, acks=all with min ISR 2, commit after the work, retention and alarm for lag | Each station can lose something.
- “Kafka never loses anything” | It does, if you set it up wrongly.
- Exactly-once everywhere | It ends at Kafka's border, and the database is outside.
```
?* The lag keeps growing. How do you look for the cause?
Look per partition. One: hot key or poison pill. All: measure the time per message, look for rebalances, then batches, more readers, more partitions.
?* Orders are missing in production. What do you check?
Errors of the producer, `acks` and minimum ISR, retention against downtime, the moment of the commit, and `auto.offset.reset` for new groups.
? Order per customer and much throughput. How?
Key by customer and many partitions. Inside the reader you may also work on several customers side by side, as long as each customer stays in line.
? Design a pipeline for orders with Kafka.
Outbox, a topic with the order number as key, one group per service, idempotent readers, dead letter topics, saga for failures.
? How do you test a program that uses Kafka?
The logic without Kafka. Then with a real Kafka in a container: send, wait for the result, send the same message twice, and a broken one.
?+ And if the traffic is ten times as much tomorrow?
Partitions and readers are the first limit. Then the database behind them. Kafka itself is seldom the narrow point, and it holds the backlog meanwhile.
