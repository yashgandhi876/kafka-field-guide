= You owe a friend money and send an envelope: the notes **and** the slip “debt paid” in the same envelope. Either both arrive or nothing does. A Kafka **transaction** is such an envelope: results and bookmarks arrive together, or not at all.
## The problem
A program reads from `orders`, calculates, and writes to `bills`. There are two steps: write the result, save the bookmark. If it crashes in between, the bill is written, but the order comes again. So there are two bills.
## The transaction
```kafka All or nothing
topic bills
begin job1
send bills asha=250 --tx=job1
read bills --committed
end job1 commit
read bills --committed
```
Before the end, a careful reader sees nothing. Afterwards it sees everything at once. In the picture you find the ✓: Kafka writes a small mark into the partition. It takes up an offset, but no reader gets to see it.
```kafka Called off
topic bills
begin job1
send bills asha=250 --tx=job1
end job1 abort
read bills --committed
read bills
```
The message is **still in the log**, crossed out. A reader only skips it if it asks to: `isolation.level=read_committed`. The default is `read_uncommitted`, and it sees everything.
! The most frequent mistake: the producer uses transactions, but the reader leaves `isolation.level` as it is. Then it was all for nothing.
## Results and bookmark together
```kafka Read, calculate, write
topic orders
topic bills
join billing a orders --auto.offset.reset=earliest
send orders asha=tea
poll billing a
begin job1
send bills asha=250 --tx=job1
bookmark job1 billing a
end job1 commit
group billing
```
The bookmark is a message in a topic too. So it can go into the same envelope. This is Kafka's **exactly once**: read, calculate, write, all inside Kafka. Kafka Streams does it with a single setting.
@demo envelope
## The old one wakes up
A program hangs, another one takes over its work. Then the old one wakes up and writes on. Now two are writing.
Every transactional producer has a fixed `transactional.id`. When a new one signs in with the same id, it gets a higher number, the **epoch**. Whoever comes with the old number is refused. This is called **fencing**.
## The honest limit
Kafka can only put into the envelope what is **in Kafka**. If your program charges a card or writes to a database, Kafka can't undo that. There you need the idempotent consumer from chapter 6.
## The outbox: database and Kafka together
A service saves an order in its database and then sends an event. It crashes in between. The order exists, but nobody hears of it. The other way round is no better.
@demo outbox
1. In **one** database transaction, save the order and also a row in the table `outbox`: “tell Kafka about order 981”.
2. A second program reads the table and writes to Kafka. Often it reads the log of the database: that is called **change data capture**, for example with Debezium.
3. When Kafka has confirmed, the row is ticked off.
If it crashes between 2 and 3, the event goes out twice. It is never lost, and an idempotent reader doesn't mind.
> Never write to a database and to Kafka one after the other and hope. That is the **dual write** problem.
~ “Exactly-once in Kafka means an idempotent producer plus transactions that cover output records and consumer offsets, read with read_committed. It ends at Kafka's border. For a database I use the outbox pattern and an idempotent consumer.”
```task e1 | Write `asha=100` and `ben=200` to `bills`, so that a careful reader sees either both or none. Finish so that both count. Call the transaction `job1`.
given: topic bills --partitions=2
hint: begin, two times send with --tx=, end … commit.
then: read bills --committed
sol:
begin job1
send bills asha=100 --tx=job1
send bills ben=200 --tx=job1
end job1 commit
```
```task e2 | `a` has fetched an order. Write `bill` with the key `asha` to `bills` and save the bookmark of `billing`, both in the transaction `job1`.
given: topic orders ; topic bills ; join billing a orders --auto.offset.reset=earliest ; send orders asha=tea ; poll billing a
hint: The command for the bookmark in a transaction is `bookmark`. A normal commit would be outside the envelope.
then: read bills --committed ; group billing
sol:
begin job1
send bills asha=bill --tx=job1
bookmark job1 billing a
end job1 commit
```
```quiz Your consumer charges credit cards. Can Kafka transactions make sure that no card is charged twice?
* No, the card is outside Kafka | Use an id for each payment, which the payment service recognises.
- Yes, that is what exactly once means | Only for reading and writing inside Kafka.
- Yes, if the consumer uses `read_committed` | It then skips called-off messages, no more.
```
?* How does exactly once work in Kafka?
The idempotent producer removes doubles from retries. A transaction joins result messages and offsets. Readers with `read_committed` only see what is finished.
?* What is the transactional outbox pattern?
The event is stored as a row in the same database transaction as the data. A second program brings it to Kafka. So neither can be missing.
? What does `isolation.level` do?
`read_committed` gives only finished transactions, and nothing behind one that is still open. `read_uncommitted`, the default, gives everything.
? What is fencing?
A newer producer with the same `transactional.id` gets a higher epoch. The old one is refused from then on.
? What do transactions cost?
Some more time, because readers wait until the end, and extra marks. Put many messages into one transaction, then it hardly counts.
? What does an open transaction do to readers?
Readers with `read_committed` stop before it, up to the last stable offset. A forgotten one is ended by the server after a minute by default.
?+ When would you not use exactly once?
When the result goes into a database or to another service anyway. Then at least once with an idempotent consumer is simpler and does the same.
