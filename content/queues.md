= In a supermarket each lane has one cashier. An extra cashier without a lane has nothing to do. In a bank there is **one** line for all counters: whoever is free takes the next person. A normal group is the supermarket. A **share group** is the bank.
## Why something new?
In a consumer group, one partition goes to one reader. With 3 partitions, at most 3 work. If one job takes long, all behind it wait. That is right when the order counts. But when you want to shrink pictures or send emails, you would like 50 workers for 3 partitions.
**Share groups** make this possible. They are also called “Queues for Kafka”. They were a preview for a while and are ready for production since **Kafka 4.2**.
```kafka Three workers, one partition
topic mails
share mailers a mails
share mailers b mails
share mailers c mails
send mails m1
send mails m2
send mails m3
take mailers a
take mailers b
take mailers c
```
All three have something to do, although there is only one partition. Here the one who asks gets the next message. In a real Kafka several workers wait at the same time, and it is not fixed who gets which. A new share group begins at the end, like any other: it doesn't see older messages unless you set `share.auto.offset.reset`.
## Each message is ticked off by itself
A worker **takes** a message. For 30 seconds it is locked for others. Then it says what became of it:
| Answer | Meaning |
|---|---|
| **accept** | done |
| **release** | not now, give it to somebody else |
| **reject** | nobody can do this, away with it |
| **renew** | I need more time (since 4.2) |
```kafka Taken, and then silence
topic mails
share mailers a mails
share mailers b mails
send mails m1
take mailers a
crash mailers a
take mailers b
wait 30s
take mailers b
accept mailers b mails-0@0
```
If a worker crashes, the message is free again after the 30 seconds. Kafka counts the tries. After the fifth it gives up, so that a poison pill doesn't go round forever. Since Kafka 4.4, such messages can go to a dead letter topic by themselves, if you switch that on.
@demo share2
## Which one do I take?
| | Consumer group | Share group |
|---|---|---|
| Order | yes, per partition | **no** |
| Most readers at work | number of partitions | as many as you like |
| What is saved | one bookmark per partition | the state of each message |
| One slow message | holds up its partition | holds up nobody |
| Good for | events of an account, streams | jobs that don't depend on each other |
> Does the order matter? Then a consumer group. Is each message a job for itself? Then a share group.
Exactly once isn't possible with share groups. A job may come twice, so here too: double work must do no harm.
~ “Share groups, production-ready since Kafka 4.2, give queue semantics: many consumers on one partition, a lock and an acknowledgement per record, and a delivery count. You lose ordering, so I use them for independent jobs.”
```task q1 | The workers `a` and `b` are in the share group `mailers`. `a` takes a message and manages it. `b` takes the next one and can't do it now, somebody else should.
given: topic mails ; share mailers a mails ; share mailers b mails ; send mails m1 ; send mails m2
hint: accept and release need the name that take has shown, for example mails-0@0.
then: take mailers a
sol:
take mailers a
take mailers b
accept mailers a mails-0@0
release mailers b mails-0@1
```
```quiz 4 partitions, 20 workers, each job takes ten seconds, the order doesn't matter. What fits?
* A share group with 20 workers | All 20 work.
- A consumer group with 20 readers | 16 of them would have nothing to do.
- 20 consumer groups | Then every job is done 20 times.
```
?* What are share groups?
Groups in which many readers share the same partition. Each message is locked, confirmed and counted by itself. No order. Ready since Kafka 4.2.
? How does a share group differ from a consumer group?
No fixed partition for a reader, no single bookmark, more readers than partitions, and single messages can be given back.
? What happens when a worker crashes?
The lock runs out after 30 seconds by default. Then somebody else gets the message, and the count of tries goes up.
? Do share groups replace RabbitMQ?
For simple queues of jobs often yes, if you have Kafka already. RabbitMQ still has more: priorities, delays, and rules for distributing.
?+ How did people solve this before share groups?
More partitions than needed, or several threads behind one reader, with a list of what is done. Both are more work.
