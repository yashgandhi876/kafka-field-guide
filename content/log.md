= One checkout in a supermarket is slow. So there are several lanes. In each lane, people are served in order. Between lanes there is no order: who came first in lane 2 may be done before somebody in lane 1. **Partitions** are the lanes of a topic.
## A topic is split into partitions
Each **partition** is a line of its own, with its own offsets. New messages are always added at the end. The partitions lie on different servers, so the work is shared.
```kafka Three partitions
topic orders --partitions=3
send orders asha=tea ben=cake chitra=milk asha=pay
read orders
```
Look at the two messages of Asha. They are in the same partition, one behind the other. That is no accident.
## The key decides
`asha=tea` has the **key** asha and the **value** tea. Kafka turns the key into a number and takes the rest of a division by the number of partitions: `murmur2(key) % 3`. The same key always gives the same rest.
@demo keys
Without a key, the producer fills a batch for one partition and then moves to another one. All partitions fill up evenly, but there is no order you can count on. (The small Kafka here simply takes turns.)
> Order is only promised **inside one partition**. What has to stay in order needs the same key.
| What must stay in order? | Good key |
|---|---|
| all steps of one order | the order number |
| the account movements of one customer | the account number |
| nothing | no key |
## Adding partitions breaks the rule
You can add partitions, but never remove any. And there is a trap:
```kafka Before and after
topic orders --partitions=3
send orders ben=first
partitions orders 5
send orders ben=second
read orders
```
Ben's messages lie in two partitions now, because the division has a new divisor. The old ones don't move. For a moment, the second may be handled before the first. So choose the number with room to grow, or make a new topic and copy.
## How many partitions?
Two questions give you a lower limit:
1. **Speed.** You need 60 MB per second, and one partition does 10 MB in your test: at least 6.
2. **Readers.** In a group, one partition goes to one reader. If you want 12 readers at the busiest time: at least 12.
Take the bigger number and add some room. Each partition also costs something: open files, memory, and time when a server fails. 12 is a nice number: 2, 3, 4 and 6 readers share it evenly. Thousands “just in case” is a mistake.
## A hot partition
One big customer sends half of all messages. All of them have the same key, so one partition is overloaded while the others sleep.
- Choose a finer key, for example the order and not the customer.
- Add a number to the big key: `bigshop-1` to `bigshop-8`. The order between them is lost.
- Give the big customer a topic of its own.
## What is in a message
A **key**, a **value**, a **time**, and small extras called **headers**. For Kafka, key and value are only bytes. What they mean is agreed between writer and reader (chapter 13). The biggest size is about 1 MB. For a video, store the file elsewhere and send its address.
~ “A partition is the unit of order and of parallelism. The key picks the partition, so events with the same key stay in order. More partitions allow more consumers, but adding some later changes where keys go.”
```task l1 | Create a topic `rides` with 4 partitions. Write `start` and then `stop`, so that both stay in order for the ride `r7`.
hint: The part before = is the key.
sol:
topic rides --partitions=4
send rides r7=start
send rides r7=stop
```
```task l2 | `orders` has become too small. Give it 6 partitions, then send `asha=new`.
given: topic orders --partitions=3 ; send orders asha=old
hint: The command is called partitions.
after: Look at the picture: did Asha's messages stay together?
sol:
partitions orders 6
send orders asha=new
```
```quiz Two messages with different keys lie in different partitions. Which one is read first?
* Nobody can say | There is no order between partitions.
- The one with the smaller offset | Offsets count for each partition on its own.
- The one that was written first | Only true inside one partition.
```
?* What are topics, partitions and offsets?
A topic is a named stream. It is split into partitions, each an ordered log. The offset is the place of a message in its partition.
?* How does Kafka guarantee the order of messages?
Only inside a partition. Give messages that belong together the same key, so they land in the same one.
?* What is the message key for?
It chooses the partition, and so the order. With compaction it is also the identity: the newest value for each key stays.
?* How do you choose the number of partitions?
From the speed you need and the most readers you want at once. Take the bigger number, with some room. You can add later, but keys then move.
? Can you reduce the number of partitions?
No. Make a new topic and copy the messages.
?* What do you do about a hot partition?
Find a better key, split the big key with a number at its end, or give it its own topic.
? Where does a message without a key go?
The producer fills a batch for one partition, then picks another. It prefers servers that answer quickly.
? How do you send something bigger than 1 MB?
Store it elsewhere, for example in S3, and send the address. Raising the limits is possible, but slows everybody down.
?+ You need order for the whole topic. What then?
One partition, and so one reader. Usually order per customer or per order is enough. Ask what really has to be in order.
