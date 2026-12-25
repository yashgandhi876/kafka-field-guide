= Think of a **diary on the kitchen table**. Whoever has news writes it on the next free line. Nobody tears a page out after reading. Each person in the family has a bookmark of their own and reads when it suits them. **Kafka** is such a diary for programs.
## The problem Kafka solves
A customer orders tea. Payment, the kitchen, the email service and the statistics all want to know. If the order service calls all four, it has to know all four, wait for all four, and it fails when one of them is down.
With Kafka, the order service writes **one line**: “order 981 was placed”. It doesn't know who reads it. Next month a fifth program may read along, and nobody has to touch the order service.
This way of working is called **publish/subscribe**, short pub/sub. The writer is the **producer**. The reader is the **consumer**. The named diary is a **topic**. One line in it is a **message**, also called a record or an event.
@demo styles
## What makes Kafka different
| | Queue | Classic pub/sub | Kafka |
|---|---|---|---|
| Who gets a message? | one of the readers | everybody who is there right now | every **group**, and in it one reader |
| After reading | gone | gone | still there, 7 days unless you change it |
| Somebody was away | the message waits | missed | reads on at the bookmark |
| Read it again | no | no | yes, any time |
| Examples | RabbitMQ, SQS | Redis Pub/Sub, SNS | Kafka, Redpanda |
> Kafka is pub/sub **between** groups and a queue **within** a group. And it keeps what was written.
## Try it: a small Kafka in this page
Press **Run**. The box holds a small Kafka with three servers. The commands are short words of our own, so that you can think about Kafka and not about the tools. What they do is what a real Kafka does. We compared it with Kafka 4.4.
```kafka Write and read
topic orders
send orders tea
send orders cake
read orders
```
The picture below shows the topic afterwards. The small number is the **offset**: the place of a message in the line. It starts at 0 and never changes.
Reading takes nothing away:
```kafka Two groups read the same message
topic orders
join billing a orders --auto.offset.reset=earliest
join stats x orders --auto.offset.reset=earliest
send orders tea
poll billing a
poll stats x
read orders
```
## The commands
| Command | What it does |
|---|---|
| `topic orders --partitions=3` | creates a topic |
| `send orders asha=tea` | writes a message with the key asha. Without `=` it has no key |
| `read orders` | shows everything that is stored |
| `join billing a orders` | the reader a joins the group billing |
| `poll billing a` | a fetches what is new |
| `commit billing a` | a saves the bookmark |
| `group billing` | shows bookmarks and who reads what |
| `leave`, `crash billing a` | a says goodbye, or simply falls silent |
| `stop 1`, `start 1` | a server goes down or comes back |
| `wait 45s` | the clock moves on |
| `describe orders` | which server holds what |
More come later, each in its chapter.
## When not to use it
- **You need an answer at once.** “Is this seat free?” is a question. Use a normal call.
- **You have a few small jobs.** A table in your database or a simple queue is less work.
- **You want to search.** Kafka can't answer “all orders above ₹500”. It hands you the lines in order.
The price of pub/sub: the others know it a moment **later**. For that moment, two services see different truths. This is called eventual consistency.
~ “Kafka is a distributed, append-only log. Producers append events to topics, consumer groups read them independently at their own pace, and messages stay until retention ends, so you can replay them.”
```task b1 | Create a topic `payments` and write the two messages `paid` and `refund` into it, in this order.
hint: One command creates it, and send may be used twice.
sol:
topic payments
send payments paid
send payments refund
```
```task b2 | The group `mail` starts today and also wants the messages from before. Let the reader `m` join the topic `orders` in this group and fetch everything.
given: topic orders ; send orders tea ; send orders cake
other: topic orders ; send orders milk
state: both
hint: Without a word from you, a new group begins at the end. The setting is `--auto.offset.reset`.
sol:
join mail m orders --auto.offset.reset=earliest
poll mail m
```
```quiz A consumer has read a message. What happens to the message?
* Nothing, it stays until its time is up | Only the reader's bookmark moves.
- It is deleted | That is how a queue works.
- It is hidden from all other groups | Groups know nothing of each other.
```
?* What is Apache Kafka, and when would you use it?
A distributed log. Services write events to topics, and others read them at their own pace. Good for many readers of the same events, for big streams, for moving data between systems, and when you want to read the past again.
?* How is Kafka different from a message queue?
A queue removes a message once it is done. Kafka keeps it, and each group only moves its own bookmark. So many groups can read the same data, and you can go back.
?* What is pub/sub, and how does Kafka do it?
The writer publishes to a topic without knowing the readers. In Kafka every consumer group gets every message, and inside a group each message goes to one member.
?* Does Kafka delete a message after it was read?
No. Only the retention setting removes data, by default after 7 days.
? What does loose coupling cost you?
The others learn it later, messages may come twice, and an error is harder to follow through several services.
? Do consumers get pushed, or do they pull?
They pull. A slow reader isn't flooded, it only falls behind.
?+ When would you advise against Kafka?
For question and answer, for a handful of jobs, or when a team has nobody to look after a cluster.
