= A diary, a letterbox and a loudspeaker all pass on news. Nobody asks which is **better**. You ask: does it have to stay, who reads it, and how often?
## Side by side
| | Kafka | RabbitMQ | Amazon SQS | Redis Streams |
|---|---|---|---|---|
| Idea | a log that stays | a post office with rules | a queue as a service | a log in memory |
| After reading | stays | gone | gone | stays until you trim it |
| Read again | yes | no (except its streams) | no | yes |
| Order | per partition | per queue with one reader | only FIFO queues | per stream |
| Distribution rules | by key | many: patterns, priorities, delays | few | few |
| Speed | millions per second | tens of thousands | very high, more delay | very high |
| Work for you | much, or paid | medium | none | little, if you have Redis |
| Choose it for | many readers, big streams, replay | jobs with rules | jobs on AWS | small streams |
## Three questions decide
@demo choose
## Patterns that Kafka is used for
**Events between services.** Each says what happened. Others react. Nobody waits.
**Saga.** An order needs payment, stock and shipping, each with its own database. There is no common transaction. So there is one step after the other, and for each one a **step back**: if the stock is empty, the payment is returned.
- *Choreography:* each service listens and reacts. Simple for 3 steps, hard to follow for 10.
- *Orchestration:* one service is the conductor. Clearer, but it is a central point.
**CQRS.** Write to one place, read from another. The events fill a search index, for example, that answers questions quickly.
**Event sourcing.** You store only the events. The state is calculated from them. Kafka can be the way there, but finding “all events of order 981” is hard in it. For that, a database is better.
**Pipelines.** Clicks, logs and changes from databases go to the data warehouse.
## Mistakes that are made often
- **Kafka as a telephone.** You write a question and wait for the answer in another topic. Simply call.
- **One topic for everything.** Then everybody reads everything and throws most away.
- **One topic per customer.** Thousands of topics. The customer belongs in the key.
- **Kafka for ten messages an hour.** A table does it.
- **Commands dressed as events.** `SendEmailNow` ties the writer to the reader again.
~ “I take Kafka when several consumers need the same events, when volume is high, or when I need replay. For plain background jobs, SQS or RabbitMQ is simpler. If the caller needs an answer now, it's a normal API call.”
```task a1 | Two services, `mail` and `stats`, both need every order. The service `mail` runs twice, as `m1` and `m2`. `stats` has one reader, `s`. Let all of them join `orders`.
given: topic orders --partitions=2
hint: One group for each service.
sol:
join mail m1 orders
join mail m2 orders
join stats s orders
```
```quiz A shop sends 500 emails a day after orders. There is one service and PostgreSQL, nothing else. What do you take?
* A table with open jobs, or a simple queue | Kafka would be far too much here.
- Kafka, because it can grow | You pay for years for something you may never need.
- Redis Pub/Sub | Whoever isn't listening misses the email.
```
?* Kafka or RabbitMQ?
Kafka for events that many read, that stay and that come in masses. RabbitMQ for jobs with rules: priorities, delays, routing.
? Kafka or SQS?
SQS needs no care at all and is fine for jobs. Kafka when there are several readers, order per key, or replay.
?* What is a saga?
A long process over several services without a common transaction. Each step has a counter-step that makes it good again.
? Choreography or orchestration?
Few steps: everybody reacts to events. Many steps: one conductor that knows where things stand.
? What is event sourcing?
The events are the truth, and the state is calculated from them. You get a full history, and pay with more complicated reading and changing.
? What does event-driven mean, and what does it cost?
Services react to events and don't call each other. Loose, but delayed, and harder to follow. A common id in every event helps.
?+ How do you follow one order through five services?
A correlation id in the headers of every message, in all logs, and a tracing tool such as OpenTelemetry.
