= A worker on a conveyor belt gets a parcel that can't be opened. If the worker tries forever, everything behind it stands still. If it is thrown away, a customer is waiting for nothing. So there is a **table at the side**: put it there, go on, and somebody looks at it later.
## The message that never works
Broken JSON, a customer who doesn't exist: it fails every time. Such a message is called a **poison pill**. The bookmark can't pass it, so its partition stands still. The lag grows on this one partition.
@demo poison
## First ask: will it help to try again?
| Kind | Example | What to do |
|---|---|---|
| passes by itself | database busy, network gone | try again, wait longer each time |
| stays | broken format, unknown customer | don't try again, put it aside at once |
| everything is down | the payment service is off | stop reading until it is back |
The third one is often forgotten. If the payment service is off, **every** message fails. Then an hour later your whole topic lies on the side table. Better: pause and wait.
## The dead letter topic
The side table is a topic of its own, called **dead letter topic** or DLT. The message goes there with notes in the headers: what went wrong, from which topic and which offset.
```kafka Put it aside and go on
topic orders
topic orders-dlt
join billing a orders --auto.offset.reset=earliest
send orders asha=tea ben=%%% chitra=milk
poll billing a
send orders-dlt ben=%%%
commit billing a
group billing
```
! The order matters: **first** write to the DLT, **then** save the bookmark. The other way round, a crash in between loses the message.
Kafka doesn't do this for a normal consumer group. Your program or its framework does. Spring for Kafka tries 10 times by default, then writes a line in its log and skips the message. A DLT you must set up yourself. Kafka Connect and share groups have their own.
> A DLT that nobody looks at is a bin with a nice name. Set an alarm for its first message, repair the cause, and then send the messages again.
## Try again without blocking
Waiting for 10 minutes in the reader blocks the partition, and the group throws the reader out. So there are **retry topics**: the message moves to `orders-retry-1m`, later to `orders-retry-10m`, and at last to the DLT. A reader of its own takes it from there once the time has come.
@demo retries
The price: **the order is lost.** A later message of the same customer may be done first. If that is not allowed, you have to block, or put all later messages with this key aside as well.
```quiz For each account, deposits and withdrawals must be handled in order. One message fails. What fits?
* Try again on the spot, and then put all later ones of this account aside too | The order in the account stays right.
- A retry topic for the failed message | The next withdrawal would overtake the deposit.
- Skip it | Then the balance is wrong forever.
```
## Before the message even reaches you
If the bytes can't be turned into an object, the error comes up inside `poll()`. Your own code never sees the message, and the next `poll()` fails at the same place. So catch the error in the deserializer itself, and send the raw bytes to the DLT. In Spring this is the `ErrorHandlingDeserializer`.
~ “I separate errors that pass from errors that stay. Transient ones get a few retries with growing pauses, permanent ones go to a dead letter topic with the reason in the headers, and then the offset is committed. If a whole dependency is down, I pause the consumer instead.”
```task d1 | `a` has fetched three orders. The one with the value `???` can't be read. Put it on `orders-dlt` with the same key, then save the bookmark.
given: topic orders ; topic orders-dlt ; join billing a orders --auto.offset.reset=earliest ; send orders asha=tea ben=??? chitra=milk ; poll billing a
hint: First write it away, then commit.
sol:
send orders-dlt ben=???
commit billing a
```
```task d2 | The fault is repaired. Let the reader `fix` in the group `repair` fetch what lies on `orders-dlt`, send it to `orders` again with the value `tea`, and save the bookmark of `repair`.
given: topic orders ; topic orders-dlt ; send orders-dlt ben=???
hint: A new group that begins at the start. Its messages are older than itself.
sol:
join repair fix orders-dlt --auto.offset.reset=earliest
poll repair fix
send orders ben=tea
commit repair fix
```
?* What is a dead letter topic, and how do you build one?
A topic for messages that keep failing. After a few tries the consumer writes the message there with the reason, then saves its bookmark and goes on.
?* One bad message crashes your consumer again and again. What do you do?
Catch the error, also while the bytes are being read. Try a few times, then dead letter topic. Look at the cause and send it again.
? When do you try again, when not?
For errors that pass: network, locks, busy services. Not for wrong data. There the tenth try fails like the first.
? What is a retry topic?
A waiting room. The failed message waits there, and its partition goes on. You pay with the order.
? A service that you call is completely down. DLT?
No, pause reading. Otherwise all messages land there, although nothing is wrong with them.
? What belongs into the headers of a dead letter?
The original topic, partition, offset and time, the error, the number of tries, and which service put it there.
?+ Two groups read the same topic. Do they share one dead letter topic?
Better not. The message failed only in one of them. Give each group its own.
