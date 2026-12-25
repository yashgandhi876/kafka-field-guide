= You don't drive to the post office with every single letter. You put it in the **outgoing tray**, and once in a while somebody takes the whole tray. A Kafka producer works like that: `send()` puts the message in the tray, a worker in the background brings it away.
## The way of one message
1. **Turn into bytes.** Key and value become bytes. This step is called serializing.
2. **Choose the partition**, by the key.
3. **Into the tray.** Messages for the same partition are collected in a **batch**.
4. **Pack and send.** The batch goes to the server that leads this partition. It can be compressed.
5. **Write down.** The leader adds it at the end, and others copy it.
6. **Answer.** The producer hears “stored at offset 42”, or an error.
@demo batch
Two settings decide when the tray is brought away:
| Setting | Default | Meaning |
|---|---|---|
| `batch.size` | 16 KB | full? then go |
| `linger.ms` | 5 ms | not full? wait at most this long |
More waiting makes bigger batches: more messages per second, and better compression. A few milliseconds are the price. `linger.ms` was 0 before Kafka 4.0.
> Bigger batches are the first thing to try when a producer is too slow. `compression.type=lz4` or `zstd` is the second.
## How sure do you want to be? `acks`
| Setting | The producer waits until… | Danger |
|---|---|---|
| `acks=0` | nothing, it doesn't wait | any small fault loses messages |
| `acks=1` | the leader has it | the leader dies before anybody copied it |
| `acks=all` | all copies that are in sync have it | the safe way, and the default |
```kafka The answer differs
topic orders
send orders tea --acks=0
send orders cake --acks=all
```
With `acks=0` you don't even learn the offset. Chapter 7 shows what a crash does to each of them.
## Trying again without doubles
The network fails just after the message was stored. The producer hears nothing and sends it again. Is it there twice now?
No. Each producer has a number, and it counts its batches for every partition. If the server sees a count again, it throws the second one away. This is the **idempotent producer**. It is switched on by default.
@demo retry
! It only protects against the producer's **own** repeats. If your program calls `send()` twice for the same order, those are two messages.
The retries go on for up to `delivery.timeout.ms`: two minutes. Then you get an error. If nobody looks at the result of `send()`, nobody notices, and the message is lost.
> `send()` coming back does not mean that the message is stored. Wait for the answer, or handle the error in the callback.
## Order while sending
Up to 5 batches may be on the way to a server at once. If the first fails and the second arrives, would the order be wrong? With the idempotent producer it isn't: the server sees a gap in the count and refuses the second until the first is there.
~ “`send()` is asynchronous. It serializes, picks the partition by key, and puts the record in a batch. A background thread sends the batch when it is full or after linger.ms. With acks=all and idempotence, both on by default, retries don't lose, double or reorder records.”
```task p1 | Write the message `asha=tea` to `orders` in the way that waits for all copies in sync, and say so with the setting. Then write `ben=cake` so that nobody waits for an answer.
given: topic orders --partitions=3
state: both
hint: `--acks=` with all, 1 or 0.
sol:
send orders asha=tea --acks=all
send orders ben=cake --acks=0
```
```quiz Your producer sends 200 small messages a second, one by one, and the servers are busy. What do you try first?
* Raise `linger.ms`, so that batches grow | Fewer and fuller trips. It costs some milliseconds.
- Set `acks=0` | Faster, but you lose messages without noticing.
- Add partitions | Then the batches get even smaller.
```
```quiz A program sends the same order twice, because the user clicked twice. Does the idempotent producer help?
* No | For Kafka these are two different messages.
- Yes, it compares the contents | It only knows its own count of batches.
```
?* What happens when you call `send()`?
The record is turned into bytes, gets its partition, and joins a batch in memory. A background thread sends batches to the leaders. The answer comes later.
?* Explain `acks=0`, `acks=1` and `acks=all`.
Don't wait, wait for the leader, wait for all copies in sync. `all` is the default and the only one that survives the loss of the leader.
?* What is the idempotent producer?
Producer number and a count per partition go along with each batch. The server drops a repeated count, so retries make no doubles.
? What do `batch.size` and `linger.ms` do?
A batch leaves when it is full or when the waiting time is over. Bigger values: more throughput. Smaller ones: less delay.
? How do you tune a producer for throughput?
Bigger batches, some linger, compression, and enough partitions. Keep `acks=all`: with batches it costs less than people think.
? Can messages get lost although `acks=all` is set?
Yes: if nobody handles the final error, if the program ends without `flush()` or `close()`, or if only one copy is in sync and `min.insync.replicas` is 1.
? Which compression would you take?
lz4 for speed, zstd for size. The producer packs whole batches, and the servers store them packed.
?+ Why may idempotence not have more than 5 batches on the way?
The server remembers the last five batches of each producer per partition. Only so far can it tell a repeat or a gap.
