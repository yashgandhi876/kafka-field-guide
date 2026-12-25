= There are two ways to tidy up at home. **Newspapers:** after a week they go to the paper bin, read or not. **Address book:** for each friend you keep only the newest address. Kafka can do both.
## Files on disk
A partition is a row of files, called **segments**. Kafka only writes to the newest one. When it has 1 GB or is 7 days old, a new one begins. Only complete old segments are thrown away. So a message can stay longer than the setting says.
## Way 1: by time or size
`cleanup.policy=delete` is the default. After `retention.ms`, 7 days by default, old messages go. With `retention.bytes` you limit the size of each partition instead.
```kafka After eight days
topic orders
send orders tea
wait 5d
send orders cake
wait 3d
read orders
```
The cake keeps its offset 1. The partition now simply begins there.
! Whether somebody has read a message doesn't count. If a group is behind by more than 7 days, it **loses** messages. So watch the lag. (In the small Kafka here, every message goes on time. A real one deletes whole segments.)
## Way 2: only the newest for each key
With `cleanup.policy=compact`, Kafka keeps at least the newest message for each key. The topic becomes a table: “which address does Asha have now?”
```kafka The address book
topic address --cleanup.policy=compact
send address asha=Pune
send address ben=Goa
send address asha=Delhi
compact address
read address
```
To remove a key completely, send the value `null`. This is a **tombstone**. It stays for a day so that all readers notice, then it goes too.
```kafka Ben moves out
topic address --cleanup.policy=compact
send address asha=Pune
send address ben=Goa
send address ben=null
compact address
read address
wait 2d
compact address
read address
```
@demo compact
A real Kafka tidies up in the background, now and then, and never in the newest segment. So a reader may still see old values. It must always be ready for that: the later one counts.
| Good for `delete` | Good for `compact` |
|---|---|
| events: “order placed” | states: “address is now…” |
| logs, clicks, measurements | settings, prices, customer data |
| | Kafka's own `__consumer_offsets` |
## Why is Kafka so fast although it uses disks?
1. **Only add at the end.** The disk never has to jump around.
2. **The memory of the operating system.** New messages are still in the page cache. A reader that keeps up almost never touches the disk.
3. **Zero copy.** The bytes go from the cache straight to the network card, without passing through Kafka. With TLS encryption this shortcut is gone.
4. **Batches.** Packed by the producer, stored packed, sent packed.
5. **Partitions.** Many disks and servers work side by side.
6. **Little to remember.** Kafka doesn't tick off each message. Each group has one number per partition.
@demo disk
## Old data in cheap storage
With **tiered storage**, complete old segments move to S3 or something like it. The newest stay on the fast disk. Readers notice nothing, except that very old data comes more slowly. The gain: long storage gets cheap, and a new broker has less to copy. Ready for production since 3.9. Tiering doesn't work for compacted topics.
~ “Kafka is fast because it does little per message: sequential appends, page cache, zero-copy and batches. Data is removed by retention, not by reading. With compaction it keeps the latest value per key, and a null value is a tombstone.”
```task g1 | Create a topic `prices` that keeps only the newest price for each product. Send `tea=20`, then `tea=25`, and tidy up.
hint: The setting is `--cleanup.policy=`.
sol:
topic prices --cleanup.policy=compact
send prices tea=20
send prices tea=25
compact prices
```
```task g2 | Asha wants to be forgotten. Remove everything about `asha` from the compacted topic `address`, also the mark that stays behind for a day.
given: topic address --cleanup.policy=compact ; send address asha=Pune ; send address ben=Goa
other: topic address --cleanup.policy=compact ; send address asha=Pune ; send address asha=Delhi ; send address chitra=Agra
hint: A tombstone, tidy up, wait for more than a day, tidy up again.
state: then
then: read address
sol:
send address asha=null
compact address
wait 2d
compact address
```
```quiz After compaction a partition holds the offsets 0, 3 and 7. A reader asks for offset 4. What does it get?
* The message with offset 7 | Gaps are normal. The reader gets the next one that exists.
- An error | Only outside the whole range.
- Offset 3 | Never backwards.
```
?* What is log compaction, and what is a tombstone?
Kafka keeps at least the newest message for each key. A message with the value null is a tombstone: it removes the key and later goes away itself.
?* Why is Kafka so fast?
It only adds at the end, uses the page cache, sends without copying, works in batches and spreads over partitions.
?* What is the difference between `delete` and `compact`?
`delete` removes by age or size. `compact` keeps the last state for each key. Both together are possible.
? A message is older than the retention time but still there. Why?
Only complete segments are deleted, and the newest one never. Its age counts from its last message.
? Does compaction keep the order and the offsets?
Yes. Messages keep their offset, only gaps appear.
? What is tiered storage?
Old segments lie in cheap object storage, new ones on the disk. Long storage gets cheaper, and brokers are replaced faster.
? How do you delete the data of one person?
In a compacted topic with a tombstone. Otherwise by a short retention, or you encrypt with one key for each person and throw the key away.
?+ Is Kafka a database?
It stores safely and can keep things forever. But you can't search by a field. So you build tables from the log in a database.
