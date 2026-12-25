= Four people sort the post of an office. Each takes some of the pigeonholes, and nobody touches the pigeonhole of another. If a fifth joins, they share again. That is a **consumer group**. The office next door has its own copy of the post and its own team: another group.
## One partition, one reader
All readers with the same `group.id` form a group. Kafka gives each **partition** to exactly **one** member.
```kafka Two readers share
topic orders --partitions=3
join billing a orders --auto.offset.reset=earliest
join billing b orders --auto.offset.reset=earliest
send orders asha=tea ben=cake chitra=milk
poll billing a
poll billing b
```
a has two partitions, b has one. Each message is handled once in this group.
@demo share
> More readers than partitions? The rest have nothing to do. The number of partitions is the limit for a group.
## Two groups don't disturb each other
The group stats reads the same messages, at its own speed, with its own bookmarks. So the rule for names is simple: **one group for each service**. All copies of this service use the same name.
```quiz You start two copies of the email service, and each gets its own random `group.id`. What happens?
* Every customer gets two emails | Two groups, so each gets every message.
- They share the work | Only with the same group.id.
- The second one gets an error | Kafka doesn't mind.
```
## The loop
A consumer does the same thing over and over: **fetch, work, save the bookmark**.
```show The heart of every consumer
while (running) {
  records = consumer.poll()     // fetch: at most 500 at a time
  for (record in records) handle(record)
  consumer.commitSync()         // save the bookmark
}
```
The saved bookmark is the **committed offset**. It names the **next** message to read: 42 means “everything before 42 is done”. Kafka stores it in a topic of its own, `__consumer_offsets`. So another reader can go on at the same place.
```kafka The bookmark
topic orders
join billing a orders --auto.offset.reset=earliest
send orders tea
send orders cake
send orders milk
poll billing a --max=2
commit billing a
group billing
```
## Lag: how far behind?
**Lag** is the end of the partition minus the bookmark. In the example: 3 minus 2, so 1. It is the most important number of a consumer.
| What you see | What it means |
|---|---|
| lag goes up and down | normal |
| lag grows on **all** partitions | the group is too slow: more readers, or faster work |
| lag grows on **one** partition | a hot key, or one message that always fails |
| lag stands still, bookmark too | the reader hangs or has crashed |
! With transactions the end also counts invisible entries, so a lag of 1 can stay although everything is read.
## Where does a new group begin?
A group without a bookmark follows `auto.offset.reset`:
```kafka The surprise with latest
topic orders
send orders old
join billing a orders
send orders new
poll billing a
```
`latest` is the default: only what comes from now on. `earliest` begins with the oldest message that is still there. This setting has **no effect** once there is a bookmark. That surprises many people.
## Going back
You found a bug and want to do yesterday's work again? Stop the group and move its bookmarks.
```kafka Read everything once more
topic orders
join billing a orders --auto.offset.reset=earliest
send orders tea
send orders cake
poll billing a
commit billing a
leave billing a
reset billing orders earliest
join billing a orders
poll billing a
```
You can also go to a time: “everything since 9 o'clock”. Make sure that doing it twice does no harm (chapter 6).
~ “Consumers with the same group.id split the partitions among them, one partition to one member. Each group has its own committed offsets. So parallelism is capped by the partition count, and lag, which is log end minus committed offset, tells me if we keep up.”
```task c1 | `a` is alone in the group `billing`. Bring in a second reader `b` for `orders`, then let `b` fetch.
given: topic orders --partitions=2 ; join billing a orders ; send orders asha=tea ben=cake chitra=milk
state: both
hint: `b` must join the same group. Its bookmarks don't exist yet: what should it do then?
sol:
join billing b orders --auto.offset.reset=earliest
poll billing b
```
```task c2 | The group `stats` calculated wrongly. Take the reader `s` out, set the bookmarks back to the beginning, let `s` join again and read everything.
given: topic orders ; join stats s orders --auto.offset.reset=earliest ; send orders tea cake ; poll stats s ; commit stats s
other: topic orders ; join stats s orders --auto.offset.reset=earliest ; send orders x y z ; poll stats s ; commit stats s
state: both
hint: Bookmarks can only be moved when the group is empty.
sol:
leave stats s
reset stats orders earliest
join stats s orders
poll stats s
```
?* What is a consumer group?
Consumers with the same `group.id`. They share the partitions, one partition to one member. Another group gets all messages again.
?* What happens if there are more consumers than partitions?
The extra ones stay idle. They only take over when somebody drops out.
?* Where are the offsets stored?
In the internal topic `__consumer_offsets`, for each group, topic and partition. It is compacted, so only the newest stays.
?* What is consumer lag, and how do you watch it?
The end of the log minus the committed offset. Watch whether it keeps growing, for each partition.
?* What does `auto.offset.reset` do?
It decides where to begin when there is no valid bookmark: `latest`, `earliest`, or `none` for an error.
? How do you read old messages again?
Stop the group and reset its offsets, to the beginning, to an offset or to a time. Or use a new group name.
? The lag keeps growing. What do you do?
First look: one partition or all? All: speed up the work, fetch and write in batches, add readers up to the number of partitions. One: look for a hot key or a message that always fails.
? May two threads use one consumer?
No, a consumer belongs to one thread. Let that one fetch and hand the work to others, but then take care of the bookmarks.
?+ A group was off for two weeks. What does it find?
Its bookmarks are deleted after 7 days without members, and the messages may be gone too. So `auto.offset.reset` decides. With `latest` it silently skips things.
