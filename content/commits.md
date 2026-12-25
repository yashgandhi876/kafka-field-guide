= You are reading a recipe and cooking. Do you move the bookmark **before** a step or **after**? If you are called away in the middle, then in the first case a step is missing. In the second case you do it twice. Kafka can't decide this for you. It only knows your bookmark.
## Three promises
| Promise | The bookmark moves… | After a crash |
|---|---|---|
| **At most once** | before the work | a message may be missing |
| **At least once** | after the work | a message may be done twice |
| **Exactly once** | together with the result, in one step | neither, but only inside Kafka |
@demo crash
Most teams take **at least once** and make sure that “twice” does no harm. You can make a double harmless. A missing message is gone for good.
```kafka Work first, then save: done twice
topic orders
join billing a orders --auto.offset.reset=earliest
join billing b orders --auto.offset.reset=earliest
send orders tea
poll billing a
crash billing a
wait 45s
poll billing b
```
```kafka Save first, then work: gone
topic orders
join billing a orders --auto.offset.reset=earliest
join billing b orders --auto.offset.reset=earliest
send orders tea
poll billing a
commit billing a
crash billing a
wait 45s
poll billing b
```
a had fetched the tea and crashed before the work was done. In the second box nobody will ever do it.
## Make double work harmless
**Idempotent** means: doing it twice changes no more than doing it once.
| Harmless | Not harmless |
|---|---|
| “set order 981 to PAID” | “add 1 to the counter” |
| “insert or replace row 981” | “take ₹250 from the account” |
| “delete key x” | “send an email” |
For the right column you need a memory:
1. Every message has its own number, for example an event id.
2. In **one** database transaction: write the result **and** put the number into a table `done`. The number must be unique there.
3. If the number is there already, skip the message.
@demo dedupe
! “First look whether the number exists, then work” is not enough. Two readers can look at the same time. Let the unique column in the database decide.
## Who saves the bookmark?
| Way | What happens | Good for |
|---|---|---|
| `enable.auto.commit=true` | every 5 s, during `poll()` | simple work in the same thread |
| `commitSync()` | waits for the answer, tries again | after each batch, and at the end |
| `commitAsync()` | doesn't wait | many small batches |
Auto commit is on by default in the plain client. It is safe as long as you finish a batch before you call `poll()` again. If you hand the work to another thread, it may save things that aren't done yet. Spring for Kafka switches it off and saves after your method has returned.
```quiz A consumer hands each message to another thread and calls `poll()` again at once. Auto commit is on. What can happen?
* Messages are lost in a crash | The bookmark is past messages that are still being worked on.
- Nothing, auto commit waits for the threads | It knows nothing about them.
- The messages are read twice at once | The bookmark in memory has moved on.
```
~ “I use at-least-once: commit after processing, and an idempotent consumer. The event id goes into a table with a unique constraint, in the same transaction as the result. So a redelivery changes nothing.”
```task m1 | Reader `a` works by “at least once”. The work for the first two messages is done. Save the bookmark, then fetch the rest without saving it.
given: topic orders ; join billing a orders --auto.offset.reset=earliest ; send orders tea ; send orders cake ; send orders milk ; poll billing a --max=2
hint: Saving comes first, then fetching.
then: group billing
state: both
sol:
commit billing a
poll billing a
```
?* Explain at most once, at least once and exactly once.
Save the bookmark before the work, after the work, or in one step together with the result. The second is the usual one, with work that may be repeated.
?* What is an idempotent consumer, and how do you build one?
One that handles the same message twice without harm: replace instead of add, or remember event ids in a table with a unique column, in the same transaction as the result.
?* Why can auto commit lose or double messages?
It saves by the clock, not when your work is done. With other threads it can be too early. After a crash up to 5 seconds of work come again.
? `commitSync` or `commitAsync`?
Sync waits and tries again, async is quicker but doesn't repeat a failure. Often: async in the loop, sync at the end.
? Why doesn't `commitAsync` simply try again?
A later commit may have succeeded already. The repeat would move the bookmark back.
? What does the number in a commit mean?
The next message to read, so the last handled offset plus one.
?+ How do you avoid sending an email twice?
You can't be fully sure. Store “email for order 981 is being sent” first, and give the mail service your id if it can recognise repeats. A rare double email is usually better than none.
