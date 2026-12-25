= A form has the fields name and address. One day the office prints a new form without the address. The clerk who reads the forms stops, because the address is missing. In Kafka, writer and reader never meet. So they need an **agreement about the form**, and rules for changing it.
## Bytes without meaning
Kafka checks nothing. If the order service renames the field `total` to `amount` tomorrow, Kafka takes it without a word. The billing service falls over, perhaps in the middle of the night. And the bad messages stay in the log for 7 days.
A **schema** describes the fields and their types. Common formats:
| | JSON | Avro | Protobuf |
|---|---|---|---|
| Can you read it? | yes | no, it's binary | no, it's binary |
| Size | big, names in each message | small | small |
| Schema | possible, but extra | needed | needed |
| Often used | small systems, first steps | data platforms | between services, gRPC |
## The Schema Registry
A server that keeps all versions of all schemas. The producer registers its schema there, and each message carries only its number. Before a new version is accepted, the registry checks if it **gets on with the old ones**. A change that would break readers is refused before the first message.
It isn't part of Apache Kafka itself. Confluent, Apicurio and others make one.
## Who can read what?
The two directions are easy to mix up. Always ask: **who is updated first?**
| Rule | It means | Update first |
|---|---|---|
| **BACKWARD** | new readers can read old messages | the readers |
| **FORWARD** | old readers can read new messages | the writers |
| **FULL** | both | anybody |
@demo schema
BACKWARD is the default in Confluent's registry. It also fits Kafka: when a new reader starts from the beginning, it meets all the old messages.
> The safe change: a **new field with a default value**. The dangerous one: renaming, changing a type, removing a field that others need.
## Renaming a field without breaking anything
1. Add the new field, write **both**.
2. Move all readers to the new one.
3. Only then stop writing the old one.
If it really has to be a break, make a new topic: `orders-v2`. Write to both for a while, move the readers one by one, then switch off the old one.
## Events or states?
- **Thin event:** “order 981 was placed”. Whoever needs more asks the order service. Small, but then everybody asks at once.
- **Fat event:** everything is in it. The reader needs nobody, but there is more to agree on.
Give an event a name in the past: `OrderPlaced`, not `SendEmail`. It says what has happened. What to do about it is up to the readers.
~ “Kafka only sees bytes, so I put a schema registry in front, with Avro or Protobuf and backward compatibility. I only add fields with defaults. For a breaking change I use a new topic and migrate the readers.”
```task h1 | `orders` needs a new, incompatible format. Create `orders-v2` with as many partitions as `orders`, and write the order `asha=tea` to **both**.
given: topic orders --partitions=3
other: topic orders --partitions=3 ; send orders ben=x
hint: `describe orders` shows the partitions.
sol:
topic orders-v2 --partitions=3
send orders asha=tea
send orders-v2 asha=tea
```
```quiz You add a field without a default value. The rule is BACKWARD. What does the registry say?
* It refuses | A new reader would miss this field in the old messages and has no value for it.
- It accepts it, new fields are always fine | Only with a default.
- It fills in null | It checks only, it changes nothing.
```
?* How do you change the format of messages safely?
With a schema registry that checks the compatibility. Only add fields with a default. For a break: new topic, or write both for a while.
?* What is a Schema Registry?
A server with all versions of the schemas. Messages carry only the number of the schema. It refuses versions that would break the agreed rule.
? What is the difference between backward and forward compatible?
Backward: new readers understand old messages. Forward: old readers understand new ones.
? JSON, Avro or Protobuf?
JSON to begin with, because everybody can read it. Avro or Protobuf when it gets a lot: smaller, with fixed types and clear rules for changes.
? Several kinds of event in one topic?
Yes, if their order matters to each other, such as all events of one order. Otherwise one topic per kind.
?+ What does a message look like when a registry is used?
In Confluent's format: one zero byte, four bytes with the number of the schema, then the data. That is why a normal reader sees strange characters at the start.
