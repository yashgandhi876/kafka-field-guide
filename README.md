# Kafka Field Guide

Kafka in plain words: 16 chapters, visual demos, a small Kafka inside the page to type into, and interview questions.

**Use it here: https://yashgandhi.app/kafka-field-guide/**

## Change it

The pages are built from `content/` and the chapter list in `guide.mjs`. Edit those, then run `node build.mjs`. It runs every example and every solution, and stops if a solution is wrong. If you change a `.js` or `.css` file, raise `v` in `guide.mjs`.

The page template and the writing format come from `guide-kit/` in the repository [yashgandhi876.github.io](https://github.com/yashgandhi876/yashgandhi876.github.io) (branch `gh-pages`). Put that repository next to this one in a folder called `site`, or give its `guide-kit` folder in `KIT_DIR`. The finished pages load the kit from `/guide-kit/` on the same website.

This guide adds these kinds of block:

- `kafka label`: runs in the page. One command per line. `# text` is a comment.
- `show label`: only shown.
- `task id | question`: `given:` (commands separated by ` ; `), `other:` (a second set of data for the check), `then:` (commands run afterwards, whose answers must be the same), `state: both` (also compare the last answer) or `state: then` (only what `then:` says), `hint:`, `sol:`.

## How the practice works

`kafka.js` is a small model of Kafka: three brokers, partitions with the same key hashing as the real producer, consumer groups, transactions, compaction and share groups. The clock only moves with `wait`. Its commands are our own. Nothing leaves the browser.

What it leaves out on purpose: in a share group the worker that asks gets the next message (in the real one, any worker that is waiting may get it), messages without a key take turns between partitions (the real producer fills batches), old messages are deleted one by one (the real one deletes whole segments), and copies are always up to date while a broker is running.

## Tests

- `node test/run.mjs`: runs every example and solution, and checks the pages.
- The same with `KAFKA=<unpacked Kafka 4.x> DATA=<empty folder>` also runs every example and solution on a real cluster of three brokers and compares the answers. Start the cluster first with `bash test/cluster.sh up`, and stop it with `down`. It needs Java 17 or newer. Waiting for days (retention) can't be compared. In December 2026 all other commands of all examples and solutions gave the same answers as Kafka 4.4.0.
- `node guide-kit/test/browser.cjs kafka-field-guide`, from the main folder of the homepage repository, with this folder linked into it: plays the finished pages at phone and desktop widths.
