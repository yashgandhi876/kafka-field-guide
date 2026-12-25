/* The practice Kafka is in kafka.js. */
KIT.practice({ label: 'Kafka commands', tint: KFK.tint, html: r => Array.isArray(r?.[0]) ? KFK.html(r[0]) : KFK.html(r.out, r.S), placeholder: () => 'topic orders', run: KFK.run, grade: (text, t) => KFK.grade(text, t) });
