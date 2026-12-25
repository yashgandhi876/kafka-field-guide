/* Checks the pages, every example and every solution. With KAFKA=<unpacked Kafka 4.x> and DATA=<empty folder> each one also runs on a real cluster of three brokers, and what happens must be the same. */
import { readFileSync, writeFileSync, readdirSync } from 'node:fs';
import { execFileSync, spawnSync } from 'node:child_process';
import { blocks, tasks } from '../build.mjs';

const K = globalThis.KFK, bad = [], dir = new URL('..', import.meta.url), nl = s => (s || '').replaceAll(' ; ', '\n'); let n = 0;
const all = [...blocks.map(b => [`${b.file}: ${b.label}`, b.text]), ...tasks.flatMap(t => [t.given || '', t.other].filter(x => x !== undefined).map((g, i) => [`${t.file} ${t.id}${i ? ' (other data)' : ''}`, `${nl(g)}\n${t.sol}\n${nl(t.then)}`]))];
const EXPECTED = /NotEnoughReplicas/;
for (const [name, text] of all) { n++; for (const r of K.run(text).out) if (r.err && !EXPECTED.test(r.err)) bad.push(`${name}: ${r.src}: ${r.err}`); }
for (const t of tasks) for (const [w, a] of [['nothing', '# nothing'], ['too much', t.sol + '\ntopic extra']]) { n++; const g = K.grade(a, t); if (g.ok && !(w === 'too much' && t.state === 'then')) bad.push(`${t.file} ${t.id}: ${w} is accepted`); else if (process.env.SHOW && w === 'nothing') console.log(t.id, '→', g.text); }

if (process.env.KAFKA) { const lines = [], want = [];
  /* clusters with a broker down come last */
  const order = all.map((x, i) => i).sort((a, b) => /^stop/m.test(all[a][1]) - /^stop/m.test(all[b][1])).filter(i => !process.env.ONLY || all[i][0].includes(process.env.ONLY));
  for (const i of order) { const m = K.machine(); let k = 0; for (const c of K.parse(all[i][1])) { const r = m.exec(c); const opt = { ...c.opt }; if (c.cmd === 'compact') opt.left = Object.values(m.S.topics[c.args[0]].parts).reduce((s, x) => s + x.log.length, 0); lines.push([i, c.cmd, ...c.args, ...Object.entries(opt).map(([a, b]) => `--${a}=${b}`)].join('\t')); want.push([i, c, r, k++]); if (c.cmd === 'stop') want.at(-1).down = true; } if (/^stop/m.test(all[i][1])) for (const b of [1, 2, 3]) if (!m.S.up[b]) lines.push([i, 'start', b].join('\t')); }
  const D = process.env.DATA, cp = `${process.env.KAFKA}/libs/*`; writeFileSync(`${D}/in.txt`, lines.join('\n')); if (!process.env.REPLAY) spawnSync('java', ['-Dorg.slf4j.simpleLogger.defaultLogLevel=off', '-cp', cp, new URL('Real.java', import.meta.url).pathname, `${D}/in.txt`, `${D}/out.txt`, Date.now().toString(36)], { cwd: dir, stdio: ['ignore', 'inherit', process.env.LOUD ? 'inherit' : 'ignore'] });
  const got = {}; for (const l of readFileSync(`${D}/out.txt`, 'utf8').split('\n').filter(Boolean)) { const [i, k, ...t] = l.split('\t'); got[`${i} ${k}`] = t.join('\t'); }
  const norm = (c, r) => { if (r.err) return 'ERROR'; const t = K.plain(r).split('\n'); switch (c.cmd) { case 'join': case 'leave': { const G = Object.fromEntries(t.filter(x => /^\w+( \(silent\))?: /.test(x) && !/is empty/.test(x)).map(x => x.split(': ')).filter(([m]) => !/silent/.test(m))); return JSON.stringify(G); } case 'poll': return /^\(/.test(t[0]) ? '(nothing)' : t.sort().join('|'); case 'describe': return t.map(x => { const [p, l, rep, isr] = x.split(' '); return [p, l, rep, isr.split(',').sort().join(',')].join(' '); }).join('|'); case 'send': case 'read': case 'group': case 'take': return t.join('|'); case 'reset': return t.sort().join('|'); case 'compact': return t.reduce((s, x) => s + +x.match(/(\d+) left/)[1], 0) + ' left'; default: return 'ok'; } };
  let same = 0, left = 0; const over = new Set(); /* after the first difference the rest of that script says nothing */
  for (const [i, c, r, k] of want) { if (over.has(i)) { left++; continue; } n++; let g = got[`${i} ${k}`], w = norm(c, r); if (g === 'skip') { over.add(i); left++; continue; } if (g?.startsWith('ERROR') && w === 'ERROR') { same++; continue; } if (c.cmd === 'join' || c.cmd === 'leave') g = JSON.stringify(Object.fromEntries([...(g || '').matchAll(/(\w+)=((?:[\w.-]+-\d+(?:, )?)+|nothing to do)/g)].map(m => [m[1], m[2].replace(/, $/, '')]))); if (g === w) same++; else { bad.push(`${all[i][0]}: ${c.src}\n   real ${g}\n   page ${w}`); over.add(i); } }
  console.log(`${same} commands did the same on the real Kafka, ${left} could not be compared`); }

/* pages: links, ids, and no leftovers */
const htmls = readdirSync(dir).filter(f => f.endsWith('.html')), ids = Object.fromEntries(htmls.map(f => [f, new Set([...readFileSync(new URL(f, dir), 'utf8').matchAll(/ id="([^"]+)"/g)].map(m => m[1]))]));
for (const f of htmls) { const s = readFileSync(new URL(f, dir), 'utf8'); for (const [, h] of s.matchAll(/ href="([^"]+)"/g)) { if (/^(https?:|data:|\.\.\/|\/)/.test(h)) continue; n++; const [p, id] = h.replace(/\?.*/, '').replace('./', '').split('#'), t = p || f; if (t.endsWith('.html') && !ids[t]) bad.push(`${f}: no page ${h}`); else if (id && !ids[t]?.has(id)) bad.push(`${f}: no place ${h}`); } if (/\{\{\w+\}\}/.test(s)) bad.push(`${f}: open {{ }}`); }
console.log(bad.length ? bad.join('\n') + `\n${bad.length} of ${n} checks failed` : `All ${n} checks passed`); process.exit(bad.length ? 1 : 0);
