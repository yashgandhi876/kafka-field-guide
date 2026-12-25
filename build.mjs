/* Turns content/ into the pages. Run: node build.mjs (add --check to only compare). It needs the shared kit: the homepage repository (branch gh-pages) next to this one as ../site, or its guide-kit folder in KIT_DIR. */
import { pathToFileURL } from 'node:url';
import './kafka.js';

const dir = new URL('./', import.meta.url), K = globalThis.KFK, { guide } = await import('./guide.mjs');
const { build, readTask, taskHtml, boxHtml } = await import(process.env.KIT_DIR ? pathToFileURL(process.env.KIT_DIR + '/kit.mjs') : new URL('../site/guide-kit/kit.mjs', dir));
export const blocks = [], tasks = [];
const code = {
  kafka: (b, c, n) => { n.run++; blocks.push({ ...b, file: c.id }); const r = K.run(b.text); return boxHtml(b.label, K.tint(b.text), K.html(r.out, r.S), ' data-run'); }, /* runs in the page */
  show: b => boxHtml(b.label, b.text.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/\/\/.*/g, '<span class="c">$&</span>')), /* only shown */
  task: (b, c, n) => { n.tasks++; const t = readTask(b, c.id); if (tasks.some(x => x.id === t.id)) throw new Error('task id used twice: ' + t.id); tasks.push({ ...t, file: c.id }); const g = K.grade(t.sol, t); if (!g.ok) throw new Error(`${t.id}: ${g.text}`); return taskHtml(t, K.tint); },
};
const res = await build({ dir, guide, code, check: process.argv.includes('--check') });
export const { chapters, total, pages } = res;
