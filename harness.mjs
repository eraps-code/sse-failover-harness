// SSE failover harness — measures what each commit strategy actually costs.
// Node 22, no deps, loopback only, no model calls.
import http from 'node:http';

const KEEPALIVE_MS = 100;
const KEEPALIVES   = 4;
const TTFT_MS      = 900;
const HARD_MS      = 1500;   // overall budget, applies to every strategy

const err  = 'data: {"error":{"message":"Network is busy. Run a node or wait.","code":502}}\n\n';
const done = 'data: [DONE]\n\n';
const role = 'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n';
const tok  = (t) => `data: {"choices":[{"delta":{"content":"${t}"}}]}\n\n`;

const SHAPES = {
  error_first:     (w, end) => { w(err); w(done); end(); },
  role_then_error: (w, end) => { w(role); w(err); w(done); end(); },
  silent:          () => {},
  healthy:         (w, end) => { w(tok('Hello')); w(tok(' world')); w(done); end(); },
};

function serve() {
  const srv = http.createServer((req, res) => {
    const u = new URL(req.url, 'http://x');
    const shape = u.searchParams.get('shape');
    const frag = Number(u.searchParams.get('frag') || '0');
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
    const w = (s) => {
      if (res.writableEnded || res.destroyed) return;
      if (!frag) return res.write(s);
      for (const ch of s.match(/[\s\S]{1,7}/g)) res.write(ch);
    };
    let n = 0;
    const t = setInterval(() => {
      w(': status\n\n');
      if (++n < KEEPALIVES) return;
      clearInterval(t);
      SHAPES[shape](w, () => res.end());
    }, KEEPALIVE_MS);
    res.on('close', () => clearInterval(t));
  });
  return new Promise((ok) => srv.listen(0, '127.0.0.1', () => ok(srv)));
}

const classify = (line) => {
  if (line.startsWith(':')) return 'comment';
  if (!line.startsWith('data:')) return 'other';
  const raw = line.slice(5).trim();
  if (raw === '[DONE]') return 'done';
  let j;
  try { j = JSON.parse(raw); } catch { return 'partial'; }
  if (j.error && !j.choices) return 'error';
  const d = j.choices && j.choices[0] && j.choices[0].delta;
  if (d && (d.content || d.tool_calls)) return 'content';
  return 'other';
};

async function run(strategy, chain, base, frag) {
  const t0 = performance.now();
  let attempts = 0, text = '', surfaced = '', decision = null;

  for (const shape of chain) {
    attempts++;
    const ac = new AbortController();
    let ttft;
    const hard = setTimeout(() => ac.abort('hard'), HARD_MS);
    if (strategy === 'peek_content') ttft = setTimeout(() => ac.abort('ttft'), TTFT_MS);
    let res;
    try {
      res = await fetch(base + '?shape=' + shape + '&frag=' + frag, { signal: ac.signal });
    } catch (e) {
      clearTimeout(ttft); clearTimeout(hard);
      surfaced = surfaced || 'abort:' + (e.cause || e.name);
      break;
    }
    if (!res.ok) { clearTimeout(ttft); clearTimeout(hard); surfaced = 'http ' + res.status; continue; }

    const reader = res.body.getReader();
    const dec = new TextDecoder();
    let buf = '', committed = false, failed = false;

    try {
      while (true) {
        const r = await reader.read();
        if (r.done) break;
        buf += dec.decode(r.value, { stream: true });
        let i;
        while ((i = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, i);
          buf = buf.slice(i + 1);
          if (!line.trim()) continue;
          const kind = classify(line);
          if (committed) {
            if (kind === 'content') text += (JSON.parse(line.slice(5)).choices[0].delta.content) || '';
            if (kind === 'error') surfaced = surfaced || 'in-band error after commit';
            continue;
          }
          if (strategy === 'status_only') { committed = true; continue; }
          if (kind === 'error') { failed = true; break; }
          if (kind === 'comment') continue;
          if (strategy === 'peek_data' && (kind === 'content' || kind === 'done' || kind === 'other')) { committed = true; if (decision == null) decision = performance.now() - t0; if (kind === 'content') text += (JSON.parse(line.slice(5)).choices[0].delta.content) || ''; }
          if (strategy === 'peek_content' && kind === 'content') { committed = true; if (decision == null) decision = performance.now() - t0; text += (JSON.parse(line.slice(5)).choices[0].delta.content) || ''; }
        }
        if (failed) break;
      }
    } catch (e) {
      if (!committed && strategy === 'peek_content') { failed = true; surfaced = surfaced || 'ttft timeout'; }
      else if (!committed) { failed = true; surfaced = surfaced || 'HUNG (hard timeout, no failover)'; }
      else surfaced = surfaced || 'stream:' + e.message;
    }
    clearTimeout(ttft); clearTimeout(hard);

    if (strategy === 'status_only') { if (decision == null) decision = performance.now() - t0; break; }
    if (failed) { try { await reader.cancel(); } catch {} continue; }
    break;
  }
  return { attempts, decision: decision == null ? null : Math.round(decision), text, surfaced: surfaced || '-' };
}

const srv = await serve();
const base = 'http://127.0.0.1:' + srv.address().port + '/s';
const rows = [];
for (const frag of [0, 7]) {
  for (const strategy of ['status_only', 'peek_data', 'peek_content']) {
    for (const shape of ['error_first', 'role_then_error', 'silent', 'healthy']) {
      const r = await run(strategy, [shape, 'healthy'], base, frag);
      rows.push(Object.assign({ frag, strategy, shape }, r));
    }
  }
}
const pad = (s, n) => String(s).padEnd(n);
console.log(pad('write', 6) + pad('strategy', 14) + pad('first model', 17) + pad('tries', 6) + pad('decide ms', 11) + pad('text', 14) + 'error surfaced');
console.log('-'.repeat(94));
for (const r of rows) {
  console.log(pad(r.frag ? '7B' : 'whole', 6) + pad(r.strategy, 14) + pad(r.shape, 17) + pad(r.attempts, 6) + pad(r.decision == null ? '-' : r.decision, 11) + pad(JSON.stringify(r.text), 14) + r.surfaced);
}
srv.close();
