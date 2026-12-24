// 규제(또는 지정 카테고리) 판단을 미국/비미국 × 상승/하락으로 쪼개 ETH 절대·BTC 대비 7일 적중률을 실측.
// 채점 로직은 news-impact.js scoreData()와 동일: 같은 날·같은 카테고리(여기선 같은 그룹) 판단은 1표, 동률은 제외.
// 사용: node .qa/reg_dissect.cjs [category=regulation]
const CAT = process.argv[2] || 'regulation';
const URL = 'https://rliwxedrifwxbudcutqs.supabase.co/rest/v1/';
const fs = require('fs');
const html = fs.readFileSync(__dirname + '/../index.html', 'utf8');
const KEY = (html.match(/SUPABASE_ANON_KEY\s*=\s*'([^']+)'/) || [])[1];
const DAY = 86400000, SC_DAYS = 7;
const rest = async (p) => { const r = await fetch(URL + p, { headers: { apikey: KEY, Authorization: 'Bearer ' + KEY } }); if (!r.ok) throw new Error(p + ' HTTP ' + r.status); return r.json(); };
const tOf = (d) => Date.parse(d + 'T00:00:00Z');
function priceAt(t, P) {
    if (!P.length) return null; let lo = 0, hi = P.length - 1;
    if (t <= P[0].t) return P[0].v;
    if (t >= P[hi].t) return t - P[hi].t <= 2 * DAY ? P[hi].v : null;
    while (hi - lo > 1) { const m = (lo + hi) >> 1; if (P[m].t <= t) lo = m; else hi = m; }
    return P[lo].v;
}
function reaction(d, P) { const t0 = tOf(d), last = P.length ? P[P.length - 1].t : 0; if (t0 + SC_DAYS * DAY > last) return null; const a = priceAt(t0, P), b = priceAt(t0 + SC_DAYS * DAY, P); return a && b ? (b / a - 1) * 100 : null; }
// 미국 판정: 제목·요약·메커니즘(영문)에 미국 기관/입법 키워드
const US_RE = /\b(SEC|CFTC|U\.S\.|US|USA|United States|America[n]?|Congress|Senate|House|Treasury|Fed(eral)?|White House|Trump|Gensler|Atkins|OCC|FDIC|IRS|DOJ|GENIUS|CLARITY|FIT21|Wyoming|Texas|New York|NYDFS|California)\b/;
function binom2(k, n) { // 양측 이항검정 p (p0=0.5)
    const pmf = (i) => { let c = 1; for (let j = 0; j < i; j++) c = c * (n - j) / (j + 1); return c / 2 ** n; };
    const obs = pmf(k); let p = 0; for (let i = 0; i <= n; i++) if (pmf(i) <= obs + 1e-12) p += pmf(i); return Math.min(1, p);
}
(async () => {
    const since = new Date(Date.now() - 400 * DAY).toISOString().slice(0, 10);
    const [ev, px, rx] = await Promise.all([
        rest(`news_events?select=id,date,category,direction,impact,title:title->>en,summary:summary->>en,mechanism:mechanism->>en&category=eq.${CAT}&date=gte.${since}&order=date.asc&limit=1000`),
        rest(`historical_eth_price?select=date,close&date=gte.${since}&order=date.asc&limit=1000`),
        rest(`historical_eth_btc?select=date,ratio&date=gte.${since}&order=date.asc&limit=1000`)
    ]);
    const P = px.map(p => ({ t: tOf(p.date), v: +p.close })).filter(p => p.v > 0);
    const R = rx.map(p => ({ t: tOf(p.date), v: +p.ratio })).filter(p => p.v > 0);
    console.log(`카테고리=${CAT} 이벤트 ${ev.length}건, 가격 최신 ${px.at(-1)?.date}, ETH/BTC 최신 ${rx.at(-1)?.date}`);
    const groups = {};
    ev.forEach(e => {
        if (!e.direction) return;
        const txt = [e.title, e.summary, e.mechanism].filter(Boolean).join(' ');
        const us = US_RE.test(txt) ? 'US' : 'nonUS';
        const g = groups[us] || (groups[us] = { calls: [], days: {} });
        g.calls.push(e);
        const d = g.days[e.date] || (g.days[e.date] = { s: 0, n: 0 }); d.s += Math.sign(e.direction); d.n++;
    });
    const out = {};
    for (const [us, g] of Object.entries(groups)) {
        // 건별
        const perCall = { up: { n: 0, k: 0, a: 0 }, down: { n: 0, k: 0, a: 0 }, pend: 0 };
        g.calls.forEach(e => { const q = reaction(e.date, R), r = reaction(e.date, P); if (q == null) { perCall.pend++; return; } const b = e.direction > 0 ? perCall.up : perCall.down; b.n++; if (Math.sign(q) === Math.sign(e.direction)) b.k++; if (r != null && Math.sign(r) === Math.sign(e.direction)) b.a++; });
        // 같은 날 1표
        const perDay = { up: { n: 0, k: 0, a: 0, dates: [] }, down: { n: 0, k: 0, a: 0, dates: [] }, tie: 0, pend: 0 };
        Object.entries(g.days).forEach(([date, { s }]) => { const dir = Math.sign(s); const q = reaction(date, R), r = reaction(date, P); if (q == null) { perDay.pend++; return; } if (!dir) { perDay.tie++; return; } const b = dir > 0 ? perDay.up : perDay.down; b.n++; b.dates.push(date + (Math.sign(q) === dir ? '✓' : '✗')); if (Math.sign(q) === dir) b.k++; if (r != null && Math.sign(r) === dir) b.a++; });
        out[us] = { perCall, perDay };
        const pct = (k, n) => n ? (100 * k / n).toFixed(1) + '%' : '-';
        console.log(`\n[${us}] 판단 ${g.calls.length}건`);
        for (const side of ['up', 'down']) {
            const c = perCall[side], d = perDay[side];
            console.log(`  ${side === 'up' ? '상승' : '하락'} 건별: BTC대비 ${c.k}/${c.n} (${pct(c.k, c.n)}), ETH절대 ${c.a}/${c.n} | 같은날1표: BTC대비 ${d.k}/${d.n}일 (${pct(d.k, d.n)}, p=${d.n ? binom2(d.k, d.n).toFixed(3) : '-'}), ETH절대 ${d.a}/${d.n}`);
            if (side === 'up') console.log('    일자:', d.dates.join(' '));
        }
        console.log(`  채점대기 건별 ${perCall.pend}, 일별 ${perDay.pend}, 동률일 ${perDay.tie}`);
    }
    if (process.env.JSON_OUT) fs.writeFileSync(process.env.JSON_OUT, JSON.stringify(out, null, 1));
})().catch(e => { console.error(e.message); process.exit(1); });
