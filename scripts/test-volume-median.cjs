// MV=PQ 두 모델(ETH Monetary, Ecosystem Settlement)의 전송액 입력과 보는 사람의 시간대 검사.
// 실제 index.html을 브라우저로 열고 Supabase 응답만 가짜 표로 바꾼다. 나가는 요청은 CDN 스크립트뿐이다.
// 기대값은 아래에서 표의 원값으로 따로 계산한다(사이트 함수를 쓰지 않음).
// usage: node scripts/test-volume-median.cjs [검사할 저장소 폴더]
const fs = require('fs'), http = require('http'), os = require('os'), path = require('path'), assert = require('assert');
const { rows } = require('./test-last-complete-day.cjs');
const ROOT = path.resolve(process.argv[2] || path.join(__dirname, '..'));
const { chromium } = require(require.resolve('playwright', { paths: [path.join(__dirname, '../.qa'), path.join(__dirname, '..')] }));
const DAY = 86400000, iso = t => new Date(t).toISOString().slice(0, 10), plus = (d, k) => iso(Date.parse(d) + k * DAY);
const L1 = 'historical_l1_total_volume', L2 = 'historical_l2_total_volume', TODAY = '2027-01-01', SPIKE = '2026-12-14';

// 2026-11-11부터의 L2: 3개 체인, Optimism의 ETH 전송액은 NULL, 12-24까지만 공개. 12-14에 6조 7천억 달러가 찍힌다.
function tables({ l2End = '2026-12-24', edit = (t, r) => r } = {}) {
  const wave = (d, s) => 1 + 0.3 * Math.sin(Date.parse(d) / DAY * 1.7 + s), l2 = [];
  for (let d = l2End; d > '2023-12-01'; d = plus(d, -1)) {
    const free = d > '2026-11-10', total = d === SPIKE ? 6.7e12 : 6e10 * wave(d, 1);
    l2.push({ date: d, chain: 'Base', native_volume_usd: 3e8 * wave(d, 2), total_volume_usd: total },
      { date: d, chain: 'Arbitrum', native_volume_usd: 1e8 * wave(d, 3), total_volume_usd: 4e9 * wave(d, 4) },
      { date: d, chain: 'Optimism', native_volume_usd: free ? null : 4e7 * wave(d, 5), total_volume_usd: 2e9 * wave(d, 6) });
    if (!free) l2.push({ date: d, chain: 'Mantle', native_volume_usd: 9e9, total_volume_usd: 1e8 });   // MNT는 ETH가 아니라 ETH 전송액에서 뺀다
  }
  const l1 = rows(L1, {}).map(r => ({ ...r, eth_volume_usd: 3e9 * wave(r.date, 7), total_volume_usd: 1e11 * wave(r.date, 8) }));
  l1.unshift({ date: TODAY, eth_volume_usd: 9e11, total_volume_usd: 9e13 });   // 진행 중인 오늘
  return { [L1]: l1.map(r => edit(L1, r)).filter(Boolean), [L2]: l2.map(r => edit(L2, r)).filter(Boolean) };
}
function series(list, field, skip) {
  const o = {};
  list.forEach(r => { if (!skip || r.chain !== skip) o[r.date] = (o[r.date] || 0) + (r[field] || 0); });
  return o;
}
// day까지 완료된 날 중, 달력 7일 안에 값이 4개 이상인 가장 최근 날의 중앙값
function median(s, day) {
  for (let d = day < TODAY ? day : plus(TODAY, -1); d > '2023-12-01'; d = plus(d, -1)) {
    const w = [0, 1, 2, 3, 4, 5, 6].map(k => s[plus(d, -k)]).filter(v => v > 0).sort((a, b) => a - b), m = w.length >> 1;
    if (s[d] > 0 && w.length >= 4) return w.length % 2 ? w[m] : (w[m - 1] + w[m]) / 2;
  }
  return 0;
}
function expected(t, supply, day) {
  const l1Total = series(t[L1], 'total_volume_usd'); delete l1Total[TODAY];   // 사이트는 3일 안의 마지막 행을 확정 전으로 본다
  return { ethMonetary: (median(series(t[L1], 'eth_volume_usd'), day) + median(series(t[L2], 'native_volume_usd', 'Mantle'), day)) * 365 / 6 / supply,
    ecosystemSettlement: (median(l1Total, day) + median(series(t[L2], 'total_volume_usd'), day)) * 365 / 150 / supply };
}

let browser, url;
async function open(t, { tz = 'UTC', now = TODAY + 'T05:00:00Z', init } = {}) {
  const c = await browser.newContext({ timezoneId: tz, viewport: { width: 1280, height: 900 } }), p = await c.newPage(), errors = [];
  const json = body => ({ status: 200, headers: { 'access-control-allow-origin': '*', 'access-control-allow-headers': '*' }, contentType: 'application/json', body: JSON.stringify(body) });
  p.on('pageerror', e => errors.push(e.message));
  await p.clock.setFixedTime(new Date(now));
  await p.routeWebSocket('**/*', () => {});
  await p.route('**/*', r => {
    const q = r.request(), u = new URL(q.url()), table = u.pathname.split('/rest/v1/')[1];
    if (u.hostname === '127.0.0.1' || (u.hostname === 'cdn.jsdelivr.net' && q.method() === 'GET')) return r.continue();
    if (q.method() === 'OPTIONS') return r.fulfill(json({}));
    if (q.method() === 'GET' && table) return r.fulfill(json(t[table] || rows(table, {})));
    return q.resourceType() === 'image' ? r.fulfill({ contentType: 'image/svg+xml', body: '<svg xmlns="http://www.w3.org/2000/svg"/>' }) : r.abort();
  });
  if (init) await p.addInitScript(init);
  try {
    await p.goto(url, { waitUntil: 'domcontentloaded' });
    await p.waitForFunction(() => typeof state !== 'undefined' && state.historicalDataLoaded && !window.__ethvalSnapshotRender && state.l2TotalVolumeHistory?.length &&
      [...document.querySelectorAll('.valuation-model[data-model]')].every(x => +x.dataset.price > 0), null, { timeout: 60000 });
    await p.waitForTimeout(2500);
    const r = await p.evaluate(() => ({
      supply: state.circulatingSupply, cards: Object.fromEntries([...document.querySelectorAll('.valuation-model[data-model]')].map(x => [x.dataset.model, +x.dataset.price])),
      composite: +document.getElementById('composite-price').dataset.value, sim: document.getElementById('sim-current-value').textContent, first: window.__first || [],
      chart: Object.fromEntries(Object.entries(state.historicalFairValues).map(([k, v]) => [k, Object.fromEntries(v.map(x => [x.date.toISOString().slice(0, 10), x.value]))])),
      dayCards: [state.l1TotalVolumeHistory.at(-1).value, state.l2TotalVolumeHistory.at(-1).value, state.l1DailyVolume, state.l2DailyVolume],
      spikeDay: state.l2TotalVolumeHistory.find(x => x.date.toISOString().startsWith('2026-12-14'))?.value, saved: localStorage.getItem('ethval:lastModelData') }));
    assert.deepStrictEqual(errors, [], '페이지 오류');
    return r;
  } finally { await c.close(); }
}
const near = (a, b, what) => assert(Math.abs(a / b - 1) < 1e-9, `${what}: ${a} ≠ ${b}`);
const MODELS = ['ethMonetary', 'ecosystemSettlement'];
function matches(r, t, days) {
  const now = expected(t, r.supply, TODAY);
  for (const m of MODELS) {
    near(r.cards[m], now[m], m + ' 현재값');
    for (const d of days) near(r.chart[m][d], expected(t, r.supply, d)[m], `${m} 차트 ${d}`);
  }
}
const around = [-8, -1, 0, 1, 3, 6, 7, 12].map(k => plus(SPIKE, k));

const spiked = tables();
let base;
const tests = {
  '급등일(12-14): 현재값과 차트가 L1·L2 각각의 7일 중앙값이고, 그날 종합이 튀지 않는다': async () => {
    matches(base, spiked, around);
    const c = base.chart.composite;
    assert(Math.abs(c[SPIKE] / c[plus(SPIKE, -1)] - 1) < 0.1, `종합 ${c[plus(SPIKE, -1)]} → ${c[SPIKE]}`);
  },
  '시뮬레이터의 시작값 = 종합 = 카드 12개의 평균': async () => {
    near(base.composite, Object.values(base.cards).reduce((a, b) => a + b) / 12, '종합');
    assert(Math.abs(Number(base.sim.replace(/[$,]/g, '')) - base.composite) < 0.1, `시뮬레이터 ${base.sim} ≠ ${base.composite}`);
  },
  '하루 값 카드와 차트는 원래 값 그대로다': async () => {
    const total = series(spiked[L2], 'total_volume_usd'), eth = series(spiked[L2], 'native_volume_usd', 'Mantle');
    near(base.dayCards[1], total['2026-12-24'], 'L2 전체 카드'); near(base.spikeDay, total[SPIKE], '12-14 원래 값');
    near(base.dayCards[0], series(spiked[L1], 'total_volume_usd')['2026-12-31'], 'L1 전체 카드'); assert([eth['2026-12-23'], eth['2026-12-24']].includes(base.dayCards[3]), 'L2 ETH 카드');
  },
  '과거 차트는 그 날짜 뒤의 값을 쓰지 않는다': async () => {
    const day = plus(SPIKE, -1), t = tables({ edit: (_, r) => r.date > day ? { ...r, eth_volume_usd: r.eth_volume_usd * 9, native_volume_usd: r.native_volume_usd * 9, total_volume_usd: r.total_volume_usd * 9 } : r });
    const r = await open(t);
    for (const m of MODELS) for (const k of [0, -1, -2, -3]) near(r.chart[m][plus(day, k)], base.chart[m][plus(day, k)], `${m} ${plus(day, k)}`);
  },
  '빠진 날은 0으로 채우지 않고, 4일이 안 되는 창은 앞선 값을 이어 쓴다': async () => {
    const gone = ['2026-12-09', '2026-12-18', '2026-12-19', '2026-12-20', '2026-12-21', '2026-12-22'];
    const t = tables({ edit: (_, r) => gone.includes(r.date) ? null : r.date === '2026-12-06' ? { ...r, eth_volume_usd: null, native_volume_usd: null, total_volume_usd: null } : r });
    matches(await open(t), t, ['2026-12-06', '2026-12-09', '2026-12-12', '2026-12-19', '2026-12-23', '2026-12-24', '2026-12-31']);
  },
  'L2가 아직 안 채워진 상태(11-10에서 멈춤)에서도 L2 자체의 마지막 7일로 계산한다': async () => {
    const t = tables({ l2End: '2026-11-10' }); matches(await open(t), t, ['2026-11-10', '2026-11-20', '2026-12-31']);
  },
  '재방문 첫 화면: 하루 값으로 저장된 옛 형식은 버리고, 새 형식은 첫 값부터 같다': async () => {
    const watch = s => `if(!window.__first){window.__first=[];localStorage.setItem('ethval:lastModelData',${JSON.stringify(s)});setInterval(()=>{const v=${JSON.stringify(MODELS)}.map(m=>document.querySelector('.valuation-model[data-model="'+m+'"]')?.dataset.price);if(v.every(Boolean)&&__first.at(-1)?.join()!==v.join())__first.push(v)},10)}`;
    const now = JSON.parse(base.saved), old = { t: now.t, d: { price: 1600, supply: 122e6, tvl: 33e9, stakedEth: 34e6, l2Tvl: 5e9, fees: 9e4, stables: 131e9, stakingApr: 2.5, dailySettlement: 5e10, l1Volume7d: 1e11, l2TotalVolume: 6.7e12, ethInDefi: 2e7 } };
    for (const s of [old, now]) {
      const r = await open(spiked, { init: watch(JSON.stringify(s)) });
      assert(r.first.length, '값을 못 봄');
      r.first.forEach(v => MODELS.forEach((m, i) => near(+v[i], base.cards[m], `${s === old ? '옛' : '새'} 형식 ${m}`)));
    }
  },
};
for (const now of ['T05:00:00Z', 'T20:00:00Z']) for (const tz of ['Asia/Seoul', 'America/Los_Angeles'])
  tests[`시간대 ${tz} (${now.slice(1, 6)} UTC): P/S와 Fee Yield를 포함한 12개 값과 이력이 UTC와 같다`] = async () => {
    const a = now === 'T05:00:00Z' ? base : await open(spiked, { now: TODAY + now }), b = await open(spiked, { now: TODAY + now, tz });
    const diff = Object.keys(a.cards).filter(m => a.cards[m] !== b.cards[m]).map(m => `${m} ${a.cards[m].toFixed(2)} ≠ ${b.cards[m].toFixed(2)}`);
    assert(!diff.length, diff.join(', '));
    assert.deepStrictEqual(b.chart, a.chart, '이력이 다름');
  };

(async () => {
  const srv = http.createServer((q, s) => {
    const f = path.join(ROOT, decodeURIComponent(q.url.split('?')[0]).replace(/\/$/, '/index.html'));
    if (!f.startsWith(ROOT) || !fs.existsSync(f)) { s.writeHead(404); return s.end(); }
    s.writeHead(200, { 'content-type': { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css' }[path.extname(f)] || 'application/octet-stream' }); fs.createReadStream(f).pipe(s);
  });
  await new Promise(r => srv.listen(0, '127.0.0.1', r));
  url = `http://127.0.0.1:${srv.address().port}/`;
  const cache = path.join(os.homedir(), 'Library/Caches/ms-playwright');
  const exe = (fs.existsSync(cache) ? fs.readdirSync(cache) : []).filter(d => /^chromium_headless_shell-\d+$/.test(d)).sort().reverse()
    .map(d => path.join(cache, d, 'chrome-headless-shell-mac-arm64/chrome-headless-shell')).find(f => fs.existsSync(f));
  browser = await chromium.launch(exe ? { executablePath: exe } : {});
  let failed = 0;
  try {
    base = await open(spiked);
    for (const [name, fn] of Object.entries(tests)) {
      try { await fn(); console.log('PASS', name); } catch (e) { failed++; console.log('FAIL', name, '—', e.message.split('\n').filter(Boolean).join(' ').slice(0, 220)); }
    }
  } finally { await browser.close(); srv.close(); }
  console.log(failed ? `${failed} FAILED` : 'ALL PASS');
  process.exit(failed ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
