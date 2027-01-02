// 모델 페이지·월간 리포트의 마지막 완료일 값 검사: 저장 데이터가 같으면 언제, 어디서 빌드해도 같아야 한다.
// 실제 build-model-pages.cjs를 임시 복사본에서 돌린다. Supabase와 가격 API는 아래의 가짜 응답만 쓰고, 실제로 나가는 요청은 CDN 스크립트뿐이다.
// usage: node scripts/test-last-complete-day.cjs [검사할 저장소 폴더]   (playwright가 .qa/node_modules에 없으면 NODE_PATH로 알려 준다)
const fs = require('fs'), os = require('os'), path = require('path'), assert = require('assert');
const DAY = 86400000, iso = t => new Date(t).toISOString().slice(0, 10);
const LAST = '2026-12-31', TODAY = '2027-01-01', L2_LAST = '2026-11-10';   // 마지막 완료일, 그 다음 날, L2 전송액이 멈춘 날

// 날마다 값이 달라야 하루만 어긋나도 드러난다. 오늘 행은 장중 값이라 일부러 크게 다르다.
const wave = (base, seed) => d => base * (1 + 0.04 * Math.sin(Date.parse(d) / DAY * 1.7 + seed)) * (d === TODAY ? 1.15 : 1);
const V = { close: wave(1600, 1), tvl: wave(33e9, 2), staked: wave(34e6, 3), apr: wave(2.5, 4), fees: wave(9e4, 5), blob: wave(5, 6), supply: wave(122e6, 7),
  stables: wave(131e9, 8), l2Tvl: wave(5e9, 9), l1Eth: wave(3e9, 10), l1Total: wave(1e11, 11), l2Eth: wave(5e8, 12), l2Total: wave(1e11, 13) };
const TABLES = {
  historical_eth_price: [LAST, d => ({ close: V.close(d), volume: 7e9 })],
  historical_ethereum_tvl: [TODAY, d => ({ tvl: V.tvl(d) })],
  historical_staking: [TODAY, d => ({ total_staked_eth: V.staked(d), avg_apr: V.apr(d), total_validators: 1e6 })],
  historical_gas_burn: [LAST, d => ({ avg_gas_price_gwei: 1, eth_burnt: 50, transaction_count: 1e6, gas_utilization: 50, fees_usd: V.fees(d) })],
  historical_eth_supply: [LAST, d => ({ eth_supply: V.supply(d) })],
  historical_stablecoins: [TODAY, d => ({ total_mcap: 2 * V.stables(d) })],
  historical_stablecoins_eth: [TODAY, d => ({ total_mcap: V.stables(d) })],
  historical_blob_data: [LAST, d => ({ blob_count: 5e4, blob_fee_eth: V.blob(d) })],
  historical_l2_tvl: [TODAY, d => ({ chain: 'Base', tvl: V.l2Tvl(d) })],
  historical_l1_total_volume: [LAST, d => ({ eth_volume_usd: V.l1Eth(d), total_volume_usd: V.l1Total(d) })],
  historical_l2_total_volume: [L2_LAST, d => ({ chain: 'Base', native_volume_usd: V.l2Eth(d), total_volume_usd: V.l2Total(d) })],
};
function rows(table, missing) {
  const [last, row] = TABLES[table] || [];
  if (!last || missing[table] === 'all') return [];
  return Array.from({ length: 1100 }, (_, i) => iso(Date.parse(last) - i * DAY)).filter(d => !(missing[table] || []).includes(d)).map(d => ({ date: d, ...row(d) }));
}

// 빌드 프로세스에 -r로 먼저 실려 브라우저의 응답과 시각만 바꾼다.
// 반드시 빌드 스크립트가 쓰는 것과 같은 playwright를 잡는다. 이 파일 기준으로 찾으면 홈 폴더의 다른 설치본이 잡혀 차단 없이 실제 네트워크로 나간다.
function patch({ script, now, live, missing = {} }) {
  const root = path.resolve(path.dirname(script), '..'), load = require('module').createRequire(script);
  const pw = load(load.resolve('playwright', { paths: [path.join(root, '.qa'), root] })), launch = pw.chromium.launch.bind(pw.chromium);
  const coin = { market_data: { current_price: { usd: 1900, btc: 0.03 }, price_change_percentage_24h: 1, total_volume: { usd: 9e9 }, market_cap: { usd: 2e11 }, circulating_supply: 125e6 } };
  const json = body => ({ status: 200, headers: { 'access-control-allow-origin': '*', 'access-control-allow-headers': '*' }, contentType: 'application/json', body: JSON.stringify(body) });
  pw.chromium.launch = async o => {
    const b = await launch(o), newPage = b.newPage.bind(b);
    b.newPage = async opt => {
      const p = await newPage(opt);
      await p.clock.setFixedTime(new Date(now));
      await p.routeWebSocket('**/*', () => {});
      await p.route('**/*', async r => {
        const u = new URL(r.request().url()), table = u.pathname.split('/rest/v1/')[1];
        if (u.hostname === '127.0.0.1' || (u.hostname === 'cdn.jsdelivr.net' && r.request().method() === 'GET')) return r.continue();
        if (r.request().method() === 'OPTIONS') return r.fulfill(json({}));
        if (r.request().method() === 'GET' && table) return r.fulfill(json(rows(table, missing)));
        if (live !== 'none' && u.hostname === 'api.coingecko.com' && u.pathname.endsWith('/coins/ethereum')) {
          if (live === 'late') await new Promise(k => setTimeout(k, 4000));   // 저장 데이터보다 늦게 도착 → 이력에 오늘 점이 붙는다
          return r.fulfill(json(coin)).catch(() => {});
        }
        return r.abort();
      });
      console.error(BLOCKED);
      return p;
    };
    return b;
  };
  if (!load(load.resolve('playwright', { paths: [path.join(root, '.qa'), root] })).chromium.launch.toString().includes('BLOCKED')) { console.error('network block not installed'); process.exit(97); }
}
const BLOCKED = 'network block on';

function build(root, opt) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ethval-lastday-'));
  try {
    fs.cpSync(root, tmp, { recursive: true, filter: f => !/^(\.git|\.qa|node_modules|models|reports)$/.test(path.relative(root, f)) });
    const pw = path.dirname(path.dirname(require.resolve('playwright', { paths: [path.join(root, '.qa'), root] })));
    const script = path.join(tmp, 'scripts/build-model-pages.cjs');
    const r = require('child_process').spawnSync(process.execPath, ['-r', __filename, script],
      { env: { ...process.env, NODE_PATH: [process.env.NODE_PATH, pw].filter(Boolean).join(path.delimiter), TZ: opt.tz || 'UTC', LAST_DAY_CASE: JSON.stringify({ ...opt, script }) }, encoding: 'utf8', timeout: 300000 });
    if (!r.stderr.includes(BLOCKED)) { console.error('외부 요청 차단을 확인하지 못해 멈춤: ' + r.stderr.slice(0, 300)); process.exit(2); }
    if (r.status !== 0) return { failed: (r.stderr || String(r.error || r.signal)).trim() };
    const read = (f, id) => JSON.parse(fs.readFileSync(path.join(tmp, f), 'utf8').match(new RegExp(`id="${id}">(.*?)</script>`, 's'))[1]);
    const models = {};
    fs.readdirSync(path.join(tmp, 'models')).filter(f => f.endsWith('.html') && f !== 'index.html').forEach(f => { const j = read('models/' + f, 'model-data'); models[j.model] = j; });
    return { models, report: read('reports/2026-12.html', 'report-data') };
  } finally { fs.rmSync(tmp, { recursive: true, force: true }); }
}

// 규칙: 그날 저장된 값, 아직 확정되지 않은 입력은 그 전의 가장 최근 값. 오늘 값은 쓰지 않는다.
// 수수료·블롭·L1 전체 전송액은 사이트가 가장 최근 하루를 확정 전으로 보므로 하루 전 값이다.
function expected() {
  const before = k => iso(Date.parse(LAST) - k * DAY), price = V.close(LAST), supply = V.supply(LAST), apr = V.apr(LAST);
  const fees = (V.fees(before(1)) + V.blob(before(1)) * price) * 365;
  const median = (v, last) => [0, 1, 2, 3, 4, 5, 6].map(k => v(iso(Date.parse(last) - k * DAY))).sort((a, b) => a - b)[3];   // 전송액은 L1·L2 각각 마지막 완료일로 끝나는 7일의 중앙값
  return { tvlMultiple: V.tvl(LAST) * 7 / supply, l2Ecosystem: (V.tvl(LAST) + 2 * V.l2Tvl(LAST)) * 6 / supply, appCapital: V.stables(LAST) / 0.28 / supply,
    stakingScarcity: price * Math.sqrt(supply / (supply - V.staked(LAST))), validatorEcon: price * 6 / apr, ps: fees * 25 / supply, revenueYield: fees / (apr / 100) / supply,
    ethMonetary: (median(V.l1Eth, LAST) + median(V.l2Eth, L2_LAST)) * 365 / 6 / supply,
    ecosystemSettlement: (median(V.l1Total, before(1)) + median(V.l2Total, L2_LAST)) * 365 / 150 / supply };
}
const near = (a, b, what) => assert(Math.abs(a / b - 1) < 1e-8, `${what}: ${a} ≠ ${b}`);
function same(a, b) {
  const diff = Object.keys(a.models).filter(m => a.models[m].date !== b.models[m].date || Math.abs(a.models[m].value / b.models[m].value - 1) > 1e-8);
  assert(!diff.length, `${diff.length}개 모델의 ${LAST} 값이 다름: ` + diff.slice(0, 3).map(m => `${m} ${a.models[m].value} ≠ ${b.models[m].value}`).join(', '));
  for (const m in a.models) assert.deepStrictEqual(a.models[m].series, b.models[m].series, `${m}: 이력이 다름`);
  const { built: x, ...ra } = a.report, { built: y, ...rb } = b.report;
  assert.deepStrictEqual(ra, rb, '월간 리포트가 다름');
}

function main() {
  const root = path.resolve(process.argv[2] || path.join(__dirname, '..'));
  const base = build(root, { now: TODAY + 'T05:00:00Z', live: 'none' });   // 오늘 가격이 없는 빌드
  const ok = r => { assert(!r.failed, '빌드 실패: ' + r.failed); return r; };
  const tests = {
    '오늘 가격이 없는 빌드: 마지막 완료일 값이 저장된 입력으로 계산한 값과 같다'() {
      const e = expected();
      for (const m in e) { assert.strictEqual(ok(base).models[m].date, LAST); near(base.models[m].value, e[m], m); near(base.report.models[m][1], e[m], '리포트 ' + m); }
    },
    '오늘 가격이 이력에 붙은 빌드: 같은 값'() { same(ok(base), ok(build(root, { now: TODAY + 'T14:00:00Z', live: 'late' }))); },
    '가격이 저장 데이터보다 먼저 온 빌드: 같은 값'() { same(ok(base), ok(build(root, { now: TODAY + 'T13:00:00Z', live: 'early' }))); },
    '다른 시간대(KST)에서 한 빌드: 같은 값'() { same(ok(base), ok(build(root, { now: TODAY + 'T05:00:00Z', live: 'none', tz: 'Asia/Seoul' }))); },
    '새 데이터 없이 이틀 뒤에 한 빌드: 같은 값'() { same(ok(base), ok(build(root, { now: '2027-01-03T13:00:00Z', live: 'late' }))); },
    '완료일 입력이 비면 그 전의 최근 값을 쓰고 오늘 값은 쓰지 않는다'() {
      const r = ok(build(root, { now: TODAY + 'T14:00:00Z', live: 'late', missing: { historical_ethereum_tvl: ['2026-12-30', LAST] } }));
      near(r.models.tvlMultiple.value, V.tvl('2026-12-29') * 7 / V.supply(LAST), 'tvlMultiple');
    },
    '입력 표를 하나도 못 읽으면 기본값으로 만들지 않고 빌드를 멈춘다'() {
      const r = build(root, { now: TODAY + 'T14:00:00Z', live: 'late', missing: { historical_ethereum_tvl: 'all' } });
      assert(r.failed && /build aborted/.test(r.failed), r.failed ? '다른 이유로 실패: ' + r.failed.slice(0, 200) : `TVL 없이 tvlMultiple ${r.models?.tvlMultiple.value}을 씀`);
    },
  };
  let failed = 0;
  for (const [name, fn] of Object.entries(tests)) {
    try { fn(); console.log('PASS', name); } catch (e) { failed++; console.log('FAIL', name, '—', e.message.split('\n').filter(Boolean).join(' ').slice(0, 260)); }
  }
  console.log(failed ? `${failed} FAILED` : 'ALL PASS');
  process.exit(failed ? 1 : 0);
}

module.exports = { V, rows };   // 같은 가짜 표를 test-volume-median.cjs도 쓴다
if (process.env.LAST_DAY_CASE) patch(JSON.parse(process.env.LAST_DAY_CASE)); else if (require.main === module) main();
