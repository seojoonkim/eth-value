// Ecosystem Settlement의 L1 입력(완료된 최근 7일 중앙값) 검사. index.html의 실제 함수를 꺼내 돌린다. 네트워크 없음.
// usage: node scripts/test-l1-median.js [index.html 경로]
const fs = require('fs'), path = require('path'), vm = require('vm'), assert = require('assert');
const html = fs.readFileSync(process.argv[2] || path.join(__dirname, '..', 'index.html'), 'utf8');
const DAY = 86400000, SUPPLY = 120e6, L2 = 100;   // 금액 단위: 십억 달러

// 같은 들여쓰기의 닫는 괄호까지가 한 덩어리
function grab(start) {
    const i = html.indexOf('\n        ' + start);
    return i < 0 ? '' : html.slice(i, html.indexOf('\n        }', i) + 10) + ';';
}
const source = ['function dropOpenDay(', 'function l1VolumeMedian7d(', 'const MODEL_CONSTANTS = {', 'function calculateSingleModel(',
    'const MODEL_METADATA = {', 'function getCurrentModelData(', 'async function calculateHistoricalFairValues('].map(grab).join('\n');

// rows: [['2026-12-24', 70.9], ...] — DB 행 그대로(null 가능). 적재 코드와 같은 순서로 state를 만든다.
function run(now, rows, { raw = false } = {}) {
    const NOW = Date.parse(now);
    class FakeDate extends Date {
        constructor(...a) { if (a.length) super(...a); else super(NOW); }
        static now() { return NOW; }
    }
    const at = d => new FakeDate(d);
    const state = { price: 1600, circulatingSupply: SUPPLY, tvl: 5e10, stakedEth: 3.5e7, l2Tvl: 3e10, fees: 1e6, stablecoins: 1e11, stakingApr: 3 };
    const box = { state, Date: FakeDate, console, log() {}, t: (k, d) => d, window: {}, localStorage: {},
        document: { getElementById: () => null }, ChartManager: { getDefaultPeriod: () => 90 },
        calculateYAxisMax: () => 0, renderHistoricalMainChart() {}, renderModelCharts() {}, syncAllModelValuesFromDB() {} };
    vm.createContext(box);
    vm.runInContext(source, box);
    const history = rows.filter(r => r[1] > 0).map(([d, v]) => ({ date: at(d), value: v * 1e9 })).sort((a, b) => a.date - b.date);
    state.l1TotalVolumeHistory = raw ? history : vm.runInContext('dropOpenDay', box)(history);
    state.l1TotalVolume = state.l1TotalVolumeHistory.at(-1)?.value || 0;
    state.l2TotalVolumeHistory = [{ date: at('2026-11-10'), value: L2 * 1e9 }];
    state.l2TotalVolume = L2 * 1e9;
    const first = Date.parse(rows[0][0]), end = Math.floor(NOW / DAY) * DAY;
    state.priceHistory = [];
    for (let d = first; d <= end; d += DAY) state.priceHistory.push({ date: at(d), value: 1600 });
    const l1Of = usd => Math.round((usd * SUPPLY * 150 / 365 / 1e9 - L2) * 1000) / 1000;   // 모델 값 → 쓰인 L1 입력
    const now1 = vm.runInContext("calculateSingleModel('ecosystemSettlement', getCurrentModelData())", box);
    vm.runInContext('calculateHistoricalFairValues()', box);
    const points = state.historicalFairValues.ecosystemSettlement;
    assert.strictEqual(points.length, state.priceHistory.length, '날짜마다 값이 하나씩 있어야 종합 평균의 순서가 맞는다');
    return { now: l1Of(now1.value), chart: Object.fromEntries(points.map(p => [p.date.toISOString().slice(0, 10), l1Of(p.value)])) };
}

const REAL = [['2026-12-24', 70.9], ['2026-12-25', 255.2], ['2026-12-26', 39.9], ['2026-12-27', 48.3],
    ['2026-12-28', 555.8], ['2026-12-29', 77.7], ['2026-12-30', 310.5], ['2026-12-31', 104.8]];
const WEEK = [10, 20, 30, 40, 50, 60, 70].map((v, i) => [`2026-12-0${i + 1}`, v]);
const tests = {
    '급등일: 현재값은 하루 값(310.5)이 아니라 7일 중앙값'() {
        const r = run('2027-01-01T13:00:00Z', REAL);
        assert.strictEqual(r.now, 77.7);
        assert.strictEqual(r.chart['2026-12-30'], 77.7);
        assert.strictEqual(r.chart['2027-01-01'], r.now);   // 차트 끝 = 현재값
    },
    '과거 차트: 그 날짜까지의 값만 쓴다'() {
        const day = '2026-12-28', full = run('2027-01-01T13:00:00Z', REAL);
        const changed = run('2027-01-01T13:00:00Z', REAL.map(([d, v]) => [d, d > day ? v * 9 : v]));
        assert.strictEqual(full.chart[day], 70.9);          // 39.9 48.3 70.9 255.2 555.8
        assert.strictEqual(changed.chart[day], 70.9);
    },
    '빠진 날: 0으로 채우지 않고 있는 값으로 계산'() {
        const r = run('2026-12-20T13:00:00Z', WEEK.map(([d, v]) => [d, d === '2026-12-03' ? null : v]));
        assert.strictEqual(r.now, 45);                      // 10 20 40 50 60 70
        assert.strictEqual(r.chart['2026-12-07'], 45);
    },
    '진행 중인 날: 오늘(UTC) 행은 쓰지 않는다'() {
        const today = [...WEEK, ['2026-12-08', 900]];
        assert.strictEqual(run('2026-12-08T05:00:00Z', today).now, 40);
        assert.strictEqual(run('2026-12-08T05:00:00Z', today, { raw: true }).now, 40);
        assert.strictEqual(run('2026-12-08T05:00:00Z', today, { raw: true }).chart['2026-12-08'], 40);
    },
    '7일 미만: 4일이면 계산하고, 4일이 안 되면 마지막으로 4일이 찼던 창의 값을 이어 쓴다'() {
        assert.strictEqual(run('2026-12-20T13:00:00Z', WEEK.slice(0, 4)).now, 25);
        const gap = [...WEEK, ['2026-12-20', 900], ['2026-12-21', 800], ['2026-12-22', 700]];
        const r = run('2026-12-30T13:00:00Z', gap);
        assert.strictEqual(r.now, 40);
        assert.strictEqual(r.chart['2026-12-21'], 40);
    },
};
let failed = 0;
for (const [name, fn] of Object.entries(tests)) {
    try { fn(); console.log('PASS', name); } catch (e) { failed++; console.log('FAIL', name, '—', e.message.split('\n').filter(Boolean).join(' ').slice(0, 160)); }
}
console.log(failed ? `${failed} FAILED` : 'ALL PASS');
process.exit(failed ? 1 : 0);
