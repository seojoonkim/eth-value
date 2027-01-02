#!/usr/bin/env node
// 스테이킹 양은 그날의 실제 종가로만 계산한다. data-collector.js의 실제 collect_staking을 꺼내 돌린다. 네트워크·DB 없음.
// usage: node scripts/test-staking-price.js [data-collector.js 경로]
const fs = require('fs'), path = require('path'), vm = require('vm'), assert = require('assert');
const source = fs.readFileSync(process.argv[2] || path.join(__dirname, 'data-collector.js'), 'utf8');
const start = source.indexOf('async function collect_staking() {');
const body = source.slice(start, source.indexOf('\n}\n', start) + 3);

const day = n => new Date(Date.now() - n * 864e5).toISOString().slice(0, 10);   // n일 전(UTC)
const TVL = 15.4e9, CLOSE = 1600, RIGHT = Math.round(TVL / CLOSE / 0.28);

// stored: 시작할 때 표에 있던 행. 같은 날짜는 덮어쓴다(실제 upsert와 같음).
async function run({ prices, error = null, points = [2, 1, 0], lido = false, stored = {} }) {
    const table = { ...stored }, logs = [];
    const query = { select: () => query, order: () => query, limit: async () => ({ data: prices, error }) };
    const log = (...a) => logs.push(a.join(' '));
    const box = {
        Date, Map, Set, Math, parseFloat,
        console: { log, warn: log, error: log },
        result: {
            ok: (count, msg = '') => ({ count, status: 'ok', msg }),
            warn: (count, msg) => ({ count, status: 'warn', msg }),
            fail: msg => ({ count: 0, status: 'fail', msg }),
        },
        supabase: { from: t => { assert.strictEqual(t, 'historical_eth_price'); return query; } },
        fetchJSON: async url => {
            if (url.includes('yields.llama.fi')) return lido ? null : { data: points.map(n => ({ timestamp: `${day(n)}T23:01:00.000Z`, tvlUsd: TVL, apy: 2.5 })) };
            return { tvl: points.map(n => ({ date: Date.parse(day(n)) / 1000, totalLiquidityUSD: TVL })) };
        },
        upsertBatch: async (t, rows) => {
            assert.strictEqual(t, 'historical_staking');
            for (const r of rows) table[r.date] = r.total_staked_eth;
            return rows.length;
        },
    };
    vm.createContext(box);
    const res = await vm.runInContext(`${body}; collect_staking()`, box);
    return { table, logs: logs.join('\n'), res };
}

const close = (...days) => days.map(n => ({ date: day(n), close: String(CLOSE) }));
const tests = {
    '종가가 없는 날은 저장하지 않고 날짜를 로그에 남긴다': async () => {
        const { table, logs } = await run({ prices: close(2, 1) });
        assert.deepStrictEqual(table, { [day(2)]: RIGHT, [day(1)]: RIGHT });
        assert(logs.includes(day(0)), '건너뛴 날짜가 로그에 없음');
    },
    'Lido 대체 경로도 종가가 없는 날은 저장하지 않는다': async () => {
        const { table, logs } = await run({ prices: close(2, 1), lido: true });
        assert.deepStrictEqual(table, { [day(2)]: RIGHT, [day(1)]: RIGHT });
        assert(logs.includes(day(0)), '건너뛴 날짜가 로그에 없음');
    },
    '종가가 0이거나 숫자가 아니면 없는 것으로 본다': async () => {
        const { table } = await run({ prices: [...close(2), { date: day(1), close: null }, { date: day(0), close: 0 }] });
        assert.deepStrictEqual(table, { [day(2)]: RIGHT });
    },
    '가격 조회가 실패하면 저장된 값을 덮어쓰지 않고 실패로 끝난다': async () => {
        const stored = { [day(2)]: RIGHT, [day(1)]: RIGHT };
        const { table, res } = await run({ prices: null, error: { message: 'timeout' }, stored });
        assert.deepStrictEqual(table, stored);
        assert.strictEqual(res.status, 'fail');
    },
    '종가가 들어오면 반토막으로 저장된 행을 다음 수집이 바로잡는다': async () => {
        const { table } = await run({ prices: close(2, 1), stored: { [day(1)]: Math.round(TVL / 3500 / 0.28) } });
        assert.strictEqual(table[day(1)], RIGHT);
    },
    '가격을 먼저 수집하고 스테이킹을 계산한다': async () => {
        const at = name => source.search(new RegExp(`await runCollector\\('[^']+', ${name},`));
        assert(at('collect_eth_price') > 0 && at('collect_staking') > 0);
        assert(at('collect_eth_price') < at('collect_staking'), '스테이킹이 가격보다 먼저 돈다');
    },
};

(async () => {
    let failed = 0;
    for (const [name, fn] of Object.entries(tests)) {
        try { await fn(); console.log(`PASS ${name}`); }
        catch (e) { failed++; console.log(`FAIL ${name}\n     ${e.message.split('\n').slice(0, 8).join('\n     ')}`); }
    }
    console.log(`${Object.keys(tests).length - failed}/${Object.keys(tests).length} passed`);
    process.exit(failed ? 1 : 0);
})();
