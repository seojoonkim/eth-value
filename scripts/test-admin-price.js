#!/usr/bin/env node
// 관리자 페이지의 수동 수집도 실제 종가로만 계산한다. admin.html의 실제 함수를 꺼내 돌린다. 네트워크·DB 없음.
// usage: node scripts/test-admin-price.js [admin.html 경로]
const fs = require('fs'), path = require('path'), vm = require('vm'), assert = require('assert');
const source = fs.readFileSync(process.argv[2] || path.join(__dirname, '../admin.html'), 'utf8');
function collector(name) {
    const start = source.indexOf(`            async ${name}() {`);
    assert(start > 0, `${name} 없음`);
    return source.slice(start, source.indexOf('\n            },\n', start) + 14);
}

const day = n => new Date(Date.now() - n * 864e5).toISOString().slice(0, 10);   // n일 전(UTC)
const TVL = 15.4e9, CLOSE = 1600, STAKED = Math.round(TVL / CLOSE / 0.28), LOCKED = +(TVL * 0.3 / CLOSE).toFixed(2);
const close = (...days) => days.map(n => ({ date: day(n), close: String(CLOSE) }));

// stored: 시작할 때 표에 있던 행. 같은 날짜는 덮어쓴다(실제 upsert와 같음).
async function run(name, { prices, error = null, lido = false, stored = {} }) {
    const points = [2, 1, 0], table = { ...stored }, logs = [];
    const box = {
        Date, Map, Set, Math, parseFloat, log: (msg, type = '') => logs.push(`${type}: ${msg}`),
        sb: { from: t => {
            const answer = { historical_eth_price: { data: prices, error }, historical_ethereum_tvl: { data: points.map(n => ({ date: day(n), tvl: TVL })), error: null } }[t];
            assert(answer, `예상 밖의 표 ${t}`);
            const q = { select: () => q, order: () => q, limit: async () => answer };
            return q;
        } },
        fetchJSON: async url => {
            if (url.includes('yields.llama.fi')) return lido ? null : { data: points.map(n => ({ timestamp: `${day(n)}T23:01:00.000Z`, tvlUsd: TVL, apy: 2.5 })) };
            return { tvl: points.map(n => ({ date: Date.parse(day(n)) / 1000, totalLiquidityUSD: TVL })) };
        },
        batchUpsert: async (t, rows) => {
            assert.strictEqual(t, { staking_data: 'historical_staking', eth_in_defi: 'historical_eth_in_defi' }[name]);
            for (const r of rows) table[r.date] = r.total_staked_eth ?? r.eth_locked;
            return { error: null };
        },
    };
    vm.createContext(box);
    const saved = await vm.runInContext(`({${collector(name)}}).${name}()`, box);
    return { table, logs: logs.join('\n'), saved };
}

const tests = {};
for (const [label, name, right, options] of [
    ['스테이킹', 'staking_data', STAKED, {}], ['스테이킹 Lido 대체 경로', 'staking_data', STAKED, { lido: true }], ['DeFi 예치 ETH', 'eth_in_defi', LOCKED, {}],
]) {
    tests[`${label}: 종가가 없는 날은 저장하지 않고 화면 로그에 날짜를 알린다`] = async () => {
        const { table, logs, saved } = await run(name, { ...options, prices: close(2, 1) });
        assert.deepStrictEqual(table, { [day(2)]: right, [day(1)]: right });
        assert.strictEqual(saved, 2);
        assert(new RegExp(`^warn: .*${day(0)}`, 'm').test(logs), '건너뛴 날짜가 경고 로그에 없음');
    };
    tests[`${label}: 종가가 0이거나 비어 있으면 없는 것으로 본다`] = async () => {
        const { table } = await run(name, { ...options, prices: [...close(2), { date: day(1), close: null }, { date: day(0), close: 0 }] });
        assert.deepStrictEqual(table, { [day(2)]: right });
    };
    tests[`${label}: 가격 조회가 실패하면 저장된 값을 그대로 두고 실패로 알린다`] = async () => {
        for (const prices of [null, []]) {
            const stored = { [day(2)]: right, [day(1)]: right };
            const { table, logs, saved } = await run(name, { ...options, prices, error: prices ? null : { message: 'timeout' }, stored });
            assert.deepStrictEqual(table, stored);
            assert.strictEqual(saved, 0);
            assert(/^error: .*ETH/m.test(logs), '실패 이유가 화면 로그에 없음');
        }
    };
    tests[`${label}: 모든 날에 종가가 있으면 모두 저장하고 경고가 없다`] = async () => {
        const { table, logs } = await run(name, { ...options, prices: close(2, 1, 0) });
        assert.deepStrictEqual(table, { [day(2)]: right, [day(1)]: right, [day(0)]: right });
        assert(!/^(warn|error): .*ETH close/m.test(logs));
    };
}

(async () => {
    let failed = 0;
    for (const [name, fn] of Object.entries(tests)) {
        try { await fn(); console.log(`PASS ${name}`); }
        catch (e) { failed++; console.log(`FAIL ${name}\n     ${e.message.split('\n').slice(0, 8).join('\n     ')}`); }
    }
    console.log(`${Object.keys(tests).length - failed}/${Object.keys(tests).length} passed`);
    process.exit(failed ? 1 : 0);
})();
