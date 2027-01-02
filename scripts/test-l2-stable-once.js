#!/usr/bin/env node
// L2 스테이블코인 전송은 한 번씩만 센다. 작은 가짜 하루를 공개 저장소와 같은 파일 구조로 만들어 실제 stableDay를 돌린다.
// 네트워크·DB 없음. DuckDB가 필요하다(없으면 NODE_PATH로 지정). usage: node scripts/test-l2-stable-once.js
const assert = require('assert'), fs = require('fs'), os = require('os'), path = require('path');
const { stableDay, fixDoubledDay, DOUBLED } = require('./free-l2-sources.js');

const S3 = 's3://aws-public-blockchain/v1.1/sonarx/', D = '2026-12-01';
const USDC = '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913', USDT = '0xfde4c96c8593536e31f229ea8f37b2ada2699bb2', OTHER = '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee';
const row = (block, log, token, usd, tx) => `(${block}::DECIMAL(38,0), ${log}::DECIMAL(38,0), '${token}', ${usd * 1e6}::DOUBLE, '${tx}', '0xa', '0xb')`;

// loads: 같은 날짜 폴더에 차례로 올라온 파일들. 각 파일은 row() 목록이다.
async function count(loads) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'l2-stable-')) + '/';
    try {
        const con = await (await require('@duckdb/node-api').DuckDBInstance.create(':memory:')).connect();
        const d = `${dir}base/transfers/date=${D}`;
        fs.mkdirSync(d, { recursive: true });
        for (const [n, rows] of loads.entries()) await con.run(`COPY (SELECT * FROM (VALUES ${rows.join(',')})
            t(BLOCK_NUMBER, LOG_INDEX, TOKEN_ADDRESS, SOURCE_VALUE, TRANSACTION_HASH, FROM_ADDRESS, TO_ADDRESS)) TO '${d}/${n}.parquet' (FORMAT parquet)`);
        const query = async (sql) => {
            assert(sql.includes(S3), '공개 저장소를 읽지 않는 질의');
            const [r] = (await con.runAndReadAll(sql.replaceAll(S3, dir))).getRowObjects();
            return Object.fromEntries(Object.entries(r).map(([k, v]) => [k, v === null ? null : Number(v)]));
        };
        const r = await stableDay(query, 'base', D);
        return [r.usdc_volume, r.usdt_volume, r.total_volume, r.tx_count];
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
}

// 필요한 만큼만 흉내 낸 표: update().eq()...select()
function memoryDb(rows, { refuse = '' } = {}) {
    return { rows, from: (t) => {
        assert.strictEqual(t, 'historical_l2_stablecoin_volume');
        return { update: (fields) => {
            const match = [];
            const q = { eq: (k, v) => { match.push([k, v]); return q; }, select: async () => {
                const hit = rows.filter(r => match.every(([k, v]) => r[k] === v));
                if (refuse && hit.some(r => r.chain === refuse)) return { data: null, error: { message: 'write refused' } };
                hit.forEach(r => Object.assign(r, fields));
                return { data: hit.map(r => ({ chain: r.chain })), error: null };
            } };
            return q;
        } };
    } };
}
const stored = () => [
    { id: 12584, date: D, chain: 'arbitrum', total_volume: 3635207120.0335326, usdc_volume: 2861561581.9448566, usdt_volume: 769726505.9916024, dai_volume: 3919032.097073416, usde_volume: 0, tx_count: 453904, source: 'aws_public' },
    { id: 12585, date: D, chain: 'base', total_volume: 77210627097.19052, usdc_volume: 76674268099.80127, usdt_volume: 535929613.829938, dai_volume: 429383.5593146022, usde_volume: 0, tx_count: 2567560, source: 'aws_public' },
    { id: 12583, date: '2026-11-30', chain: 'base', total_volume: 24511218704.4235, usdc_volume: 24312047761.00376, tx_count: 2550682, source: 'aws_public' },
    { id: 12587, date: '2026-12-02', chain: 'base', total_volume: 28688081025.263603, usdc_volume: 28373428925.655308, tx_count: 2489725, source: 'aws_public' },
];

const day = [row(1, 0, USDC, 100, '0x1'), row(1, 1, USDT, 20, '0x1'), row(2, 0, USDC, 3, '0x2')];
const tests = {
    '하루가 두 번 올라와도 한 번만 센다': async () => {
        assert.deepStrictEqual(await count([day]), [103, 20, 123, 2]);
        assert.deepStrictEqual(await count([day, day]), [103, 20, 123, 2]);
    },
    '일부만 다시 올라와도 한 번만 센다': async () => {
        assert.deepStrictEqual(await count([day, day.slice(0, 1)]), [103, 20, 123, 2]);
    },
    '한 거래 안의 금액·주소가 같은 여러 전송은 모두 센다': async () => {
        const same = [5, 6, 7].map(log => row(9, log, USDC, 50, '0x9'));
        assert.deepStrictEqual(await count([same]), [150, 0, 150, 1]);
        assert.deepStrictEqual(await count([same, same]), [150, 0, 150, 1]);
    },
    '로그 번호가 같아도 블록이나 토큰이 다르면 따로 센다': async () => {
        const rows = [row(1, 4, USDC, 10, '0x1'), row(2, 4, USDC, 10, '0x2'), row(1, 4, USDT, 10, '0x1'), row(1, 4, OTHER, 10, '0x1')];
        assert.deepStrictEqual(await count([rows, rows]), [20, 10, 30, 2]);
    },
    '블록이나 로그 번호가 빈 기록이 있으면 그날을 저장하지 않는다': async () => {
        await assert.rejects(count([[...day, row('NULL', 1, USDC, 7, '0x3')]]), /block or log number/);
        await assert.rejects(count([[...day, row(3, 'NULL', USDC, 7, '0x3')]]), /block or log number/);
    },
    '저장된 12-01 두 행만 고치고, 두 번째 실행은 아무것도 바꾸지 않는다': async () => {
        const db = memoryDb(stored()), before = stored();
        assert.strictEqual(await fixDoubledDay(db), 2);
        for (const [n, r] of db.rows.entries()) {
            if (r.date !== D) { assert.deepStrictEqual(r, before[n]); continue; }
            const parts = r.usdc_volume + r.usdt_volume + r.dai_volume;
            assert(Math.abs(r.total_volume / parts - 1) < 1e-12, '합계가 토큰별 값과 다름');
            assert(Math.abs(r.total_volume / before[n].total_volume - 0.5) < 1e-9);
            for (const k of ['id', 'date', 'chain', 'usde_volume', 'tx_count', 'source']) assert.strictEqual(r[k], before[n][k]);
        }
        const fixed = structuredClone(db.rows);
        assert.strictEqual(await fixDoubledDay(db), 0);
        assert.deepStrictEqual(db.rows, fixed);
    },
    '예상한 잘못된 값이 아니면 건드리지 않는다': async () => {
        const rows = stored(); rows[0].total_volume = 1817603560; rows[1].source = 'dune';
        const db = memoryDb(rows), before = structuredClone(rows);
        assert.strictEqual(await fixDoubledDay(db), 0);
        assert.deepStrictEqual(db.rows, before);
    },
    '한 행이 실패하면 알리고, 다음 실행이 남은 행만 고친다': async () => {
        const rows = stored();
        await assert.rejects(fixDoubledDay(memoryDb(rows, { refuse: DOUBLED[1].chain })), /write refused/);
        assert.strictEqual(await fixDoubledDay(memoryDb(rows)), 1);
    },
};

(async () => {
    let failed = 0;
    for (const [name, fn] of Object.entries(tests)) {
        try { await fn(); console.log(`PASS ${name}`); }
        catch (e) { failed++; console.log(`FAIL ${name}\n     ${e.message.split('\n').slice(0, 14).join('\n     ')}`); }
    }
    console.log(`${Object.keys(tests).length - failed}/${Object.keys(tests).length} passed`);
    process.exit(failed ? 1 : 0);
})();
