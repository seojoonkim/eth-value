#!/usr/bin/env node
// L2 total volume fill. No database access: every write is captured in memory.
// Usage: node scripts/test-free-l2-total.js            rules and resume behaviour (seconds, no network)
//        node scripts/test-free-l2-total.js --live     also rebuilds 2026-11-09 from the public sources and compares it with Dune (minutes)
const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { awsDay, fillL2Total, l2Day, openL2Duck, opLogs, TOKENS, FIRST_FREE_DAY } = require('./free-l2-total.js');
const { isoDay, DAY } = require('./free-l1-sources.js');

function memoryDb(rows = [], { refuse = false } = {}) {
    const db = { rows };
    db.from = () => ({
        select: () => {
            let out = db.rows;
            const q = {
                eq: (k, v) => { out = out.filter(r => r[k] === v); return q; },
                order: () => { out = [...out].sort((a, b) => b.date.localeCompare(a.date)); return q; },
                limit: async (n) => ({ data: out.slice(0, n), error: null }),
            };
            return q;
        },
        upsert: async (batch, { onConflict }) => {
            assert.strictEqual(onConflict, 'date,chain');
            if (refuse) return { error: { message: 'write refused' } };
            const keys = new Set(batch.map(r => `${r.date}|${r.chain}`));
            assert.strictEqual(keys.size, batch.length, 'duplicate keys in one batch');
            db.rows = db.rows.filter(r => !keys.has(`${r.date}|${r.chain}`)).concat(batch);
            return { error: null };
        },
    });
    return db;
}

const at = (n) => isoDay(Date.parse(FIRST_FREE_DAY) + n * DAY);
const now = Date.parse(FIRST_FREE_DAY) + 5 * DAY + 3600e3;   // five finished days, the sixth is open
const three = (date, v = 1) => ['Base', 'Arbitrum', 'Optimism'].map(chain => ({ date, chain, native_volume_usd: chain === 'Optimism' ? null : v, total_volume_usd: v }));

(async () => {
    const dune = { date: '2026-11-10', chain: 'Base', native_volume_usd: 1, total_volume_usd: 7 };
    const db = memoryDb([dune]), asked = [];
    const day = async (_, date) => {
        asked.push(date);
        if (date === at(1)) throw new Error(`No files found: base/traces ${date}`);
        if (date === at(2)) throw new Error(`base ${date}: incomplete at the source`);
        return three(date);
    };
    let r = await fillL2Total(db, { now, day, seed: three(at(0), 9) });
    assert.deepStrictEqual(asked, [at(1), at(2), at(3), at(4)], 'a stored day is not collected again, the open day is never asked for');
    assert.strictEqual(r.saved, 3);
    assert.strictEqual(r.last, at(4));
    assert.deepStrictEqual(r.missing, [at(1), at(2)]);
    assert(!db.rows.some(x => x.date === at(1) || x.date === at(2)), 'a missing day stays empty');
    assert.deepStrictEqual(db.rows.find(x => x.date === '2026-11-10'), dune, 'Dune rows are untouched');
    assert(db.rows.filter(x => x.chain === 'Optimism').every(x => x.native_volume_usd === null), 'unknown native value is null, not 0');

    asked.length = 0;
    r = await fillL2Total(db, { now, day, seed: [] });
    assert.deepStrictEqual([r.saved, asked], [0, [at(1), at(2)]], 'a second run only retries the missing days');

    r = await fillL2Total(memoryDb(), { now, seed: [], day: async (_, d) => { if (d === at(1)) throw new Error('optimism: 300 blocks missing'); return three(d); } });
    assert(r.saved === 1 && r.last === at(0) && /blocks missing/.test(r.error), 'a network failure stops the run and keeps what is done');
    r = await fillL2Total(memoryDb([], { refuse: true }), { now, day, seed: [] });
    assert(r.saved === 0 && /write refused/.test(r.error));
    r = await fillL2Total(memoryDb(), { now, day, seed: [], maxMs: -1 });
    assert(r.saved === 0 && /time box/.test(r.error));

    // Every block of the day is read exactly once, also when one node fails and another limits the answer size.
    const real = globalThis.fetch, seen = new Map();
    globalThis.fetch = async (url, { body }) => {
        const { method, params } = JSON.parse(body), ok = (result) => ({ status: 200, json: async () => ({ result }) });
        if (url.includes('broken')) return { status: 429, json: async () => ({ error: { message: 'rate limit exceeded' } }) };
        if (method === 'eth_getBlockByNumber') return ok({ timestamp: '0x' + (Date.parse('2026-11-09') / 1000).toString(16) });
        const a = parseInt(params[0].fromBlock, 16), b = parseInt(params[0].toBlock, 16);
        if (b - a >= 70) return { status: 200, json: async () => ({ error: { message: 'query exceeds max results 20000' } }) };
        return ok(Array.from({ length: b - a + 1 }, (_, i) => ({ blockNumber: '0x' + (a + i).toString(16), topics: [1, 2, 3], data: '0x' + '0'.repeat(63) + '1' })));
    };
    try {
        const hours = Array(24).fill(0);
        await opLogs('2026-11-09', { addresses: ['0x'], rpcs: ['https://good.test', 'https://broken.test'], onLogs: (logs, hourOf) => logs.forEach(l => { seen.set(l.blockNumber, (seen.get(l.blockNumber) || 0) + 1); hours[hourOf(l)]++; }) });
        assert.strictEqual(seen.size, 43200);
        assert([...seen.values()].every(n => n === 1), 'no block counted twice');
        assert(hours.every(n => n === 1800), 'blocks land in the right hour');
        await assert.rejects(opLogs('2026-11-09', { rpcs: ['https://broken.test'], maxMs: 2000, onLogs: () => {} }), /blocks missing/);
    } finally { globalThis.fetch = real; }

    // A tiny day in the same file layout: one block a minute, two transactions a block, 1 ETH and 1 USDC each.
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'l2-total-')) + '/', D = '2026-11-20', USDC = Object.keys(TOKENS.base)[0], WETH = '0x4200000000000000000000000000000000000006';
    try {
        const con = await (await require('@duckdb/node-api').DuckDBInstance.create(':memory:')).connect();
        const all = async (sql) => (await con.runAndReadAll(sql)).getRowObjects();
        const query = Object.assign(async (sql) => Object.fromEntries(Object.entries((await all(sql))[0]).map(([k, v]) => [k, v === null ? null : Number(v)])), { all });
        const at = `b + 100 BLOCK_NUMBER, TIMESTAMP '${D}' + to_minutes(b) DATETIME`, rows = `range(1440) x(b), range(2) y(i)`;
        const TABLES = {
            transactions: `SELECT ${at}, i TRANSACTION_INDEX, 1.0 AS "VALUE", 1 STATUS FROM ${rows}`,
            transfers: `SELECT ${at}, i LOG_INDEX, a TOKEN_ADDRESS, 1e6 SOURCE_VALUE FROM ${rows}, (VALUES ('0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'), ('${USDC}')) z(a)`,   // ETH rows reuse log numbers
            traces: `SELECT ${at}, i TRANSACTION_INDEX, p PATH, 'call' AS "TYPE", 1e18 AS "VALUE", true STATUS, 1 TRANSACTION_STATUS FROM ${rows}, (VALUES (''), ('0')) z(p)`,
        };
        const put = async (t, file, where = 'true') => { const d = `${dir}base/${t}/date=${D}`; fs.mkdirSync(d, { recursive: true }); await con.run(`COPY (SELECT * FROM (${TABLES[t]}) WHERE ${where}) TO '${d}/${file}.parquet' (FORMAT parquet)`); };
        const run = () => awsDay(query, 'base', D, { root: dir, prices: async () => ({ [USDC]: Array(24).fill(1), [WETH]: Array(24).fill(10) }) });
        const tables = Object.keys(TABLES), full = { native: 28800, total: 28800 + 57600 + 2880 };
        for (const t of tables) await put(t, 'a');
        let got = await run();
        assert.deepStrictEqual([got.native, got.total, got.again], [full.native, full.total, { transfers: 0, transactions: 0, traces: 0 }]);
        for (const t of tables) await put(t, 'b');
        got = await run();
        assert.deepStrictEqual([got.native, got.total, got.again], [full.native, full.total, { transfers: 2880, transactions: 2880, traces: 5760 }], 'a day published twice is counted once');
        for (const t of tables) fs.unlinkSync(`${dir}base/${t}/date=${D}/b.parquet`);
        for (const [t, where, what] of [['transactions', 'BLOCK_NUMBER % 100 > 0', 'missing blocks'], ['transactions', 'TRANSACTION_INDEX > 0 OR BLOCK_NUMBER % 20 > 0', 'missing transactions'],
            ['traces', `PATH = '0' OR BLOCK_NUMBER % 20 > 0`, 'missing traces'], ['transfers', 'BLOCK_NUMBER < 1500', 'missing minutes of transfers']]) {
            await put(t, 'a', where);
            await assert.rejects(run(), /incomplete at the source/, `${what}: the day is left empty`);
            await put(t, 'a');
        }
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }

    for (const [chain, list] of Object.entries(TOKENS)) for (const [a, [symbol, dec]] of Object.entries(list)) assert(/^0x[0-9a-f]{40}$/.test(a) && symbol && dec > 0, `${chain} ${a}`);
    console.log('PASS rules');

    if (!process.argv.includes('--live')) return;
    const DUNE = { Base: 91.248, Arbitrum: 3.670 };   // $B on 2026-11-09, as stored from Dune
    const rows = await l2Day(await openL2Duck(), '2026-11-09');
    for (const [chain, v] of Object.entries(DUNE)) {
        const got = rows.find(x => x.chain === chain).total_volume_usd / 1e9;
        console.log(chain, got.toFixed(3), 'Dune', v);
        assert(Math.abs(got / v - 1) < 0.1, `${chain} differs from Dune by more than 10%`);
    }
    console.log('PASS live');
})().catch(e => { console.error(e); process.exit(1); });
