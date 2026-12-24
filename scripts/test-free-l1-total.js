#!/usr/bin/env node
// L1 total volume fill and blob fee correction with every write captured in memory (no database access).
// Uses the real public sources for one day. Usage: node scripts/test-free-l1-total.js
const assert = require('assert');
const { fillL1Total, fixBlobFees, counted, FIRST_FREE_DAY } = require('./free-l1-total.js');
const { isoDay, DAY } = require('./free-l1-sources.js');

function memoryDb(tables, { failUpdate = false } = {}) {
    return {
        from: (t) => ({
            select: () => {
                let out = tables[t];
                const q = {
                    gte: (k, v) => { out = out.filter(r => r[k] >= v); return q; },
                    lt: (k, v) => { out = out.filter(r => r[k] < v); return q; },
                    or: (f) => {
                        assert.strictEqual(f, 'source.eq.dune,blob_fee_eth.is.null');
                        out = out.filter(r => r.source === 'dune' || r.blob_fee_eth === null); return q;
                    },
                    order: () => { out = [...out].sort((a, b) => a.date.localeCompare(b.date)); return q; },
                    limit: async (n) => ({ data: out.slice(0, n).map(r => ({ ...r })), error: null }),
                };
                return q;
            },
            update: (fields) => ({ eq: (k, v) => ({ select: async () => {
                if (failUpdate) return { data: null, error: { message: 'write refused' } };
                const hit = tables[t].filter(r => r[k] === v);
                hit.forEach(r => Object.assign(r, fields));
                return { data: hit, error: null };
            } }) }),
        }),
    };
}

(async () => {
    const T = 'historical_l1_total_volume', B = 'historical_blob_data';
    const rows = [];
    for (let d = Date.parse('2026-11-10'); d <= Date.parse('2026-12-23'); d += DAY) rows.push({ date: isoDay(d), eth_volume_usd: 1, total_volume_usd: null });
    rows[0].total_volume_usd = 7;                       // a Dune day: must stay
    const now = Date.parse('2026-12-24') + 3600e3;
    const tables = { [T]: rows };
    const r = await fillL1Total(memoryDb(tables), { now });
    assert.deepStrictEqual([r.saved, r.last, r.missing], [42, '2026-12-23', ['2026-12-13']]);
    assert.strictEqual(rows[0].total_volume_usd, 7);
    assert(rows.every(x => x.eth_volume_usd === 1), 'ETH volume untouched');
    assert.strictEqual((await fillL1Total(memoryDb(tables), { now })).saved, 0, 'second run has nothing to do');

    // Live calculation (no stored history) equals the stored history.
    const day = { date: FIRST_FREE_DAY, total_volume_usd: null };
    const live = await fillL1Total(memoryDb({ [T]: [day] }), { now: Date.parse(FIRST_FREE_DAY) + DAY, seed: {} });
    assert.strictEqual(live.error, null);
    const stored = rows.find(x => x.date === FIRST_FREE_DAY).total_volume_usd;
    assert(Math.abs(day.total_volume_usd / stored - 1) < 0.005, `${day.total_volume_usd} vs ${stored}`);
    const refused = await fillL1Total(memoryDb({ [T]: [{ date: FIRST_FREE_DAY, total_volume_usd: null }] }, { failUpdate: true }), { now });
    assert(/write refused/.test(refused.error) && refused.saved === 0);

    const blobs = [{ date: '2026-11-10', source: 'dune', blob_fee_eth: 6.97, blob_count: 5 }, { date: '2026-11-11', source: 'rpc', blob_fee_eth: null, blob_count: 6 },
        { date: '2026-12-24', source: 'rpc', blob_fee_eth: 0.05, blob_count: 7 }];
    assert.deepStrictEqual(await fixBlobFees(memoryDb({ [B]: blobs })), { saved: 2, left: 0 });
    assert(blobs.every(b => b.source === 'rpc' && b.blob_fee_eth > 0 && b.blob_fee_eth < 0.2) && blobs[0].blob_count === 5 && blobs[2].blob_fee_eth === 0.05);
    assert.strictEqual((await fixBlobFees(memoryDb({ [B]: blobs }))).saved, 0);

    const token = { symbol: 'X', decimals: 18, confidence: 1, usd: 1e8, maxUsd: 1e7 };
    assert(counted(token) && counted({ ...token, symbol: 'USDC', maxUsd: 5e9 }));
    for (const bad of [{ decimals: 0 }, { symbol: 'UNI-V2' }, { maxUsd: 1e9 }, { confidence: 0.2 }, { usd: 1e14 }]) assert(!counted({ ...token, ...bad }), JSON.stringify(bad));
    console.log('PASS');
})().catch(e => { console.error(e); process.exit(1); });
