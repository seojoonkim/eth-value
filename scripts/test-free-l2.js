#!/usr/bin/env node
// L2 fills against the real public sources, with every write captured in memory (no database access at all).
// Usage: node scripts/test-free-l2.js [days] [output.json]     default: 2 days
const assert = require('assert');
const fs = require('fs');
const { fillBridge, fillDex, fillStable, FIRST_FREE_DAY, BRIDGES } = require('./free-l2-sources.js');
const { isoDay, DAY } = require('./free-l1-sources.js');

// Just enough of the client: filtered last-date reads, upsert, insert, delete by date.
function memoryDb({ failInsert = false } = {}) {
    const tables = {};
    const rows = (t) => (tables[t] ||= []);
    return {
        tables,
        from: (t) => ({
            select: () => {
                let out = rows(t);
                const q = {
                    eq: (k, v) => { out = out.filter(r => r[k] === v); return q; },
                    order: () => { out = [...out].sort((a, b) => b.date.localeCompare(a.date)); return q; },
                    limit: async (n) => ({ data: out.slice(0, n), error: null }),
                };
                return q;
            },
            upsert: async (batch, { onConflict }) => {
                const id = (r) => onConflict.split(',').map(k => r[k]).join('|');
                const fresh = new Set(batch.map(id));
                assert.strictEqual(fresh.size, batch.length, `${t}: duplicate keys in one batch`);
                tables[t] = rows(t).filter(r => !fresh.has(id(r))).concat(batch);
                return { error: null };
            },
            delete: () => ({ eq: async (k, v) => { tables[t] = rows(t).filter(r => r[k] !== v); return { error: null }; } }),
            insert: async (batch) => {
                if (failInsert) return { error: { message: 'write refused' } };
                rows(t).push(...batch);
                return { error: null };
            },
        }),
    };
}

(async () => {
    const days = Number(process.argv[2] || 2);
    const now = Date.parse(FIRST_FREE_DAY) + days * DAY + 3600e3;
    const lastDay = isoDay(Date.parse(FIRST_FREE_DAY) + (days - 1) * DAY);
    const db = memoryDb();
    // A partial Dune row on the first free day must be replaced and must not count as progress.
    db.tables.historical_bridge_volume = [{ date: FIRST_FREE_DAY, chain: 'Base', bridge_volume_eth: 1, source: 'dune' }];
    const report = {};
    for (const [name, fill] of Object.entries({ fillBridge, fillDex, fillStable })) {
        const t = Date.now();
        const r = await fill(db, { now, maxMs: 60 * 60000 });
        report[name] = { ...r, seconds: Math.round((Date.now() - t) / 1000) };
        console.log(name, JSON.stringify(report[name]));
    }
    if (process.argv[3]) fs.writeFileSync(process.argv[3], JSON.stringify(db.tables));

    assert.strictEqual(report.fillBridge.last, lastDay);
    assert.strictEqual(report.fillDex.last, lastDay);
    if (days <= 7) assert.strictEqual(report.fillStable.last, lastDay);
    const bridge = db.tables.historical_bridge_volume;
    const gaps = report.fillBridge.missing.length;
    assert(gaps <= 2, `${gaps} days missing at the source`);
    assert.strictEqual(bridge.length, (days - gaps) * Object.keys(BRIDGES).length);
    assert(bridge.every(r => r.source === 'aws_public' && Number.isFinite(r.bridge_volume_eth) && r.bridge_volume_eth >= 0));
    assert(db.tables.historical_l2_dex_volume.every(r => r.dex_volume_usd > 0));
    const stable = db.tables.historical_l2_stablecoin_volume;
    assert.strictEqual(stable.length, 2 * report.fillStable.saved, 'one row per chain and day');
    assert(stable.every(r => r.total_volume > 0 && r.tx_count > 0));

    // A day lost in the middle is filled by the next run, without redoing the others.
    db.tables.historical_bridge_volume = bridge.filter(r => r.date !== FIRST_FREE_DAY);
    assert.strictEqual((await fillBridge(db, { now })).saved, 1);

    // A second run on the same day has nothing left to do; a refused write is reported, not counted.
    if (!report.fillStable.error) assert.strictEqual((await fillStable(db, { now })).saved, 0);
    assert.strictEqual((await fillBridge(db, { now })).saved, 0);
    const refused = await fillStable(memoryDb({ failInsert: true }), { now });
    assert(/write refused/.test(refused.error) && refused.saved === 0);
    console.log('PASS');
})().catch(e => { console.error(e); process.exit(1); });
