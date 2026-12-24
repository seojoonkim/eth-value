#!/usr/bin/env node
// fillL1 against real public sources with writes captured in memory (the database is only read, with the public key).
// Usage: node scripts/test-free-l1.js [days]
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { createClient } = require('@supabase/supabase-js');
const { fillL1, LAST_DUNE_DAY, isoDay, DAY } = require('./free-l1-sources.js');

const html = fs.readFileSync(path.join(__dirname, '../index.html'), 'utf8');
const db = createClient(html.match(/https:\/\/[a-z0-9]+\.supabase\.co/)[0], html.match(/eyJ[\w-]+\.[\w-]+\.[\w-]+/)[0]);

// Reads: pretend no free day is stored yet. Writes: recorded, optionally failing for one table.
const fake = (writes, failTable) => ({
    from: (table) => ({
        select: (cols) => table === 'historical_whale_tx'
            ? { eq: () => ({ order: () => ({ limit: async () => ({ data: writes.filter(w => w.table === table).slice(-1).map(w => ({ date: w.row.date })), error: null }) }) }) }
            : db.from(table).select(cols),
        upsert: async ([row]) => {
            if (table === failTable) return { error: { message: 'write refused' } };
            writes.push({ table, row });
            return { error: null };
        },
    }),
});

(async () => {
    const days = Number(process.argv[2] || 2);
    const now = Date.parse(LAST_DUNE_DAY) + (days + 1) * DAY + 3600e3;
    const writes = [];
    const r = await fillL1(fake(writes), { now });
    assert.strictEqual(r.error, null);
    assert.strictEqual(r.saved, days);
    assert.strictEqual(r.last, isoDay(Date.parse(LAST_DUNE_DAY) + days * DAY));
    assert.strictEqual(new Set(writes.map(w => w.table)).size, 8);
    assert.strictEqual(writes.at(-1).table, 'historical_whale_tx', 'marker is written last');
    for (const { table, row } of writes) for (const [k, v] of Object.entries(row)) {
        const unknown = ['total_volume_usd', 'blob_fee_eth'].includes(k);
        assert(unknown ? v === null : typeof v !== 'number' || (Number.isFinite(v) && v > 0), `${table}.${k}=${v}`);
    }
    const refused = [];
    const bad = await fillL1(fake(refused, 'historical_mvrv'), { now });
    assert(/write refused/.test(bad.error) && bad.saved === 0 && !refused.some(w => w.table === 'historical_whale_tx'), 'failed day is not marked done');
    console.log(JSON.stringify(writes.filter(w => w.row.date === r.last), null, 1));
    console.log('PASS');
})().catch(e => { console.error(e); process.exit(1); });
