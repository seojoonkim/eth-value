// TEMPORARY (GitHub Actions only, never on main): audits the public L2 files and previews the collector's rows.
// No database, no secrets. Usage: node scripts/tmp-l2-audit.js out-folder day...
const fs = require('fs');
const os = require('os');
const { openDuck } = require('./free-l1-sources.js');
const { openL2Duck, l2Day, awsDay, TOKENS } = require('./free-l2-total.js');
const S3 = 's3://aws-public-blockchain/v1.1/sonarx/';
const T = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';
const RPC = {
    base: ['https://base.drpc.org', 'https://1rpc.io/base', 'https://mainnet.base.org', 'https://base.public.blockpi.network/v1/rpc/public'],
    arbitrum: ['https://arb1.arbitrum.io/rpc', 'https://arbitrum.drpc.org', 'https://1rpc.io/arb'],
};
const num = (o) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, typeof v === 'bigint' || (v && typeof v === 'object' && 'value' in v) ? Number(v.value ?? v) : v]));
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const hex = (n) => `0x${n.toString(16)}`;
async function rpc(chain, method, params) {
    let why;
    for (let n = 0; n < 16; n++) {
        const url = RPC[chain][n % RPC[chain].length];
        try {
            const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(30000), body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
            const b = await res.json().catch(() => ({}));
            if (b.result) return b.result;
            why = `${new URL(url).host} ${res.status} ${b.error?.message || ''}`.slice(0, 120);
        } catch (e) { why = `${new URL(url).host} ${e.message}`; }
        await sleep(400 * (n + 1));
    }
    throw new Error(why);
}
async function audit(q, chain, date) {
    const src = (t) => `read_parquet('${S3}${chain}/${t}/date=${date}/*.parquet', filename=true)`, out = {}, t0 = Date.now();
    const batch = `regexp_extract(filename, '([0-9a-f]{8}-[0-9a-f-]{27})', 1)`;
    await q.all(`CREATE OR REPLACE TEMP TABLE tr AS SELECT BLOCK_NUMBER::BIGINT b, LOG_INDEX::BIGINT l, hash(TRANSACTION_HASH) h, lower(TOKEN_ADDRESS) a, SOURCE_VALUE::DOUBLE v, DATETIME t, ${batch} f FROM ${src('transfers')}`);
    out.transfers = num((await q.all(`SELECT count(*) n_rows, (SELECT count(*) FROM (SELECT DISTINCT b, l FROM tr)) by_block_log, (SELECT count(*) FROM (SELECT DISTINCT h, l FROM tr)) by_hash_log,
        count(DISTINCT b) blocks, min(b) lo, max(b) hi, count(DISTINCT date_trunc('minute', t)) mins, count(DISTINCT f) batches, count(*) FILTER (WHERE l IS NULL OR b IS NULL) no_key FROM tr`))[0]);
    out.transfers.longest_gap = num((await q.all(`SELECT max(d) g FROM (SELECT b - lag(b) OVER (ORDER BY b) d FROM (SELECT DISTINCT b FROM tr))`))[0]).g;
    out.transactions = num((await q.all(`WITH x AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, hash(TRANSACTION_HASH) h, DATETIME t, ${batch} f FROM ${src('transactions')}),
        k AS (SELECT b, count(DISTINCT i) c, max(i) + 1 want FROM x GROUP BY 1)
        SELECT count(*) n_rows, count(DISTINCT h) by_hash, (SELECT sum(c) FROM k) by_block_index, (SELECT sum(want) FROM k) want, (SELECT count(*) FROM k) blocks, min(b) lo, max(b) hi,
        min(t)::VARCHAR first_t, max(t)::VARCHAR last_t, count(DISTINCT f) batches, count(*) FILTER (WHERE i IS NULL OR b IS NULL) no_key FROM x`))[0]);
    out.traces = num((await q.all(`WITH x AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, PATH p, VALUE::DOUBLE v, ${batch} f FROM ${src('traces')})
        SELECT count(*) n_rows, count(DISTINCT b) blocks, min(b) lo, max(b) hi, count(DISTINCT f) batches, count(*) FILTER (WHERE p = '') top_rows, count(DISTINCT b * 100000 + i) FILTER (WHERE p = '') top_calls,
        count(*) FILTER (WHERE v > 0) value_rows, count(DISTINCT (b, i, p)) FILTER (WHERE v > 0) value_keys, count(*) FILTER (WHERE v > 0 AND (p IS NULL OR i IS NULL OR b IS NULL)) no_key FROM x`))[0]);
    // The same sample on a public node: 24 ranges, one in every hour of the day.
    const { lo, hi } = out.transactions, hour = (hi - lo + 1) / 24, len = chain === 'base' ? 10 : 20, listed = new Set(Object.keys(TOKENS[chain]));
    const s = { ranges: 0, blocks: 0, node: 0, files: 0, node_listed: 0, files_listed: 0, only_node: 0, only_files: 0, listed_value_diff: 0, failed: [] };
    for (let h = 0; h < 24; h++) {
        const a = Math.floor(lo + hour * (h + ((h * 7 + Number(date.slice(8))) % 24) / 25)), z = a + len - 1;
        let logs;
        try { logs = (await rpc(chain, 'eth_getLogs', [{ fromBlock: hex(a), toBlock: hex(z), topics: [T] }])).filter(l => l.topics.length === 3 && l.data.length === 66); } catch (e) { s.failed.push(e.message); continue; }
        const rows = (await q.all(`SELECT b, l, any_value(a) a, any_value(v) v FROM tr WHERE b BETWEEN ${a} AND ${z} GROUP BY 1, 2`)).map(r => ({ k: `${Number(r.b)}|${Number(r.l)}`, a: r.a, v: Number(r.v) }));
        const files = new Map(rows.map(r => [r.k, r])), node = new Map(logs.map(l => [`${parseInt(l.blockNumber, 16)}|${parseInt(l.logIndex, 16)}`, l]));
        s.ranges++; s.blocks += len; s.node += node.size; s.files += files.size;
        for (const [k, l] of node) {
            const r = files.get(k), on = listed.has(l.address.toLowerCase());
            if (!r) { s.only_node++; if (on) s.listed_missing = (s.listed_missing || 0) + 1; }
            if (on) { s.node_listed++; const v = Number(BigInt(l.data)); if (r && Math.abs(r.v - v) > v * 1e-9) s.listed_value_diff++; }
        }
        for (const [k, r] of files) { if (!node.has(k)) s.only_files++; if (listed.has(r.a)) s.files_listed++; }
    }
    out.sample = s;
    out.seconds = Math.round((Date.now() - t0) / 1000);
    return out;
}
(async () => {
    const [dir, ...days] = process.argv.slice(2);
    fs.mkdirSync(dir, { recursive: true });
    for (const date of days) {
        const r = { date, cpus: os.cpus().length, mem: Math.round(os.totalmem() / 1e9) };
        let t = Date.now();
        try { r.rows = await l2Day(await openL2Duck(), date); } catch (e) { r.error = e.message; }
        r.l2_seconds = Math.round((Date.now() - t) / 1000);
        r.rss_mb = Math.round(process.resourceUsage().maxRSS / 1024);
        if (!process.env.NO_AUDIT) for (const chain of ['base', 'arbitrum']) {
            try { r[chain] = await audit(await openDuck({ limitMs: 15 * 60000, settings: "SET memory_limit='9GB';" }), chain, date); } catch (e) { r[chain] = { error: e.message.slice(0, 300) }; }
            if (date === process.env.AGAIN_DAY) { const a = await awsDay(await openL2Duck(), chain, date).catch(e => ({ error: e.message })); r[chain].again = a.again || a.error; }
        }
        fs.writeFileSync(`${dir}/${date}.json`, JSON.stringify(r));
        console.log(JSON.stringify(r));
    }
    process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
