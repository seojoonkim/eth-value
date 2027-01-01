// TEMPORARY (GitHub Actions only, never on main): audits the public L2 files and previews the collector's rows.
// No database, no secrets. Usage: node scripts/tmp-l2-audit.js out-folder day...
const fs = require('fs');
const os = require('os');
const { openDuck } = require('./free-l1-sources.js');
const { openL2Duck, l2Day, awsDay, hourlyPrices, TOKENS } = require('./free-l2-total.js');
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
    const listed = new Set(Object.keys(TOKENS[chain])), inList = `a IN (${[...listed].map(a => `'${a}'`).join(',')})`, ETH = `'0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'`;
    out.transfers = num((await q.all(`SELECT count(*) n_rows, (SELECT count(*) FROM (SELECT DISTINCT b, l, a FROM tr)) by_block_log_token, (SELECT count(*) FROM (SELECT DISTINCT h, l, a FROM tr)) by_hash_log_token,
        count(*) FILTER (WHERE ${inList}) listed_rows, (SELECT count(*) FROM (SELECT DISTINCT b, l FROM tr WHERE ${inList})) listed_by_block_log, count(*) FILTER (WHERE a = ${ETH}) eth_rows, (SELECT count(*) FROM (SELECT DISTINCT b, l FROM tr WHERE a = ${ETH})) eth_keys,
        count(DISTINCT b) blocks, min(b) lo, max(b) hi, count(DISTINCT date_trunc('minute', t)) mins, count(DISTINCT f) batches, count(*) FILTER (WHERE l IS NULL OR b IS NULL) no_key FROM tr`))[0]);
    out.transfers.longest_gap = num((await q.all(`SELECT max(d) g FROM (SELECT b - lag(b) OVER (ORDER BY b) d FROM (SELECT DISTINCT b FROM tr))`))[0]).g;
    out.transactions = num((await q.all(`WITH x AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, hash(TRANSACTION_HASH) h, STATUS::INT st, DATETIME t, ${batch} f FROM ${src('transactions')}),
        k AS (SELECT b, count(DISTINCT i) c, max(i) + 1 want FROM x GROUP BY 1)
        SELECT count(*) n_rows, count(DISTINCT h) by_hash, count(*) FILTER (WHERE st = 1) ok_rows, (SELECT sum(c) FROM k) by_block_index, (SELECT sum(want) FROM k) want, (SELECT count(*) FROM k) blocks, min(b) lo, max(b) hi,
        min(t)::VARCHAR first_t, max(t)::VARCHAR last_t, count(DISTINCT f) batches, count(*) FILTER (WHERE i IS NULL OR b IS NULL) no_key FROM x`))[0]);
    out.traces = num((await q.all(`WITH x AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, PATH p, VALUE::DOUBLE v, TRANSACTION_STATUS::INT ts, STATUS s, coalesce(lower(TYPE), 'call') ty, ${batch} f FROM ${src('traces')})
        SELECT count(*) n_rows, count(DISTINCT b) blocks, min(b) lo, max(b) hi, count(DISTINCT f) batches, count(*) FILTER (WHERE p = '') top_rows, count(DISTINCT b * 100000 + i) FILTER (WHERE p = '') top_calls, count(DISTINCT b * 100000 + i) FILTER (WHERE p = '' AND ts = 1) top_ok,
        count(DISTINCT (b, i, p)) FILTER (WHERE v > 0 AND s AND ts = 1 AND ty NOT IN ('delegatecall', 'callcode', 'staticcall')) moved_keys,
        count(*) FILTER (WHERE v > 0) value_rows, count(DISTINCT (b, i, p)) FILTER (WHERE v > 0) value_keys, count(*) FILTER (WHERE v > 0 AND (p IS NULL OR i IS NULL OR b IS NULL)) no_key FROM x`))[0]);
    // The same sample on a public node: 24 ranges, one in every hour of the day.
    const { lo, hi } = out.transactions, hour = (hi - lo + 1) / 24, len = chain === 'base' ? 10 : 20;
    const s = { ranges: 0, blocks: 0, node: 0, files: 0, node_listed: 0, files_listed: 0, only_node: 0, only_files: 0, listed_value_diff: 0, failed: [] };
    for (let h = 0; h < 24; h++) {
        const a = Math.floor(lo + hour * (h + ((h * 7 + Number(date.slice(8))) % 24) / 25)), z = a + len - 1;
        let logs;
        try { logs = (await rpc(chain, 'eth_getLogs', [{ fromBlock: hex(a), toBlock: hex(z), topics: [T] }])).filter(l => l.topics.length === 3 && l.data.length === 66); } catch (e) { s.failed.push(e.message); continue; }
        const rows = (await q.all(`SELECT b, l, a, any_value(v) v FROM tr WHERE b BETWEEN ${a} AND ${z} AND a <> ${ETH} GROUP BY 1, 2, 3`)).map(r => ({ k: `${Number(r.b)}|${Number(r.l)}|${r.a}`, a: r.a, v: Number(r.v) }));
        const files = new Map(rows.map(r => [r.k, r])), node = new Map(logs.map(l => [`${parseInt(l.blockNumber, 16)}|${parseInt(l.logIndex, 16)}|${l.address.toLowerCase()}`, l]));
        s.ranges++; s.blocks += len; s.node += node.size; s.files += files.size;
        for (const [k, l] of node) {
            const r = files.get(k), on = listed.has(l.address.toLowerCase());
            if (!r) { s.only_node++; if (on) s.listed_missing = (s.listed_missing || 0) + 1; }
            if (on) { s.node_listed++; const v = Number(BigInt(l.data)); if (r && Math.abs(r.v - v) > v * 1e-9) s.listed_value_diff++; }
        }
        for (const [k, r] of files) { if (!node.has(k)) s.only_files++; if (listed.has(r.a)) s.files_listed++; }
    }
    out.sample = s;
    // The first and last block of the files are the first and last block of the UTC day.
    const at = async (n) => parseInt((await rpc(chain, 'eth_getBlockByNumber', [hex(n), false])).timestamp, 16) - Date.parse(date) / 1000;
    out.edges = [await at(lo - 1), await at(lo), await at(hi), await at(hi + 1)];   // want: below 0, 0 or more, below 86400, 86400 or more
    // Transactions a node has and the files do not: are they all failed ones?
    const have = new Set((await q.all(`SELECT TRANSACTION_HASH h FROM ${src('transactions')} WHERE BLOCK_NUMBER BETWEEN ${lo + 5000} AND ${lo + 5007}`)).map(r => r.h)), seen = {};
    for (let n = lo + 5000; n < lo + 5003; n++) for (const h of (await rpc(chain, 'eth_getBlockByNumber', [hex(n), false])).transactions) {
        const k = `${have.has(h) ? 'in files' : 'not in files'}, ${parseInt((await rpc(chain, 'eth_getTransactionReceipt', [h])).status, 16) ? 'succeeded' : 'failed'}`; seen[k] = (seen[k] || 0) + 1;
    }
    out.receipts = seen;
    // Twice-published day: amount with every row and with each row once, and the live stablecoin card's tokens the same way.
    if (out.transfers.batches > 1) {
        const px = await hourlyPrices(chain, date), vals = Object.entries(px).flatMap(([a, hs]) => hs.map((p, h) => `('${a}',${h},${p / 10 ** TOKENS[chain][a][1]}::DOUBLE)`));
        out.doubled = num((await q.all(`WITH px(a, h, p) AS (VALUES ${vals.join(',')}), x AS (SELECT b, l, tr.a, v * p usd FROM tr JOIN px ON tr.a = px.a AND hour(t) = px.h WHERE v > 0)
            SELECT sum(usd) FILTER (WHERE usd < 1e9) every_row, (SELECT sum(u) FROM (SELECT any_value(usd) u FROM x GROUP BY b, l, a) WHERE u < 1e9) each_once FROM x`))[0]);
        const day = async (root) => num(Object.fromEntries((await q.all(`SELECT 'usd' k, sum(v) / 1e6 x FROM ${root} WHERE a = '${Object.keys(TOKENS[chain])[0]}' AND v > 0`)).map(r => [r.k, r.x]))).usd;
        out.usdc = { every_row: await day('tr'), each_once: await day('(SELECT b, l, a, any_value(v) v FROM tr GROUP BY 1, 2, 3)') };
    }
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
