// All-token L2 volume (native + ERC-20 transfers in USD) after Dune's last complete day, from free public sources.
// Base and Arbitrum: AWS public SonarX data, published about 8 days late. Optimism: Transfer logs from keyless public RPCs.
// Same counting as the Dune query it continues: ETH sent by transactions + every ETH and token transfer, hourly prices,
// single transfers of $1B or more left out. Not collected: ETH moved directly on Optimism (stored as null, never as 0)
// and Mantle, zkSync Era, Linea, Scroll (together at most 0.6% of the total).
const fs = require('fs');
const path = require('path');
const { LAST_DUNE_DAY, openDuck, isoDay, DAY } = require('./free-l1-sources.js');

const SONARX_S3 = 's3://aws-public-blockchain/v1.1/sonarx/';
const FIRST_FREE_DAY = isoDay(Date.parse(LAST_DUNE_DAY) + DAY);
const TABLE = 'historical_l2_total_volume';
const SEED_FILE = path.join(__dirname, 'l2-history-20270101.json');
const MAX_TRANSFER_USD = 1e9;
// Base traces are large: without a limit DuckDB takes most of the machine's memory.
const openL2Duck = () => openDuck({ settings: "SET memory_limit='3GB'; SET threads=4;" });
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

// Tokens that moved a large amount on every one of the days used to set the rule. address: [symbol, decimals]
const TOKENS = require('./l2-total-tokens.json');
const WETH = {
    base: '0x4200000000000000000000000000000000000006',
    arbitrum: '0x82af49447d8a07e3bd95bd0d56f35241523fbab1',
    optimism: '0x4200000000000000000000000000000000000006',
};
const MUST_HAVE = new Set(['WETH', 'USDC', 'USDT', 'USDT0', 'cbBTC', 'WBTC']);

async function getJson(url, tries = 6) {
    let last;
    for (let n = 0; n < tries; n++) {
        try {
            const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0 ETHval' }, signal: AbortSignal.timeout(60000) });
            if (res.ok) return await res.json();
            last = `HTTP ${res.status}`;   // DefiLlama answers 400 now and then for a request that works a moment later
        } catch (e) { last = e.message; }
        await sleep(3000 * (n + 1));
    }
    throw new Error(`token prices: ${last}`);
}

// 24 hourly prices per token. A gap takes the previous hour. A minor token with a broken price is left out for the day.
async function hourlyPrices(chain, date) {
    const t0 = Date.parse(date) / 1000, list = Object.keys(TOKENS[chain]), out = {};
    for (let i = 0; i < list.length; i += 15) {
        const keys = list.slice(i, i + 15).map(a => `${chain}:${a}`).join(',');
        const { coins } = await getJson(`https://coins.llama.fi/chart/${keys}?start=${t0}&span=25&period=1h&searchWidth=1800`);
        for (const [key, coin] of Object.entries(coins)) {
            const hours = Array(24).fill(null);
            for (const p of coin.prices) {
                const h = Math.round((p.timestamp - t0) / 3600);
                if (h >= 0 && h < 24 && p.price > 0) hours[h] = p.price;
            }
            out[key.split(':')[1].toLowerCase()] = hours;
        }
    }
    for (const [a, [symbol]] of Object.entries(TOKENS[chain])) {
        const known = (out[a] || []).filter(Boolean);
        const broken = !known.length || Math.max(...known) > 3 * Math.min(...known);
        if (MUST_HAVE.has(symbol) && (broken || known.length < 20)) throw new Error(`${chain} ${date}: no reliable ${symbol} price`);
        if (broken) { delete out[a]; continue; }
        let last = known[0];
        out[a] = out[a].map(p => (last = p || last));
    }
    return out;
}

async function published(query, date) {
    for (const t of ['base/transfers', 'base/transactions', 'base/traces', 'arbitrum/transfers', 'arbitrum/transactions', 'arbitrum/traces']) {
        const { n } = await query(`SELECT count(*) n FROM glob('${SONARX_S3}${t}/date=${date}/*.parquet')`);
        if (!n) throw new Error(`No files found: ${t} ${date}`);
    }
}

// Every row is counted once by its place on the chain: 2026-12-01 was published twice and would have doubled the day.
// A transfer needs the token in its key, because the files also list ETH transfers under log numbers of their own.
async function awsDay(query, chain, date, { root = SONARX_S3, prices = hourlyPrices } = {}) {
    const src = (t) => `read_parquet('${root}${chain}/${t}/date=${date}/*.parquet')`;
    const px = await prices(chain, date);
    const values = Object.entries(px).flatMap(([a, hours]) => hours.map((p, h) => `('${a}',${h},${p / 10 ** TOKENS[chain][a][1]}::DOUBLE)`));
    const minutes = `count(DISTINCT date_trunc('minute', t)) mins`;
    const tokens = await query(`WITH px(a, h, p) AS (VALUES ${values.join(',')}),
        tr AS (SELECT BLOCK_NUMBER::BIGINT b, LOG_INDEX::BIGINT i, DATETIME t, lower(TOKEN_ADDRESS) a, hour(DATETIME) h, try_cast(SOURCE_VALUE AS DOUBLE) v FROM ${src('transfers')}),
        once AS (SELECT any_value(v * p) usd, any_value(t) t, count(*) n FROM tr JOIN px USING (a, h) WHERE v > 0 GROUP BY b, i, a)
        SELECT sum(usd) FILTER (WHERE usd < ${MAX_TRANSFER_USD}) usd, ${minutes}, sum(n) - count(*) again FROM once`);
    const txRows = await query.all(`WITH once AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, any_value(DATETIME) t,
            any_value(VALUE::DOUBLE) FILTER (WHERE STATUS = 1) v, count(*) n FROM ${src('transactions')} GROUP BY 1, 2),
        block AS (SELECT b, any_value(t) t, sum(v) v, sum(n) - count(*) again FROM once GROUP BY 1)
        SELECT hour(t) h, sum(v) eth, ${minutes}, count(*) blocks, min(b) lo, max(b) hi, sum(again) again FROM block GROUP BY 1`);
    const traceRows = await query.all(`WITH once AS (SELECT BLOCK_NUMBER::BIGINT b, TRANSACTION_INDEX::BIGINT i, PATH p, any_value(DATETIME) t,
            any_value(VALUE::DOUBLE) / 1e18 v, count(*) n FROM ${src('traces')} WHERE VALUE > 0 AND STATUS AND TRANSACTION_STATUS = 1
            AND coalesce(lower(TYPE), 'call') NOT IN ('delegatecall', 'callcode', 'staticcall') GROUP BY 1, 2, 3)
        SELECT hour(t) h, ${minutes}, sum(v) eth, sum(v) FILTER (WHERE p = '') top, sum(n) - count(*) again FROM once GROUP BY 1`);
    const sum = (a) => a.reduce((s, x) => s + x, 0), total = (rows, k) => sum(rows.map(r => Number(r[k] || 0)));
    const byHour = (rows) => rows.reduce((o, r) => { o[Number(r.h)] = Number(r.eth || 0); return o; }, Array(24).fill(0));
    const span = Math.max(...txRows.map(r => Number(r.hi))) - Math.min(...txRows.map(r => Number(r.lo))) + 1;
    const sent = byHour(txRows), moved = byHour(traceRows);
    // A half-published day must not be stored as a quiet day: every minute and every block must be there, and the
    // traces must repeat the value the transactions sent. Failed transactions are not in the files, so gaps in their numbers are normal.
    if (tokens.mins < 1440 || total(txRows, 'mins') < 1440 || total(traceRows, 'mins') < 1440) throw new Error(`${chain} ${date}: incomplete at the source`);
    if (total(txRows, 'blocks') < span * 0.999) throw new Error(`${chain} ${date}: incomplete at the source, blocks missing`);
    if (!(Math.abs(total(traceRows, 'top') / sum(sent) - 1) <= 0.01) || !(tokens.usd > 0)) throw new Error(`${chain} ${date}: incomplete at the source, traces or transfers`);
    const eth = px[WETH[chain]], native = sum(sent) * sum(eth) / 24;
    return { native, total: native + moved.reduce((s, x, h) => s + x * eth[h], 0) + tokens.usd,
        again: { transfers: tokens.again, transactions: total(txRows, 'again'), traces: total(traceRows, 'again') } };
}

// Keyless endpoints that serve past logs. One that refuses rests, and its blocks go to the others.
const OP_RPCS = ['https://mainnet.optimism.io', 'https://optimism.drpc.org', 'https://optimism.public.blockpi.network/v1/rpc/public', 'https://optimism.gateway.tenderly.co'];
const OP_GENESIS = { block: 105235063, time: 1686068903 };   // two-second blocks from here on
const TRANSFER = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';
const hex = (n) => `0x${n.toString(16)}`;

async function rpc(url, method, params) {
    const res = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json' }, signal: AbortSignal.timeout(45000),
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
    const body = await res.json().catch(() => ({}));
    if (body.result === undefined || body.result === null) throw new Error(String(body.error?.message || `HTTP ${res.status}`).slice(0, 120));
    return body.result;
}

// Calls onLogs for every block range of the day, each range exactly once.
async function opLogs(date, { addresses, onLogs, rpcs = OP_RPCS, maxMs = 6 * 60000 }) {
    const start = Date.parse(date) / 1000, { block, time } = OP_GENESIS;
    const lo = block + Math.ceil((start - time) / 2), hi = lo + DAY / 2000 - 1;
    const todo = [], deadline = Date.now() + maxMs;
    for (let b = lo; b <= hi; b += 100) todo.push([b, Math.min(b + 99, hi)]);
    let left = hi - lo + 1, checked = false, why = '';
    const work = async (url) => {
        for (let failed = 0; left > 0 && failed < 8;) {
            if (Date.now() > deadline) return;
            const range = todo.shift();
            if (!range) { await sleep(300); continue; }   // another worker may still hand a range back
            const [a, b] = range;
            try {
                if (!checked) {
                    const head = await rpc(url, 'eth_getBlockByNumber', [hex(lo), false]);
                    if (Math.abs(parseInt(head.timestamp, 16) - start) > 2) throw new Error('block time mismatch');
                    checked = true;
                }
                const logs = await rpc(url, 'eth_getLogs', [{ fromBlock: hex(a), toBlock: hex(b), ...(addresses && { address: addresses }), topics: [TRANSFER] }]);
                // 200 seconds without one transfer does not happen on Optimism: the node is missing data.
                if (!logs.length && b - a >= 50) throw new Error('empty answer');
                onLogs(logs.filter(l => l.topics.length === 3 && l.data.length === 66), (l) => Math.floor((time + (parseInt(l.blockNumber, 16) - block) * 2 - start) / 3600));
                left -= b - a + 1; failed = 0;
            } catch (e) {
                why = `${new URL(url).host}: ${e.message}`;
                if (/too large|exceeds max|more than/i.test(e.message) && b > a) { const m = (a + b) >> 1; todo.unshift([a, m], [m + 1, b]); continue; }
                todo.unshift(range); failed++;
                await sleep(1500 * failed);
            }
        }
    };
    await Promise.all(rpcs.flatMap(u => [work(u), work(u)]));
    if (left) throw new Error(`optimism ${date}: ${left} blocks missing (${why})`);
}

async function optimismDay(date) {
    const px = await hourlyPrices('optimism', date);
    let usd = 0;
    await opLogs(date, { addresses: Object.keys(px), onLogs: (logs, hourOf) => {
        for (const l of logs) {
            const a = l.address.toLowerCase();
            const v = Number(BigInt(l.data)) / 10 ** TOKENS.optimism[a][1] * px[a][hourOf(l)];
            if (v < MAX_TRANSFER_USD) usd += v;
        }
    } });
    return { native: null, total: usd };
}

// The page adds the chains up, so the three chains of a day are returned together or not at all.
async function l2Day(query, date) {
    await published(query, date);
    const aws = async () => [await awsDay(query, 'base', date), await awsDay(query, 'arbitrum', date)];
    const [[Base, Arbitrum], Optimism] = await Promise.all([aws(), optimismDay(date)]);
    return Object.entries({ Base, Arbitrum, Optimism }).map(([chain, d]) => ({ date, chain, native_volume_usd: d.native, total_volume_usd: d.total }));
}

const seedRows = () => (fs.existsSync(SEED_FILE) ? JSON.parse(fs.readFileSync(SEED_FILE, 'utf8')) : []);

// Oldest missing day first. A day the sources lack is stepped over, left empty, and tried again on every run.
async function fillL2Total(supabase, { now = Date.now(), maxMs = 10 * 60000, seed = seedRows(), day = l2Day } = {}) {
    const { data, error } = await supabase.from(TABLE).select('date').eq('chain', 'Base').order('date', { ascending: false }).limit(1000);
    if (error) throw new Error(`${TABLE}: ${error.message}`);
    const done = new Set(data.map(r => String(r.date).slice(0, 10)).filter(d => d >= FIRST_FREE_DAY));
    let last = [...done].sort().pop() || LAST_DUNE_DAY, saved = 0, query;
    const missing = [], deadline = Date.now() + maxMs;
    for (let date = FIRST_FREE_DAY; date < isoDay(now); date = isoDay(Date.parse(date) + DAY)) {
        if (done.has(date)) continue;
        if (Date.now() > deadline) return { saved, last, missing, error: `time box reached, continues from ${date}` };
        try {
            const stored = seed.filter(r => r.date === date);
            const rows = stored.length ? stored : await day(query ||= await openL2Duck(), date);
            const { error: we } = await supabase.from(TABLE).upsert(rows, { onConflict: 'date,chain' });
            if (we) throw new Error(`${TABLE}: ${we.message}`);
        } catch (e) {
            if (!/No files found|incomplete at the source/.test(e.message)) return { saved, last, missing, error: `${date}: ${e.message.slice(0, 160)}` };
            missing.push(date);
            continue;
        }
        if (date > last) last = date;
        saved++;
    }
    return { saved, last, missing, error: missing.length ? `not published in full: ${missing.join(', ')}` : null };
}

module.exports = { openL2Duck, FIRST_FREE_DAY, TOKENS, hourlyPrices, awsDay, opLogs, optimismDay, l2Day, fillL2Total };

// Dry run (never writes): node scripts/free-l2-total.js 2026-11-08 2026-11-09 [--json=out.json]   existing days in out.json are kept
if (require.main === module) (async () => {
    const out = process.argv.find(a => a.startsWith('--json='))?.slice(7);
    const rows = out && fs.existsSync(out) ? JSON.parse(fs.readFileSync(out, 'utf8')) : [];
    const query = await openL2Duck();
    let failed = 0;
    for (const date of process.argv.slice(2).filter(a => !a.startsWith('--') && !rows.some(r => r.date === a))) {
        const t = Date.now();
        try {
            const day = await l2Day(query, date);
            rows.push(...day);
            if (out) fs.writeFileSync(out, JSON.stringify(rows.sort((a, b) => a.date.localeCompare(b.date))));
            console.log(date, day.map(r => `${r.chain} ${(r.total_volume_usd / 1e9).toFixed(3)}B`).join('  '), `${Math.round((Date.now() - t) / 1000)}s`);
        } catch (e) { failed++; console.log(date, 'left empty:', e.message); }
    }
    process.exit(failed ? 2 : 0);
})().catch(e => { console.error(e); process.exit(1); });
