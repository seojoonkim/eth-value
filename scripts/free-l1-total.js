// All-token L1 volume (ETH + ERC-20 transfers in USD) after Dune's last complete day, and the corrected blob fee history.
// Method: priced ERC-20 transfers + ETH sent by transactions + ETH moved inside contracts (AWS public Ethereum data).
// The rule was chosen on half of 59 days from 2022-2026 and tested on the other half: 17 of 29 unseen days within 5% of
// Dune, 25 within 10%, and all 7 since 2025-10 within 3.3%. Older Dune values therefore stay as they are.
const path = require('path');
const { LAST_DUNE_DAY, openDuck, isoDay, DAY } = require('./free-l1-sources.js');

const S3 = 's3://aws-public-blockchain/v1.0/eth/';
const FIRST_FREE_DAY = isoDay(Date.parse(LAST_DUNE_DAY) + DAY);
const MAJORS = new Set(['USDC', 'USDT', 'WETH', 'DAI', 'WBTC', 'USDS', 'wstETH', 'cbBTC']);
const BN = 1e9;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

async function llamaPrices(date, addresses) {
    const at = Date.parse(date) / 1000 + 43200;
    const keys = ['coingecko:ethereum', ...addresses.map(a => `ethereum:${a}`)];
    const out = {};
    for (let i = 0; i < keys.length; i += 80) {
        const url = `https://coins.llama.fi/prices/historical/${at}/${keys.slice(i, i + 80).join(',')}?searchWidth=12h`;
        let last;
        for (let n = 0; n < 5; n++) {
            try {
                const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0 ETHval' }, signal: AbortSignal.timeout(60000) });
                if (!res.ok) throw new Error(`HTTP ${res.status}`);
                Object.assign(out, (await res.json()).coins);
                last = null;
                break;
            } catch (e) { last = e; await sleep(2000 * (n + 1)); }
        }
        if (last) throw new Error(`token prices: ${last.message}`);
    }
    return out;
}

// NFTs, liquidity-pool shares, broken prices, and any token outside the majors with one transfer of $1B or more are left out.
function counted(t) {
    return t.decimals > 0 && t.confidence >= 0.5 && t.usd < 1e4 * BN
        && !/UNI-V2|UNI-V3|SLP/.test(t.symbol || '') && (t.maxUsd < BN || MAJORS.has(t.symbol));
}

async function totalDay(query, date) {
    const src = (t) => `read_parquet('${S3}${t}/date=${date}/*.parquet')`;
    const b = await query(`SELECT max(number) hi, epoch(max("timestamp")) last_ts FROM ${src('blocks')}`);
    if (b.last_ts < Date.parse(date) / 1000 + 86400 - 120) throw new Error(`${date}: blocks incomplete`);
    const inner = await query(`SELECT max(block_number) hi, sum(value::DOUBLE) FILTER (WHERE status = 1 AND value::DOUBLE > 0
        AND coalesce(call_type, '') NOT IN ('delegatecall', 'callcode', 'staticcall')) / 1e18 eth FROM ${src('traces')}`);
    if (!(inner.hi >= b.hi - 20)) throw new Error(`${date}: traces incomplete`);
    const tx = await query(`SELECT sum(value::DOUBLE) / 1e18 eth FROM ${src('transactions')} WHERE receipt_status = 1`);
    const done = await query(`SELECT max(block_number) hi FROM ${src('token_transfers')}`);
    if (!(done.hi >= b.hi - 20)) throw new Error(`${date}: token transfers incomplete`);
    const tokens = await query.all(`WITH tr AS (SELECT lower(token_address) a, try_cast(value AS DOUBLE) v FROM ${src('token_transfers')}),
        top AS (SELECT a FROM tr GROUP BY 1 HAVING count(*) >= 20 ORDER BY count(*) DESC, a LIMIT 2500)
        SELECT a, sum(v) s, max(v) m FROM tr JOIN top USING (a) WHERE v > 0 GROUP BY 1`);
    const px = await llamaPrices(date, tokens.map(t => t.a));
    const eth = px['coingecko:ethereum']?.price;
    if (!(eth > 0)) throw new Error(`${date}: no ETH price`);
    let tokenUsd = 0, priced = 0;
    for (const { a, s, m } of tokens) {
        const p = px[`ethereum:${a}`];
        if (!p) continue;
        const k = p.price / 10 ** p.decimals;
        if (!counted({ symbol: p.symbol, decimals: p.decimals, confidence: p.confidence ?? 1, usd: s * k, maxUsd: m * k })) continue;
        tokenUsd += s * k; priced++;
    }
    // A failed price response must not be stored as a quiet day.
    if (priced < 200) throw new Error(`${date}: only ${priced} tokens priced`);
    return tokenUsd + (inner.eth + tx.eth) * eth;
}

const history = () => require(path.join(__dirname, 'l1-history-20261225.json'));

async function update(supabase, table, date, fields) {
    const { data, error } = await supabase.from(table).update(fields).eq('date', date).select('date');
    if (error) throw new Error(`${table} ${date}: ${error.message}`);
    return data.length;
}

// Fills total_volume_usd on rows fillL1 already wrote. A day the dataset lacks (2026-12-13 has no traces) is stepped over
// and tried again on every run.
async function fillL1Total(supabase, { now = Date.now(), maxMs = 8 * 60000, seed = history().l1Total } = {}) {
    const { data, error } = await supabase.from('historical_l1_total_volume').select('date, total_volume_usd')
        .gte('date', FIRST_FREE_DAY).lt('date', isoDay(now)).order('date', { ascending: true }).limit(1000);
    if (error) throw new Error(`historical_l1_total_volume: ${error.message}`);
    let last = data.filter(r => r.total_volume_usd > 0).at(-1)?.date || LAST_DUNE_DAY, saved = 0, query;
    const missing = [], deadline = Date.now() + maxMs;
    for (const { date } of data.filter(r => !(r.total_volume_usd > 0))) {
        if (Date.now() > deadline) return { saved, last, missing, error: `time box reached, continues from ${date}` };
        try {
            const usd = seed[date] || await totalDay(query ||= await openDuck(), date);
            saved += await update(supabase, 'historical_l1_total_volume', date, { total_volume_usd: usd });
        } catch (e) {
            if (!/No files found/.test(e.message)) return { saved, last, missing, error: e.message.slice(0, 160) };
            missing.push(date);
            continue;
        }
        if (date > last) last = date;
    }
    return { saved, last, missing, error: missing.length ? `not published: ${missing.join(', ')}` : null };
}

// One-time correction: replace Dune's blob fees and fill the days stored without a fee. Does nothing once all rows are ours.
async function fixBlobFees(supabase, { fees = history().blobFeeEth } = {}) {
    const { data, error } = await supabase.from('historical_blob_data').select('date, source, blob_fee_eth')
        .or('source.eq.dune,blob_fee_eth.is.null').order('date', { ascending: true }).limit(2000);
    if (error) throw new Error(`historical_blob_data: ${error.message}`);
    let saved = 0;
    const todo = data.filter(r => fees[r.date] !== undefined);
    for (let i = 0; i < todo.length; i += 20) {
        const n = await Promise.all(todo.slice(i, i + 20).map(r => update(supabase, 'historical_blob_data', r.date, { blob_fee_eth: fees[r.date], source: 'rpc' })));
        saved += n.reduce((s, x) => s + x, 0);
    }
    return { saved, left: data.length - todo.length };
}

module.exports = { FIRST_FREE_DAY, counted, totalDay, fillL1Total, fixBlobFees };

// Dry run (never writes): node scripts/free-l1-total.js 2026-11-08 2026-12-23
if (require.main === module) (async () => {
    const query = await openDuck();
    for (const date of process.argv.slice(2)) console.log(date, (await totalDay(query, date) / BN).toFixed(3));
})().catch(e => { console.error(e); process.exit(1); });
