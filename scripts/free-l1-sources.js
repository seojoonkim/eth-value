// Free replacements for the Dune L1 queries (Dune team went view-only, API returns 402/403 since 2026-11).
// Definitions were matched against stored Dune rows before switching:
//  - price: Coinbase daily candles; ETH/BTC and USD conversion: mean of Coinbase hourly closes
//  - burn, gas, whales, new addresses, stablecoins, ETH transfers: AWS public Ethereum dataset
//  - blob count and fee: eth_feeHistory on public RPCs. Dune's blob_fee_eth was 90-400x too high, so the whole
//    history since 2024-03-13 was recalculated with the same formula (matches blobGasPrice in receipts)
// Only all-token L2 volume and all-asset bridge volume still come from Dune.
// ETH bridges, L2 DEX and L2 stablecoins are in free-l2-sources.js.

const DAY = 864e5;
const S3 = 's3://aws-public-blockchain/v1.0/eth/';
const ETH_SUPPLY = 120400000;            // same constant as collect_nvt, keeps the NVT series continuous
const BLOB_GAS = 131072;
const RPCS = ['https://eth.drpc.org', 'https://rpc.mevblocker.io', 'https://1rpc.io/eth'];
const USDC = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48';
const USDT = '0xdac17f958d2ee523a2206206994597c13d831ec7';
const DAI = '0x6b175474e89094c44da98b954eedeac495271d0f';
const USDE = '0x4c9edd5852cd905f086c759e8383e09bff1e68b3';

const isoDay = (ms) => new Date(ms).toISOString().slice(0, 10);
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const mean = (a) => a.reduce((s, x) => s + x, 0) / a.length;

async function getJSON(url, options = {}) {
    let last;
    for (let i = 0; i < 4; i++) {
        try {
            const res = await fetch(url, {
                ...options,
                headers: { 'User-Agent': 'Mozilla/5.0 ETHval', ...(options.headers || {}) },
                signal: AbortSignal.timeout(30000),
            });
            if (!res.ok) throw new Error(`HTTP ${res.status} ${url.split('?')[0]}`);
            return await res.json();
        } catch (e) { last = e; await sleep(1000 * (i + 1)); }
    }
    throw last;
}

async function candles(pair, granularity, from, to) {
    const out = [];
    const step = granularity * 1000 * 290;   // Coinbase returns at most 300 candles
    for (let a = Date.parse(from); a < Date.parse(to); a += step) {
        const b = Math.min(a + step, Date.parse(to)) - granularity * 1000;
        out.push(...await getJSON(`https://api.exchange.coinbase.com/products/${pair}/candles?granularity=${granularity}&start=${new Date(a).toISOString()}&end=${new Date(b).toISOString()}`));
        await sleep(150);
    }
    return out;                              // [time, low, high, open, close, volume]
}

// Complete UTC days in [from, to).
async function prices(from, to) {
    return (await candles('ETH-USD', 86400, from, to))
        .map(([t, low, high, open, close]) => ({ date: isoDay(t * 1000), timestamp: t * 1000, open, high, low, close }))
        .filter(r => r.date >= from && r.date < to && r.close > 0)
        .sort((a, b) => a.date.localeCompare(b.date));
}

async function hourlyMeans(pair, from, to) {
    const byDay = new Map();
    for (const c of await candles(pair, 3600, from, to)) {
        const d = isoDay(c[0] * 1000);
        if (!byDay.has(d)) byDay.set(d, []);
        byDay.get(d).push(c[4]);
    }
    return new Map([...byDay].filter(([, v]) => v.length >= 23).map(([d, v]) => [d, mean(v)]));
}

async function rpc(method, params) {
    let last;
    for (let i = 0; i < 4; i++) {
        for (const url of RPCS) {
            try {
                const res = await fetch(url, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', 'User-Agent': 'Mozilla/5.0 ETHval' },
                    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
                    signal: AbortSignal.timeout(30000),
                });
                const j = await res.json();
                if (j.result) return j.result;
                last = new Error(`${method}: ${JSON.stringify(j.error || j).slice(0, 120)}`);
            } catch (e) { last = e; }
        }
        await sleep(1500 * (i + 1));
    }
    throw last;
}

// Blob count and fee of a block range. Fee = blob gas used x blob base fee of each block (equals blobGasPrice in receipts).
async function blobDay(lo, hi) {
    let count = 0, feeWei = 0;
    for (let end = hi; end >= lo;) {
        const n = Math.min(1024, end - lo + 1);
        const f = await rpc('eth_feeHistory', ['0x' + n.toString(16), '0x' + end.toString(16), []]);
        const ratios = f.blobGasUsedRatio || [], fees = f.baseFeePerBlobGas || [];
        const first = parseInt(f.oldestBlock, 16);
        if (first !== end - n + 1 || ratios.length !== n || fees.length < n) throw new Error(`feeHistory returned ${ratios.length}/${n} blocks`);
        // The per-block limit changes with network upgrades, so read it from real blocks at both ends of the range.
        const limitAt = async (i) => {
            const b = await rpc('eth_getBlockByNumber', ['0x' + (first + i).toString(16), false]);
            return Math.round(parseInt(b.blobGasUsed, 16) / BLOB_GAS / ratios[i]);
        };
        const used = ratios.map((r, i) => (r > 0 ? i : -1)).filter(i => i >= 0);
        if (used.length) {
            const limit = await limitAt(used[0]);
            const endLimit = await limitAt(used.at(-1));
            let cut = n;                     // first block with the new limit
            if (limit !== endLimit) {
                let a = 0, z = used.length - 1;
                while (z - a > 1) { const m = (a + z) >> 1; if (await limitAt(used[m]) === limit) a = m; else z = m; }
                cut = used[z];
            }
            for (const i of used) {
                const blobs = Math.round(ratios[i] * (i < cut ? limit : endLimit));
                count += blobs;
                feeWei += blobs * BLOB_GAS * parseInt(fees[i], 16);
            }
        }
        end -= n;
    }
    return { count, feeEth: feeWei / 1e18 };
}

// A remote read can hang without an error (2026-12-24: one query held the collector for 40 minutes), so each query
// has a time limit. After a timeout the old connection may still be stuck: retry once on a new one.
async function openDuck({ limitMs = 4 * 60000, settings = '' } = {}) {
    const { DuckDBInstance } = require('@duckdb/node-api');
    const connect = async () => {
        const con = await (await DuckDBInstance.create(':memory:')).connect();
        await con.run(`INSTALL httpfs; LOAD httpfs; SET s3_region='us-east-2'; ${settings}`);
        return con;
    };
    let con = await connect();
    const attempt = async (sql) => {
        let timer;
        const limit = new Promise((_, reject) => {
            timer = setTimeout(() => {
                con.interrupt();
                reject(Object.assign(new Error(`query time limit ${Math.round(limitMs / 1000)}s`), { timedOut: true }));
            }, limitMs);
        });
        const read = con.runAndReadAll(sql);
        read.catch(() => {});   // the interrupted read rejects later, after the race is over
        try { return await Promise.race([read, limit]); } finally { clearTimeout(timer); }
    };
    const rows = async (sql) => {
        let res;
        try { res = await attempt(sql); } catch (e) {
            if (!e.timedOut) throw e;
            con = await connect();
            res = await attempt(sql);
        }
        return res.getRowObjects();
    };
    const query = async (sql) => {
        const [row] = await rows(sql);
        return Object.fromEntries(Object.entries(row).map(([k, v]) => [k, v === null ? null : Number(v)]));
    };
    query.all = rows;   // every row, values as returned
    return query;
}

// One complete UTC day of L1 activity. Throws when the dataset has not finished publishing that day.
async function l1Day(query, date) {
    const src = (t) => `read_parquet('${S3}${t}/date=${date}/*.parquet')`;
    const b = await query(`SELECT min(number) lo, max(number) hi, count(*) n, sum(transaction_count) txs,
        epoch(max("timestamp")) last_ts, sum(base_fee_per_gas::DOUBLE * gas_used) / 1e18 burnt,
        avg(gas_used::DOUBLE / gas_limit) * 100 util FROM ${src('blocks')}`);
    if (b.n !== b.hi - b.lo + 1 || b.last_ts < Date.parse(date) / 1000 + 86400 - 120) throw new Error(`${date}: blocks incomplete`);
    const t = await query(`SELECT count(*) n, avg(receipt_effective_gas_price::DOUBLE) / 1e9 gwei,
        sum(value) FILTER (WHERE receipt_status = 1) / 1e18 eth,
        count(*) FILTER (WHERE nonce = 0) new_addr,
        count(*) FILTER (WHERE value >= 1e21 AND receipt_status = 1) whales,
        sum(value) FILTER (WHERE value >= 1e21 AND receipt_status = 1) / 1e18 whale_eth FROM ${src('transactions')}`);
    if (t.n !== b.txs) throw new Error(`${date}: transactions incomplete (${t.n}/${b.txs})`);
    const s = await query(`SELECT sum(CASE WHEN token_address IN ('${USDC}','${USDT}') THEN value / 1e6 ELSE value / 1e18 END) vol,
        max(block_number) hi FROM ${src('token_transfers')} WHERE token_address IN ('${USDC}','${USDT}','${DAI}','${USDE}')`);
    if (!(s.hi >= b.hi - 20)) throw new Error(`${date}: token transfers incomplete`);
    return { date, lo: b.lo, hi: b.hi, txs: b.txs, burnt: b.burnt, util: b.util, gwei: t.gwei, eth: t.eth,
        newAddresses: t.new_addr, whales: t.whales, whaleEth: t.whale_eth, stableVolume: s.vol };
}

// Table rows for one day. `avgPrice` = hourly mean, `close` = daily close.
function rowsFor(d, { avgPrice, close, blobs }) {
    const ethUsd = d.eth * avgPrice;
    const mcap = close * ETH_SUPPLY;
    const rows = {
        historical_gas_burn: { date: d.date, eth_burnt: d.burnt, avg_gas_price_gwei: d.gwei, transaction_count: d.txs,
            gas_utilization: +d.util.toFixed(2), fees_usd: d.burnt * avgPrice },
        historical_whale_tx: { date: d.date, whale_tx_count: d.whales, whale_volume_eth: +d.whaleEth.toFixed(4), source: 'aws_public' },
        historical_new_addresses: { date: d.date, new_addresses: d.newAddresses, source: 'aws_public' },
        historical_stablecoin_volume: { date: d.date, daily_volume: +d.stableVolume.toFixed(2), source: 'aws_public' },
        // total_volume_usd is filled by free-l1-total.js; leaving it out here keeps a stored value.
        historical_l1_total_volume: { date: d.date, eth_volume_usd: ethUsd },
        historical_nvt: { date: d.date, timestamp: Date.parse(d.date), nvt_ratio: +(mcap / ethUsd).toFixed(2),
            market_cap: +mcap.toFixed(2), tx_volume_usd: +ethUsd.toFixed(2), source: 'aws_public' },
    };
    if (blobs.count > 0) rows.historical_blob_data = { date: d.date, blob_count: blobs.count, blob_gas_used: blobs.count * BLOB_GAS, blob_fee_eth: blobs.feeEth, source: 'rpc' };
    return rows;
}

// Dune's last complete day. Later rows were written mid-day or are missing, so the free feed starts right after it.
const LAST_DUNE_DAY = '2026-11-10';
// Realized price = volume-weighted average ETH price (same proxy as the old Dune query). Cumulative volume was
// solved from stored rows; replaying 43-190 past days from it stays within 0.05% of the Dune values.
const REALIZED_BASE_ETH = 6.2e9;
const REALIZED_ETH_PER_DAY = 1.3e6;

async function lastFreeDay(supabase) {
    const { data, error } = await supabase.from('historical_whale_tx').select('date')
        .eq('source', 'aws_public').order('date', { ascending: false }).limit(1);
    if (error) throw new Error(error.message);
    return data?.[0]?.date || LAST_DUNE_DAY;
}

// Fill every missing complete day in order, oldest first. historical_whale_tx is written last and marks a day as done,
// so an interrupted run resumes at the same day and a second run on the same day has nothing to query.
async function fillL1(supabase, { now = Date.now(), maxMs = 20 * 60000, log = console.log } = {}) {
    const t0 = Date.now(), today = isoDay(now);
    let last = await lastFreeDay(supabase), saved = 0;
    const from = isoDay(Date.parse(last) + DAY);
    if (from >= today) return { saved, last, error: null };
    const { data: prev, error: pe } = await supabase.from('historical_mvrv').select('date, realized_price').eq('date', last).limit(1);
    if (pe || !prev?.[0]) return { saved, last, error: `no realized price for ${last}` };
    let realized = parseFloat(prev[0].realized_price);
    try {
        const hourly = await hourlyMeans('ETH-USD', from, today);
        const closes = new Map((await prices(from, today)).map(r => [r.date, r.close]));
        const query = await openDuck();
        for (let date = from; date < today; date = isoDay(Date.parse(date) + DAY)) {
            if (Date.now() - t0 > maxMs) return { saved, last, error: `time box reached, continues from ${date}` };
            const avgPrice = hourly.get(date), close = closes.get(date);
            if (!(avgPrice > 0 && close > 0)) throw new Error(`${date}: no price`);
            const d = await l1Day(query, date);
            const rows = rowsFor(d, { avgPrice, close, blobs: await blobDay(d.lo, d.hi) });
            const cumulative = REALIZED_BASE_ETH + REALIZED_ETH_PER_DAY * (Date.parse(date) - Date.parse(LAST_DUNE_DAY)) / DAY;
            realized += (avgPrice - realized) * d.eth / (cumulative + d.eth);
            const ratio = avgPrice / realized;
            rows.historical_mvrv = { date, spot_price: +avgPrice.toFixed(2), realized_price: +realized.toFixed(4),
                mvrv_ratio: +ratio.toFixed(4), mvrv_pct: +((ratio - 1) * 100).toFixed(2), source: 'aws_public' };
            const { historical_whale_tx: marker, ...rest } = rows;
            for (const [table, row] of [...Object.entries(rest), ['historical_whale_tx', marker]]) {
                const { error } = await supabase.from(table).upsert([row], { onConflict: 'date' });
                if (error) throw new Error(`${table} ${date}: ${error.message}`);
            }
            last = date; saved++;
            log(`  ✓ L1 ${date}: burn ${d.burnt.toFixed(1)} ETH, whales ${d.whales}, blobs ${rows.historical_blob_data?.blob_count}, MVRV ${ratio.toFixed(3)}`);
        }
        return { saved, last, error: null };
    } catch (e) {
        return { saved, last, error: e.message };
    }
}

module.exports = { fillL1, LAST_DUNE_DAY, prices, hourlyMeans, blobDay, openDuck, l1Day, rowsFor, isoDay, DAY };

// Dry run (never writes): node scripts/free-l1-sources.js 2026-11-08 2026-12-23
if (require.main === module) (async () => {
    const query = await openDuck();
    for (const date of process.argv.slice(2)) {
        const next = isoDay(Date.parse(date) + DAY);
        const [p, eth, btc, d] = await Promise.all([prices(date, next), hourlyMeans('ETH-USD', date, next), hourlyMeans('BTC-USD', date, next), l1Day(query, date)]);
        const rows = rowsFor(d, { avgPrice: eth.get(date), close: p[0].close, blobs: await blobDay(d.lo, d.hi) });
        console.log(JSON.stringify({ historical_eth_price: p[0], historical_eth_btc: { date, ratio: eth.get(date) / btc.get(date) }, ...rows }, null, 1));
    }
})().catch(e => { console.error(e); process.exit(1); });
