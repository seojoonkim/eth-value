// Free replacements for three Dune L2 feeds (see free-l1-sources.js for why). Checked against stored Dune rows:
//  - ETH bridged to L2: ETH received by one official L1 bridge contract per chain (AWS public Ethereum traces)
//  - L2 DEX volume: DefiLlama per chain. Two-week total is 91-106% of Dune; small chains differ by 30% or more
//  - L2 stablecoin transfers on Base and Arbitrum: AWS public SonarX transfers, within 0.04% of Dune
const { LAST_DUNE_DAY, openDuck, isoDay, DAY } = require('./free-l1-sources.js');

const FIRST_FREE_DAY = isoDay(Date.parse(LAST_DUNE_DAY) + DAY);
const ETH_S3 = 's3://aws-public-blockchain/v1.0/eth/';
const SONARX_S3 = 's3://aws-public-blockchain/v1.1/sonarx/';

// The contract whose incoming ETH equals the Dune value for that chain.
const BRIDGES = {
    Arbitrum: '0x4dbd4fc535ac27206064b68ffcf827b0a60bab3f',
    Base: '0x49048044d57e1c92a77f79988d21fa8faf74e97e',
    Linea: '0xd19d4b5d358258f05d7b411e21a1460d11b0876f',
    Optimism: '0x99c9fc46f92e8a1c0dec1b1747d010903e884be1',
    'zkSync Era': '0x32400084c286cf3e17e7b677ea9583e60a000324',
};

const DEX_CHAINS = { arbitrum: 'arbitrum', base: 'base', linea: 'linea', mantle: 'mantle', optimism: 'op%20mainnet', scroll: 'scroll', zksync: 'zksync%20era' };

const STABLES = {
    arbitrum: {
        '0xaf88d065e77c8cc2239327c5edb3a432268e5831': ['usdc', 6], '0xff970a61a04b1ca14834a43f5de4533ebddb5cc8': ['usdc', 6],
        '0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9': ['usdt', 6], '0xda10009cbd5d07dd0cecc66161fc93d7c9000da1': ['dai', 18],
    },
    base: {
        '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913': ['usdc', 6], '0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca': ['usdc', 6],
        '0xfde4c96c8593536e31f229ea8f37b2ada2699bb2': ['usdt', 6], '0x50c5725949a6f0c72e6c4a641f24049a917db0cb': ['dai', 18],
    },
};

async function bridgeDay(query, date) {
    const src = (t) => `read_parquet('${ETH_S3}${t}/date=${date}/*.parquet')`;
    const b = await query(`SELECT max(number) hi, epoch(max("timestamp")) last_ts FROM ${src('blocks')}`);
    if (b.last_ts < Date.parse(date) / 1000 + 86400 - 120) throw new Error(`${date}: blocks incomplete`);
    const cols = Object.values(BRIDGES).map((a, i) => `coalesce(sum(value) FILTER (WHERE to_address = '${a}'
        AND status = 1 AND value > 0 AND coalesce(call_type, 'call') = 'call'), 0) / 1e18 c${i}`);
    const r = await query(`SELECT max(block_number) hi, ${cols.join(', ')} FROM ${src('traces')}`);
    if (!(r.hi >= b.hi - 20)) throw new Error(`${date}: traces incomplete`);
    return Object.keys(BRIDGES).map((chain, i) => ({ date, chain, timestamp: Date.parse(date), bridge_volume_eth: r[`c${i}`], source: 'aws_public' }));
}

async function dexRows(from, today) {
    const out = [];
    for (const [blockchain, slug] of Object.entries(DEX_CHAINS)) {
        const res = await fetch(`https://api.llama.fi/overview/dexs/${slug}?excludeTotalDataChartBreakdown=true&dataType=dailyVolume`, { signal: AbortSignal.timeout(60000) });
        if (!res.ok) throw new Error(`defillama dexs ${blockchain} HTTP ${res.status}`);
        for (const [t, v] of (await res.json()).totalDataChart || []) {
            const date = isoDay(t * 1000);
            if (date >= from && date < today && v > 0) out.push({ date, blockchain, dex_volume_usd: v });
        }
    }
    // The page adds the chains up, so a day without the two large ones would look like a crash.
    const has = new Set(out.map(r => `${r.date} ${r.blockchain}`));
    return out.filter(r => has.has(`${r.date} base`) && has.has(`${r.date} arbitrum`));
}

// Every transfer is counted once by block, log number and token: 2026-12-01 was published twice and doubled the day.
// Several transfers in one transaction have log numbers of their own, so they all count.
async function stableDay(query, chain, date) {
    const src = `read_parquet('${SONARX_S3}${chain}/transfers/date=${date}/*.parquet')`;
    const names = {};
    for (const [a, [n, dec]] of Object.entries(STABLES[chain])) (names[n] ||= []).push([a, dec]);
    const amount = (list) => `sum(CASE ${list.map(([a, dec]) => `WHEN a = '${a}' THEN v / 1e${dec}`).join(' ')} ELSE 0 END)`;
    const r = await query(`WITH tr AS (SELECT BLOCK_NUMBER::BIGINT b, LOG_INDEX::BIGINT i, lower(TOKEN_ADDRESS) a, try_cast(SOURCE_VALUE AS DOUBLE) v, TRANSACTION_HASH tx FROM ${src}),
        once AS (SELECT b, i, a, any_value(v) v, any_value(tx) tx FROM tr WHERE a IN (${Object.keys(STABLES[chain]).map(a => `'${a}'`).join(',')}) AND v > 0 GROUP BY b, i, a)
        SELECT count(*) FILTER (WHERE b IS NULL OR i IS NULL) unplaced, count(DISTINCT tx) txs, ${Object.entries(names).map(([n, l]) => `${amount(l)} ${n}`).join(', ')} FROM once`);
    if (r.unplaced) throw new Error(`${chain} ${date}: transfers without a block or log number`);
    if (!(r.usdc > 0)) throw new Error(`${chain} ${date}: no USDC transfers`);
    const [usdc, usdt, dai] = [r.usdc, r.usdt || 0, r.dai || 0];
    return { date, timestamp: Date.parse(date), chain, total_volume: usdc + usdt + dai, usdc_volume: usdc, usdt_volume: usdt,
        dai_volume: dai, usde_volume: 0, tx_count: r.txs, source: 'aws_public' };
}

async function lastDay(supabase, table, key, value) {
    const { data, error } = await supabase.from(table).select('date').eq(key, value).order('date', { ascending: false }).limit(1);
    if (error) throw new Error(`${table}: ${error.message}`);
    return data?.[0]?.date ? String(data[0].date).slice(0, 10) : null;
}

const nextFree = (last) => (last && last >= FIRST_FREE_DAY ? isoDay(Date.parse(last) + DAY) : FIRST_FREE_DAY);

async function upsert(supabase, table, rows, onConflict) {
    const { error } = await supabase.from(table).upsert(rows, { onConflict });
    if (error) throw new Error(`${table}: ${error.message}`);
}

// Each fill resumes after the last stored free day, oldest day first, and returns { saved, last, error }.
async function fillDays(from, today, last, deadline, oneDay) {
    let saved = 0;
    for (let date = from; date < today; date = isoDay(Date.parse(date) + DAY)) {
        if (Date.now() > deadline) return { saved, last, error: `time box reached, continues from ${date}` };
        try { await oneDay(date); } catch (e) { return { saved, last, error: e.message.slice(0, 160) }; }
        last = date; saved++;
    }
    return { saved, last, error: null };
}

async function fillBridge(supabase, { now = Date.now(), maxMs = 10 * 60000 } = {}) {
    // Dune wrote partial rows on 2026-11-11/12, so only rows from our own source count as done.
    const { data, error: readError } = await supabase.from('historical_bridge_volume').select('date')
        .eq('source', 'aws_public').eq('chain', 'Base').order('date', { ascending: false }).limit(1000);
    if (readError) throw new Error(`historical_bridge_volume: ${readError.message}`);
    const done = new Set((data || []).map(r => String(r.date).slice(0, 10)));
    let last = [...done].sort().pop() || LAST_DUNE_DAY;
    const query = await openDuck();
    const deadline = Date.now() + maxMs;
    const missing = [];
    let saved = 0;
    // The dataset can lack a single day (2026-12-13 has no traces). Step over it, and try it again on every run.
    for (let date = FIRST_FREE_DAY; date < isoDay(now); date = isoDay(Date.parse(date) + DAY)) {
        if (done.has(date)) continue;
        if (Date.now() > deadline) return { saved, last, missing, error: `time box reached, continues from ${date}` };
        try {
            await upsert(supabase, 'historical_bridge_volume', await bridgeDay(query, date), 'date,chain');
        } catch (e) {
            if (!/No files found/.test(e.message)) return { saved, last, missing, error: e.message.slice(0, 160) };
            missing.push(date);
            continue;
        }
        if (date > last) last = date;
        saved++;
    }
    return { saved, last, missing, error: missing.length ? `not published: ${missing.join(', ')}` : null };
}

async function fillDex(supabase, { now = Date.now() } = {}) {
    // DefiLlama revises recent days, and one call returns the whole history: rewrite every free day each run.
    const rows = await dexRows(FIRST_FREE_DAY, isoDay(now));
    if (!rows.length) return { saved: 0, last: LAST_DUNE_DAY, error: 'defillama returned no complete day' };
    await upsert(supabase, 'historical_l2_dex_volume', rows, 'date,blockchain');
    return { saved: rows.length, last: rows.reduce((m, r) => (r.date > m ? r.date : m), ''), error: null };
}

async function fillStable(supabase, { now = Date.now(), maxMs = 10 * 60000 } = {}) {
    const last = await lastDay(supabase, 'historical_l2_stablecoin_volume', 'source', 'aws_public');
    const query = await openDuck();
    return fillDays(nextFree(last), isoDay(now), last || LAST_DUNE_DAY, Date.now() + maxMs, async (date) => {
        const rows = [await stableDay(query, 'arbitrum', date), await stableDay(query, 'base', date)];
        // The table has no (date, chain) unique key: replace the day, then insert both chains in one call.
        const { error: de } = await supabase.from('historical_l2_stablecoin_volume').delete().eq('date', date);
        if (de) throw new Error('delete ' + de.message);
        const { error: ie } = await supabase.from('historical_l2_stablecoin_volume').insert(rows);
        if (ie) throw new Error('insert ' + ie.message);
    });
}

// One-time correction of the two rows stored with every transfer counted twice. `stored` is the doubled total, the rest was
// counted again from the public files. A row is changed only while it still holds the doubled total, so a second run does nothing.
const DOUBLED = [
    { chain: 'arbitrum', stored: 3635207120.0335326, usdc_volume: 1430780790.97, usdt_volume: 384863253.00, dai_volume: 1959516.05 },
    { chain: 'base', stored: 77210627097.19052, usdc_volume: 38337134049.93, usdt_volume: 267964806.91, dai_volume: 214691.78 },
];
async function fixDoubledDay(supabase) {
    let saved = 0;
    for (const { chain, stored, ...volumes } of DOUBLED) {
        const total_volume = +(volumes.usdc_volume + volumes.usdt_volume + volumes.dai_volume).toFixed(2);
        const { data, error } = await supabase.from('historical_l2_stablecoin_volume').update({ ...volumes, total_volume })
            .eq('date', '2026-12-01').eq('chain', chain).eq('source', 'aws_public').eq('total_volume', stored).select('chain');
        if (error) throw new Error(`historical_l2_stablecoin_volume 2026-12-01 ${chain}: ${error.message}`);
        saved += data.length;
    }
    return saved;
}

module.exports = { FIRST_FREE_DAY, BRIDGES, DEX_CHAINS, STABLES, DOUBLED, bridgeDay, dexRows, stableDay, fillBridge, fillDex, fillStable, fixDoubledDay };

// Dry run (never writes): node scripts/free-l2-sources.js 2026-11-08 2026-11-09
if (require.main === module) (async () => {
    const query = await openDuck();
    for (const date of process.argv.slice(2)) {
        const next = isoDay(Date.parse(date) + DAY);
        console.log(JSON.stringify({ bridge: await bridgeDay(query, date), dex: await dexRows(date, next),
            stable: [await stableDay(query, 'arbitrum', date), await stableDay(query, 'base', date)] }, null, 1));
    }
})().catch(e => { console.error(e); process.exit(1); });
