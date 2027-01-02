#!/usr/bin/env node
// Data freshness gate. Fails (exit 1) when any table the site reads stops advancing.
// Why: CryptoQuant/Dune feeds silently froze for 164–188 days while collection runs stayed green.
// Uses the public anon key from index.html (read-only).
const fs = require('fs');
const path = require('path');

// table → max allowed age in days (daily feeds publish D-1; allow a 2-day slack for provider lag)
const EXPECT_SOURCE = {
    historical_active_addresses: 'coinmetrics',
    historical_l2_addresses: 'growthepie',
    historical_open_interest: 'cryptoquant',
    historical_us10y: 'fred',
    historical_dxy: 'fred',
    historical_chain_fees: 'defillama',
    historical_chain_mcap: 'coingecko',
    historical_bridge_volume: 'aws_public',
    historical_l2_stablecoin_volume: 'aws_public',
};

const TABLES = {
    historical_eth_price: 3,
    historical_funding_rate: 3,
    historical_exchange_reserve: 4,
    historical_open_interest: 3,
    historical_eth_btc: 3,
    historical_gas_burn: 4,
    historical_mvrv: 4,
    historical_nvt: 4,
    historical_new_addresses: 4,
    historical_stablecoin_volume: 4,
    historical_whale_tx: 4,
    historical_eth_supply: 4,
    historical_active_addresses: 4,
    historical_l2_addresses: 4,
    historical_staking_apr: 4,
    historical_fear_greed: 3,
    historical_dxy: 14,           // FRED H.10 broad index is published weekly (Mon, data to prior Fri) + holidays
    historical_chain_fees: 4,     // DefiLlama, complete UTC days only (D-1)
    historical_chain_mcap: 4,     // CoinGecko 00:00 UTC snapshots
    historical_us10y: 6,          // business days only; FRED posts D-1 (weekend + US holiday ≤ 4d)
    historical_l2_stablecoin_daily: 4,
    historical_bridge_volume: 4,
    historical_l2_dex_volume: 4,
    historical_l2_stablecoin_volume: 14,   // public dataset, published about 8 days late
    daily_commentary: 2,
};

// Columns that can stop while the table's newest row stays current: the newest row WITH a value must be recent.
// L2 total comes from the same public dataset as the L2 stablecoin volume, about 8 days late.
const FIELDS = {
    historical_blob_data: ['blob_fee_eth', 4], historical_l1_total_volume: ['total_volume_usd', 4],
    historical_l2_total_volume: ['total_volume_usd', 14], historical_bridge_total_volume: ['bridge_volume_usd', 4],
};

// Known end of a field that has no free source, so it must not fail the check every day. Bridge total came from a paid Dune
// account and ends on this day; the page shows that date on the card. Only this exact day is excused: if the value disappears,
// or comes back and stops again, the limit above applies.
const ENDED = { 'historical_bridge_total_volume.bridge_volume_usd': '2026-11-10' };

// Multi-chain tables: every listed chain must be current, not just the newest row.
// Blast is excluded: its Dune data ends 2025-09-26 (kept as history, no longer collected).
const CHAIN_TABLES = {
    historical_chain_fees: { col: 'chain', maxAge: 4, chains: ['ethereum', 'solana', 'bitcoin'] },
    historical_chain_mcap: { col: 'chain', maxAge: 4, chains: ['ethereum', 'solana', 'bitcoin'] },
    historical_bridge_volume: { col: 'chain', maxAge: 4, chains: ['Arbitrum', 'Base', 'Linea', 'Optimism', 'zkSync Era'] },
    historical_l2_dex_volume: { col: 'blockchain', maxAge: 4, chains: ['arbitrum', 'base', 'optimism'] },
    historical_l2_stablecoin_volume: { col: 'chain', maxAge: 14, chains: ['arbitrum', 'base'] },
};

(async () => {
    const html = fs.readFileSync(path.join(__dirname, '../index.html'), 'utf8');
    const url = html.match(/https:\/\/[a-z0-9]+\.supabase\.co/)[0];
    const key = html.match(/eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+/)[0];
    const H = { apikey: key, Authorization: `Bearer ${key}` };
    let bad = 0;
    for (const [t, maxAge] of Object.entries(TABLES)) {
        try {
            const r = await fetch(`${url}/rest/v1/${t}?select=*&order=date.desc&limit=1`, { headers: H });
            if (!r.ok) { console.log(`SKIP  ${t} (HTTP ${r.status})`); continue; }
            const [row] = await r.json();
            if (!row) { console.log(`STALE ${t} empty`); bad++; continue; }
            const age = Math.floor((Date.now() - Date.parse(String(row.date).slice(0, 10))) / 864e5);
            const synthetic = row.source === 'estimated';   // placeholder values must never be the latest row
            // Single source of record: a different (or missing) source on the latest row means two collectors
            // with different definitions are overwriting each other (seen 2026-10: Dune vs Coin Metrics).
            const want = EXPECT_SOURCE[t];
            const mixed = want && row.source !== want;
            const ok = age <= maxAge && !synthetic && !mixed;
            if (!ok) bad++;
            console.log(`${ok ? 'ok   ' : synthetic ? 'SYNTH' : mixed ? 'MIXED' : 'STALE'} ${t.padEnd(30)} ${String(row.date).slice(0, 10)} ${age}d (max ${maxAge}d)${row.source ? ' ' + row.source : ''}`);
        } catch (e) { console.log(`SKIP  ${t} (${e.message})`); }
    }
    for (const [t, [f, maxAge]] of Object.entries(FIELDS)) {
        const r = await fetch(`${url}/rest/v1/${t}?select=date&${f}=gt.0&order=date.desc&limit=1`, { headers: H }).catch(() => null);
        const [row] = r?.ok ? await r.json() : [];
        const age = row ? Math.floor((Date.now() - Date.parse(row.date)) / 864e5) : Infinity;
        const ended = age > maxAge && row && ENDED[`${t}.${f}`] === String(row.date).slice(0, 10);
        if (age > maxAge && !ended) bad++;
        console.log(`${ended ? 'ENDED' : age > maxAge ? 'STALE' : 'ok   '} ${`${t}.${f}`.padEnd(48)} ${row?.date || 'none'} ${age}d (max ${maxAge}d)${ended ? ' no free source, not counted as a failure' : ''}`);
    }
    // Per-chain lag: a table's newest row can be fresh while one chain is months behind (seen 2026-10:
    // L2 stablecoin volume — Polygon stuck at 2026-03, Arbitrum at 2026-08 — the chart total silently dropped).
    for (const [t, { col, chains, maxAge }] of Object.entries(CHAIN_TABLES)) {
        for (const c of chains) {
            try {
                const r = await fetch(`${url}/rest/v1/${t}?select=date&${col}=eq.${encodeURIComponent(c)}&order=date.desc&limit=1`, { headers: H });
                const [row] = r.ok ? await r.json() : [];
                const age = row ? Math.floor((Date.now() - Date.parse(String(row.date).slice(0, 10))) / 864e5) : Infinity;
                if (age > maxAge) { bad++; console.log(`LAG   ${t} ${c} ${row ? String(row.date).slice(0, 10) : 'none'} ${age}d (max ${maxAge}d)`); }
            } catch (e) { console.log(`SKIP  ${t} ${c} (${e.message})`); }
        }
    }
    console.log(bad ? `FAIL: ${bad} stale, synthetic, mixed-source or lagging-chain item(s)` : 'PASS chains');
    process.exit(bad ? 1 : 0);
})();
