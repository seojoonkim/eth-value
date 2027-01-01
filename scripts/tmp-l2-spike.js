// TEMPORARY (GitHub Actions only, never on main): what makes one day's L2 token volume large. Public data only, no secrets.
// Usage: node scripts/tmp-l2-spike.js out-folder chain date
const fs = require('fs');
const { openL2Duck, hourlyPrices, TOKENS } = require('./free-l2-total.js');
(async () => {
    const [out, chain, date] = process.argv.slice(2);
    const q = await openL2Duck(), px = await hourlyPrices(chain, date);
    const src = `read_parquet('s3://aws-public-blockchain/v1.1/sonarx/${chain}/transfers/date=${date}/*.parquet')`;
    const cols = (await q.all(`DESCRIBE SELECT * FROM ${src}`)).map(r => r.column_name);
    const pick = (re) => cols.find(c => re.test(c));
    const from = pick(/^(FROM|SOURCE|SENDER).*ADDRESS$/i), to = pick(/^(TO|DESTINATION|TARGET|RECEIVER).*ADDRESS$/i);
    const values = Object.entries(px).flatMap(([a, h]) => h.map((p, i) => `('${a}','${TOKENS[chain][a][0]}',${i},${p / 10 ** TOKENS[chain][a][1]}::DOUBLE)`));
    await q.all(`CREATE TEMP TABLE big AS WITH px(a, s, h, p) AS (VALUES ${values.join(',')}),
        tr AS (SELECT BLOCK_NUMBER::BIGINT b, LOG_INDEX::BIGINT i, TRANSACTION_HASH x, DATETIME t, lower(TOKEN_ADDRESS) a, hour(DATETIME) h, try_cast(SOURCE_VALUE AS DOUBLE) v, ${from} f, ${to} o FROM ${src})
        SELECT b, i, a, any_value(s) s, any_value(x) x, any_value(t) t, any_value(v * p) usd, any_value(f) f, any_value(o) o FROM tr JOIN px USING (a, h) WHERE v > 0 GROUP BY b, i, a`);
    const J = async (sql) => JSON.parse(JSON.stringify(await q.all(sql), (k, v) => (typeof v === 'bigint' ? Number(v) : v)));
    const r = { chain, date, cols };
    r.tokens = await J(`SELECT s, count(*) n, sum(usd) FILTER (WHERE usd < 1e9) / 1e9 counted, sum(usd) FILTER (WHERE usd >= 1e9) / 1e9 left_out, count(*) FILTER (WHERE usd >= 1e9) n_left_out FROM big GROUP BY 1 ORDER BY 3 DESC NULLS LAST`);
    r.sizes = await J(`SELECT CASE WHEN usd < 1e6 THEN '0-1M' WHEN usd < 1e7 THEN '1M-10M' WHEN usd < 1e8 THEN '10M-100M' WHEN usd < 1e9 THEN '100M-1B' ELSE '1B+ (left out)' END size, count(*) n, sum(usd) / 1e9 b FROM big GROUP BY 1 ORDER BY 1`);
    r.hours = await J(`SELECT hour(t) h, sum(usd) FILTER (WHERE usd < 1e9) / 1e9 b FROM big GROUP BY 1 ORDER BY 1`);
    r.txs = await J(`SELECT x, min(b) b, min(t)::VARCHAR t, count(*) n, sum(usd) FILTER (WHERE usd < 1e9) / 1e9 counted, max(usd) / 1e9 biggest, string_agg(DISTINCT s, ',') s FROM big GROUP BY 1 ORDER BY 5 DESC NULLS LAST LIMIT 25`);
    r.txTotal = await J(`SELECT count(*) txs, sum(c) b, count(*) FILTER (WHERE c > 1) over_1b, sum(c) FILTER (WHERE c > 1) over_1b_b, count(*) FILTER (WHERE c > 0.1) over_100m, sum(c) FILTER (WHERE c > 0.1) over_100m_b FROM (SELECT x, sum(usd) FILTER (WHERE usd < 1e9) / 1e9 c FROM big GROUP BY 1)`);
    r.pairs = await J(`SELECT s, f, o, count(*) n, count(DISTINCT x) txs, sum(usd) FILTER (WHERE usd < 1e9) / 1e9 b, avg(usd) / 1e6 avg_m FROM big GROUP BY 1, 2, 3 ORDER BY 6 DESC NULLS LAST LIMIT 20`);
    fs.mkdirSync(out, { recursive: true }); fs.writeFileSync(`${out}/spike-${chain}-${date}.json`, JSON.stringify(r, null, 1));
    console.log(JSON.stringify(r.tokens.slice(0, 4)), JSON.stringify(r.txTotal));
    process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
