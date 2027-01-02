#!/usr/bin/env node
// 기준일 검사: 2026-11-10에 멈춘 브리지 전체 전송액만 실패에서 빠지고, 다른 항목이 멈추면 여전히 실패한다.
// 실제 freshness-check.js를 가짜 응답으로 돌린다(네트워크 없음). usage: node scripts/test-freshness-check.js [검사할 파일]
const fs = require('fs'), path = require('path'), assert = require('assert');

// 검사 대상보다 먼저 불려 fetch를 바꾼다. 기본은 모든 항목이 어제까지 있음. FAKE = { "표", "표.칸", "표:체인" : 날짜 또는 null }
if (process.env.FRESHNESS_FAKE) {
    const { dates, sources } = JSON.parse(process.env.FRESHNESS_FAKE);
    globalThis.fetch = async (url) => {
        const u = new URL(url), table = u.pathname.split('/').pop(), q = [...u.searchParams];
        const field = q.find(([, v]) => v === 'gt.0')?.[0], chain = q.find(([, v]) => v.startsWith('eq.'))?.[1].slice(3);
        const id = field ? `${table}.${field}` : chain ? `${table}:${chain}` : table;
        const date = id in dates ? dates[id] : new Date(Date.now() - 864e5).toISOString().slice(0, 10);
        return { ok: true, status: 200, json: async () => (date ? [{ date, source: sources[table] }] : []) };
    };
    return;
}

const target = path.resolve(process.argv[2] || path.join(__dirname, 'freshness-check.js')), source = fs.readFileSync(target, 'utf8');
const table = (name) => new Function(`return ${source.match(new RegExp(`const ${name} = (\\{[\\s\\S]*?\\n\\});`))[1]}`)();
const sources = table('EXPECT_SOURCE');
const BRIDGE = 'historical_bridge_total_volume.bridge_volume_usd', STOPPED = '2026-11-10';
function run(dates) {
    const r = require('child_process').spawnSync(process.execPath, ['-r', __filename, target], { encoding: 'utf8', env: { ...process.env, FRESHNESS_FAKE: JSON.stringify({ dates, sources }) } });
    return { code: r.status, out: r.stdout + r.stderr, line: (id) => r.stdout.split('\n').find(l => l.includes(id)) || '' };
}
const ago = (n) => new Date(Date.now() - n * 864e5).toISOString().slice(0, 10);

const tests = {
    '브리지 전체만 2026-11-10에 멈춰 있으면 통과하고, 로그에 멈춘 날짜가 보인다': () => {
        const r = run({ [BRIDGE]: STOPPED });
        assert.strictEqual(r.code, 0, r.out);
        assert(r.line(BRIDGE).includes(STOPPED) && !r.line(BRIDGE).startsWith('ok'), r.line(BRIDGE));
    },
    '다른 항목은 하나만 멈춰도 여전히 실패한다': () => {
        const others = [...Object.keys(table('TABLES')), ...Object.entries(table('FIELDS')).map(([t, [f]]) => `${t}.${f}`).filter(id => id !== BRIDGE),
            ...Object.entries(table('CHAIN_TABLES')).flatMap(([t, { chains }]) => chains.map(c => `${t}:${c}`))];
        assert(others.length > 40, `항목 ${others.length}개`);
        const passed = others.filter(id => run({ [BRIDGE]: STOPPED, [id]: ago(60) }).code !== 1);
        assert.deepStrictEqual(passed, [], '멈췄는데 통과한 항목');
    },
    '기준 일수는 그대로다': () => {
        const limits = { ...table('TABLES'), ...Object.fromEntries(Object.entries(table('FIELDS')).map(([t, [f, n]]) => [`${t}.${f}`, n])) };
        for (const [id, max] of Object.entries(limits)) if (id !== BRIDGE) {
            assert.strictEqual(run({ [BRIDGE]: STOPPED, [id]: ago(max) }).code, 0, `${id} ${max}일`);
            assert.strictEqual(run({ [BRIDGE]: STOPPED, [id]: ago(max + 1) }).code, 1, `${id} ${max + 1}일`);
        }
    },
    '브리지 전체도 값이 사라지거나, 다시 들어온 뒤 또 멈추면 실패한다': () => {
        for (const date of [null, '2026-11-09', ago(20)]) assert.strictEqual(run({ [BRIDGE]: date }).code, 1, String(date));
        assert.strictEqual(run({}).code, 0, '다시 들어오면 통과');
    },
};

let failed = 0;
for (const [name, fn] of Object.entries(tests)) {
    try { fn(); console.log(`PASS ${name}`); }
    catch (e) { failed++; console.log(`FAIL ${name}\n     ${e.message.split('\n').slice(0, 60).join('\n     ')}`); }
}
console.log(`${Object.keys(tests).length - failed}/${Object.keys(tests).length} passed`);
process.exit(failed ? 1 : 0);
