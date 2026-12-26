// Composite chart: days whose L1 total volume is >4x the 7-day neighbours must be labelled
// "data under review" (note under the chart + tooltip line), with model values unchanged.
// usage: node .qa/data_review_check.cjs <url> [outdir]   (prints DATA REVIEW ALL PASS)
const { chromium } = require('playwright');
const fs = require('fs'), path = require('path'), os = require('os');
(async () => {
  const url = process.argv[2] || 'http://127.0.0.1:8765/', out = process.argv[3] || '/tmp/ethval-data-review';
  fs.mkdirSync(out, { recursive: true });
  const cache = path.join(os.homedir(), 'Library/Caches/ms-playwright');
  const exe = fs.readdirSync(cache).filter(d => /^chromium-\d+$/.test(d)).sort().reverse().map(d => path.join(cache, d, 'chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing')).find(p => fs.existsSync(p));
  const b = await chromium.launch({ executablePath: exe });
  let bad = 0;
  for (const [w, lang] of [[1280, 'ko'], [390, 'en']]) {
    const ctx = await b.newContext({ viewport: { width: w, height: 900 }, isMobile: w < 500, deviceScaleFactor: 2 });
    const p = await ctx.newPage();
    const errs = []; p.on('pageerror', e => errs.push(e.message));
    await p.addInitScript(l => { try { localStorage.setItem('ethval-lang', l); localStorage.setItem('lang', l); } catch (e) {} }, lang);
    await p.goto(url, { waitUntil: 'domcontentloaded' });
    await p.waitForFunction(() => typeof state !== 'undefined' && (state.l1TotalVolumeHistory || []).length > 200 && typeof historicalMainChart !== 'undefined' && historicalMainChart, null, { timeout: 90000 }).catch(() => {});
    await p.waitForTimeout(3000);
    await p.locator('#historical-tab-1y').click({ force: true }).catch(() => {});
    await p.waitForTimeout(2000);
    const r = await p.evaluate(() => {
      const days = [...dataReviewDays()].sort();
      const note = document.getElementById('data-review-note');
      const dates = (historicalMainChart._chartDates || []).map(d => new Date(d).toISOString().slice(0, 10));
      return { days, inRange: days.filter(d => dates.includes(d)), note: note ? note.textContent : null, visible: !!note && note.offsetHeight > 0 };
    });
    const must = ['2026-09-06', '2026-10-06'];
    const ok = must.every(d => r.days.includes(d)) && r.inRange.length > 0 && r.visible && r.inRange.every(d => r.note.includes(d)) && r.days.length < 12;
    console.log(`${w} ${lang}: days=${r.days.join(',')} inRange=${r.inRange.length} note="${r.note}" ${ok ? 'PASS' : 'FAIL'}`);
    if (!ok) bad++;
    if (errs.length) { console.log(`${w} pageerror: ${errs.slice(0, 3).join(' | ')}`); }
    await p.locator('#historical-main-chart').scrollIntoViewIfNeeded();
    await p.screenshot({ path: path.join(out, `review_${w}.png`), fullPage: false });
    await ctx.close();
  }
  await b.close();
  console.log(bad ? `DATA REVIEW FAIL ${bad}` : 'DATA REVIEW ALL PASS');
  process.exit(bad ? 1 : 0);
})();
