// Renders quick-start.html into quick-start.gif. Needs Node, Playwright
// (NODE_PATH can point at an existing install), Chrome or Playwright's
// Chromium, and ImageMagick's magick on PATH. Run from anywhere:
//   node docs/demo/render.cjs
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { chromium } = require('playwright');

const FPS = 12;

async function main() {
  const dir = __dirname;
  const frames = fs.mkdtempSync(path.join(os.tmpdir(), 'spirit-quick-start-'));
  const browser = await chromium.launch(process.env.CHROME ? { executablePath: process.env.CHROME } : { channel: 'chrome' });
  try {
    const page = await browser.newPage({ viewport: { width: 1100, height: 620 }, deviceScaleFactor: 1 });
    let pageError;
    page.on('pageerror', e => { pageError = e; });
    await page.goto('file://' + path.join(dir, 'quick-start.html'));
    await page.evaluate(() => document.fonts.ready);
    // Chrome can tear the first screenshot after a page loads; discard it.
    await page.screenshot();
    const duration = await page.evaluate(() => window.duration);
    const count = Math.ceil(duration * FPS);
    const kept = [];
    let previous;
    for (let i = 0; i <= count; i++) {
      await page.evaluate(t => window.renderFrame(t), i / FPS);
      const png = await page.screenshot();
      // Merge an unchanged frame into the one before it, so long holds cost one frame.
      if (previous && png.equals(previous)) {
        kept[kept.length - 1].ticks += 1;
        continue;
      }
      const file = path.join(frames, String(i).padStart(5, '0') + '.png');
      fs.writeFileSync(file, png);
      kept.push({ file, ticks: 1 });
      previous = png;
    }
    if (pageError) throw pageError;
    const out = path.join(dir, 'quick-start.gif');
    // GIF delays are in hundredths of a second.
    const args = kept.flatMap(f => ['-delay', String(Math.round(f.ticks * 100 / FPS)), f.file]);
    execFileSync('magick', ['-loop', '0', ...args, '+dither', '-fuzz', '2%', '-layers', 'OptimizePlus', out]);
    console.log(`${out}: ${duration.toFixed(1)}s, ${kept.length} frames, ${fs.statSync(out).size} bytes`);
  } finally {
    await browser.close();
    fs.rmSync(frames, { recursive: true, force: true });
  }
}

main().catch(e => { console.error(e); process.exitCode = 1; });
