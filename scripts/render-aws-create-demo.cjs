#!/usr/bin/env node
// Draw the frames vhs recorded of `schemabot aws create` inside
// assets/src/aws-create-demo.html, so the animation has the page, window and
// colors every CLI GIF shares, and write assets/aws-create-demo.gif. The
// recorded frame that matches a screenshot the tape took becomes
// assets/aws-create-steps.png, drawn the same way. The screenshot itself is
// not used: vhs draws it at another size, with a cursor the CLI hides.
// scripts/render-aws-create-demo.sh records the frames and runs this.
// Requires Playwright and ImageMagick; uses Chrome when installed, otherwise
// Playwright Chromium. NODE_PATH can point to an existing Playwright install.
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { pathToFileURL } = require('node:url');
const { chromium } = require('playwright');

// The rate the tape records at: its Set Framerate.
const fps = 20;

async function main() {
  const root = path.resolve(__dirname, '..');
  const dir = process.argv[2];
  if (!dir) throw new Error('usage: render-aws-create-demo.cjs <vhs frames directory> [vhs screenshot]');
  const still = process.argv[3];
  const texts = fs.readdirSync(dir).filter(f => /^frame-text-\d+\.png$/.test(f)).sort();
  if (texts.length === 0) throw new Error('no vhs frames in ' + dir);

  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'aws-create-demo-'));
  const chrome = process.env.CHROME || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
  // The page compares frames on a canvas, which Chrome allows for local
  // files only with this flag.
  const browser = await chromium.launch({
    headless: true,
    args: ['--allow-file-access-from-files'],
    ...(fs.existsSync(chrome) ? { executablePath: chrome } : {}),
  });
  try {
    const page = await browser.newPage({ viewport: { width: 1100, height: 800 }, deviceScaleFactor: 1 });
    await page.goto(pathToFileURL(path.join(root, 'assets/src/aws-create-demo.html')).href);
    if (still) await page.evaluate(s => window.setReference(s), pathToFileURL(path.resolve(still)).href);
    let closest = { distance: Infinity };
    const delay = 100 / fps;
    const frames = [];
    let previous;
    for (let i = 0; i < texts.length; i++) {
      const text = pathToFileURL(path.join(dir, texts[i])).href;
      const cursor = pathToFileURL(path.join(dir, texts[i].replace('frame-text-', 'frame-cursor-'))).href;
      // The line moves in half-second steps, so a frame whose terminal has
      // not changed matches the one before it and adds nothing to the GIF.
      const fraction = Math.floor(i / (fps / 2)) * (fps / 2) / (texts.length - 1);
      const { height, distance } = await page.evaluate(([t, c, f]) => window.showFrame(t, c, f), [text, cursor, Math.min(fraction, 1)]);
      if (i === 0) await page.setViewportSize({ width: 1100, height });
      if (distance !== null && distance < closest.distance) closest = { distance, text, cursor };
      const png = await page.screenshot();
      if (previous && png.equals(previous)) {
        frames.at(-1).delay += delay;
      } else {
        const file = path.join(tmp, String(i).padStart(5, '0') + '.png');
        fs.writeFileSync(file, png);
        frames.push({ file, delay });
        previous = png;
      }
    }
    // Hold the last screen so the result can be read before the loop starts
    // again.
    frames.at(-1).delay += 300;

    // One shared palette keeps the terminal colors stable through the loop.
    const palette = path.join(tmp, 'palette.png');
    execFileSync('magick', [
      ...frames.filter((_, i) => i % 8 === 0).map(f => f.file),
      '-append', '-colors', '256', '-unique-colors', palette,
    ]);
    const output = path.join(root, 'assets/aws-create-demo.gif');
    execFileSync('magick', [
      '-loop', '0',
      ...frames.flatMap(f => ['-delay', String(Math.round(f.delay)), f.file]),
      '+dither', '-remap', palette, '-fuzz', '2%', '-layers', 'OptimizePlus', output,
    ]);
    console.log(output, fs.statSync(output).size + ' bytes', 'frames:', tmp);

    if (still) {
      await page.evaluate(([t, c]) => window.showFrame(t, c, 0), [closest.text, closest.cursor]);
      const file = path.join(root, 'assets/aws-create-steps.png');
      fs.writeFileSync(file, await page.screenshot());
      console.log(file, fs.statSync(file).size + ' bytes');
    }
  } finally {
    await browser.close();
  }
}

main().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
