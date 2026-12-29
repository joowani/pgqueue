import { createRequire } from 'node:module';
import process from 'node:process';
import { pathToFileURL } from 'node:url';

const { chromium } = createRequire(new URL('./package.json', import.meta.url))('playwright');
const [script, ...args] = process.argv.slice(2);

const [width, height] = (process.env.PLAYWRIGHT_SIZE ?? '1440x900').split('x').map(Number);
const origin = process.env.PLAYWRIGHT_ORIGIN ?? 'http://localhost:8080';

const extra = (process.env.PLAYWRIGHT_ARGS ?? '').split(' ').filter((arg) => arg !== '');
const launchArgs = [`--window-size=${width},${height}`, ...extra];
const browser = await chromium.launch({ channel: 'chrome', headless: false, args: launchArgs });
try {
  const context = await browser.newContext({ viewport: { width, height } });
  const page = await context.newPage();
  page.on('pageerror', (error) => console.error(`page error: ${error.message}`));
  await page.goto(origin);
  const { default: run } = await import(pathToFileURL(script).href);
  await run({ page, context, browser, origin, args });
} finally {
  await browser.close();
}
