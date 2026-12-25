#!/usr/bin/env node
// Starts the installed Google Chrome on macOS for shell/scripts/playwright, with every window opened in the background.
//
// Chrome makes itself the active app with each window it opens, which takes the keyboard from the person at work,
// unless the window is asked for with `background`. Playwright does not do that, so it starts this file as its browser.
// This passes everything on to Chrome and back, and adds `background` to each request for a window. macOS puts such a
// window behind those of the other apps. A window that a page opens by itself is not asked for this way, and comes to
// the front.
import { spawn } from 'node:child_process';
import { Socket } from 'node:net';

const CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';

// Playwright talks to its browser over file descriptors 3 and 4, in JSON messages that each end with a zero byte. They
// are opened as sockets, because a pending file read would keep this process from exiting.
const chrome = spawn(CHROME, process.argv.slice(2), { stdio: ['inherit', 'inherit', 'inherit', 'pipe', 'pipe'] });
const [, , , toChrome, fromChrome] = chrome.stdio;
const requests = new Socket({ fd: 3, readable: true, writable: false });
const replies = new Socket({ fd: 4, readable: false, writable: true });
fromChrome.pipe(replies);

let pending = Buffer.alloc(0);
requests.on('data', (chunk) => {
  pending = Buffer.concat([pending, chunk]);
  for (let end = pending.indexOf(0); end !== -1; end = pending.indexOf(0)) {
    let message = pending.subarray(0, end).toString();
    pending = pending.subarray(end + 1);
    // The name can also be part of a script sent to a page, so the method decides.
    if (message.includes('"Target.createTarget"')) {
      const request = JSON.parse(message);
      if (request.method === 'Target.createTarget') {
        request.params = { ...request.params, background: true };
        message = JSON.stringify(request);
      }
    }
    toChrome.write(`${message}\0`);
  }
});
// Playwright closes these when the session ends, however it does. Chrome is asked to quit then, since it does not
// always do that by itself.
for (const stream of [requests, replies]) {
  stream.on('error', () => {}); // `close` follows.
  stream.on('close', () => chrome.kill('SIGTERM'));
}

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.on(signal, () => chrome.kill(signal));
chrome.on('error', (error) => {
  process.stderr.write(`could not start ${CHROME}: ${error.message}\n`);
  process.exit(1);
});
chrome.on('exit', (code, signal) => process.exit(code ?? (signal ? 1 : 0)));
