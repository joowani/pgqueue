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
// are opened as sockets, because a pending file read would keep this process from exiting. Playwright already launches
// this wrapper in its own process group (`detached: true`) and kills `-wrapper.pid` on teardown, so Chrome stays in
// this process group instead of detaching into a separate one that would survive Playwright's `SIGKILL`.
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
// Playwright closes its ends when the session ends, however it does. Chrome is asked to quit then, since it does not
// always do that by itself. It is asked once: a second signal would end it at once, before it has cleaned up.
let stopping = false;
const stop = (signal) => {
  if (stopping) return;
  stopping = true;
  chrome.kill(signal);
};
requests.on('close', () => stop('SIGTERM'));
for (const stream of [requests, replies, toChrome, fromChrome]) {
  stream.on('error', () => {}); // Chrome or Playwright is gone.
}

for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) process.on(signal, () => stop(signal));
chrome.on('error', (error) => {
  process.stderr.write(`could not start ${CHROME}: ${error.message}\n`);
  process.exit(1);
});
chrome.on('exit', (code) => process.exit(code ?? 1)); // It has no code when a signal ended it.
