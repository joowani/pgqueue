// Local macOS Playwright processes and their test workers share this preload. Intercept only Playwright's
// browser pipes so the CLI, recorder and user scripts retain their own profiles and process lifetimes.
import { Buffer } from 'node:buffer';
import childProcess from 'node:child_process';
import { basename } from 'node:path';
import { Transform } from 'node:stream';

// DevTools sends zero-terminated JSON. A chunk can contain part of a message or several messages.
function messages(edit) {
  let pending = Buffer.alloc(0);
  return new Transform({
    transform(chunk, encoding, done) {
      if (!edit) return done(null, chunk);
      pending = pending.length ? Buffer.concat([pending, chunk]) : chunk;
      for (let end = pending.indexOf(0); end !== -1; end = pending.indexOf(0)) {
        const frame = pending.subarray(0, end + 1);
        pending = pending.subarray(end + 1);
        try {
          const result = edit(frame);
          if (result) this.push(result);
          else {
            // Only the injected startup reply needs filtering. Stream subsequent data untouched.
            edit = null;
            return done(null, pending);
          }
        } catch (error) {
          return done(error);
        }
      }
      done();
    },
  });
}

function background(frame) {
  if (!frame.includes('"Target.createTarget"')) return frame;
  const request = JSON.parse(frame.subarray(0, -1));
  if (request.method !== 'Target.createTarget') return frame;
  request.params = { ...request.params, background: true };
  return JSON.stringify(request) + '\0';
}

function firefox(frame) {
  if (!frame.includes('"Browser.enable"')) return frame;
  const request = JSON.parse(frame.subarray(0, -1));
  if (request.method !== 'Browser.enable') return frame;
  // Set a session preference through Juggler without writing to a saved profile.
  const prefs = request.params.userPrefs ?? [];
  request.params.userPrefs = prefs.filter(({ name }) => name !== 'media.volume_scale');
  request.params.userPrefs.push({ name: 'media.volume_scale', value: '0.0' });
  return JSON.stringify(request) + '\0';
}

// WebKit has no mute switch. Run before page scripts, including in child frames, and leave playback clocks running.
function silence() {
  const media = HTMLMediaElement.prototype;
  const { set } = Object.getOwnPropertyDescriptor(media, 'muted');
  const mute = (element) => set.call(element, true);
  Object.defineProperty(media, 'muted', { set() { mute(this); } });
  const play = media.play;
  media.play = function () {
    mute(this);
    return play.call(this);
  };
  for (const event of ['loadstart', 'play', 'volumechange']) {
    document.addEventListener(event, ({ target }) => {
      if (target instanceof HTMLMediaElement && !target.muted) mute(target);
    }, true);
  }
  const connect = AudioNode.prototype.connect;
  AudioNode.prototype.connect = function (target, ...args) {
    if (target instanceof AudioDestinationNode && target.context instanceof AudioContext) return target;
    return connect.call(this, target, ...args);
  };
  if (window.speechSynthesis) window.speechSynthesis.speak = () => {};
}

function webkit() {
  const pending = new Map();
  const prefix = `(${silence})();\n`;
  return (frame) => {
    if (!frame.includes('Page.setBootstrapScript') && (!pending.size || !frame.includes('Runtime.callFunctionOn'))) {
      return frame;
    }
    const request = JSON.parse(frame.subarray(0, -1));
    if (request.method !== 'Target.sendMessageToTarget') return frame;
    const { message, targetId } = request.params;
    const target = JSON.parse(message);
    if (target.method === 'Page.setBootstrapScript') {
      pending.set(targetId, target.params.source);
      target.params.source = prefix + target.params.source;
    } else {
      // Bootstrap scripts apply on navigation. Playwright also evaluates the same source in the initial blank page.
      const source = pending.get(targetId);
      if (!source || target.method !== 'Runtime.callFunctionOn') return frame;
      const script = target.params.arguments?.find((arg) => arg.value === source);
      if (!script) return frame;
      pending.delete(targetId);
      script.value = prefix + source;
    }
    request.params.message = JSON.stringify(target);
    return JSON.stringify(request) + '\0';
  };
}

function sendThrough(browser, edit) {
  const requests = browser.stdio[3];
  const outgoing = messages(edit);
  outgoing.pipe(requests);
  requests.on('error', (error) => outgoing.destroy(error));
  browser.stdio[3] = outgoing;
  return outgoing;
}

const { spawn } = childProcess;
childProcess.spawn = function (command, args, options) {
  if (!Array.isArray(args) || options?.stdio?.[3] !== 'pipe' || options.stdio[4] !== 'pipe') {
    return spawn(command, args, options);
  }
  if (args.includes('-juggler-pipe') || args.includes('--inspector-pipe')) {
    const headed = args.filter((arg) => !['-headless', '--headless', '-foreground'].includes(arg));
    const browser = spawn(command, headed, options);
    if (browser.pid) sendThrough(browser, args.includes('-juggler-pipe') ? firefox : webkit());
    return browser;
  }
  if (!args.includes('--remote-debugging-pipe') || !args.some((arg) => arg.startsWith('--user-data-dir='))) {
    return spawn(command, args, options);
  }

  // Persistent contexts normally open about:blank on the command line. Ask for it through DevTools instead
  // so the first window opens behind the active app too. Playwright still gets its initial tab.
  const persistent = args.includes('about:blank');
  const flags = args.map((arg) => arg === 'about:blank' ? '--no-startup-window' : arg);
  // The CLI's own capture commands and scripts that omit headless: false can select the windowless binary.
  // Use installed Chrome for those local captures. Keep explicit headed executables and profiles.
  if (basename(command) === 'chrome-headless-shell') {
    command = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
  }
  const headed = flags.filter((arg) => !/^--headless(?:=|$)/.test(arg));
  const browser = spawn(command, [...headed, '--mute-audio'], options);
  if (!browser.pid) return browser;

  const [, , , requests, replies] = browser.stdio;
  const outgoing = sendThrough(browser, background);
  if (persistent) {
    // Playwright uses positive request IDs. Consume only the reply to our own request.
    const incoming = messages((frame) => {
      const response = JSON.parse(frame.subarray(0, -1));
      if (response.id !== -1) return frame;
      if (response.error) throw new Error(response.error.message);
      return null;
    });
    browser.stdio[4] = replies.pipe(incoming);
    replies.on('error', (error) => incoming.destroy(error));
    incoming.on('error', () => requests.end());
    outgoing.write('{"id":-1,"method":"Target.createTarget","params":{"url":"about:blank"}}\0');
  }
  return browser;
};
