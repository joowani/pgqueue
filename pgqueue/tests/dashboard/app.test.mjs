import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { setImmediate } from "node:timers";

import {
  appendCursor,
  compact,
  cursorView,
  dashboardHome,
  dashboardUrl,
  duration,
  entryRequestKey,
  escapeHtml,
  exceedsJobNameLimit,
  isSuggestionResponseCurrent,
  matchesNoJobName,
  PART_BREAK,
  pageOf,
  parseJsonExactly,
  parseRoute,
  resetCursor,
  startDashboard,
} from "../../dashboard/app.mjs";

// A fetch stub's successful response, with both of the readers a real `Response` has: the detail views read the body as
// text so integers past 2^53 can stay exact.
const jsonResponse = (body) => ({ ok: true, json: async () => body, text: async () => JSON.stringify(body) });

test("cursor state starts with stable defaults", () => {
  assert.deepEqual(cursorView(), {
    cursor: null,
    history: [],
    start: 1,
    nextCursor: null,
    pageCount: 0,
    limit: 25,
  });
});

test("HTML escaping covers text and attribute metacharacters", () => {
  assert.equal(escapeHtml(`<>&"'`), "&lt;&gt;&amp;&quot;&#39;");
  assert.equal(escapeHtml(42), "42");
});

test("compact numbers switch units without displaying 1000K", () => {
  assert.equal(compact(null), "–");
  assert.equal(compact(9_999), "9999");
  assert.equal(compact(10_000), "10.0K");
  assert.equal(compact(999_949), "999.9K");
  assert.equal(compact(999_950), "1.0M");
  // The same boundary one unit up, where there used to be no unit to switch to: "1000.0M", then "5000.0M".
  assert.equal(compact(999_949_999), "999.9M");
  assert.equal(compact(999_950_000), "1.0B");
  assert.equal(compact(5_000_000_000), "5.0B");
  assert.equal(compact(999_950_000_000), "1.0T");
});

test("integers past 2^53 survive a detail response digit for digit", () => {
  const body = parseJsonExactly('{"user_id":1234567890123456789,"small":42,"ratio":0.5,"nested":[-9007199254740993]}');
  assert.equal(JSON.stringify(body), '{"user_id":1234567890123456789,"small":42,"ratio":0.5,"nested":[-9007199254740993]}');
  assert.equal(body.small, 42);
  // A stats counter that large is printed as sent, not compared as an object, which threw.
  assert.equal(compact(body.user_id), "1234567890123456789");
  assert.equal(duration(body.user_id), "1234567890123456789");
});

test("fractions and huge numbers keep their digits, and an ordinary one stays a number", () => {
  const huge = `1${"0".repeat(400)}`;
  const text = `[0.12345678901234567890,0.0000001,${huge},-9223372036854775809]`;
  assert.equal(JSON.stringify(parseJsonExactly(text)), text);
  assert.deepEqual(parseJsonExactly("[1.0,1.50,0.0,-2.5,100,0]"), [1, 1.5, 0, -2.5, 100, 0]);
});

test("durations use the two largest useful units", () => {
  assert.equal(duration(undefined), "–");
  assert.equal(duration(59_999), "59s");
  assert.equal(duration(61_000), "1m 1s");
  assert.equal(duration(3_661_000), "1h 1m");
  assert.equal(duration(90_000_000), "1d 1h");
  // A consumer's own statistics can hold anything.
  assert.equal(duration("soon"), "soon");
});

test("dashboard URLs preserve the mount root", () => {
  assert.equal(dashboardHome(""), "/");
  assert.equal(dashboardHome("/admin"), "/admin");
  assert.equal(dashboardUrl("/admin", "/"), "/admin");
  assert.equal(dashboardUrl("/admin", "/queues/main"), "/admin/queues/main");
});

test("array pagination clamps stale offsets after filtering", () => {
  const view = { offset: 20, limit: 10 };
  assert.deepEqual(pageOf([1, 2, 3], view), [1, 2, 3]);
  assert.equal(view.offset, 0);

  view.offset = 20;
  assert.deepEqual(pageOf(Array.from({ length: 23 }, (_, index) => index), view), [20, 21, 22]);
});

test("cursor helpers reset state and encode a database cursor", () => {
  const view = {
    cursor: { timestamp: "old", id: "old" },
    history: [null],
    start: 26,
    nextCursor: { timestamp: "next", id: "next" },
    pageCount: 25,
  };
  resetCursor(view);
  assert.deepEqual(view, {
    cursor: null,
    history: [],
    start: 1,
    nextCursor: null,
    pageCount: 0,
  });

  const params = new URLSearchParams();
  appendCursor(params, { timestamp: "2026-01-01T00:00:00Z", id: "job-id" }, "cursor_created_at");
  assert.equal(params.get("cursor_created_at"), "2026-01-01T00:00:00Z");
  assert.equal(params.get("cursor_id"), "job-id");
});

test("entry request identity is stable across status insertion order", () => {
  const base = {
    queue: "main",
    name: "mail",
    limit: 25,
    cursor: null,
  };
  const first = entryRequestKey({ ...base, statuses: new Set(["failed", "ready"]) }, "job");
  const second = entryRequestKey({ ...base, statuses: new Set(["ready", "failed"]) }, "job");
  assert.equal(first, second);
  assert.notEqual(first, entryRequestKey({ ...base, statuses: new Set(["ready"]) }, "job"));
});

test("route parsing handles mounts, encoded names, details, and malformed escapes", () => {
  assert.deepEqual(parseRoute("/admin", "/admin"), { view: "home", queue: null, id: null });
  assert.deepEqual(parseRoute("/admin/queues/email%20jobs", "/admin"), {
    view: "queue",
    queue: "email jobs",
    id: null,
  });
  assert.deepEqual(parseRoute("/admin/queues/main/workers/worker-id", "/admin"), {
    view: "worker",
    queue: "main",
    id: "worker-id",
  });
  assert.deepEqual(parseRoute("/queues/main/jobs/job-id", ""), {
    view: "job",
    queue: "main",
    id: "job-id",
  });
  assert.deepEqual(parseRoute("/queues/%ZZ", ""), { view: "queue", queue: "%ZZ", id: null });
  assert.deepEqual(parseRoute("/administrator/queues/main", "/admin"), {
    view: "home",
    queue: null,
    id: null,
  });
});

test("stale suggestion responses cannot replace newer state", () => {
  const view = { suggestionRequest: 4, query: "  email " };
  assert.equal(isSuggestionResponseCurrent(view, 4, "  email "), true);
  assert.equal(isSuggestionResponseCurrent(view, 4, "email"), false);
  assert.equal(isSuggestionResponseCurrent(view, 3, "  email "), false);
  assert.equal(isSuggestionResponseCurrent(view, 4, "sms"), false);
});

test("a job name filter past 255 UTF-8 bytes is recognised as unmatchable", () => {
  assert.equal(exceedsJobNameLimit("x".repeat(255)), false);
  assert.equal(exceedsJobNameLimit("x".repeat(256)), true);
  // Bytes, not characters: 128 two-byte characters are 256 bytes.
  assert.equal(exceedsJobNameLimit("é".repeat(127)), false);
  assert.equal(exceedsJobNameLimit("é".repeat(128)), true);
});

test("a job name filter carrying a NUL is answered locally instead of breaking the page", () => {
  assert.equal(matchesNoJobName("email"), false);
  assert.equal(matchesNoJobName("mail\0"), true);
  assert.equal(matchesNoJobName("x".repeat(256)), true);
});

const settle = async (turns = 5) => {
  for (let turn = 0; turn < turns; turn += 1) await new Promise(setImmediate);
};

const failedResponse = (status, error) => ({ ok: false, status, statusText: "", json: async () => ({ error }) });

// A job's detail response, with the fields every view reads.
const jobBody = (id, fields = {}) => jsonResponse({ job: {
  id, queue: "main", name: "test", kind: "job", status: "failed", attempts: 1, refunds: 0, max_attempts: 1, priority: 0,
  ...fields,
} });

// A document selection over text in #app, collapsed until a test drags it open; dropping it collapses it again.
const textSelection = () => ({
  isCollapsed: true, anchorNode: {}, drops: 0,
  removeAllRanges() { this.drops += 1; this.isCollapsed = true; },
});

// A stand-in for one element of a painted page that the module looks up again, by its `id` or by one of the few
// classes it queries. Its attributes and `data-*` come from its start tag, and `ancestors` answers `closest()`, each
// one looked up when asked, since a repaint may have replaced it since. Focusing it moves the document's focus there
// and tells the `focusin` listener, as a browser does, and disabling it drops that focus to <body>, as Chrome does.
// A dialog opens with `showModal()` and fires `close` when closed, synchronously here where a browser queues it.
const fakeElement = (page, attributes, ancestors = {}) => {
  const attributeValues = new Map(Object.entries(attributes));
  const classes = new Set((attributes.class ?? "").split(/\s+/).filter(Boolean));
  let disabled = attributeValues.has("disabled");
  const element = {
    id: attributes.id ?? "", value: attributes.value ?? "", textContent: "", removed: false, focusCalls: [],
    hidden: attributeValues.has("hidden"), isConnected: true,
    get disabled() { return disabled; },
    set disabled(value) {
      disabled = Boolean(value);
      if (disabled && page.document.activeElement === element) page.document.activeElement = page.document.body;
    },
    dataset: Object.fromEntries(Object.entries(attributes)
      .filter(([name]) => name.startsWith("data-"))
      .map(([name, value]) => [name.slice(5).replace(/-(\w)/g, (_, letter) => letter.toUpperCase()), value])),
    hasAttribute: (name) => attributeValues.has(name),
    getAttribute: (name) => attributeValues.get(name) ?? null,
    setAttribute: (name, value) => { attributeValues.set(name, String(value)); },
    removeAttribute: (name) => { attributeValues.delete(name); },
    classList: {
      contains: (name) => classes.has(name),
      remove: (name) => { classes.delete(name); },
      toggle: (name, force = !classes.has(name)) => {
        if (force) classes.add(name);
        else classes.delete(name);
        return force;
      },
    },
    // `#id`, `.class` and `[attribute]`, the selectors the module asks an element whether it matches.
    matches: (selector) => selector.split(",").map((part) => part.trim()).some((part) => part === `#${element.id}`
      || (part.startsWith(".") && classes.has(part.slice(1)))
      || (/^\[[\w-]+\]$/.test(part) && attributeValues.has(part.slice(1, -1)))),
    closest: (selector) => (element.isConnected ? ancestors[selector]?.() : null) ?? null,
    focus(options) {
      element.focusCalls.push(options);
      page.document.activeElement = element;
      page.documentHandlers.get("focusin")?.({ target: element });
    },
    showModal() { attributeValues.set("open", ""); },
    close() {
      if (!attributeValues.delete("open")) return;
      page.handlers.get("close")?.({ target: element });
    },
    remove() { element.removed = true; },
    scrollIntoView() {},
    setSelectionRange(start, end) { Object.assign(element, { selectionStart: start, selectionEnd: end }); },
  };
  return element;
};

// Where in a painted page the markup at an index sits: in the header, in one of the content's parts, by its index (see
// PART_BREAK), or in the shell around them.
const regionsOf = (markup) => {
  const headerEnd = markup.indexOf("</header>");
  const breaks = [];
  for (let at = markup.indexOf(PART_BREAK); at >= 0; at = markup.indexOf(PART_BREAK, at + 1)) breaks.push(at);
  return (index) => {
    if (index < headerEnd) return "header";
    const part = breaks.findIndex((start, at) => index > start && index < breaks[at + 1]);
    return part < 0 ? "shell" : part;
  };
};

// The stand-ins for freshly painted markup: one for each element with an `id`, plus the account menu, the account
// message, the action message and the job name search, which have none, each noted in `page.regions` by the region it
// sits in. Whatever sits inside that menu or search finds it with `closest()`, and the search the page's scroll box;
// both report the box `page.layout` gives them. Whatever sits inside a part finds it with `closest(".page-content >
// *")`, and with `closest("[data-scroll-key]")` the box of the table it is in, or else the page's; a pager button finds
// its table's frame and its sibling.
const paintElements = (page, markup, regionAt) => {
  page.elements = new Map();
  page.menu = null;
  page.accountMessage = null;
  page.actionMessage = null;
  page.search = null;
  const searchStart = markup.indexOf('<form class="search-filter job-name-search"');
  const searchEnd = searchStart < 0 ? -1 : markup.indexOf("</form>", searchStart);
  const menuStart = markup.indexOf('<details class="account-menu"');
  const menuEnd = menuStart < 0 ? -1 : markup.indexOf("</details>", menuStart);
  // Whatever sits inside a <dialog> finds it with `closest("dialog")`, as the dialog's Cancel does.
  const dialogs = [...markup.matchAll(/<dialog\s[^>]*?id="([^"]+)"/g)].map((match) => ({
    id: match[1], start: match.index, end: markup.indexOf("</dialog>", match.index),
  }));
  const tables = [...markup.matchAll(/<div class="table-scroll" data-scroll-key="([^"]+)"/g)].map((match) => ({
    key: match[1], start: match.index, end: markup.indexOf("</table>", match.index),
  }));
  for (const { 0: tag, 1: source, index } of markup.matchAll(/<[a-z]+\s([^>]*)>/g)) {
    const attributes = Object.fromEntries(
      [...source.matchAll(/([\w-]+)(?:="([^"]*)")?/g)].map(([, name, value = ""]) => [name, value]),
    );
    const region = regionAt(index);
    const table = tables.find(({ start, end }) => index > start && index < end);
    const ancestors = typeof region === "number" ? {
      ".page-content > *": () => page.parts[region],
      "[data-scroll-key]": () => page.scroller(table?.key ?? "page"),
    } : {};
    const classes = (attributes.class ?? "").split(/\s+/);
    const single = (key, element) => {
      page[key] = element;
      page.regions.set(key, region);
      return element;
    };
    if (classes.includes("job-name-search")) {
      single("search", fakeElement(page, attributes, ancestors)).getBoundingClientRect = () => page.layout.search;
    } else if (classes.includes("account-menu")) {
      single("menu", fakeElement(page, attributes));
    } else if (classes.includes("account-message")) {
      single("accountMessage", fakeElement(page, attributes)).replaceWith = (node) => { page.accountMessage = node; };
    } else if (classes.includes("action-message")) {
      const message = single("actionMessage", fakeElement(page, attributes, ancestors));
      const text = { textContent: "" };
      message.querySelector = (selector) => (selector === ".action-message-text" ? text : null);
      message.replaceWith = (node) => { page.actionMessage = node; };
    }
    if (attributes.id === undefined) continue;
    if (index > searchStart && index < searchEnd) {
      Object.assign(ancestors, { ".job-name-search": () => page.search, ".page-content": () => page.scroller("page") });
    }
    if (index > menuStart && index < menuEnd) ancestors[".account-menu"] = () => page.menu;
    const dialog = dialogs.find(({ start, end }) => index > start && index < end);
    if (dialog) ancestors.dialog = () => page.elements.get(dialog.id);
    const pager = attributes["data-pager"];
    if (pager !== undefined) {
      const sibling = (selector) => (selector === "button:not(:disabled)"
        ? ["prev", "next"].map((step) => page.element(`pager-${pager}-${step}`))
          .find((button) => button && !button.disabled) ?? null
        : null);
      ancestors[".pager-controls"] = () => ({ querySelector: sibling });
      if (pager === "jobs" || pager === "crons") ancestors[".table-frame"] = () => page.jobsFrame;
      if (pager === "workers") ancestors[".table-frame"] = () => page.workersFrame;
    }
    const element = fakeElement(page, attributes, ancestors);
    const textStart = index + tag.length;
    element.textContent = markup.slice(textStart, markup.indexOf("<", textStart)).trim();
    page.elements.set(attributes.id, element);
    page.regions.set(`#${attributes.id}`, region);
  }
  const list = page.elements.get("job-name-suggestions");
  if (list) Object.defineProperty(list, "offsetHeight", { get: () => page.layout.list });
};

// Boots a fresh copy of the real module against a small DOM, for the tests below that follow a page across repaints.
// Every paint gives `#app` a fresh element for each `data-scroll-key` and refresh notice in the markup, the way a real
// repaint replaces them, and the stand-ins `paintElements` makes; `page.poll` is the 5s refresh, and `page.runTimers`
// fires whatever `setTimeout` is waiting on, such as the search box's debounce. Back and Forward set `page.location`,
// then run the `popstate` handler, as a browser does. A repaint that keeps the header (`page.header`, which the module
// finds as `.app-header`) rebuilds only what follows it, so the header's stand-ins, menu, message and notice survive,
// and one that keeps the content too replaces only the parts it sets `outerHTML` on (`page.parts`, the children of
// `.page-content`), so the stand-ins of every other part survive as well. `page.paints` counts paints, not parts.
const bootDashboard = async (
  t,
  { tag, path, fetch, root = "", selection = null, auth = false, requestTimeout = 30_000 },
) => {
  // `assigned` collects every URL the page sends the browser to with `location.assign`, and `reloads` counts reloads.
  const location = {
    pathname: path, assign: (url) => page.assigned.push(url), reload: () => { page.reloads += 1; },
  };
  let timerId = 0;
  const page = {
    markup: "", headerMarkup: "", paints: 0, pushes: 0, scrollers: [], notice: null, jobsFrame: null,
    workersFrame: null, poll: null,
    location, assigned: [], reloads: 0, parts: [], regions: new Map(), replacing: false,
    handlers: new Map(), documentHandlers: new Map(), windowHandlers: new Map(), timers: new Map(),
    elements: new Map(), menu: null, accountMessage: null, actionMessage: null, search: null,
    // The live region index.html keeps outside #app.
    announcer: { textContent: "" },
    // Where the page's scroll box, the job name search and its suggestion list sit, in pixels; a tall screen at first.
    layout: { port: { top: 0, bottom: 1000 }, search: { top: 100, bottom: 136 }, list: 200 },
    scroller: (key) => page.scrollers.find((element) => element.dataset.scrollKey === key),
    element: (id) => page.elements.get(id),
    list: () => {
      const list = page.element("job-name-suggestions");
      return list && !list.removed ? list : undefined;
    },
    options: () => (page.list()
      ? [...page.elements.values()].filter((element) => element.getAttribute("role") === "option")
      : []),
    // Fires the timers set to go off within so many milliseconds, by default all of them.
    runTimers: (within = Infinity) => {
      const due = [...page.timers].filter(([, { delay }]) => delay <= within);
      for (const [id] of due) page.timers.delete(id);
      for (const [, { callback }] of due) callback();
    },
  };
  // An element the module only ever marks with attributes, such as `aria-busy`.
  const marked = (extra = {}) => ({
    attributes: new Map(),
    setAttribute(name, attributeValue) { this.attributes.set(name, String(attributeValue)); },
    removeAttribute(name) { this.attributes.delete(name); },
    getAttribute(name) { return this.attributes.get(name) ?? null; },
    ...extra,
  });
  // What a paint of `value` gives `#app`: fresh stand-ins, except in the regions `kept` names (see regionsOf), which
  // the paint left in place, so that what sits there is what sat there before.
  const paintPage = (value, kept = () => false) => {
    const before = { ...page, elements: page.elements, regions: page.regions };
    const regionAt = regionsOf(value);
    page.markup = value;
    page.regions = new Map();
    page.parts = value.split(PART_BREAK).slice(1, -1).map((_, index) => (kept(index) ? before.parts[index] : {
      set outerHTML(markup) {
        const pieces = page.markup.split(PART_BREAK);
        pieces[index + 1] = markup;
        // One paint replaces as many parts as changed, synchronously.
        if (!page.replacing) {
          page.paints += 1;
          page.replacing = true;
          queueMicrotask(() => { page.replacing = false; });
        }
        paintPage(pieces.join(PART_BREAK), (region) => region !== index);
      },
    }));
    page.scrollers = [...value.matchAll(/data-scroll-key="([^"]*)"([^>]*)>/g)].map((match) => {
      const { 1: scrollKey, 2: attributes, index } = match;
      page.regions.set(`scroll:${scrollKey}`, regionAt(index));
      const scroller = marked({
        dataset: { scrollKey }, scrollLeft: 0, scrollTop: 0, focusCalls: [],
        closest: (selector) => (selector === "[data-scroll-key]" ? scroller : null),
        // Without a `tabindex`, a browser may refuse: Chrome does as long as there is nothing to scroll.
        focus(options) {
          scroller.focusCalls.push(options);
          if (attributes.includes("tabindex=")) page.document.activeElement = scroller;
        },
        ...(scrollKey === "page" ? { getBoundingClientRect: () => page.layout.port } : {}),
      });
      if (scrollKey === "page") Object.defineProperty(scroller, "children", { get: () => page.parts });
      return scroller;
    });
    const jobsAt = value.indexOf('class="jobs-section"');
    page.jobsFrame = null;
    if (jobsAt >= 0) {
      const jobsRegion = regionAt(jobsAt);
      page.jobsFrame = marked({ closest: (selector) => (selector === ".page-content > *" ? page.parts[jobsRegion] : null) });
      page.regions.set("jobsFrame", jobsRegion);
    }
    const workersAt = value.indexOf('class="table-section workers-section"');
    page.workersFrame = null;
    if (workersAt >= 0) {
      const workersRegion = regionAt(workersAt);
      page.workersFrame = marked({
        closest: (selector) => (selector === ".page-content > *" ? page.parts[workersRegion] : null),
      });
      page.regions.set("workersFrame", workersRegion);
    }
    const noticeAt = value.indexOf('class="refresh-error"');
    page.notice = noticeAt < 0 ? null : { hidden: true, textContent: "", title: "" };
    if (noticeAt >= 0) page.regions.set("notice", regionAt(noticeAt));
    paintElements(page, value, regionAt);
    // What sits in a kept region is what sat there before; anything else from before has left the document.
    const carried = (key) => {
      const region = page.regions.get(key);
      return region !== undefined && kept(region) && before.regions.get(key) === region;
    };
    for (const [id, element] of before.elements) {
      if (carried(`#${id}`)) {
        page.elements.set(id, element);
      } else {
        element.isConnected = false;
        if (page.document.activeElement === element) page.document.activeElement = page.document.body;
      }
    }
    page.scrollers = page.scrollers.map((scroller) => (carried(`scroll:${scroller.dataset.scrollKey}`)
      ? before.scrollers.find(({ dataset }) => dataset.scrollKey === scroller.dataset.scrollKey)
      : scroller));
    const { activeElement } = page.document;
    if (before.scrollers.includes(activeElement) && !page.scrollers.includes(activeElement)) {
      page.document.activeElement = page.document.body;
    }
    for (const key of ["jobsFrame", "workersFrame", "notice", "menu", "accountMessage", "actionMessage", "search"]) {
      if (carried(key)) page[key] = before[key];
    }
  };
  // The header, which a repaint keeps when its markup is unchanged: what follows it goes, and the new markup is added
  // after it, while every stand-in inside it carries over.
  page.header = {
    attached: false,
    get nextSibling() {
      return this.attached ? { remove: () => { this.attached = false; } } : null;
    },
    insertAdjacentHTML(position, value) {
      assert.equal(position, "afterend");
      assert.equal(this.attached, false, "the page before was left below the new one");
      page.paints += 1;
      paintPage(page.headerMarkup + value, (region) => region === "header");
      this.attached = true;
    },
  };
  const app = {
    get innerHTML() { return page.markup; },
    set innerHTML(value) {
      const end = value.indexOf("</header>");
      page.headerMarkup = end < 0 ? "" : value.slice(0, end + "</header>".length);
      page.header.attached = end >= 0;
      page.paints += 1;
      paintPage(value);
    },
    addEventListener: (kind, handler) => page.handlers.set(kind, handler),
    contains: (node) => node != null
      && (page.scrollers.includes(node) || page.elements.get(node.id) === node || node === selection?.anchorNode),
    querySelector: (selector) => {
      if (selector === ".app-header") return page.headerMarkup ? page.header : null;
      if (selector === ".jobs-section .table-frame") return page.jobsFrame;
      if (selector === ".workers-section .table-frame") return page.workersFrame;
      if (selector === ".refresh-error") return page.notice;
      if (selector === ".account-menu") return page.menu;
      if (selector === ".account-menu[open]") return page.menu?.hasAttribute("open") ? page.menu : null;
      if (selector === ".account-message") return page.accountMessage;
      if (selector === ".action-message") return page.actionMessage;
      if (selector === ".action-message:not([hidden])") return page.actionMessage?.hidden ? null : page.actionMessage;
      if (selector === ".page-content") return page.scroller("page") ?? null;
      if (selector === ".app-dialog[open]") {
        return [...page.elements.values()].find((element) =>
          element.classList.contains("app-dialog") && element.hasAttribute("open")) ?? null;
      }
      if (/^#[\w-]+(\[open\])?$/.test(selector)) {
        const element = page.element(selector.slice(1).replace("[open]", ""));
        return element && (!selector.endsWith("[open]") || element.hasAttribute("open")) ? element : null;
      }
      if (selector === ".job-name-search input[role=combobox]") {
        return page.element("job-name-filter") ?? null;
      }
      if (selector === ".name-suggestions") return page.list() ?? null;
      if (selector === '.name-suggestions [role=option][aria-selected="true"]') {
        return page.options().find((option) => option.getAttribute("aria-selected") === "true") ?? null;
      }
      const [, scrollKey, inside] = /^\[data-scroll-key="([^"]*)"\]( \.empty-row)?$/.exec(selector) ?? [];
      if (scrollKey === undefined) return null;
      if (inside === undefined) return page.scroller(scrollKey) ?? null;
      const table = page.markup.slice(page.markup.indexOf(`data-scroll-key="${scrollKey}"`)).split("</table>")[0];
      const text = /<tr class="empty-row"><td[^>]*>([^<]*)</.exec(table)?.[1];
      return text === undefined ? null : { textContent: text };
    },
    querySelectorAll: (selector) => {
      if (selector === "[data-scroll-key]") return page.scrollers;
      if (selector === ".name-suggestions [role=option]") return page.options();
      if (selector === ".segmented button[data-status]") {
        return [...page.elements.values()].filter((element) => element.id.startsWith("status-filter-"));
      }
      if (selector === "button[data-action]") {
        return [...page.elements.values()].filter((element) => element.dataset.action !== undefined);
      }
      return [];
    },
  };
  page.document = {
    querySelector: (selector) => {
      if (selector === 'meta[name="pgqueue-root"]') return { content: root };
      if (selector === 'meta[name="pgqueue-auth-enabled"]') return { content: String(auth) };
      // `null` is a page from a replica that still runs 0.5.1, which does not have it.
      if (selector === 'meta[name="pgqueue-request-timeout-ms"]') {
        return requestTimeout === null ? null : { content: String(requestTimeout) };
      }
      return null;
    },
    getElementById: (id) => {
      if (id === "app") return app;
      if (id === "announcer") return page.announcer;
      return page.element(id) ?? null;
    },
    addEventListener: (kind, handler) => page.documentHandlers.set(kind, handler),
    activeElement: null,
    body: { id: "" },
    visibilityState: "visible",
    getSelection: () => selection,
    title: "PGQueue",
  };
  const globals = {
    document: page.document,
    location,
    window: { location, addEventListener: (kind, handler) => page.windowHandlers.set(kind, handler) },
    history: { pushState: (_, __, url) => { page.pushes += 1; location.pathname = url; } },
    setInterval: (callback) => { page.poll = callback; return 0; },
    setTimeout: (callback, delay) => {
      page.timers.set(++timerId, { callback, delay });
      return timerId;
    },
    clearTimeout: (id) => { page.timers.delete(id); },
    fetch,
  };
  for (const [key, value] of Object.entries(globals)) {
    const original = Object.getOwnPropertyDescriptor(globalThis, key);
    Object.defineProperty(globalThis, key, { configurable: true, writable: true, value });
    t.after(() => {
      if (original) Object.defineProperty(globalThis, key, original);
      else delete globalThis[key];
    });
  }
  if (tag.startsWith("v=")) {
    await import(`../../dashboard/app.mjs?${tag}`);
  } else {
    startDashboard(`http://localhost/static/app.mjs?${tag}`);
  }
  await settle();
  return page;
};

// A click on a control the handler finds by `selector`, the way `closest()` finds it from the clicked node.
const clickOn = (page, selector, dataset) => {
  const attributes = new Map();
  const node = {
    dataset, disabled: false, isConnected: true,
    getAttribute: (name) => attributes.get(name) ?? null,
    setAttribute: (name, value) => { attributes.set(name, String(value)); },
  };
  node.closest = (wanted) => (wanted === selector ? node : null);
  return page.handlers.get("click")({ target: node, preventDefault() {} });
};

const queueJobs = (count, offset = 0) => Array.from({ length: count }, (_, index) => ({
  id: `00000000-0000-7000-8000-${String(offset + index).padStart(12, "0")}`, name: "email", status: "failed",
  attempts: 1, refunds: 0, max_attempts: 1, scheduled_at: null, completed_at: null,
}));

// Back or Forward to `path`: the browser changes the URL, then tells the page.
const visit = async (page, path) => {
  page.location.pathname = path;
  page.windowHandlers.get("popstate")();
  await settle();
};

// A click on a link to `path`.
const followLink = (page, path, options = {}) => {
  const link = { getAttribute: () => path, closest: (selector) => (selector === "a[data-nav]" ? link : null) };
  page.handlers.get("click")({ target: link, button: 0, preventDefault() {}, ...options });
};

// A request the server never answers, or never to the end. Giving up on it rejects it with the signal's reason, an
// AbortError once the page was left, as Fetch has it.
const stalledRead = (signal) => new Promise((_, reject) => {
  signal?.addEventListener("abort", () => reject(signal.reason));
});

// The same where the browser rejects it with an AbortError whatever the reason: Safari, and for a body Firefox.
const plainlyStalledRead = (signal) => new Promise((_, reject) => {
  signal?.addEventListener("abort", () => reject(new DOMException("Fetch is aborted", "AbortError")));
});

// The reads of a queue page whose jobs fill two pages, with every URL noted in `requests`. While `stalled()`, a listing
// is never answered.
const twoPages = (requests, stalled = () => false) => async (url, { signal } = {}) => {
  requests.push(url);
  if (url.includes("/job-names?")) return jsonResponse({ names: ["email"] });
  if (url.includes("/workers?")) return jsonResponse({ workers: [] });
  if (stalled()) return stalledRead(signal);
  const second = new URL(url, "http://localhost").searchParams.has("cursor_id");
  const jobs = queueJobs(25, second ? 25 : 0);
  return jsonResponse({
    jobs, next_cursor: second ? null : { enqueued_at: "2026-01-01T00:00:00Z", id: jobs.at(-1).id },
  });
};

const jobListings = (requests) => requests.filter((url) => url.includes("/jobs?"));
const lastListing = (requests) => new URL(jobListings(requests).at(-1), "http://localhost");

// Every `@media` block of a stylesheet: its condition, and the declarations each selector inside it is given.
const mediaBlocks = (stylesheet) => {
  const css = stylesheet.replace(/\/\*[\s\S]*?\*\//g, "");
  return [...css.matchAll(/@media([^{]*)\{/g)].map((match) => {
    const start = match.index + match[0].length;
    let end = start;
    for (let depth = 1; depth > 0 && end < css.length; end += 1) {
      if (css[end] === "{") depth += 1;
      if (css[end] === "}") depth -= 1;
    }
    const rules = new Map();
    for (const [, selectors, body] of css.slice(start, end - 1).matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
      const declarations = body.split(";").filter((part) => part.includes(":")).map((part) => {
        const colon = part.indexOf(":");
        return [part.slice(0, colon).trim(), part.slice(colon + 1).trim()];
      });
      for (const selector of selectors.split(",").map((part) => part.trim())) {
        rules.set(selector, { ...rules.get(selector), ...Object.fromEntries(declarations) });
      }
    }
    return { condition: match[1], rules };
  });
};

test("retry is offered only for a terminal job that has not been retried already", async (t) => {
  const id = "33333333-3333-3333-3333-333333333333";
  const page = await bootDashboard(t, {
    tag: "retried-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, { retried_at: "2026-01-01T00:00:00Z" }),
  });
  // A row carries at most one retry: the server refuses a second one, so the button must not offer it.
  assert.match(page.markup, /id="action-retry"[^>]*\sdisabled>/);
});

for (const actionKind of ["abort", "retry"]) {
  test(`${actionKind} waits for the destination job to render after Back or Forward`, async (t) => {
    const posts = [];
    const firstId = "11111111-1111-1111-1111-111111111111";
    const nextId = "22222222-2222-2222-2222-222222222222";
    const status = actionKind === "abort" ? "queued" : "failed";
    const destination = Promise.withResolvers();
    const page = await bootDashboard(t, {
      tag: `navigation-test=${actionKind}`,
      path: `/queues/main/jobs/${firstId}`,
      fetch: async (url, options = {}) => {
        if (options.method === "POST") {
          posts.push(url);
          // Never answered, so a click that posts never settles and is not awaited below.
          return new Promise(() => {});
        }
        return url.endsWith(firstId) ? jobBody(firstId, { status }) : destination.promise;
      },
    });
    assert.ok(page.markup.includes(`Job ${firstId}`));
    page.location.pathname = `/queues/main/jobs/${nextId}`;
    page.windowHandlers.get("popstate")();
    void clickOn(page, "button[data-action]", { action: actionKind });
    assert.ok(page.markup.includes(`Job ${firstId}`), "the old job remains visible during navigation");
    assert.deepEqual(posts, []);

    destination.resolve(jobBody(nextId, { status }));
    await settle();
    assert.ok(page.markup.includes(`Job ${nextId}`));
    void clickOn(page, "button[data-action]", { action: actionKind });
    if (actionKind === "abort") {
      // Abort asks first (see the confirmation test below), so the post waits for the answer.
      assert.deepEqual(posts, []);
      void clickOn(page, "button[data-confirm-abort]", {});
    }
    assert.deepEqual(posts, [`/api/queues/main/jobs/${nextId}/${actionKind}`]);
  });
}

test("the queue page and its tables keep their scroll positions across a repaint", async (t) => {
  let workers = [];
  let jobs = queueJobs(3);
  const page = await bootDashboard(t, {
    tag: "page-scroll-test",
    path: "/queues/main",
    fetch: async (url) => jsonResponse(url.includes("/workers?") ? { workers } : { jobs }),
  });
  // On a short or narrow screen the page scrolls as a whole (see app.css), and a poll rebuilds it.
  assert.match(page.markup, /class="page-content queue-page" data-scroll-key="page"/);
  page.scroller("page").scrollTop = 282;
  const table = page.scroller("jobs");
  Object.assign(table, { scrollLeft: 120, scrollTop: 60 });
  // With very large text on a phone, the status filters scroll sideways in a box of their own.
  page.scroller("filters").scrollLeft = 80;
  workers = [{ id: "worker-1", stats: { complete: 1 } }];
  jobs = queueJobs(4);
  page.poll();
  await settle();
  assert.equal(page.paints, 2, "the poll did not repaint");
  assert.equal(page.scroller("page").scrollTop, 282, "the repaint threw the page back to its top");
  const repainted = page.scroller("jobs");
  assert.notEqual(repainted, table, "the poll did not rebuild the table");
  assert.deepEqual([repainted.scrollLeft, repainted.scrollTop], [120, 60], "the repaint threw the table back to its start");
  assert.equal(page.scroller("filters").scrollLeft, 80, "the repaint threw the status filters back to their start");
});

test("a page opens at its own scroll position, not at the last page's", async (t) => {
  const [first, second] = queueJobs(2).map(({ id }) => `/queues/main/jobs/${id}`);
  const page = await bootDashboard(t, {
    tag: "own-scroll-test", path: first, fetch: async (url) => jobBody(url.split("/").at(-1)),
  });
  page.scroller("job-details").scrollTop = 60;
  await visit(page, second);
  assert.equal(page.scroller("job-details").scrollTop, 0, "one job's page opened where the last one was scrolled to");
  await visit(page, first);
  assert.equal(page.scroller("job-details").scrollTop, 60, "Back lost the place on the page");
});

test("short and narrow screens scroll the queue page instead of squeezing the jobs table to nothing", async () => {
  const blocks = mediaBlocks(await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8"));
  const fix = blocks.find(({ condition, rules }) => {
    if (!/max-height/.test(condition) || !/max-width/.test(condition)) return false;
    const content = rules.get(".page-content") ?? {};
    const scrolls = ["auto", "scroll"].includes(content["overflow-y"] ?? content.overflow);
    // `max-content`, not `auto`: the sections carry `min-height: 0`, so an `auto` row squeezes the workers table.
    const rows = /^max-content\s+minmax\(\s*([^,]+?)\s*,\s*1fr\s*\)$/
      .exec(rules.get(".queue-page")?.["grid-template-rows"] ?? "");
    return scrolls && rows != null && Number.parseFloat(rows[1]) > 0;
  });
  assert.ok(fix, "no media block lets a short or narrow queue page scroll with a floor under the jobs table");
  // The page is laid out in `rem`. Against a breakpoint in `px`, a larger text size still left the table no room.
  for (const { condition } of blocks) {
    for (const [, size] of condition.matchAll(/(?:width|height):\s*([^)]+)\)/g)) assert.match(size, /^[\d.]+em$/);
  }
});

test("an account message clamps on desktop and wraps on a narrow screen instead of pushing the account menu off it", async () => {
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  const desktop = /\n\.account-message:not\(:empty\)\s*\{([^}]*)\}/.exec(stylesheet)?.[1] ?? "";
  assert.match(desktop, /display:\s*-webkit-box/);
  assert.match(desktop, /-webkit-line-clamp:\s*1/);
  const blocks = mediaBlocks(stylesheet);
  const stacked = blocks.find(({ rules }) => rules.get(".app-header")?.["flex-direction"] === "column");
  assert.equal(stacked.rules.get(".account-message")?.["white-space"], "normal");
  const mobile = stacked.rules.get(".account-message:not(:empty)");
  assert.equal(mobile?.display, "inline");
  assert.equal(mobile?.overflow, "visible");
  assert.equal(mobile?.["-webkit-line-clamp"], "unset");
});

test("a detail page puts each label above its value where a time no longer fits beside it", async () => {
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  const stacked = mediaBlocks(stylesheet).find(({ rules }) =>
    ["th", "td"].every((cell) => {
      const { display, width, height } = rules.get(`.detail-page .data-table tbody ${cell}`) ?? {};
      return display === "block" && width === "auto" && height === "auto";
    }));
  assert.ok(stacked, "no media block stacks the rows of a detail page");
  const rem = (pattern) => Number(pattern.exec(stylesheet)[1]);
  const label = rem(/\n\.data-table tbody th \{[^}]*\bwidth: ([\d.]+)rem/);
  const time = rem(/\n\.timestamp \{[^}]*\bmin-width: ([\d.]+)rem/);
  const cellPadding = rem(/\n\.data-table th, \.data-table td \{[^}]*\bpadding: [\d.]+rem ([\d.]+)rem/);
  const pagePadding = rem(/\n  \.page-content \{ padding: ([\d.]+)rem/);
  // A `rem` is 90% of the browser's text size here, which an `em` in a media query is all of.
  const needed = (label + time + 2 * cellPadding + 2 * pagePadding) * 0.9;
  const breakpoint = Number(/max-width: ([\d.]+)em/.exec(stacked.condition)[1]);
  assert.ok(breakpoint > needed, `rows stack below ${breakpoint}em, but need ${needed}em side by side`);
});

test("a row the keyboard moves to is scrolled clear of the table's sticky header", async () => {
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  const [, header] = /\n\.data-table thead th \{[^}]*\bposition: sticky;[^}]*\bheight: ([\d.]+)rem/.exec(stylesheet);
  const [, padding] = /\n\.table-scroll \{[^}]*\bscroll-padding-top: ([\d.]+)rem/.exec(stylesheet) ?? [];
  assert.ok(Number(padding) > Number(header), `${padding}rem of padding under a header of ${header}rem`);
});

test("a table box that has focus shows it on its frame", async () => {
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  const border = (selector) => new RegExp(`\\n${RegExp.escape(selector)} \\{[^}]*\\bborder: (\\d)px solid var\\((--[\\w-]+)\\)`)
    .exec(stylesheet)?.slice(1) ?? [];
  const [width, color] = border(".table-frame::after");
  const [ring, ringColor] = border(".table-frame:has(> .table-scroll:focus-visible)::after");
  assert.ok(Number(ring) > Number(width) && ringColor !== color, "the box takes focus and nothing shows it");
});

test("a failed refresh leaves the page on screen and says so until one succeeds", async (t) => {
  const id = "44444444-4444-4444-4444-444444444444";
  for (const [kind, failure] of [
    ["server error", () => failedResponse(500, "internal server error")],
    ["timeout", () => failedResponse(504, "dashboard request timed out")],
    ["saturation", () => failedResponse(429, "too many requests")],
    ["network failure", () => Promise.reject(new TypeError("Failed to fetch"))],
  ]) {
    await t.test(kind, async (t) => {
      let fail = false;
      const page = await bootDashboard(t, {
        tag: `refresh-failure-test=${encodeURIComponent(kind)}`,
        path: `/queues/main/jobs/${id}`,
        fetch: async () => fail ? failure() : jobBody(id),
      });
      const painted = page.markup;
      assert.ok(painted.includes(`Job ${id}`));
      assert.equal(page.notice?.hidden, true, "the page has no refresh notice to fill");

      // Replacing #app would take the job page down with it: an unread action message, a search box mid-word.
      fail = true;
      page.poll();
      await settle();
      assert.equal(page.paints, 1, "a failed refresh repainted the page");
      assert.equal(page.markup, painted);
      assert.equal(page.notice.hidden, false);
      assert.match(page.notice.textContent, /^Refresh failed: /);
      page.runTimers();
      assert.equal(page.announcer.textContent, page.notice.textContent, "the failure was not read out");
      page.announcer.textContent = "";
      page.poll();
      await settle();
      page.runTimers();
      assert.equal(page.announcer.textContent, "", "a server that stays down was read out again");

      // The page is unchanged, so the recovery repaints nothing: the notice has to clear itself.
      fail = false;
      page.poll();
      await settle();
      assert.equal(page.paints, 1);
      assert.equal(page.notice.hidden, true, "the notice outlived the refresh that recovered");
      assert.equal(page.notice.textContent, "");
    });
  }
});

test("a job that is gone, or a page that never loaded, still shows the error page", async (t) => {
  const id = "55555555-5555-5555-5555-555555555555";
  let answer = () => jobBody(id);
  const page = await bootDashboard(t, {
    tag: "gone-page-test", path: `/queues/main/jobs/${id}`, fetch: async () => answer(),
  });
  assert.ok(page.markup.includes(`Job ${id}`));
  page.element("action-retry").focus();
  // Purged while on screen: a definite answer about this page, not a refresh to retry.
  answer = () => failedResponse(404, "job not found");
  page.poll();
  await settle();
  assert.match(page.markup, /<article class="error-banner">job not found<\/article>/);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus fell to <body> with the button it was on");
  page.runTimers();
  assert.equal(page.announcer.textContent, "job not found", "the error was not read out");
  page.announcer.textContent = "";
  page.poll();
  await settle();
  page.runTimers();
  assert.equal(page.announcer.textContent, "", "the same error was read out again");

  const first = await bootDashboard(t, {
    tag: "first-load-failure-test",
    path: "/queues/main",
    fetch: async () => failedResponse(500, "internal server error"),
  });
  assert.match(first.markup, /<article class="error-banner">internal server error<\/article>/);
});

test("an error page keeps the account menu, message and focus, and the same answer does not rebuild it", async (t) => {
  const id = "88888888-8888-8888-8888-888888888888";
  let answer = () => jobBody(id);
  const page = await bootDashboard(t, {
    tag: "steady-error-page-test", path: `/queues/main/jobs/${id}`, auth: true, fetch: async () => answer(),
  });
  // The operator has the account menu open and focused, and a password they have just changed.
  page.menu.setAttribute("open", "");
  page.accountMessage.textContent = "Password changed.";
  page.element("account-summary").focus();

  // Purged while on screen: every poll from now on gets the same 404, as does a stopped worker's page.
  answer = () => failedResponse(404, "job not found");
  for (let poll = 1; poll <= 3; poll += 1) {
    page.poll();
    await settle();
    assert.match(page.markup, /<article class="error-banner">job not found<\/article>/);
    assert.equal(page.paints, 2, `poll ${poll} rebuilt an error page that had not changed`);
    assert.equal(page.menu.hasAttribute("open"), true, `the account menu closed at poll ${poll}`);
    assert.equal(page.accountMessage.textContent, "Password changed.", `poll ${poll} wiped the account message`);
    assert.equal(page.document.activeElement, page.element("account-summary"), `focus was lost at poll ${poll}`);
  }
});

test("a page that takes over from the error page takes its focus too", async (t) => {
  let answer = () => failedResponse(503, "The database is unavailable.");
  const page = await bootDashboard(t, { tag: "recovered-page-focus-test", path: "/", fetch: async () => answer() });
  assert.match(page.markup, /<article class="error-banner">The database is unavailable\.<\/article>/);
  // The way back to the overview, which the overview itself does not have.
  page.element("breadcrumb-%2F").focus();
  answer = () => jsonResponse({ queues: [] });
  page.poll();
  await settle();
  assert.equal(page.element("breadcrumb-%2F"), undefined);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus fell to <body> with the link it was on");
});

test("Escape, or focus that moves on, closes the account menu", async (t) => {
  const page = await bootDashboard(t, {
    tag: "account-menu-close-test", path: "/", auth: true, fetch: async () => jsonResponse({ queues: [] }),
  });
  const summary = page.element("account-summary");
  const press = (key) => page.documentHandlers.get("keydown")({ key, preventDefault() {} });
  page.menu.setAttribute("open", "");
  press("Tab");
  summary.focus();
  assert.equal(page.menu.hasAttribute("open"), true, "the menu closed while its own summary took focus");
  // Safari leaves focus on <body> when the menu is clicked open.
  page.document.activeElement = page.document.body;
  press("Escape");
  assert.equal(page.menu.hasAttribute("open"), false, "Escape left the menu open");
  assert.equal(page.document.activeElement, summary, "focus was not handed back to the menu's button");

  page.menu.setAttribute("open", "");
  page.element("queue-name-filter").focus();
  assert.equal(page.menu.hasAttribute("open"), false, "the menu stayed open over the page focus moved on to");
});

test("an answer that is not JSON is reported in the dashboard's own words", async (t) => {
  // What `fetch` hands over once the application's middleware has redirected an expired session to its sign-in page.
  const signInPage = async () => { throw new SyntaxError("Unexpected token '<', \"<!doctype \"... is not valid JSON"); };
  let signedOut = false;
  const page = await bootDashboard(t, {
    tag: "unreadable-answer-test",
    path: "/",
    fetch: async () => (signedOut ? { ok: true, json: signInPage } : jsonResponse({ queues: [] })),
  });
  signedOut = true;
  page.poll();
  await settle();
  assert.equal(
    page.notice.textContent,
    "Refresh failed: The dashboard server sent an answer this page could not read. Try reloading the page.",
  );
});

test("an error page is repainted only when the answer changes", async (t) => {
  let answer = () => failedResponse(500, "internal server error");
  const page = await bootDashboard(t, {
    tag: "error-page-answer-test", path: "/queues/main", fetch: async (url) => answer(url),
  });
  assert.match(page.markup, /<article class="error-banner">internal server error<\/article>/);
  page.poll();
  await settle();
  assert.equal(page.paints, 1, "the same failure rebuilt the error page");

  answer = () => failedResponse(404, "queue not found");
  page.poll();
  await settle();
  assert.equal(page.paints, 2, "a different answer left the old error on screen");
  assert.match(page.markup, /<article class="error-banner">queue not found<\/article>/);

  // The page loads at last, and replaces the error.
  answer = (url) => jsonResponse(url.includes("/workers?") ? { workers: [] } : { jobs: queueJobs(1) });
  page.poll();
  await settle();
  assert.equal(page.paints, 3);
  assert.doesNotMatch(page.markup, /error-banner/);
  assert.match(page.markup, /class="page-content queue-page"/);
});

test("leaving a page cancels its stalled read instead of waiting it out, and reports no error for it", async (t) => {
  const firstId = "11111111-1111-1111-1111-111111111111";
  const secondId = "22222222-2222-2222-2222-222222222222";
  const thirdId = "33333333-3333-3333-3333-333333333333";
  const requests = [];
  const stalled = new Set();
  const thirdRead = Promise.withResolvers();
  const page = await bootDashboard(t, {
    tag: "stalled-read-test",
    path: `/queues/main/jobs/${firstId}`,
    fetch: async (url, { signal } = {}) => {
      requests.push(url);
      const id = url.split("/").at(-1);
      if (id === thirdId) return thirdRead.promise;
      if (!stalled.has(id)) return jobBody(id);
      return stalledRead(signal);
    },
  });
  const painted = page.markup;
  assert.ok(painted.includes(`Job ${firstId}`));

  // The 5s refresh of the first job stalls on the server, holding the one render slot.
  stalled.add(firstId);
  page.poll();
  await settle();
  // A link to the second job, whose read stalls as well. The cancelled refresh rejects without a status, just like one
  // the network dropped (see `retryableFailure`), but nothing failed: the header must not say it did.
  stalled.add(secondId);
  followLink(page, `/queues/main/jobs/${secondId}`);
  assert.equal(page.scroller("page").getAttribute("aria-busy"), "true", "the page being left gave no sign of it");
  await settle();
  assert.ok(requests.some((url) => url.endsWith(secondId)), "the stalled refresh still held the render slot");
  assert.equal(page.notice.hidden, true, "a cancelled refresh was reported as a failed one");

  // Back to the third job before the second has answered. The navigation this cancels did not fail either: the
  // first job stays on screen until the third is ready, where a failed navigation would have put the error page.
  await visit(page, `/queues/main/jobs/${thirdId}`);
  assert.ok(requests.some((url) => url.endsWith(thirdId)), "the stalled navigation still held the render slot");
  assert.equal(page.markup, painted, "a cancelled navigation was shown as an error");

  thirdRead.resolve(jobBody(thirdId));
  await settle();
  assert.ok(page.markup.includes(`Job ${thirdId}`));
  assert.equal(page.paints, 2, "a cancelled read painted something on the way");
});

for (const { status, abortBody, returnToFirst } of [
  { status: 404, abortBody: true, returnToFirst: false },
  { status: 500, abortBody: true, returnToFirst: false },
  { status: 404, abortBody: true, returnToFirst: true },
  { status: 404, abortBody: false, returnToFirst: false },
  { status: 500, abortBody: false, returnToFirst: false },
]) {
  const variant = `${status}-${abortBody ? "aborted" : "late"}-${returnToFirst ? "return" : "leave"}`;
  test(`navigation ignores an obsolete error response body (${variant})`, async (t) => {
    const firstId = "11111111-1111-1111-1111-111111111111";
    const secondId = "22222222-2222-2222-2222-222222222222";
    const errorBody = Promise.withResolvers();
    const destinationRead = Promise.withResolvers();
    const requests = [];
    let refresh = false;
    let serveError = true;
    const page = await bootDashboard(t, {
      tag: `obsolete-error-body-${variant}`,
      path: `/queues/main/jobs/${firstId}`,
      fetch: async (url, { signal } = {}) => {
        requests.push(url);
        if (!refresh) return jobBody(firstId);
        if (!serveError) return destinationRead.promise;
        serveError = false;
        // Headers have arrived, but reading the failed response's body is still pending when navigation starts.
        return {
          ok: false, status, statusText: "",
          json: () => {
            if (abortBody) signal.addEventListener("abort", () => errorBody.reject(signal.reason));
            return errorBody.promise;
          },
        };
      },
    });
    const painted = page.markup;
    refresh = true;
    page.poll();
    await settle();

    page.location.pathname = `/queues/main/jobs/${secondId}`;
    page.windowHandlers.get("popstate")();
    if (returnToFirst) {
      // Returning before the body rejection settles makes a pathname check alone insufficient.
      page.location.pathname = `/queues/main/jobs/${firstId}`;
      page.windowHandlers.get("popstate")();
    }
    if (!abortBody) errorBody.reject(new Error("response body failed after navigation"));
    await settle();

    const destinationId = returnToFirst ? firstId : secondId;
    assert.equal(page.markup, painted, "an obsolete response replaced the page");
    assert.equal(page.notice.hidden, true, "an obsolete response reported a refresh failure");
    assert.equal(page.paints, 1, "an obsolete response repainted the page");
    assert.equal(requests.length, 3, "the destination did not start a fresh read");
    assert.ok(requests.at(-1).endsWith(destinationId), "the obsolete response still held the render slot");
    destinationRead.resolve(jobBody(destinationId));
    await settle();
    assert.ok(page.markup.includes(`Job ${destinationId}`));
    assert.equal(page.notice.hidden, true);
  });
}

for (const scrollKey of ["job-payload", "job-error", "job-details"]) {
  test(`keyboard focus on the ${scrollKey} scroll box survives a repaint`, async (t) => {
    const id = "66666666-6666-6666-6666-666666666666";
    let updates = 0;
    const page = await bootDashboard(t, {
      tag: `scroller-focus-test=${scrollKey}`,
      path: `/queues/main/jobs/${id}`,
      fetch: async () => {
        updates += 1;
        return jobBody(id, {
          status: "running", payload: { key: "value" }, error: "first attempt failed",
          updated_at: `2026-01-01T00:00:0${updates}Z`,
        });
      },
    });
    // A box that overflows is a tab stop in Chrome and Firefox, and has no id to be found again by.
    page.document.activeElement = page.scroller(scrollKey);
    page.poll();
    await settle();
    assert.equal(page.paints, 2, "the job's change did not repaint");
    assert.deepEqual(page.scroller(scrollKey).focusCalls, [{ preventScroll: true }]);

    // Focus outside every scroll box restores none of them.
    page.document.activeElement = { id: "" };
    page.poll();
    await settle();
    assert.equal(page.paints, 3);
    assert.deepEqual(page.scrollers.flatMap((element) => element.focusCalls), []);
  });
}

test("a focused error box hands its focus to the page's crumb once it has nothing to scroll", async (t) => {
  const id = "66666666-6666-6666-6666-666666666666";
  let error = "at frame\n".repeat(400);
  const page = await bootDashboard(t, {
    tag: "shorter-error-focus-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, { status: "running", error }),
  });
  page.document.activeElement = page.scroller("job-error");
  error = "timed out";
  page.poll();
  await settle();
  assert.match(page.markup, /data-scroll-key="job-error">timed out</);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus fell to <body>");
});

for (const [version, suffix] of [["testfp", "?v=testfp"], [null, ""]]) {
  test(`the breadcrumb logo carries the fingerprint the module was loaded with (${version ?? "none"})`, async (t) => {
    const page = await bootDashboard(t, {
      tag: version ? `v=${version}&case=breadcrumb-logo` : "case=breadcrumb-logo-unversioned",
      root: "/admin",
      path: "/admin",
      fetch: async () => jsonResponse({ queues: [] }),
    });
    // `/static/` files are cached for an hour, and only a fingerprinted URL is fetched afresh after an upgrade.
    const assets = [...page.markup.matchAll(/(?:src|href)="([^"]*\/static\/[^"]*)"/g)].map(([, href]) => href);
    assert.deepEqual(assets, [`/admin/static/favicon.svg${suffix}`]);
  });
}

test("a same-page action is not held back by a text selection that a poll waits for", async (t) => {
  const selection = textSelection();
  const requests = [];
  let workers = [];
  const page = await bootDashboard(t, {
    tag: "selection-filter-test",
    path: "/queues/main",
    selection,
    fetch: async (url) => {
      requests.push(url);
      return jsonResponse(url.includes("/workers?") ? { workers } : { jobs: queueJobs(3) });
    },
  });
  assert.equal(page.paints, 1);
  // Nothing selected, nothing dropped: a caret, such as the one in a search box, reads as a collapsed selection.
  await clickOn(page, "button[data-kind]", { kind: "job" });
  await settle();
  assert.equal(selection.drops, 0);

  // The operator is copying something off the page: a poll waits rather than replacing the text under the selection.
  selection.isCollapsed = false;
  workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.equal(page.paints, 1, "a poll replaced the selected text");

  // A filter is a request for a new page, which no selection should hold back. Its render answers the held poll too.
  const listings = jobListings(requests).length;
  await clickOn(page, "button[data-status]", { status: "failed" });
  await settle();
  assert.equal(jobListings(requests).length, listings + 1, "the held poll fetched the filtered page a second time");
  assert.equal(lastListing(requests).searchParams.get("status"), "failed");
  assert.match(page.markup, /id="status-filter-failed"[^>]* aria-pressed="true"/);
  assert.equal(selection.drops, 1);
});

test("a repaint deferred for a selection lands as soon as the selection goes", async (t) => {
  const selection = textSelection();
  let workers = [];
  const page = await bootDashboard(t, {
    tag: "selection-flush-test",
    path: "/queues/main",
    selection,
    fetch: async (url) => jsonResponse(url.includes("/workers?") ? { workers } : { jobs: queueJobs(3) }),
  });
  selection.isCollapsed = false;
  workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.equal(page.paints, 1);
  selection.isCollapsed = true;
  page.documentHandlers.get("selectionchange")?.();
  await settle();
  assert.equal(page.paints, 2, "the deferred repaint waited for the next poll");
  assert.match(page.markup, /id="row-worker-worker-1"/);
});

test("a page returned to before the next one painted is painted again, text selected or not", async (t) => {
  const id = "77777777-7777-7777-7777-777777777777";
  const selection = textSelection();
  const page = await bootDashboard(t, {
    tag: "selection-return-test",
    path: `/queues/main/jobs/${id}`,
    selection,
    fetch: async (url, { signal } = {}) => (url.endsWith(id) ? jobBody(id) : stalledRead(signal)),
  });
  selection.isCollapsed = false;
  await visit(page, "/queues/main");
  assert.equal(page.element("action-retry").disabled, true);
  await visit(page, `/queues/main/jobs/${id}`);
  assert.equal(page.scroller("page").getAttribute("aria-busy"), null, "the page stayed busy");
  assert.equal(page.element("action-retry").disabled, false, "Retry stayed off on the page it came back to");

  // An active pointer or scroll gesture on the page being left does not hold back returning to it either.
  selection.isCollapsed = true;
  await visit(page, "/queues/main");
  page.handlers.get("pointerdown")();
  page.handlers.get("scroll")();
  await visit(page, `/queues/main/jobs/${id}`);
  assert.equal(page.scroller("page").getAttribute("aria-busy"), null, "a gesture held back the return paint");
  assert.equal(page.element("action-retry").disabled, false, "Retry stayed off under an active gesture");
});

test("text selected before a click into a search box holds back nothing", async (t) => {
  const selection = textSelection();
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "selection-search-test",
    path: "/queues/main",
    selection,
    fetch: twoPages(requests),
  });
  // Firefox still reports the selection then, though it no longer shows it.
  const selectAndSearch = () => {
    selection.isCollapsed = false;
    page.element("job-name-filter").focus();
  };
  selectAndSearch();
  page.poll();
  await settle();
  assert.equal(jobListings(requests).length, 2, "a poll waited for a selection nobody sees");

  // It shows it again once the focus moves on, so typing gives it up, and so does Enter.
  typeName(page, "email");
  await settle();
  assert.ok(page.list(), "the suggestions never opened");
  assert.equal(selection.drops, 1);
  selectAndSearch();
  await submitJobName(page);
  assert.equal(lastListing(requests).searchParams.get("name"), "email");
  assert.equal(selection.drops, 2);
});

test("a poll does not wait for text selected before a click into the queue search", async (t) => {
  const selection = textSelection();
  let reads = 0;
  const page = await bootDashboard(t, {
    tag: "selection-queue-search-test",
    path: "/",
    selection,
    fetch: async () => {
      reads += 1;
      return jsonResponse({ queues: [] });
    },
  });
  selection.isCollapsed = false;
  page.element("queue-name-filter").focus();
  page.poll();
  await settle();
  assert.equal(reads, 2);
});

test("paging is not held back by a text selection", async (t) => {
  const selection = textSelection();
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "selection-pager-test",
    path: "/queues/main",
    selection,
    fetch: twoPages(requests),
  });
  assert.match(page.markup, /Showing 1-25/);
  selection.isCollapsed = false;
  await clickOn(page, "button[data-page]", { pager: "jobs", page: "1" });
  await settle();
  assert.ok(lastListing(requests).searchParams.has("cursor_id"), "Next asked for nothing");
  assert.match(page.markup, /Showing 26-50/);
});

test("an applied Abort repaints the job even with text selected on the page", async (t) => {
  const id = "77777777-7777-7777-7777-777777777777";
  const selection = textSelection();
  let status = "queued";
  const page = await bootDashboard(t, {
    tag: "selection-abort-test",
    path: `/queues/main/jobs/${id}`,
    selection,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        status = "aborted";
        return jsonResponse({ aborted: true });
      }
      return jobBody(id, { status, attempts: 0, payload: { to: "someone@example.com" } });
    },
  });
  assert.match(page.markup, /<span class="status queued">/);
  // The copy this deferral exists for: part of the payload, selected, then Abort, confirmed.
  selection.isCollapsed = false;
  await clickOn(page, "button[data-action]", { action: "abort" });
  await clickOn(page, "button[data-confirm-abort]", {});
  await settle();
  assert.match(page.markup, /<span class="status aborted">/, "the aborted job still showed as queued");
  assert.match(page.markup, /id="action-retry"[^>]* data-action="retry"\s*>/);
});

test("a poll waits for a scroll in progress, and a navigation does not", async (t) => {
  const id = "99999999-9999-9999-9999-999999999999";
  let attempts = 0;
  const page = await bootDashboard(t, {
    tag: "scroll-deferral-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url) => (url.includes("/jobs?") || url.includes("/workers?")
      ? jsonResponse({ jobs: [], workers: [] })
      : jsonResponse({ job: {
        id, queue: "main", name: "test", kind: "job", status: "running", attempts: attempts += 1, refunds: 0, max_attempts: 9,
        priority: 0,
      } })),
  });
  assert.equal(page.paints, 1);

  // Rebuilding the box that is being scrolled would end the gesture and its momentum.
  page.handlers.get("scroll")();
  page.handlers.get("scroll")();
  assert.equal(page.timers.size, 1, "the scroll was taken to end before it stopped");
  page.poll();
  await settle();
  assert.equal(page.paints, 1, "a poll repainted the page mid-scroll");

  // The timer that ends the scroll brings the repaint it held back, not the next poll.
  page.runTimers();
  await settle();
  assert.equal(page.paints, 2, "the held-back repaint never landed");

  page.handlers.get("scroll")();
  await visit(page, "/queues/main");
  assert.match(page.markup, /class="page-content queue-page"/, "a scroll held back a navigation");
});

test("a poll that brings the page back waits for a press or a selection on the error page to end", async (t) => {
  const selection = textSelection();
  const holds = {
    press: [
      (page) => page.handlers.get("pointerdown")(),
      (page) => page.documentHandlers.get("pointerup")({ type: "pointerup" }),
    ],
    selection: [
      () => { selection.isCollapsed = false; },
      (page) => {
        selection.isCollapsed = true;
        page.documentHandlers.get("selectionchange")();
      },
    ],
  };
  for (const [name, [begin, end]] of Object.entries(holds)) {
    let up = false;
    const page = await bootDashboard(t, {
      tag: `error-page-${name}-test`,
      path: "/",
      selection,
      fetch: async () => (up ? jsonResponse({ queues: [] }) : failedResponse(503, "starting")),
    });
    begin(page);
    up = true;
    page.poll();
    await settle();
    assert.match(page.markup, /class="error-banner"/, `the page was replaced under the ${name}`);
    end(page);
    page.runTimers(0);
    await settle();
    assert.doesNotMatch(page.markup, /class="error-banner"/);
  }
});

// A pointer pressed on a control, or Space held down on one, and let go anywhere on the page.
const presses = {
  pointer: { press: (page) => page.handlers.get("pointerdown")(), release: { type: "pointerup" } },
  space: {
    press: (page, target) => page.handlers.get("keydown")({ key: " ", target }),
    release: { type: "keyup", key: " " },
  },
};

for (const [name, { press, release }] of Object.entries(presses)) {
  test(`a poll waits for a ${name} press to end, so that the pressed control still gets its click`, async (t) => {
    let workers = [];
    const page = await bootDashboard(t, {
      tag: `${name}-press-test`,
      path: "/queues/main",
      fetch: async (url) => jsonResponse(url.includes("/workers?") ? { workers } : { jobs: queueJobs(3) }),
    });
    assert.equal(page.paints, 1);
    press(page, page.element("status-filter-failed"));
    // Neither the end of a scroll nor another key let go of is the end of the press.
    page.handlers.get("scroll")();
    page.runTimers(150);
    page.documentHandlers.get("keyup")({ type: "keyup", key: "Shift" });
    page.runTimers(0);
    workers = [{ id: "worker-1", stats: { complete: 1 } }];
    page.poll();
    await settle();
    assert.equal(page.paints, 1, "a poll replaced the pressed control");

    // The click comes before the timer.
    page.documentHandlers.get(release.type)(release);
    await settle();
    assert.equal(page.paints, 1, "the control was replaced between the release and the click");
    page.runTimers(0);
    await settle();
    assert.equal(page.paints, 2, "the release did not end the press");

    // The page may never hear of a release, such as that of a press on a scroll bar.
    press(page, page.element("status-filter-failed"));
    workers = [];
    page.poll();
    page.runTimers(1000);
    await settle();
    assert.equal(page.paints, 3, "a press without a release held repaints back for good");
  });
}

test("a key let go of with nothing held does not hold back the answer that lands next", async (t) => {
  let workers = [];
  const page = await bootDashboard(t, {
    tag: "stray-release-test",
    path: "/queues/main",
    fetch: async (url) => jsonResponse(url.includes("/workers?") ? { workers } : { jobs: queueJobs(3) }),
  });
  workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  page.documentHandlers.get("keyup")({ type: "keyup", key: "Enter" });
  await settle();
  assert.equal(page.paints, 2);
});

test("the answer to one filter waits for a press on the next", async (t) => {
  const requests = [];
  let held;
  const page = await bootDashboard(t, {
    tag: "press-during-answer-test",
    path: "/queues/main",
    fetch: async (url) => {
      requests.push(url);
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      await held?.promise;
      return jsonResponse({ jobs: queueJobs(3) });
    },
  });
  held = Promise.withResolvers();
  void clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  const next = page.element("status-filter-aborted");
  page.handlers.get("pointerdown")();
  held.resolve();
  await settle();
  assert.equal(next.isConnected, true, "the pressed filter was replaced");
  page.documentHandlers.get("pointerup")({ type: "pointerup" });
  void clickElement(page, next, "button[data-status]");
  page.runTimers(0);
  await settle();
  assert.equal(lastListing(requests).searchParams.get("status"), "failed,aborted");
  assert.match(page.markup, /id="status-filter-aborted"[^>]* aria-pressed="true"/);
});

test("Next pages on from the rows on screen, not from a listing that was held back", async (t) => {
  const selection = textSelection();
  const requests = [];
  let listed = 0;
  let inFlight;
  const page = await bootDashboard(t, {
    tag: "held-back-listing-test",
    path: "/queues/main",
    selection,
    fetch: async (url) => {
      requests.push(url);
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      const jobs = queueJobs(25, listed);
      await inFlight?.promise;
      return jsonResponse({ jobs, next_cursor: { enqueued_at: "2026-01-01T00:00:00Z", id: jobs.at(-1).id } });
    },
  });
  const lastOnScreen = queueJobs(25).at(-1).id;
  assert.match(page.markup, new RegExp(lastOnScreen));

  // Ten jobs later, a poll is on its way when the operator starts to select something.
  listed = 10;
  inFlight = Promise.withResolvers();
  page.poll();
  await settle();
  selection.isCollapsed = false;
  inFlight.resolve();
  await settle();
  assert.equal(page.paints, 1);

  await clickOn(page, "button[data-page]", { pager: "jobs", page: "1" });
  await settle();
  assert.equal(lastListing(requests).searchParams.get("cursor_id"), lastOnScreen, "Next skipped jobs nobody saw");
});

test("a status filter clicked while One-Off gives way to Cron filters the cron jobs", async (t) => {
  const requests = [];
  let held;
  const page = await bootDashboard(t, {
    tag: "filter-during-switch-test",
    path: "/queues/main",
    fetch: async (url) => {
      requests.push(url);
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      await held?.promise;
      return jsonResponse({ jobs: queueJobs(3) });
    },
  });
  const filter = (status) => page.element(`status-filter-${status}`);
  await clickElement(page, filter("queued"), "button[data-status]");
  await settle();
  assert.equal(filter("queued").getAttribute("aria-pressed"), "true");

  held = Promise.withResolvers();
  void clickOn(page, "button[data-kind]", { kind: "cron" });
  assert.equal(filter("queued").getAttribute("aria-pressed"), "false", "the One-Off filter showed as the Cron one");
  void clickElement(page, filter("failed"), "button[data-status]");
  assert.equal(filter("failed").getAttribute("aria-pressed"), "true");
  held.resolve();
  await settle();
  assert.equal(lastListing(requests).searchParams.get("kind"), "cron");
  assert.equal(lastListing(requests).searchParams.get("status"), "failed");

  await clickOn(page, "button[data-kind]", { kind: "job" });
  await settle();
  assert.equal(lastListing(requests).searchParams.get("status"), "queued", "One-Off took the filter meant for Cron");
});

test("the name search, focus and the pager belong to Cron as soon as it takes over from One-Off", async (t) => {
  const requests = [];
  const listing = twoPages(requests);
  let held;
  const page = await bootDashboard(t, {
    tag: "search-during-switch-test",
    path: "/queues/main",
    fetch: async (url, options) => {
      const answer = await listing(url, options);
      if (url.includes("/jobs?")) await held?.promise;
      return answer;
    },
  });
  typeName(page, "email");
  await settle();
  await submitJobName(page);

  held = Promise.withResolvers();
  void clickOn(page, "button[data-kind]", { kind: "cron" });
  const input = page.element("job-name-filter");
  assert.equal(input.value, "", "the One-Off search showed as the Cron one");
  void clickElement(page, page.element("pager-jobs-next"), "button[data-page]");
  input.focus();
  input.value = "nightly";
  page.handlers.get("input")({ target: input });
  void submitJobName(page);
  held.resolve();
  await settle();
  assert.equal(lastListing(requests).searchParams.get("kind"), "cron");
  assert.equal(lastListing(requests).searchParams.get("name"), "nightly");
  assert.equal(page.element("job-name-filter").value, "nightly");
  assert.equal(page.document.activeElement?.id, "job-name-filter", "focus fell to <body>");

  await clickOn(page, "button[data-kind]", { kind: "job" });
  await settle();
  assert.equal(lastListing(requests).searchParams.get("name"), "email", "One-Off took the name meant for Cron");
  assert.equal(lastListing(requests).searchParams.has("cursor_id"), false, "a click on its old pager paged One-Off");
});

test("the switch to Cron on another queue does not show the last queue's filter", async (t) => {
  let held;
  const page = await bootDashboard(t, {
    tag: "switch-on-another-queue-test",
    path: "/queues/first",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      await held?.promise;
      return jsonResponse({ jobs: queueJobs(1) });
    },
  });
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  await settle();
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await clickOn(page, "button[data-kind]", { kind: "job" });
  await settle();
  await visit(page, "/queues/second");

  held = Promise.withResolvers();
  void clickOn(page, "button[data-kind]", { kind: "cron" });
  assert.equal(page.element("status-filter-failed").getAttribute("aria-pressed"), "false");
  held.resolve();
  await settle();
  assert.match(page.markup, /id="status-filter-failed"[^>]* aria-pressed="false"/);
});

test("a page turn from a scrolled table lands with the first answer", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, { tag: "scrolled-page-turn-test", path: "/queues/main", fetch: twoPages(requests) });
  void clickElement(page, page.element("pager-jobs-next"), "button[data-page]");
  // The turn puts the table back at its top, which the browser reports as a scroll like any other.
  page.handlers.get("scroll")();
  await settle();
  assert.match(page.markup, /Showing 26-50/, "the page's own scroll held its answer back");
  page.runTimers();
  await settle();
  assert.equal(jobListings(requests).length, 2, "the listing was fetched again");
});

test("a filter cancels the poll it supersedes instead of waiting it out", async (t) => {
  const requests = [];
  let stalled = false;
  const page = await bootDashboard(t, {
    tag: "superseded-poll-test", path: "/queues/main", fetch: twoPages(requests, () => stalled),
  });
  stalled = true;
  page.poll();
  await settle();
  void clickElement(page, page.element("status-filter-queued"), "button[data-status]");
  await settle();
  assert.equal(page.notice.hidden, true, "the cancelled poll was reported as a failure");
  stalled = false;
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await settle();
  assert.equal(jobListings(requests).length, 4, "the filtered listing was not requested");
  assert.equal(lastListing(requests).searchParams.get("status"), "queued,failed");
  assert.match(page.markup, /id="status-filter-failed"[^>]* aria-pressed="true"/);
});

test("clearing a committed name filter lists every job again, once, even when focus moves on at once", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, { tag: "cleared-filter-test", path: "/queues/main", fetch: twoPages(requests) });
  for (const [how, next] of [
    ["focus moving on at once", () => page.element("status-filter-failed").focus()],
    ["a pause in the empty box", () => page.runTimers()],
  ]) {
    typeName(page, "email");
    await settle();
    await submitJobName(page);
    assert.equal(lastListing(requests).searchParams.get("name"), "email");
    const listings = jobListings(requests).length;

    const input = page.element("job-name-filter");
    input.value = "";
    page.handlers.get("input")({ target: input });
    next();
    await settle();
    assert.equal(lastListing(requests).searchParams.has("name"), false, `the table kept its old filter after ${how}`);
    assert.equal(jobListings(requests).length, listings + 1, `the jobs were listed twice after ${how}`);
  }
});

test("a picked name fills the box and closes its list before the listing lands", async (t) => {
  let listing;
  const page = await bootDashboard(t, {
    tag: "picked-name-test",
    path: "/queues/main",
    fetch: (url) => {
      if (url.includes("/job-names?")) return Promise.resolve(jsonResponse({ names: ["email"] }));
      if (url.includes("/workers?")) return Promise.resolve(jsonResponse({ workers: [] }));
      return listing?.promise ?? Promise.resolve(jsonResponse({ jobs: queueJobs(1) }));
    },
  });
  typeName(page, "em");
  await settle();
  const list = page.list();
  assert.ok(list, "the list never opened");
  listing = Promise.withResolvers();
  void clickOn(page, "button[data-job-name]", { jobName: "email" });
  await settle();
  const input = page.element("job-name-filter");
  assert.equal(list.removed, true, "the list stayed over the rows while the listing loaded");
  assert.equal(input.value, "email");
  assert.equal(input.getAttribute("aria-expanded"), "false");
  assert.equal(page.document.activeElement, input);
  listing.resolve(jsonResponse({ jobs: [] }));
  await settle();
});

test("an applied Abort cancels a read that started before it", async (t) => {
  const id = "cccccccc-0000-7000-8000-000000000002";
  let status = "queued";
  let stalled = false;
  const page = await bootDashboard(t, {
    tag: "abort-overtakes-poll-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        status = "aborted";
        return jsonResponse({ aborted: true });
      }
      if (!stalled) return jobBody(id, { status });
      return stalledRead(options.signal);
    },
  });
  stalled = true;
  page.poll();
  await settle();
  stalled = false;
  await clickOn(page, "button[data-action]", { action: "abort" });
  await clickOn(page, "button[data-confirm-abort]", {});
  await settle();
  assert.match(page.markup, /<span class="status aborted">/, "the repaint waited for the older read");
});

test("a failure without a reason names the status it came with", async (t) => {
  // A proxy's own error page is not JSON, or it is JSON without anything in it.
  const bodies = { html: async () => { throw new SyntaxError("not JSON"); }, null: async () => null };
  for (const [name, json] of Object.entries(bodies)) {
    let down = false;
    const page = await bootDashboard(t, {
      tag: `proxy-error-${name}-test`,
      path: "/",
      // HTTP/2 has no reason phrase.
      fetch: async () => (down ? { ok: false, status: 502, statusText: "", json } : jsonResponse({ queues: [] })),
    });
    down = true;
    page.poll();
    await settle();
    assert.equal(page.notice.textContent, "Refresh failed: The dashboard server answered with an error (502).");
  }
});

test("a server that cannot be reached is named as the cause", async (t) => {
  let down = false;
  const page = await bootDashboard(t, {
    tag: "unreachable-server-test",
    path: "/",
    fetch: async () => {
      if (down) throw new TypeError("Failed to fetch");
      return jsonResponse({ queues: [] });
    },
  });
  down = true;
  page.poll();
  await settle();
  assert.equal(page.notice.textContent, "Refresh failed: The dashboard server could not be reached.");
});

test("a server that stops answering is reported once the read runs out of time, and polled again", async (t) => {
  const limits = [];
  t.mock.method(AbortSignal, "timeout", (delay) => {
    const limit = new AbortController();
    limits.push({ delay, expire: () => limit.abort(new DOMException("timed out", "TimeoutError")) });
    return limit.signal;
  });
  let silent = false;
  const page = await bootDashboard(t, {
    tag: "silent-server-test",
    path: "/",
    fetch: async (_url, { signal }) => (silent ? stalledRead(signal) : jsonResponse({ queues: [] })),
  });
  silent = true;
  page.poll();
  await settle();
  assert.equal(page.notice.hidden, true);
  assert.ok(limits.at(-1).delay > 30_000, "the page gave up before the server's own time limit");
  assert.ok(limits.at(-1).delay < 60_000, "the page showed old data for a minute or more without a word");
  limits.at(-1).expire();
  await settle();
  assert.equal(page.notice.textContent, "Refresh failed: The dashboard server did not answer in time.");
  silent = false;
  page.poll();
  await settle();
  assert.equal(page.notice.hidden, true);
});

test("a server allowed longer for a request gets longer to answer one", async (t) => {
  const limits = [];
  t.mock.method(AbortSignal, "timeout", (delay) => {
    limits.push(delay);
    return new AbortController().signal;
  });
  const id = "44444444-4444-4444-4444-444444444444";
  const page = await bootDashboard(t, {
    tag: "raised-request-timeout-test", path: `/queues/main/jobs/${id}`, requestTimeout: 300_000,
    fetch: async (_url, { method }) => (method === "POST" ? jsonResponse({ retried: false }) : jobBody(id)),
  });
  await clickElement(page, page.element("action-retry"), "button[data-action]");
  await settle();
  assert.deepEqual(limits.filter((delay) => delay <= 300_000), [], "the page gave up before the server did");
  assert.equal(limits.length, 3);
});

test("an answer that stalls after its headers is reported as late, not as unreadable", async (t) => {
  let expire;
  t.mock.method(AbortSignal, "timeout", () => {
    const limit = new AbortController();
    expire = () => limit.abort(new DOMException("timed out", "TimeoutError"));
    return limit.signal;
  });
  let stalled = false;
  const page = await bootDashboard(t, {
    tag: "stalled-body-test",
    path: "/",
    fetch: async (_url, { signal }) => (stalled
      ? { ok: true, json: () => stalledRead(signal) }
      : jsonResponse({ queues: [] })),
  });
  stalled = true;
  page.poll();
  await settle();
  expire();
  await settle();
  assert.equal(page.notice.textContent, "Refresh failed: The dashboard server did not answer in time.");
});

test("a server that takes too long is not taken for a page that was left, whatever the browser calls it", async (t) => {
  let expire;
  t.mock.method(AbortSignal, "timeout", () => {
    const limit = new AbortController();
    expire = () => limit.abort(new DOMException("timed out", "TimeoutError"));
    return limit.signal;
  });
  const late = "The dashboard server did not answer in time.";
  const unsure = `${late} Your request may still take effect.`;
  const refused = "The dashboard server answered with an error (503).";
  // What stalls, and what the page then says about a refresh and about an action.
  const stalls = {
    request: [plainlyStalledRead, late, unsure],
    answer: [(signal) => {
      const body = () => plainlyStalledRead(signal);
      return { ok: true, json: body, text: body };
    }, late, unsure],
    refusal: [(signal) => ({ ok: false, status: 503, json: () => plainlyStalledRead(signal) }), refused, refused],
  };
  const id = "44444444-4444-4444-4444-444444444444";
  for (const [name, [stall, refreshed, acted]] of Object.entries(stalls)) {
    let stalled = false;
    const page = await bootDashboard(t, {
      tag: `plain-abort-${name}-test`,
      path: `/queues/main/jobs/${id}`,
      fetch: async (_url, { signal }) => (stalled ? stall(signal) : jobBody(id)),
    });
    stalled = true;
    page.poll();
    await settle();
    expire();
    await settle();
    assert.equal(page.notice.textContent, `Refresh failed: ${refreshed}`);

    void clickElement(page, page.element("action-retry"), "button[data-action]");
    await settle();
    expire();
    await settle();
    assert.equal(page.actionMessage.querySelector(".action-message-text").textContent, acted);
  }
});

test("a body the server could not parse is printed as it came, not as a string", async (t) => {
  const id = "44444444-4444-4444-4444-444444444444";
  const page = await bootDashboard(t, {
    tag: "unparsed-body-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, { payload: '[["a"]]', payload_unparsed: true, result: "text" }),
  });
  assert.match(page.markup, /data-scroll-key="job-payload">\[\[&quot;a&quot;\]\]<\/pre>/);
  assert.match(page.markup, /data-scroll-key="job-result">&quot;text&quot;<\/pre>/);
});

test("a body and an error the server cut short are printed as they came, and say so", async (t) => {
  const id = "44444444-4444-4444-4444-444444444444";
  const page = await bootDashboard(t, {
    tag: "truncated-body-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, {
      payload: '{"a": "b', payload_truncated: true, error: "at frame", error_truncated: true,
    }),
  });
  const cut = '<span class="truncated">… truncated</span>';
  assert.ok(page.markup.includes(`data-scroll-key="job-payload">{&quot;a&quot;: &quot;b${cut}</pre>`));
  assert.ok(page.markup.includes(`data-scroll-key="job-error">at frame${cut}</div>`));
});

test("a cut body, a suggested name, a cron expression and an error page are text as well", async (t) => {
  const hostile = `<img src=x onerror=alert(1)>"'&`;
  const id = "99999999-9999-9999-9999-999999999999";
  const detail = await bootDashboard(t, {
    tag: "hostile-cut-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, {
      payload: hostile, payload_truncated: true, result: hostile, result_unparsed: true,
    }),
  });
  assert.match(detail.markup, /… truncated/);
  assert.doesNotMatch(detail.markup, /<img src=x/);

  const page = await bootDashboard(t, {
    tag: "hostile-suggestion-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/job-names?")) return jsonResponse({ names: [hostile] });
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return jsonResponse({ jobs: queueJobs(1).map((job) => ({ ...job, cron_expr: hostile })) });
    },
  });
  typeName(page, '"img');
  await settle();
  assert.ok(page.list(), "the suggestions never opened");
  assert.doesNotMatch(page.markup, /<img src=x|value=""img/);
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  await settle();
  assert.match(page.markup, /Schedule \(UTC\)/);
  assert.doesNotMatch(page.markup, /<img src=x/);

  const failed = await bootDashboard(t, {
    tag: "hostile-error-test", path: "/", fetch: async () => failedResponse(404, hostile),
  });
  assert.match(failed.markup, /error-banner/);
  assert.doesNotMatch(failed.markup, /<img src=x/);
});

test("a poll that comes due during a slow render is skipped, not queued", async (t) => {
  let requests = 0;
  let answer = Promise.withResolvers();
  answer.resolve(jsonResponse({ queues: [] }));
  const page = await bootDashboard(t, {
    tag: "slow-poll-test", path: "/", fetch: () => { requests += 1; return answer.promise; },
  });
  assert.equal(requests, 1);
  answer = Promise.withResolvers();
  page.poll();
  page.poll();
  answer.resolve(jsonResponse({ queues: [] }));
  await settle();
  assert.equal(requests, 2, "the skipped poll ran as soon as the slow one ended");
  page.poll();
  await settle();
  assert.equal(requests, 3, "polling stopped");
});

test("a hidden tab does not poll, and refreshes as soon as it is shown again", async (t) => {
  let requests = 0;
  const page = await bootDashboard(t, {
    tag: "hidden-tab-test", path: "/", fetch: async () => { requests += 1; return jsonResponse({ queues: [] }); },
  });
  const show = async (visibilityState) => {
    page.document.visibilityState = visibilityState;
    page.documentHandlers.get("visibilitychange")();
    await settle();
  };
  await show("hidden");
  page.poll();
  await settle();
  assert.equal(requests, 1, "a hidden tab asked the server for a page nobody sees");
  await show("visible");
  assert.equal(requests, 2, "the tab shown again waited for its next poll");
});

test("a drag that selects text in a row keeps the selection instead of opening the row's page", async (t) => {
  const jobs = queueJobs(2);
  const selection = textSelection();
  const page = await bootDashboard(t, {
    tag: "row-selection-test",
    path: "/queues/main",
    selection,
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs });
      const job = jobs.find(({ id }) => url.endsWith(id));
      return jsonResponse({ job: { ...job, queue: "main", kind: "job", priority: 0 } });
    },
  });
  const row = (job) => page.element(`row-entry-${job.id}`);
  // The click a browser fires when the button goes down and comes up again inside one row.
  const clickRow = (job) => page.handlers.get("click")({
    target: { closest: (selector) => (selector === "tr[data-row-nav]" ? row(job) : null) },
    button: 0,
    preventDefault() {},
  });

  // A drag across the first job's name ends in a click on its row, with that name selected.
  selection.isCollapsed = false;
  selection.containsNode = (node, partly) => partly === true && node === row(jobs[0]);
  await clickRow(jobs[0]);
  await settle();
  assert.equal(page.location.pathname, "/queues/main", "the drag opened the row's page");
  assert.equal(selection.drops, 0, "the selection was dropped");

  // Text selected outside a row holds back no click on it.
  await clickRow(jobs[1]);
  await settle();
  assert.equal(page.location.pathname, `/queues/main/jobs/${jobs[1].id}`);

  // Nor does the collapsed caret a plain click leaves.
  await visit(page, "/queues/main");
  selection.isCollapsed = true;
  await clickRow(jobs[0]);
  await settle();
  assert.equal(page.location.pathname, `/queues/main/jobs/${jobs[0].id}`);
});

// A queue page of `page.jobs` whose job name search suggests `names`, and lists `page.workers` from the next poll on.
// With `answers`, each request for names waits there until the test answers it; `asked` collects their parameters.
const bootSearch = async (t, tag, names, { answers, asked } = {}) => {
  const jobs = queueJobs(3);
  let page;
  page = await bootDashboard(t, {
    tag,
    path: "/queues/main",
    fetch: (url) => {
      if (url.includes("/job-names?")) {
        asked?.push(new URL(url, "http://localhost").searchParams);
        const answer = () => jsonResponse({ names });
        return answers ? new Promise((resolve) => answers.push(() => resolve(answer()))) : Promise.resolve(answer());
      }
      if (url.includes("/workers?")) return Promise.resolve(jsonResponse({ workers: page?.workers ?? [] }));
      if (url.includes("/jobs?")) return Promise.resolve(jsonResponse({ jobs }));
      const job = jobs.find(({ id }) => url.endsWith(id));
      return Promise.resolve(jsonResponse({ job: { ...job, queue: "main", kind: "job", priority: 0 } }));
    },
  });
  return Object.assign(page, { jobs, workers: [] });
};

// More names than the list's 14rem shows at once.
const sevenNames = Array.from({ length: 7 }, (_, index) => `job-${index}`);

// Types `query` into the job name search, with focus there, and runs the debounce that asks for suggestions.
const typeName = (page, query) => {
  const input = page.element("job-name-filter");
  input.focus();
  input.value = query;
  page.handlers.get("input")({ target: input });
  page.runTimers();
};

// Submits the job name search, as Enter in it does, committing what it holds as the filter.
const submitJobName = async (page) => {
  await page.handlers.get("submit")({
    target: { matches: (selector) => [".search-filter", ".job-name-search"].includes(selector) },
    preventDefault() {},
  });
  await settle();
};

test("a press that closes the open suggestions still gets its click", async (t) => {
  const page = await bootSearch(t, "press-closes-suggestions-test", ["job-1"]);
  typeName(page, "job");
  await settle();
  assert.ok(page.list(), "the list never opened");
  const filter = page.element("status-filter-failed");
  page.handlers.get("pointerdown")();
  filter.focus();
  assert.equal(page.list(), undefined, "focus moving on left the list open");
  page.workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.equal(filter.isConnected, true, "a poll replaced the pressed control");
});

test("a poll waits for a scroll that follows the closing of the suggestions", async (t) => {
  const page = await bootSearch(t, "scroll-after-suggestions-test", ["job-1"]);
  typeName(page, "job");
  await settle();
  page.handlers.get("keydown")({ target: page.element("job-name-filter"), key: "Escape", preventDefault() {} });
  assert.equal(page.list(), undefined, "Escape left the list open");
  const { paints } = page;
  page.handlers.get("scroll")();
  page.poll();
  await settle();
  assert.equal(page.paints, paints, "a poll repainted the page mid-scroll");
  page.runTimers();
  await settle();
  assert.equal(page.paints, paints + 1, "the paint that brings the page back in line never landed");
});

test("the same search opens the suggestions again after Escape", async (t) => {
  const page = await bootSearch(t, "suggestions-again-test", ["job-1"]);
  for (const time of ["first", "second"]) {
    typeName(page, "job");
    await settle();
    assert.ok(page.list(), `the list did not open the ${time} time`);
    page.handlers.get("keydown")({ target: page.element("job-name-filter"), key: "Escape", preventDefault() {} });
    assert.equal(page.list(), undefined);
  }
});

test("a name search without suggestions asks for nothing else, and leaves Escape to the search box", async (t) => {
  for (const [how, answer] of [["none", jsonResponse({ names: [] })], ["failed", failedResponse(503, "busy")]]) {
    const requests = [];
    const page = await bootDashboard(t, {
      tag: `no-suggestions-${how}-test`,
      path: "/queues/main",
      fetch: async (url) => {
        requests.push(url);
        if (url.includes("/job-names?")) return answer;
        return jsonResponse(url.includes("/workers?") ? { workers: [] } : { jobs: queueJobs(3) });
      },
    });
    requests.length = 0;
    typeName(page, "zzz");
    await settle();
    assert.deepEqual([requests.length, page.paints], [1, 1], how);
    page.handlers.get("keydown")({
      target: page.element("job-name-filter"), key: "Escape",
      preventDefault() { assert.fail(`${how}: the first Escape did not clear the box`); },
    });
  }
});

test("editing a search removes old suggestions before keyboard selection can commit them", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, { tag: "search-edit-test", path: "/queues/main", fetch: twoPages(requests) });
  typeName(page, "em");
  await settle();
  assert.equal(page.options().length, 1);

  // The next search is still debouncing, but the old options must already be gone.
  const input = page.element("job-name-filter");
  input.value = "sms";
  page.handlers.get("input")({ target: input });
  page.handlers.get("keydown")({ target: input, key: "ArrowDown", preventDefault() {} });
  await submitJobName(page);
  assert.equal(lastListing(requests).searchParams.get("name"), "sms");
  assert.equal(page.element("job-name-filter").getAttribute("aria-expanded"), "false");
});

test("repaints and the suggestion keys wait for an IME composition in the search box to end", async (t) => {
  const page = await bootSearch(t, "composition-test", ["東京"]);
  const input = page.element("job-name-filter");
  input.focus();
  const painted = page.paints;

  // A Japanese reading waits in the input for conversion; replacing the input ends the composition.
  page.handlers.get("compositionstart")({ target: input });
  input.value = "とうきょう";
  page.handlers.get("input")({ target: input, isComposing: true });
  page.runTimers();
  await settle();
  page.workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.equal(page.paints, painted, "a repaint replaced the input mid-composition");

  // The suggestions have landed, but mid-composition the arrows pick the IME's candidates.
  let prevented = false;
  page.handlers.get("keydown")({
    target: input, key: "ArrowDown", isComposing: true, preventDefault() { prevented = true; },
  });
  assert.equal(prevented, false, "the arrow key was taken from the IME");

  page.handlers.get("compositionend")({ target: input });
  await settle();
  assert.ok(page.paints > painted, "the deferred repaint never ran");
  assert.match(page.markup, /value="とうきょう"/);
  assert.match(page.markup, /data-job-name="東京"/);
});

test("a name-suggestion answer opens no list once focus has left the search box", async (t) => {
  const answers = [];
  const page = await bootSearch(t, "suggestion-focus-gone-test", ["job-1", "job-2"], { answers });
  for (const [how, leave] of [
    ["a Tab on to the first job", () => page.element(`link-entry-${page.jobs[0].id}`).focus()],
    // Nothing takes the focus over, as when a phone's keyboard is put away.
    ["focus leaving for nowhere", () => { page.document.activeElement = null; }],
  ]) {
    typeName(page, "job");
    leave();
    answers.shift()();
    await settle();
    assert.equal(page.list(), undefined, `the list opened after ${how}`);
    assert.equal(page.element("job-name-filter").getAttribute("aria-expanded"), "false");
  }
});

test("the name suggestions follow the status filter, and only the answer to the latest search opens", async (t) => {
  const answers = [];
  const asked = [];
  const page = await bootSearch(t, "suggestion-latest-test", ["job-1"], { answers, asked });
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await settle();
  typeName(page, "jo");
  typeName(page, "job");
  assert.deepEqual(asked.map((params) => params.get("prefix")), ["jo", "job"]);
  assert.deepEqual(asked.map((params) => params.get("status")), ["failed", "failed"]);
  answers[0]();
  await settle();
  assert.equal(page.list(), undefined, "the answer to an older search opened the list");
  answers[1]();
  await settle();
  assert.ok(page.list(), "the list never opened");

  // Names the last filter allowed are no longer offered, not even to the arrow keys, which reopen a closed list.
  const press = (key) => page.handlers.get("keydown")({
    key, target: page.element("job-name-filter"), preventDefault() {},
  });
  press("Escape");
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await settle();
  press("ArrowDown");
  await settle();
  assert.equal(page.list(), undefined, "the arrows offered names from before the filter changed");
});

test("the name suggestions close when focus moves on, and neither a poll nor Back reopens them", async (t) => {
  const page = await bootSearch(t, "suggestion-focus-moves-test", ["job-1", "job-2"]);
  typeName(page, "job");
  await settle();
  const list = page.list();
  assert.ok(list, "the list never opened");

  // A Tab on to the first job, which the open list would otherwise cover.
  page.element(`link-entry-${page.jobs[0].id}`).focus();
  assert.equal(list.removed, true, "the list stayed open behind the focus");
  assert.equal(page.element("job-name-filter").getAttribute("aria-expanded"), "false");
  page.workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.match(page.markup, /id="row-worker-worker-1"/, "the poll did not repaint");
  assert.equal(page.list(), undefined, "the poll painted the list again");

  // Back and Forward with the list open move no focus: the page itself goes, and the list with it.
  typeName(page, "job");
  await settle();
  assert.ok(page.list(), "the list never opened");
  await visit(page, `/queues/main/jobs/${page.jobs[0].id}`);
  await visit(page, "/queues/main");
  assert.match(page.markup, /class="page-content queue-page"/);
  assert.equal(page.list(), undefined, "Forward brought back a list nobody was using");
});

test("the name-suggestion list is no tab stop, and Escape closes it from the list too", async (t) => {
  const page = await bootSearch(t, "suggestion-list-focus-test", sevenNames);
  typeName(page, "job");
  await settle();
  const list = page.list();
  // Seven names overflow its 14rem, and Chrome and Firefox make a box that overflows a tab stop of its own.
  assert.equal(list.getAttribute("tabindex"), "-1");

  // A click on its scroll bar can still focus it, where the input's keys never arrive.
  list.focus();
  let prevented = false;
  page.handlers.get("keydown")({ target: list, key: "Escape", preventDefault() { prevented = true; } });
  assert.equal(list.removed, true, "Escape left the list open");
  assert.equal(prevented, true);
  assert.equal(page.document.activeElement, page.element("job-name-filter"), "focus was not handed back to the input");
  assert.equal(page.element("job-name-filter").getAttribute("aria-expanded"), "false");
});

test("the name suggestions open above the search box only where the page has no room for them below", async (t) => {
  const page = await bootSearch(t, "suggestion-direction-test", sevenNames);
  // A 1366x625 laptop, its page scrolled down to the jobs: `.page-content` spans 50-625 under the header, and the
  // search box sits at 188-221. The 201px list fits below it, where above it would open into the page's scrolled-away
  // top.
  page.layout = { port: { top: 50, bottom: 625 }, search: { top: 188, bottom: 221 }, list: 201 };
  typeName(page, "job");
  await settle();
  assert.equal(page.list().classList.contains("above"), false, "the list opened into the hidden top of the page");

  // With the box low on the page, 32px above its bottom edge and 510 below its top, the next repaint turns it up.
  page.layout.search = { top: 560, bottom: 593 };
  page.workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.match(page.markup, /id="row-worker-worker-1"/, "the poll did not repaint");
  assert.equal(page.list().classList.contains("above"), true, "the list hung off the bottom of the page");
});

test("no media query decides which way the name suggestions open", async () => {
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  // The room above and below the search box comes from where the page is scrolled, not the viewport's size: app.mjs
  // measures it, and turns the list up with a class.
  for (const { condition, rules } of mediaBlocks(stylesheet)) {
    for (const [selector, declarations] of rules) {
      if (!selector.includes(".name-suggestions")) continue;
      assert.ok(!("top" in declarations) && !("bottom" in declarations), `@media${condition}places ${selector}`);
    }
  }
  assert.match(stylesheet, /\n\.name-suggestions\.above\s*\{[^}]*\bbottom:/, "no rule turns the list up");
});

// A click on `element`, which the handler finds from the clicked node by `selector`, as `closest()` would.
const clickElement = (page, element, selector) => page.handlers.get("click")({
  target: { closest: (wanted) => (wanted === selector ? element : null) },
  button: 0,
  preventDefault() {},
});

test("Abort can cancel a sweeper recovery but stays disabled for an operator abort", async (t) => {
  const id = "cccccccc-0000-7000-8000-000000000009";
  let result = "pgqueue:swept";
  const posts = [];
  const page = await bootDashboard(t, {
    tag: "abort-sweeper-recovery-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        posts.push(url);
        result = null;
        return jsonResponse({ aborted: true });
      }
      return jobBody(id, { status: "aborting", error: "swept", result, max_attempts: 3 });
    },
  });
  assert.equal(page.element("action-abort").disabled, false);
  await clickElement(page, page.element("action-abort"), "button[data-action]");
  await clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
  await settle();
  assert.deepEqual(posts, [`/api/queues/main/jobs/${id}/abort`]);
  assert.equal(page.element("action-abort").disabled, true, "a user abort must not be offered twice");
});

test("job name suggestions and exact filters preserve whitespace", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "exact-whitespace-name-test",
    path: "/queues/main",
    fetch: async (url) => {
      requests.push(url);
      if (url.includes("/job-names?")) return jsonResponse({ names: [] });
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return jsonResponse({ jobs: [], next_cursor: null });
    },
  });
  for (const name of [" email ", " "]) {
    typeName(page, name);
    await settle();
    const suggestions = new URL(requests.findLast((url) => url.includes("/job-names?")), "http://localhost");
    assert.equal(suggestions.searchParams.get("prefix"), name);
    await submitJobName(page);
    assert.equal(lastListing(requests).searchParams.get("name"), name);
  }
  typeName(page, "");
  await settle();
  assert.equal(lastListing(requests).searchParams.has("name"), false);
});

test("server strings reach the page as text, never as markup", async (t) => {
  const hostile = `<img src=x onerror=alert(1)>"'&`;
  const escaped = "&lt;img src=x onerror=alert(1)&gt;&quot;&#39;&amp;";
  const id = "99999999-9999-9999-9999-999999999999";
  // Every string the job page prints: the crumbs take the queue from the URL, the rows take the rest from the server.
  const detail = await bootDashboard(t, {
    tag: "hostile-detail-test",
    path: `/queues/${encodeURIComponent(hostile)}/jobs/${id}`,
    fetch: async () => jobBody(id, {
      queue: hostile, name: hostile, kind: "cron", cron_expr: hostile, dedupe_key: hostile, worker_id: hostile,
      error: hostile, payload: { [hostile]: hostile }, result: hostile, meta: [hostile],
    }),
  });
  assert.match(detail.markup, new RegExp(`<h2>Cron ${id}</h2>`), "the job page did not render");
  assert.doesNotMatch(detail.markup, /<img src=x/);
  assert.ok(detail.markup.split(escaped).length - 1 >= 7, "a field was dropped rather than escaped");
  assert.equal(detail.document.title, `Cron ${id} | PGQueue`);

  // And every string a listing prints: queue, worker and job names, worker stats, a status the server never sends.
  const listing = await bootDashboard(t, {
    tag: "hostile-listing-test",
    path: `/queues/${encodeURIComponent(hostile)}`,
    fetch: async (url) => jsonResponse(url.includes("/workers?")
      ? { workers: [{ id: hostile, stats: { complete: hostile, uptime_ms: hostile } }] }
      : { jobs: [{ ...queueJobs(1)[0], name: hostile, status: hostile }] }),
  });
  assert.match(listing.markup, /class="page-content queue-page"/, "the queue page did not render");
  assert.doesNotMatch(listing.markup, /<img src=x/);
  const home = await bootDashboard(t, {
    tag: "hostile-home-test",
    path: "/",
    fetch: async () => jsonResponse({
      queues: [{ name: hostile, execution: hostile, has_live_workers: false }, { name: "down", error: hostile }],
    }),
  });
  assert.match(home.markup, /class="page-content home-page"/, "the home page did not render");
  assert.doesNotMatch(home.markup, /<img src=x/);
});

test("a 401 sends the browser to sign in only when the dashboard has its own login", async (t) => {
  await t.test("built-in login", async (t) => {
    const page = await bootDashboard(t, {
      tag: "unauthorized-auth-test", root: "/admin", path: "/admin", auth: true,
      fetch: async () => failedResponse(401, "unauthorized"),
    });
    assert.deepEqual(page.assigned, ["/admin/login"]);
    assert.equal(page.paints, 0, "the page painted on, under a redirect already under way");
    // Back to a page the browser kept: nothing on it would ever refresh again.
    page.windowHandlers.get("pageshow")({ persisted: false });
    assert.equal(page.reloads, 0, "a page just loaded was loaded twice");
    page.windowHandlers.get("pageshow")({ persisted: true });
    assert.equal(page.reloads, 1, "the page came back as it was left");
  });
  // Without built-in login the 401 came from the application's own middleware, which a redirect loop would never get
  // past: it fails like any other final answer.
  await t.test("the application's own auth", async (t) => {
    const page = await bootDashboard(t, {
      tag: "unauthorized-no-auth-test", path: "/queues/main", auth: false,
      fetch: async () => failedResponse(401, "unauthorized"),
    });
    assert.deepEqual(page.assigned, []);
    assert.match(page.markup, /<article class="error-banner">unauthorized<\/article>/);
    assert.equal(page.document.title, "Error | PGQueue");
  });
});

test("signing in after the session ends returns to the page it ended on", async (t) => {
  const page = await bootDashboard(t, {
    tag: "session-end-test", root: "/admin", path: "/admin/queues/email%20jobs", auth: true,
    fetch: async () => failedResponse(401, "unauthorized"),
  });
  assert.deepEqual([...new Set(page.assigned)], ["/admin/login?next=%2Fqueues%2Femail%2520jobs"]);
});

test("a retry that creates a new job opens it", async (t) => {
  const id = "aaaaaaaa-0000-7000-8000-000000000001";
  const newId = "aaaaaaaa-0000-7000-8000-000000000002";
  const posts = [];
  const page = await bootDashboard(t, {
    tag: "retry-navigates-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        posts.push(url);
        return jsonResponse({ retried: true, job_id: newId });
      }
      const jobId = url.split("/").at(-1);
      return jobBody(jobId, { status: jobId === id ? "failed" : "queued" });
    },
  });
  await clickElement(page, page.element("action-retry"), "button[data-action]");
  await settle();
  assert.deepEqual(posts, [`/api/queues/main/jobs/${id}/retry`]);
  assert.equal(page.location.pathname, `/queues/main/jobs/${newId}`);
  assert.match(page.markup, new RegExp(`<h2>Job ${newId}</h2>`));
  assert.equal(page.document.title, `Job ${newId} | PGQueue`);
});

test("a retry answered after the operator has left the job opens nothing", async (t) => {
  const id = "aaaaaaaa-0000-7000-8000-000000000001";
  const answer = Promise.withResolvers();
  const page = await bootDashboard(t, {
    tag: "late-retry-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") return answer.promise;
      return url.endsWith("/queues") ? jsonResponse({ queues: [] }) : jobBody(id);
    },
  });
  const retried = clickElement(page, page.element("action-retry"), "button[data-action]");
  await visit(page, "/");
  answer.resolve(jsonResponse({ retried: true, job_id: "aaaaaaaa-0000-7000-8000-000000000002" }));
  await retried;
  await settle();
  assert.equal(page.location.pathname, "/", "the answer took the operator to the new job");
  assert.match(page.markup, /class="page-content home-page"/);
});

for (const [kind, answer, message] of [
  ["retry", { retried: false, job_id: null }, /^This job was not retried: /],
  ["abort", { aborted: false }, /^This job was not aborted: /],
]) {
  test(`a declined ${kind} says why, on the page and out loud, and leaves focus on the page's crumb`, async (t) => {
    const id = "bbbbbbbb-0000-7000-8000-000000000001";
    const page = await bootDashboard(t, {
      tag: `declined-${kind}-test`,
      path: `/queues/main/jobs/${id}`,
      fetch: async (url, options = {}) => (options.method === "POST"
        ? jsonResponse(answer)
        : jobBody(id, { status: kind === "retry" ? "failed" : "running" })),
    });
    const button = page.element(`action-${kind}`);
    button.focus();
    await clickElement(page, button, "button[data-action]");
    if (kind === "abort") await clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
    await settle();
    assert.equal(page.actionMessage.hidden, false, "the refusal left no message");
    assert.equal(page.actionMessage.classList.contains("error"), true);
    assert.match(page.actionMessage.querySelector(".action-message-text").textContent, message);
    page.runTimers();
    assert.match(page.announcer.textContent, message, "the refusal was not read out");
    // The post disabled the button, and focus fell from there to nothing. The crumb takes it, in the header a repaint
    // keeps, rather than Dismiss, which every repaint of the page around the message took focus from and gave back.
    assert.equal(page.document.activeElement?.id, "breadcrumb-current");
  });
}

test("Abort asks first: cancelling posts nothing and hands focus back, confirming posts once", async (t) => {
  const id = "cccccccc-0000-7000-8000-000000000001";
  const posts = [];
  let status = "running";
  let attempts = 1;
  const page = await bootDashboard(t, {
    tag: "abort-confirmation-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        posts.push(url);
        status = "aborting";
        return jsonResponse({ aborted: true });
      }
      return jobBody(id, { status, attempts, max_attempts: 3 });
    },
  });
  let abort = page.element("action-abort");
  const dialog = page.element("abort-dialog");
  abort.focus();
  await clickElement(page, abort, "button[data-action]");
  assert.equal(dialog.hasAttribute("open"), true, "Abort posted without asking");
  assert.deepEqual(posts, []);
  // A poll that brings a change waits while the question is open, as it does for the password form.
  attempts = 2;
  page.poll();
  await settle();
  assert.equal(page.paints, 1, "a poll repainted the page under the open question");

  await clickElement(page, page.element("abort-cancel"), "button[data-close-dialog]");
  assert.equal(dialog.hasAttribute("open"), false);
  assert.deepEqual(posts, [], "Cancel aborted the job");
  assert.equal(page.document.activeElement, abort, "focus did not go back to Abort");
  await settle();
  assert.equal(page.paints, 2, "the poll held back never landed");
  abort = page.element("action-abort");
  assert.equal(page.document.activeElement, abort, "the repaint took the focus from Abort");

  await clickElement(page, abort, "button[data-action]");
  await clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
  await settle();
  assert.deepEqual(posts, [`/api/queues/main/jobs/${id}/abort`]);
  assert.match(page.markup, /<span class="status aborting">/);
  assert.equal(page.actionMessage.hidden, false);
  assert.equal(page.actionMessage.classList.contains("error"), false);
  assert.equal(page.actionMessage.querySelector(".action-message-text").textContent, "Abort requested.");
  page.runTimers();
  assert.equal(page.announcer.textContent, "Abort requested.");
  // Never Retry, where the next Enter would run the job again.
  assert.equal(page.document.activeElement?.id, "breadcrumb-current");
});

test("typing in the job name search keeps the page of jobs until the committed filter changes", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "search-keeps-page-test",
    path: "/queues/main",
    fetch: twoPages(requests),
  });
  await clickOn(page, "button[data-page]", { pager: "jobs", page: "1" });
  await settle();
  assert.match(page.markup, /Showing 26-50/);

  // Looking at suggestions filters nothing, so the listing stays on page 2.
  typeName(page, "e");
  await settle();
  page.poll();
  await settle();
  assert.ok(lastListing(requests).searchParams.has("cursor_id"), "a keystroke threw the listing back to page 1");
  assert.match(page.markup, /Showing 26-50/);

  // A committed filter is a new listing, and so is a keystroke that drops it.
  await submitJobName(page);
  assert.equal(lastListing(requests).searchParams.get("name"), "e");
  assert.equal(lastListing(requests).searchParams.has("cursor_id"), false);
  await clickOn(page, "button[data-page]", { pager: "jobs", page: "1" });
  await settle();
  assert.ok(lastListing(requests).searchParams.has("cursor_id"));
  typeName(page, "ex");
  await settle();
  assert.equal(lastListing(requests).searchParams.has("name"), false);
  assert.equal(lastListing(requests).searchParams.has("cursor_id"), false, "the dropped filter kept its page");
});

test("each page names itself in the tab's title", async (t) => {
  const id = "dddddddd-0000-7000-8000-000000000001";
  const missing = "dddddddd-0000-7000-8000-000000000002";
  const page = await bootDashboard(t, {
    tag: "document-title-test",
    path: "/",
    fetch: async (url) => {
      if (url.endsWith("/api/queues")) return jsonResponse({ queues: [{ name: "main", execution: "idle" }] });
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs: queueJobs(1) });
      return url.endsWith(missing) ? failedResponse(404, "job not found") : jobBody(id);
    },
  });
  assert.equal(page.document.title, "PGQueue");
  await visit(page, "/queues/main");
  assert.equal(page.document.title, "Queue main | PGQueue");
  await visit(page, `/queues/main/jobs/${id}`);
  assert.equal(page.document.title, `Job ${id} | PGQueue`);
  await visit(page, `/queues/main/jobs/${missing}`);
  assert.equal(page.document.title, "Error | PGQueue");
});

test("a navigation hands focus to the new page's crumb, and says the page's name where focus stays put", async (t) => {
  const jobs = queueJobs(2);
  const page = await bootDashboard(t, {
    tag: "navigation-focus-test",
    path: "/queues/main",
    auth: true,
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs });
      return jobBody(jobs.find(({ id }) => url.endsWith(id)).id);
    },
  });
  // A job's link, focused and then opened: the link is gone with the page it was on.
  page.element(`link-entry-${jobs[0].id}`).focus();
  followLink(page, `/queues/main/jobs/${jobs[0].id}`);
  await settle();
  assert.match(page.markup, new RegExp(`<h2>Job ${jobs[0].id}</h2>`));
  const crumb = page.element("breadcrumb-current");
  assert.equal(page.document.activeElement, crumb, "focus fell to <body>");
  assert.equal(crumb.getAttribute("tabindex"), "-1");
  page.runTimers();
  assert.equal(page.announcer.textContent, "", "the crumb taking focus is read out already");

  // Back, with focus on the account menu, which the next page has too: focus stays there, so the announcer speaks.
  page.element("account-summary").focus();
  await visit(page, "/queues/main");
  assert.equal(page.document.activeElement, page.element("account-summary"));
  page.runTimers();
  assert.equal(page.announcer.textContent, "Queue main");
});

for (const failing of [false, true]) {
  const name = `Back from a retry whose job has not loaded${failing ? ", to a page that fails to refresh," : ""}`;
  test(`${name} hands the focus Retry lost to the page's crumb`, async (t) => {
    const [id, nextId] = queueJobs(2).map((job) => job.id);
    let reads = 0;
    const page = await bootDashboard(t, {
      tag: `return-focus-test-${failing}`,
      path: `/queues/main/jobs/${id}`,
      fetch: async (url, options = {}) => {
        if (options.method === "POST") return jsonResponse({ retried: true, job_id: nextId });
        if (url.endsWith(nextId)) return stalledRead(options.signal);
        reads += 1;
        return failing && reads > 1 ? failedResponse(503, "database unavailable") : jobBody(id);
      },
    });
    const retry = page.element("action-retry");
    retry.focus();
    await clickElement(page, retry, "button[data-action]");
    await settle();
    assert.equal(page.location.pathname, `/queues/main/jobs/${nextId}`);
    assert.equal(page.document.activeElement, page.document.body);
    await visit(page, `/queues/main/jobs/${id}`);
    assert.equal(reads, 2);
    assert.equal(page.paints, failing ? 1 : 2);
    assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus stayed on <body>");
  });
}

test("a navigation marks the page it leaves busy and refuses its actions until a page paints", async (t) => {
  const firstId = "eeeeeeee-0000-7000-8000-000000000001";
  const secondId = "eeeeeeee-0000-7000-8000-000000000002";
  const posts = [];
  let firstReads = 0;
  const page = await bootDashboard(t, {
    tag: "navigation-busy-test",
    path: `/queues/main/jobs/${firstId}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") {
        posts.push(url);
        return jsonResponse({ retried: false, job_id: null });
      }
      // The second job's read never answers, until leaving its page cancels it.
      if (url.endsWith(secondId)) {
        return stalledRead(options.signal);
      }
      firstReads += 1;
      return jobBody(firstId);
    },
  });
  await visit(page, `/queues/main/jobs/${secondId}`);
  assert.equal(page.scroller("page").getAttribute("aria-busy"), "true", "the page being left was not marked busy");
  assert.equal(page.element("action-retry").disabled, true, "Retry looked live on a page it refuses to act on");
  await clickElement(page, page.element("action-retry"), "button[data-action]");
  assert.deepEqual(posts, []);

  // Back before the second job answered: the first job's own markup comes back, painted afresh.
  await visit(page, `/queues/main/jobs/${firstId}`);
  assert.equal(firstReads, 2);
  assert.equal(page.paints, 2, "the page came back still marked busy");
  assert.equal(page.scroller("page").getAttribute("aria-busy"), null);
  assert.equal(page.element("action-retry").disabled, false);
});

test("the lists of a page being left take no clicks, and are not read out on the next one", async (t) => {
  const requests = [];
  const opened = Promise.withResolvers();
  const pages = twoPages(requests);
  const page = await bootDashboard(t, {
    tag: "left-lists-test",
    path: "/queues/main",
    fetch: async (url, options) => {
      if (!url.includes("/jobs/")) return pages(url, options);
      requests.push(url);
      return Promise.race([opened.promise, stalledRead(options.signal)]);
    },
  });
  typeName(page, "email");
  await submitJobName(page);
  typeName(page, "email");
  await settle();
  const option = page.options()[0];
  page.announcer.textContent = "";
  const { id } = queueJobs(1)[0];
  followLink(page, `/queues/main/jobs/${id}`);
  await settle();
  const before = requests.length;
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await clickElement(page, page.element("kind-tab-cron"), "button[data-kind]");
  await clickElement(page, page.element("pager-jobs-next"), "button[data-page]");
  await clickElement(page, option, "button[data-job-name]");
  // While cached suggestions still exist on the left page, ArrowDown must not reopen them or trigger a render.
  page.handlers.get("keydown")({
    target: page.element("job-name-filter"),
    key: "ArrowDown",
    preventDefault() {
      assert.fail("ArrowDown acted on a page being left");
    },
  });
  // Typing is not held back, and Back then lists the jobs without the filter it took away.
  const filter = page.element("job-name-filter");
  filter.value = "emai";
  page.handlers.get("input")({ target: filter });
  assert.equal(page.timers.size, 0, "typing on a page being left armed a suggestion timer");
  await submitJobName(page);
  assert.equal(page.element("status-filter-failed").getAttribute("aria-pressed"), "false");
  assert.equal(page.element("kind-tab-cron").getAttribute("aria-pressed"), "false");
  assert.deepEqual(requests.slice(before), [], "a read was started over");

  opened.resolve(jobBody(id));
  await settle();
  assert.match(page.markup, new RegExp(`<h2>Job ${id}</h2>`));
  const afterJob = requests.length;
  page.runTimers();
  assert.equal(requests.length, afterJob, "a left page's suggestion timer fired on the destination page");
  assert.doesNotMatch(page.announcer.textContent, /Showing|undefined/);
  await visit(page, "/queues/main");
  const { searchParams } = lastListing(requests);
  assert.deepEqual([...searchParams.keys()].filter((key) => key !== "kind" && key !== "limit"), []);
  assert.equal(searchParams.get("kind"), "job", "Back came to a list the operator had not seen");
});

test("typing in job search while navigating to another queue does not leak into the destination queue", async (t) => {
  const other = Promise.withResolvers();
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "cross-queue-search-leak-test",
    path: "/queues/main",
    fetch: async (url) => {
      requests.push(url);
      if (url.includes("/queues/other/")) {
        await other.promise;
        return jsonResponse(url.includes("/workers?") ? { workers: [] } : { jobs: queueJobs(2) });
      }
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return jsonResponse({ jobs: queueJobs(2) });
    },
  });
  page.location.pathname = "/queues/other";
  page.windowHandlers.get("popstate")();
  const beforeInput = requests.length;
  const filter = page.element("job-name-filter");
  filter.value = "leaked-from-main";
  page.handlers.get("input")({ target: filter });
  assert.equal(page.timers.size, 0, "typing on a left queue armed a suggestion timer");
  other.resolve();
  await settle();
  assert.equal(page.element("job-name-filter").value, "", "old queue's typed search leaked into destination queue");
  const afterOther = requests.length;
  page.runTimers();
  assert.equal(requests.length, afterOther, "a left queue's timer fired on the destination queue");
  assert.equal(requests.slice(beforeInput).filter((url) => url.includes("/job-names?")).length, 0);
});

test("a search typed into while its page is being left is not read out on the next one", async (t) => {
  const opened = Promise.withResolvers();
  const requests = [];
  const page = await bootDashboard(t, {
    tag: "left-search-test",
    path: "/",
    fetch: async (url) => {
      requests.push(url);
      if (url.endsWith("/queues")) return jsonResponse({ queues: [{ name: "main", execution: "idle" }] });
      await opened.promise;
      return jsonResponse(url.includes("/workers?") ? { workers: [] } : { jobs: queueJobs(3) });
    },
  });
  followLink(page, "/queues/main");
  const search = page.element("queue-name-filter");
  search.value = "ma";
  page.handlers.get("input")({ target: search });
  assert.equal(page.timers.size, 0, "typing into queue search while leaving armed a debounce timer");
  opened.resolve();
  await settle();
  assert.match(page.markup, /class="page-content queue-page"/);
  const afterNav = requests.length;
  page.runTimers();
  assert.equal(requests.length, afterNav, "the left queue search timer triggered an extra fetch on the destination");
  assert.doesNotMatch(page.announcer.textContent, /Queues/);

  // Typing *before* leaving arms the debounce timer; both navigate() and popstate must clear it.
  for (const leave of [
    () => followLink(page, "/queues/main"),
    () => {
      page.location.pathname = "/queues/main";
      page.windowHandlers.get("popstate")();
    },
  ]) {
    await visit(page, "/");
    const homeSearch = page.element("queue-name-filter");
    homeSearch.value = "main";
    page.handlers.get("input")({ target: homeSearch });
    assert.ok(page.timers.size > 0, "queue search did not arm its debounce timer");
    leave();
    await settle();
    assert.match(page.markup, /class="page-content queue-page"/);
    const beforeTimers = requests.length;
    page.runTimers();
    assert.equal(requests.length, beforeTimers, "leaving / did not cancel the armed queue search timer");
  }
});

test("timestamps name their zone, and cron schedules say they are UTC", async (t) => {
  let crons = queueJobs(1).map((job) => ({ ...job, cron_expr: "0 9 * * *", scheduled_at: "2026-10-16T09:00:00Z" }));
  const page = await bootDashboard(t, {
    tag: "time-zone-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return jsonResponse({ jobs: new URL(url, "http://localhost").searchParams.get("kind") === "cron" ? crons : [] });
    },
  });
  assert.match(page.markup, /<td colspan="6">No jobs found\.<\/td>/);
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  await settle();
  assert.match(page.markup, /id="kind-tab-cron"[^>]*\saria-pressed="true"/);
  assert.match(page.markup, /<th>Schedule \(UTC\)<\/th>/);
  // Each row is one occurrence, finished ones included, so the column is when it was scheduled, not the next run.
  assert.doesNotMatch(page.markup, /Next run/);
  assert.match(
    page.markup,
    /<time class="timestamp" datetime="2026-10-16T09:00:00\.000Z" title="[^"]+ time; 2026-10-16 09:00:00 UTC">/,
  );
  crons = [];
  page.poll();
  await settle();
  assert.match(page.markup, /<td colspan="7">No cron jobs found\.<\/td>/);
});

test("a repaint keeps an unchanged header, and with it the focus its crumb holds", async (t) => {
  let workers = [];
  const page = await bootDashboard(t, {
    tag: "kept-header-test",
    path: "/queues/main",
    fetch: async (url) => jsonResponse(url.includes("/workers?") ? { workers } : { jobs: queueJobs(2) }),
  });
  const crumb = page.element("breadcrumb-current");
  crumb.focus();
  workers = [{ id: "worker-1", stats: { complete: 1 } }];
  page.poll();
  await settle();
  assert.match(page.markup, /id="row-worker-worker-1"/, "the poll did not repaint");
  assert.equal(page.element("breadcrumb-current"), crumb, "the header was rebuilt");
  assert.equal(page.document.activeElement, crumb);
  assert.equal(crumb.focusCalls.length, 1, "the repaint focused the crumb again, which a screen reader reads out");
  page.runTimers();
  assert.equal(page.announcer.textContent, "", "a repaint of the same page announced it");
});

test("a filter, the kind switch and a page turn show at once, before their listing lands", async (t) => {
  const pending = [];
  const page = await bootDashboard(t, {
    tag: "listing-pending-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      const params = new URL(url, "http://localhost").searchParams;
      const jobs = queueJobs(25);
      const body = { jobs, next_cursor: { enqueued_at: "2026-01-01T00:00:00Z", id: jobs.at(-1).id } };
      if (!params.has("status") && !params.has("cursor_id") && params.get("kind") === "job") return jsonResponse(body);
      const answer = Promise.withResolvers();
      pending.push(() => answer.resolve(jsonResponse(body)));
      return answer.promise;
    },
  });
  const frame = page.jobsFrame;
  await clickOn(page, "button[data-status]", { status: "failed" });
  assert.equal(page.element("status-filter-failed").getAttribute("aria-pressed"), "true");
  assert.equal(frame.getAttribute("aria-busy"), "true", "the table gave no sign that it was changing");
  pending.shift()();
  await settle();
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), null, "the paint left the table busy");

  await clickOn(page, "button[data-kind]", { kind: "cron" });
  assert.equal(page.element("kind-tab-cron").getAttribute("aria-pressed"), "true");
  assert.equal(page.element("kind-tab-job").getAttribute("aria-pressed"), "false");
  pending.shift()();
  await settle();

  const next = page.element("pager-crons-next");
  await clickElement(page, next, "button[data-page]");
  assert.equal(next.getAttribute("aria-disabled"), "true", "the page turn gave no sign that it was under way");
  // Refused, or it could page twice before the first page painted.
  await clickElement(page, next, "button[data-page]");
  assert.equal(pending.length, 1);
  pending.shift()();
  await settle();
  assert.match(page.markup, /Showing 26-50/);
});

test("Back to the page being left, when its refresh fails, takes the busy marking away", async (t) => {
  const firstId = "ffffffff-0000-7000-8000-000000000001";
  const secondId = "ffffffff-0000-7000-8000-000000000002";
  let failing = false;
  const page = await bootDashboard(t, {
    tag: "navigation-settle-test",
    path: `/queues/main/jobs/${firstId}`,
    fetch: async (url, options = {}) => {
      if (url.endsWith(secondId)) {
        return stalledRead(options.signal);
      }
      return failing ? failedResponse(503, "database unavailable") : jobBody(firstId);
    },
  });
  const link = page.element("breadcrumb-%2Fqueues%2Fmain");
  link.focus();
  await visit(page, `/queues/main/jobs/${secondId}`);
  assert.equal(page.scroller("page").getAttribute("aria-busy"), "true");
  failing = true;
  await visit(page, `/queues/main/jobs/${firstId}`);
  assert.equal(page.paints, 1, "a failed refresh replaced the page");
  assert.equal(page.document.activeElement, link, "the failed refresh took the focus");
  assert.equal(page.scroller("page").getAttribute("aria-busy"), null, "the page stayed busy");
  assert.equal(page.element("action-retry").disabled, false, "Retry stayed off on the page it came back to");
  assert.equal(page.notice.hidden, false);
  assert.match(page.notice.textContent, /^Refresh failed: database unavailable/);
});

test("leaving a job page closes its open Abort question, and posts nothing", async (t) => {
  const id = "ffffffff-0000-7000-8000-000000000003";
  const posts = [];
  const page = await bootDashboard(t, {
    tag: "navigation-closes-dialog-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") posts.push(url);
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs: [] });
      return jobBody(id, { status: "running" });
    },
  });
  const dialog = page.element("abort-dialog");
  await clickElement(page, page.element("action-abort"), "button[data-action]");
  assert.equal(dialog.hasAttribute("open"), true);
  await visit(page, "/queues/main");
  assert.equal(dialog.hasAttribute("open"), false, "the question about the old job stayed open over the new page");
  assert.match(page.markup, /class="page-content queue-page"/, "the open question held the next page back");
  assert.deepEqual(posts, []);
});

for (const kind of ["retry", "abort"]) {
  test(`a failed ${kind} says why, and can be tried again`, async (t) => {
    const id = "ffffffff-0000-7000-8000-000000000009";
    const page = await bootDashboard(t, {
      tag: `failed-${kind}-test`,
      path: `/queues/main/jobs/${id}`,
      fetch: async (url, options = {}) => (options.method === "POST"
        ? failedResponse(503, "The job is locked by another transaction. Try again in a moment.")
        : jobBody(id, { status: kind === "retry" ? "failed" : "running" })),
    });
    await clickElement(page, page.element(`action-${kind}`), "button[data-action]");
    if (kind === "abort") await clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
    await settle();
    assert.equal(page.actionMessage.hidden, false, "the failure left no message");
    assert.match(page.actionMessage.querySelector(".action-message-text").textContent, /^The job is locked/);
    assert.equal(page.element(`action-${kind}`).disabled, false, "the button stayed off");
  });
}

test("an action takes back the last one's message, and no focus the operator has moved on", async (t) => {
  const id = "ffffffff-0000-7000-8000-00000000000a";
  let answer = Promise.resolve(jsonResponse({ retried: false, job_id: null }));
  const page = await bootDashboard(t, {
    tag: "second-action-test", path: `/queues/main/jobs/${id}`, auth: true,
    fetch: async (url, options = {}) => (options.method === "POST" ? answer : jobBody(id)),
  });
  const retry = () => clickElement(page, page.element("action-retry"), "button[data-action]");
  await retry();
  await settle();
  assert.equal(page.actionMessage.hidden, false);
  page.runTimers();
  const refusal = page.announcer.textContent;
  assert.match(refusal, /^This job was not retried: /);

  const second = Promise.withResolvers();
  answer = second.promise;
  const retried = retry();
  assert.equal(page.actionMessage.hidden, true, "the last refusal stood while the next retry was out");
  page.element("account-summary").focus();
  second.resolve(jsonResponse({ retried: false, job_id: null }));
  await retried;
  await settle();
  assert.equal(page.document.activeElement, page.element("account-summary"), "the outcome took the focus");
  // A live region set to the words it already holds is not read again.
  assert.equal(page.announcer.textContent, "");
  page.runTimers();
  assert.equal(page.announcer.textContent, refusal, "the same refusal was read out only once");
});

test("an action that gets no answer says so in the end, and holds back no other job's", async (t) => {
  const [first, second] = queueJobs(2).map(({ id }) => id);
  const limits = [];
  t.mock.method(AbortSignal, "timeout", (delay) => {
    const limit = new AbortController();
    limits.push({ delay, expire: () => limit.abort(new DOMException("timed out", "TimeoutError")) });
    return limit.signal;
  });
  const posts = [];
  let reads = 0;
  const page = await bootDashboard(t, {
    tag: "unanswered-action-test",
    path: `/queues/main/jobs/${first}`,
    fetch: async (url, { method, signal } = {}) => {
      if (method !== "POST") {
        reads += 1;
        return jobBody(url.split("/").at(-1));
      }
      posts.push({ url, limit: limits.at(-1) });
      return stalledRead(signal);
    },
  });
  const retry = () => page.element("action-retry");
  const unanswered = clickElement(page, retry(), "button[data-action]");
  await visit(page, `/queues/main/jobs/${second}`);
  assert.equal(retry().disabled, false, "a retry waiting for its answer turned off another job's");
  const other = clickElement(page, retry(), "button[data-action]");
  await visit(page, `/queues/main/jobs/${first}`);
  assert.equal(retry().disabled, true, "the retry under way could be sent again");
  await clickElement(page, retry(), "button[data-action]");
  assert.deepEqual(posts.map(({ url }) => url), [first, second].map((id) => `/api/queues/main/jobs/${id}/retry`));

  // Behind an application's own server, a retry's two lock waits and I/O timeout can take up to 70 seconds.
  assert.ok(posts[0].limit.delay > 90_000, "the page gave up before the server did");
  posts[0].limit.expire();
  await unanswered;
  await settle();
  assert.equal(retry().disabled, false, "Retry stayed off for good");
  assert.equal(
    page.actionMessage.querySelector(".action-message-text").textContent,
    "The dashboard server did not answer in time. Your request may still take effect.",
  );
  const readsBefore = reads;
  posts[1].limit.expire();
  await other;
  await settle();
  assert.equal(reads, readsBefore, "the end of another job's retry fetched this one again");
  assert.equal(retry().disabled, false);
});

test("a failed action keeps its button off on a page being left", async (t) => {
  const firstId = "ffffffff-0000-7000-8000-000000000004";
  const secondId = "ffffffff-0000-7000-8000-000000000005";
  const post = Promise.withResolvers();
  const page = await bootDashboard(t, {
    tag: "navigation-failed-action-test",
    path: `/queues/main/jobs/${firstId}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") return post.promise;
      if (url.endsWith(secondId)) {
        return stalledRead(options.signal);
      }
      return jobBody(firstId, { status: "running" });
    },
  });
  const abort = page.element("action-abort");
  await clickElement(page, abort, "button[data-action]");
  const confirmed = clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
  await settle();
  await visit(page, `/queues/main/jobs/${secondId}`);
  post.resolve(failedResponse(503, "The job is locked by another transaction. Try again in a moment."));
  await confirmed;
  await settle();
  assert.equal(abort.disabled, true, "Abort looked live on the page being left, and did nothing when clicked");
});

test("a double click on a row opens its page once", async (t) => {
  const jobs = queueJobs(1);
  const page = await bootDashboard(t, {
    tag: "double-click-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs });
      return jobBody(jobs[0].id);
    },
  });
  const row = page.element(`row-entry-${jobs[0].id}`);
  await clickElement(page, row, "tr[data-row-nav]");
  await clickElement(page, row, "tr[data-row-nav]");
  await settle();
  assert.equal(page.pushes, 1, "the second click added a history entry Back only repaints");
  assert.equal(page.location.pathname, `/queues/main/jobs/${jobs[0].id}`);
});

test("a status chip hands its focus to the filter it toggles, as its row may leave the listing", async (t) => {
  const failed = queueJobs(3);
  const complete = queueJobs(3, 3).map((job) => ({ ...job, status: "complete" }));
  const page = await bootDashboard(t, {
    tag: "chip-focus-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return jsonResponse({ jobs: new URL(url, "http://localhost").searchParams.has("status") ? failed : complete });
    },
  });
  const label = (chip) => {
    assert.equal(chip.getAttribute("title"), chip.getAttribute("aria-label"));
    return chip.getAttribute("title");
  };
  assert.equal(label(page.element(`status-chip-${complete[0].id}`)), "Filter by Complete");
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await settle();
  const chip = page.element(`status-chip-${failed[0].id}`);
  assert.equal(label(chip), "Remove Failed Filter", "the chip promised to set the filter it takes away");
  chip.focus();
  await clickElement(page, chip, "button[data-status]");
  await settle();
  assert.equal(page.element(chip.id), undefined, "the row stayed in the listing");
  assert.equal(page.document.activeElement, page.element("status-filter-failed"));
});

test("a page turn, a filter, a switch and a search are read out once they land, and a poll is not", async (t) => {
  let empty = false;
  const pages = twoPages([]);
  const page = await bootDashboard(t, {
    tag: "announced-listing-test",
    path: "/queues/main",
    fetch: async (url, options) => {
      if (url.endsWith("/queues")) {
        return jsonResponse({ queues: ["mail", "main"].map((name) => ({ name, execution: "idle" })) });
      }
      return empty && !url.includes("/workers?") ? jsonResponse({ jobs: [] }) : pages(url, options);
    },
  });
  // What has been read out since the last call.
  const heard = async () => {
    await settle();
    page.runTimers();
    const { textContent } = page.announcer;
    page.announcer.textContent = "";
    return textContent;
  };
  assert.equal(await heard(), "", "the browser itself reports a page load");
  await clickElement(page, page.element("pager-jobs-next"), "button[data-page]");
  assert.equal(await heard(), "Jobs: Showing 26-50");
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  assert.equal(await heard(), "Jobs: Showing 1-25");
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  assert.equal(await heard(), "Cron Jobs: Showing 1-25");
  empty = true;
  typeName(page, "email");
  await submitJobName(page);
  assert.equal(await heard(), "No cron jobs found.");
  typeName(page, "emai");
  assert.equal(await heard(), "No cron jobs found.", "typing took the filter away, and nothing said what is listed");
  empty = false;
  page.poll();
  assert.equal(await heard(), "", "a poll that changed the list was read out");
  assert.match(page.markup, /Showing 1-25/);

  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await visit(page, "/queues/other");
  assert.equal(await heard(), "Queue other", "its list was read out for a filter on the page before");
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await visit(page, "/");
  // Focus moves onto the crumb, which reads the new page's name out.
  assert.equal(await heard(), "", "the list of the page just left was read out");
  const search = page.element("queue-name-filter");
  search.value = "mail";
  page.handlers.get("input")({ target: search });
  page.runTimers();
  assert.equal(await heard(), "Queues: Showing 1-1");
});

test("paging with the keyboard keeps focus on the pager, and on its sibling at either end", async (t) => {
  const page = await bootDashboard(t, { tag: "pager-focus-test", path: "/queues/main", fetch: twoPages([]) });
  const next = page.element("pager-jobs-next");
  next.focus();
  // Enter, and Enter again before the page lands, which turns no second page.
  void clickElement(page, next, "button[data-page]");
  assert.equal(page.document.activeElement, next, "the page turn took focus from the button");
  void clickElement(page, next, "button[data-page]");
  await settle();
  assert.match(page.markup, /Showing 26-50/);
  // The last page has no Next, so Previous takes the paging over, and on the first page Next takes it back.
  assert.equal(page.document.activeElement?.id, "pager-jobs-prev", "focus fell to <body>");
  void clickElement(page, page.element("pager-jobs-prev"), "button[data-page]");
  await settle();
  assert.match(page.markup, /Showing 1-25/);
  assert.equal(page.document.activeElement?.id, "pager-jobs-next");
});

test("a poll that leaves a single page hands the focus on Next to the page's crumb", async (t) => {
  const pages = twoPages([]);
  let purged = false;
  const page = await bootDashboard(t, {
    tag: "pager-gone-test",
    path: "/queues/main",
    fetch: async (url, options) => (purged && url.includes("/jobs?")
      ? jsonResponse({ jobs: queueJobs(3) })
      : pages(url, options)),
  });
  page.element("pager-jobs-next").focus();
  purged = true;
  page.poll();
  await settle();
  assert.match(page.markup, /Showing 1-3/);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus fell to <body>");
});

test("a poll that changes only the workers table leaves the jobs section, and the focus in it, alone", async (t) => {
  const jobs = queueJobs(2);
  let polls = 0;
  const page = await bootDashboard(t, {
    tag: "kept-parts-test",
    path: "/queues/main",
    // A live worker's uptime, which changes on every poll.
    fetch: async (url) => jsonResponse(url.includes("/workers?")
      ? { workers: [{ id: "worker-1", stats: { complete: 1, uptime_ms: (polls += 1) * 60_000 } }] }
      : { jobs }),
  });
  for (const id of ["status-filter-failed", `link-entry-${jobs[0].id}`]) {
    const control = page.element(id);
    control.focus();
    const paints = page.paints;
    page.poll();
    await settle();
    assert.equal(page.paints, paints + 1, "the poll did not repaint");
    assert.equal(page.element(id), control, `the poll rebuilt the jobs section around ${id}`);
    assert.equal(page.document.activeElement, control);
    assert.equal(control.focusCalls.length, 1, "the repaint focused it again, which a screen reader reads out");
  }
});

for (const [list, title, path, row] of [
  ["queues", "Queues", "/", "link-queue-main"],
  ["workers", "Workers", "/queues/main", "link-worker-main"],
  ["jobs", "Jobs", "/queues/main", "link-entry-main"],
]) {
  test(`a row that a poll takes out of the ${list} table hands its focus to the table`, async (t) => {
    let count = 3;
    // Every queue has workers and jobs of its own.
    const rows = (queue, fields) => Array.from({ length: count }, (_, n) => (
      { ...queueJobs(1)[0], ...fields, id: `${queue}-${n}`, name: `${queue}-${n}` }));
    const page = await bootDashboard(t, {
      tag: `gone-row-focus-test=${list}`,
      path,
      fetch: async (url) => {
        if (url.endsWith("/queues")) return jsonResponse({ queues: rows("main", { execution: "idle" }) });
        const [, queue, listed] = /\/queues\/(\w+)\/(\w+)\?/.exec(url);
        return jsonResponse({ [listed]: rows(queue, { stats: {} }) });
      },
    });
    page.element(`${row}-2`).focus();
    // The second time, focus is on the table itself.
    for (count = 2; count > 0; count -= 1) {
      page.poll();
      await settle();
      assert.equal(page.element(`${row}-${count}`), undefined, "the row stayed in the listing");
      assert.equal(page.document.activeElement, page.scroller(list), "focus fell to <body> with the row it was on");
    }
    // Which is all a screen reader then says.
    assert.match(page.markup, new RegExp(`data-scroll-key="${list}" [^>]*role="region" aria-label="${title}"`));
    // Navigating away while focus sits on the scroll box still focuses the destination crumb, not the next scroll box.
    count = 1;
    await visit(page, path === "/" ? "/queues/main" : "/queues/other");
    assert.equal(page.document.activeElement?.id, "breadcrumb-current", "nothing named the page navigated to");
    page.runTimers();
    assert.equal(page.announcer.textContent, "", "moving focus to the crumb should not also double-announce");
  });
}

test("a navigation from the job name search, with text selected there, hands focus to the new page's crumb", async (t) => {
  const page = await bootSearch(t, "search-navigation-focus-test", ["job-1"]);
  const input = page.element("job-name-filter");
  input.focus();
  Object.assign(input, { value: "job", selectionStart: 1, selectionEnd: 3 });
  await visit(page, `/queues/main/jobs/${page.jobs[0].id}`);
  // Restoring the input's selection onto the crumb threw, and the error page took the job's place.
  assert.match(page.markup, new RegExp(`<h2>Job ${page.jobs[0].id}</h2>`));
  assert.equal(page.document.activeElement?.id, "breadcrumb-current");
});

test("the same filter clicked twice before its listing lands leaves no table busy once it does", async (t) => {
  const pending = [];
  const page = await bootDashboard(t, {
    tag: "filter-twice-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      const body = { jobs: queueJobs(2) };
      if (!new URL(url, "http://localhost").searchParams.has("status")) return jsonResponse(body);
      const answer = Promise.withResolvers();
      pending.push(() => answer.resolve(jsonResponse(body)));
      return answer.promise;
    },
  });
  const painted = page.markup;
  await clickOn(page, "button[data-status]", { status: "failed" });
  await clickOn(page, "button[data-status]", { status: "failed" });
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), "true");
  pending.shift()();
  await settle();
  // The listing came back to the markup on screen, which a paint would skip, or keep the jobs section of.
  assert.equal(page.markup, painted);
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), null, "the table stayed busy");
});

test("a poll that finds the job finished hands the focus on Abort to the page's crumb, never to Retry", async (t) => {
  const id = "ffffffff-0000-7000-8000-000000000006";
  let status = "running";
  const page = await bootDashboard(t, {
    tag: "finished-abort-focus-test", path: `/queues/main/jobs/${id}`, fetch: async () => jobBody(id, { status }),
  });
  page.element("action-abort").focus();
  status = "complete";
  page.poll();
  await settle();
  assert.match(page.markup, /id="action-abort"[^>]*\sdisabled>/);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current");
});

test("Dismiss hands its focus to the page's crumb, never to Retry", async (t) => {
  const id = "ffffffff-0000-7000-8000-000000000007";
  const page = await bootDashboard(t, {
    tag: "dismiss-focus-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => (options.method === "POST"
      ? jsonResponse({ retried: false, job_id: null })
      : jobBody(id)),
  });
  await clickElement(page, page.element("action-retry"), "button[data-action]");
  await settle();
  assert.equal(page.actionMessage.hidden, false, "the refusal left no message");
  const dismiss = page.element("action-message-dismiss");
  dismiss.focus();
  await clickElement(page, dismiss, "button[data-dismiss-action-message]");
  assert.equal(page.actionMessage.hidden, true);
  assert.equal(page.document.activeElement?.id, "breadcrumb-current", "focus stayed on the hidden Dismiss");
});

test("an action message stays with the job it is about", async (t) => {
  const [first, second, third] = queueJobs(3).map(({ id }) => id);
  const page = await bootDashboard(t, {
    tag: "message-stays-test",
    path: `/queues/main/jobs/${first}`,
    fetch: async (url, options = {}) => (options.method === "POST"
      ? jsonResponse({ retried: false, job_id: null })
      : jobBody(url.split("/").at(-1))),
  });
  for (const [next, leave] of [[second, followLink], [third, visit]]) {
    await clickElement(page, page.element("action-retry"), "button[data-action]");
    await settle();
    assert.equal(page.actionMessage.hidden, false, "the refusal left no message");
    await leave(page, `/queues/main/jobs/${next}`);
    await settle();
    assert.match(page.markup, new RegExp(`<h2>Job ${next}</h2>`));
    assert.equal(page.actionMessage.hidden, true, "the message moved to a job it says nothing about");
  }
});

for (const [name, kind, answer] of [
  ["a declined retry", "retry", () => jsonResponse({ retried: false, job_id: null })],
  ["a declined abort", "abort", () => jsonResponse({ aborted: false })],
  ["an applied abort", "abort", () => jsonResponse({ aborted: true })],
  ["a failed retry", "retry", () => failedResponse(503, "The job is locked by another transaction.")],
  ["a retry with a job of its own", "retry", () => jsonResponse({ retried: true, job_id: queueJobs(1, 7)[0].id })],
]) {
  test(`${name} is not reported on another job's page, not even while Back is loading its own`, async (t) => {
    const [first, second] = queueJobs(2).map(({ id }) => id);
    const post = Promise.withResolvers();
    let back = null;
    const page = await bootDashboard(t, {
      tag: `outcome-elsewhere-test=${encodeURIComponent(name)}`,
      path: `/queues/main/jobs/${first}`,
      fetch: async (url, options = {}) => {
        if (options.method === "POST") return post.promise;
        if (back && url.endsWith(first)) await back.promise;
        return jobBody(url.split("/").at(-1), { status: kind === "retry" ? "failed" : "running" });
      },
    });
    let done = clickElement(page, page.element(`action-${kind}`), "button[data-action]");
    if (kind === "abort") done = clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
    await visit(page, `/queues/main/jobs/${second}`);
    page.element(`action-${kind}`).focus();
    back = Promise.withResolvers();
    await visit(page, `/queues/main/jobs/${first}`);
    page.announcer.textContent = "";
    post.resolve(answer());
    await done;
    await settle();
    assert.match(page.markup, new RegExp(`<h2>Job ${second}</h2>`), "the first job's page landed too early");
    assert.equal(page.actionMessage.hidden, true, "the outcome was put on the other job's page");
    page.runTimers();
    assert.equal(page.announcer.textContent, "", "the outcome was read out on the other job's page");
    assert.equal(page.location.pathname, `/queues/main/jobs/${first}`, "the outcome took the operator elsewhere");
    assert.equal(page.document.activeElement, page.document.body, "the outcome moved focus on the other job's page");

    back.resolve();
    await settle();
    assert.match(page.markup, new RegExp(`<h2>Job ${first}</h2>`));
    assert.equal(page.element(`action-${kind}`).disabled, false, "the button stayed off for good");
  });
}

test("a job that finishes while its Abort posts gets a live Retry once the abort is declined", async (t) => {
  const id = "ffffffff-0000-7000-8000-000000000008";
  let status = "running";
  const post = Promise.withResolvers();
  const page = await bootDashboard(t, {
    tag: "finished-during-abort-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => (options.method === "POST" ? post.promise : jobBody(id, { status })),
  });
  await clickElement(page, page.element("action-abort"), "button[data-action]");
  const confirmed = clickElement(page, page.element("abort-confirm"), "button[data-confirm-abort]");
  await settle();
  // The job finishes meanwhile, and a poll draws its Retry, kept off while the abort is out.
  status = "complete";
  page.poll();
  await settle();
  assert.equal(page.element("action-retry").disabled, true, "Retry looked live while the abort was out");
  post.resolve(jsonResponse({ aborted: false }));
  await confirmed;
  await settle();
  assert.equal(page.element("action-retry").disabled, false, "Retry stayed off with nothing out");
});

test("switching between One-Off and Cron mid-flight drops the stale tab response", async (t) => {
  const pendingJobs = [];
  let failCron = false;
  const page = await bootDashboard(t, {
    tag: "kind-switch-stale-response-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      const kind = new URL(url, "http://localhost").searchParams.get("kind");
      if (kind === "job" && pendingJobs.length === 0) {
        pendingJobs.push("initial");
        return jsonResponse({ jobs: queueJobs(1) });
      }
      if (kind === "cron" && failCron) {
        return new Response("upstream down", { status: 503 });
      }
      const answer = Promise.withResolvers();
      pendingJobs.push({ kind, resolve: () => answer.resolve(jsonResponse({ jobs: queueJobs(1) })) });
      return answer.promise;
    },
  });

  // Start a One-Off poll, then switch to Cron before it resolves.
  page.poll();
  const staleJobFetch = pendingJobs.pop();
  assert.equal(staleJobFetch.kind, "job");
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  assert.equal(page.element("kind-tab-cron").getAttribute("aria-pressed"), "true");
  assert.equal(page.element("kind-tab-job").getAttribute("aria-pressed"), "false");
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), "true");

  // Even when the follow-up Cron fetch fails transiently, the stale One-Off response must not overwrite Cron.
  failCron = true;
  staleJobFetch.resolve();
  await settle();
  assert.equal(page.element("kind-tab-cron").getAttribute("aria-pressed"), "true");
  assert.equal(page.element("kind-tab-job").getAttribute("aria-pressed"), "false");
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), "true");

  // Once the transient failure clears, the next poll paints Cron cleanly.
  failCron = false;
  page.poll();
  const cronFetch = pendingJobs.pop();
  assert.equal(cronFetch.kind, "cron");
  cronFetch.resolve();
  await settle();
  assert.match(page.markup, /id="kind-tab-cron"[^>]*\saria-pressed="true"/);
  assert.match(page.markup, /<th>Schedule \(UTC\)<\/th>/);
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), null);
});

test("another queue opens on its first page, without the filters of the queue before it", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, { tag: "queue-switch-test", path: "/queues/main", fetch: twoPages(requests) });
  const nextPage = async () => {
    await clickOn(page, "button[data-page]", { pager: "jobs", page: "1" });
    await settle();
  };
  typeName(page, "email");
  await submitJobName(page);
  await nextPage();
  await clickOn(page, "button[data-status]", { status: "failed" });
  await settle();
  assert.equal(lastListing(requests).searchParams.has("cursor_id"), false, "a new filter kept the old one's page");
  await nextPage();
  const before = lastListing(requests).searchParams;
  assert.deepEqual([before.get("name"), before.get("status"), before.has("cursor_id")], ["email", "failed", true]);

  await visit(page, "/queues/other");
  const { pathname, searchParams } = lastListing(requests);
  assert.equal(pathname, "/api/queues/other/jobs");
  for (const filter of ["name", "status", "cursor_id"]) assert.equal(searchParams.has(filter), false, filter);
  assert.match(page.markup, /Showing 1-25/);
  assert.equal(page.element("job-name-filter").value, "");
});

test("a click elsewhere closes the name suggestions, and an arrow opens them again", async (t) => {
  const page = await bootSearch(t, "outside-click-test", ["job-1"]);
  typeName(page, "job");
  await settle();
  assert.ok(page.list(), "the list never opened");
  page.documentHandlers.get("click")({ target: { closest: () => null } });
  assert.equal(page.list(), undefined);

  page.handlers.get("keydown")({ target: page.element("job-name-filter"), key: "ArrowDown", preventDefault() {} });
  await settle();
  assert.deepEqual(page.options().map((option) => option.getAttribute("aria-selected")), ["true"]);
});

test("Escape gives up on suggestions that have not arrived yet", async (t) => {
  const answers = [];
  const page = await bootSearch(t, "escape-pending-test", ["job-1"], { answers });
  typeName(page, "job");
  page.handlers.get("keydown")({ target: page.element("job-name-filter"), key: "Escape", preventDefault() {} });
  answers.forEach((answer) => answer());
  await settle();
  assert.equal(answers.length, 1);
  assert.equal(page.list(), undefined, "the answer opened the list Escape had dismissed");
});

test("a repaint keeps the caret in the search box where it was", async (t) => {
  const page = await bootSearch(t, "caret-test", []);
  typeName(page, "email");
  const input = page.element("job-name-filter");
  input.setSelectionRange(2, 3);
  await clickElement(page, page.element("status-filter-failed"), "button[data-status]");
  await settle();
  const repainted = page.element("job-name-filter");
  assert.notEqual(repainted, input);
  assert.deepEqual([repainted.selectionStart, repainted.selectionEnd], [2, 3]);
});

test("a filter and a page turn put the table back at its top", async (t) => {
  const page = await bootDashboard(t, { tag: "table-top-test", path: "/queues/main", fetch: twoPages([]) });
  for (const [id, selector] of [
    ["pager-jobs-next", "button[data-page]"],
    ["status-filter-failed", "button[data-status]"],
  ]) {
    page.scroller("jobs").scrollTop = 300;
    await clickElement(page, page.element(id), selector);
    await settle();
    assert.equal(page.scroller("jobs").scrollTop, 0, id);
  }
});

test("the workers table pages with its own cursor, and starts over on another queue", async (t) => {
  const requests = [];
  const workers = (count) => Array.from({ length: count }, (_, index) => ({ id: `worker-${index}`, stats: {} }));
  const page = await bootDashboard(t, {
    tag: "workers-pager-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (!url.includes("/workers?")) return jsonResponse({ jobs: [] });
      const { pathname, searchParams } = new URL(url, "http://localhost");
      requests.push([pathname, searchParams.get("cursor_started_at"), searchParams.get("cursor_id")]);
      return jsonResponse(searchParams.has("cursor_id")
        ? { workers: workers(3) }
        : { workers: workers(25), next_cursor: { started_at: "2026-01-01T00:00:00Z", id: "worker-24" } });
    },
  });
  await clickElement(page, page.element("pager-workers-next"), "button[data-page]");
  await settle();
  assert.deepEqual(requests.at(-1), ["/api/queues/main/workers", "2026-01-01T00:00:00Z", "worker-24"]);
  assert.match(page.markup, /Showing 26-28/);

  await visit(page, "/queues/other");
  assert.deepEqual(requests.at(-1), ["/api/queues/other/workers", null, null]);
  assert.match(page.markup, /Showing 1-25/);
});

test("the arrows pick a name suggestion that Enter commits, and Escape lets go of it", async (t) => {
  const requests = [];
  const page = await bootDashboard(t, { tag: "suggestion-keys-test", path: "/queues/main", fetch: twoPages(requests) });
  const press = (key) => page.handlers.get("keydown")({
    target: page.element("job-name-filter"), key, preventDefault() {},
  });
  for (const [keys, committed] of [
    [["ArrowDown"], "email"],
    [["ArrowDown", "ArrowUp"], "em"],
    [["ArrowDown", "Escape"], "em"],
  ]) {
    typeName(page, "em");
    await settle();
    const [option] = page.options();
    press(keys[0]);
    assert.equal(option.getAttribute("aria-selected"), "true");
    assert.equal(page.element("job-name-filter").getAttribute("aria-activedescendant"), option.id);
    keys.slice(1).forEach(press);
    await submitJobName(page);
    assert.equal(lastListing(requests).searchParams.get("name"), committed, keys.join(", "));
  }
});

test("a link and a row open their pages, and a modified click is left to the browser", async (t) => {
  const page = await bootSearch(t, "open-page-test", []);
  let prevented = 0;
  const preventDefault = () => { prevented += 1; };
  followLink(page, "/", { metaKey: true, preventDefault });
  assert.deepEqual([page.location.pathname, prevented], ["/queues/main", 0]);

  const row = page.element(`row-entry-${page.jobs[0].id}`);
  row.closest = (selector) => (selector === "tr[data-row-nav]" ? row : null);
  page.handlers.get("click")({ target: row, button: 0, metaKey: true, preventDefault });
  assert.deepEqual([page.location.pathname, prevented], ["/queues/main", 0]);
  page.handlers.get("click")({ target: row, button: 0, preventDefault });
  assert.equal(page.location.pathname, `/queues/main/jobs/${page.jobs[0].id}`);
  await settle();
  followLink(page, "/", { preventDefault });
  assert.deepEqual([page.location.pathname, prevented], ["/", 1]);
  await settle();
});

test("the one tab stop that opens a row's page is its link", async (t) => {
  const page = await bootSearch(t, "row-tab-stop-test", []);
  const [{ id }] = page.jobs;
  assert.equal(page.element(`row-entry-${id}`).hasAttribute("tabindex"), false);
  assert.match(page.markup, new RegExp(`<a href="/queues/main/jobs/${id}" id="link-entry-${id}"`));
});

// Browser tests outside this repository find the controls by these, so renaming one breaks them.
const TEST_IDS = [
  "account-log-out", "account-open", "home-open", "job-abort", "job-abort-cancel", "job-abort-confirm", "job-name-pick",
  "job-open", "job-retry", "job-status-filter", "jobs-filter-aborted", "jobs-filter-aborting", "jobs-filter-complete",
  "jobs-filter-failed", "jobs-filter-queued", "jobs-filter-running", "jobs-next", "jobs-previous", "jobs-search",
  "jobs-show-cron", "jobs-show-one-off", "message-dismiss", "password-change", "password-change-cancel",
  "password-change-current", "password-change-new", "password-change-repeat", "password-change-submit", "queue-open",
  "queues-next", "queues-previous", "queues-search", "sign-in-password", "sign-in-submit", "sign-in-username",
  "worker-open", "workers-next", "workers-previous",
];

test("every control carries a test ID, named for what it acts on and what it does", async (t) => {
  const id = "dddddddd-0000-7000-8000-000000000001";
  const fetch = async (url) => {
    if (url.endsWith("/queues")) return jsonResponse({ queues: [{ name: "main", execution: "idle" }] });
    if (url.includes("/job-names?")) return jsonResponse({ names: ["email"] });
    if (url.includes("/workers?")) return jsonResponse({ workers: [{ id: "worker-1", stats: {} }] });
    return url.includes("/jobs?") ? jsonResponse({ jobs: queueJobs(1) }) : jobBody(id);
  };
  const markups = [await readFile(new URL("../../dashboard/login.html", import.meta.url), "utf8")];
  const testIds = new Set();
  for (const [tag, path] of [["home", "/"], ["queue", "/queues/main"], ["job", `/queues/main/jobs/${id}`]]) {
    const page = await bootDashboard(t, { tag: `test-ids-${tag}-test`, path, auth: true, fetch });
    if (tag === "queue") {
      typeName(page, "em");
      await settle();
      assert.ok(page.list(), "the name suggestions never opened");
    }
    markups.push(page.markup);
  }
  for (const markup of markups) {
    const controls = [...markup.matchAll(/<(?:a|button|input|select|summary|textarea)\s[^>]*>/g)]
      .map(([tag]) => tag)
      .filter((tag) => !tag.includes('type="hidden"'));
    assert.ok(controls.length >= 3, "the page has no controls to check");
    for (const control of controls) testIds.add(/\sdata-testid="([a-z]+(?:-[a-z]+)+)"/.exec(control)?.[1] ?? control);
  }
  assert.deepEqual([...testIds].sort(), TEST_IDS);
});

// What a painted table shows: a list's rows, each keyed by its columns' titles, or the one record of a detail page,
// keyed by its rows' titles. A time is given as the instant it names.
const tableContent = (markup, scrollKey) => {
  const table = markup.slice(markup.indexOf(`data-scroll-key="${scrollKey}"`)).split("</table>")[0];
  const cells = (row, tag) => [...row.matchAll(new RegExp(`<${tag}[ >][\\s\\S]*?</${tag}>`, "g"))].map(([cell]) =>
    /datetime="([^"]*)"/.exec(cell)?.[1] ?? cell.replace(/<[^>]*>/g, "").trim());
  const [head, ...rows] = table.split("<tr").slice(1);
  if (!table.includes("<thead>")) {
    return Object.fromEntries([head, ...rows].map((row) => [cells(row, "th")[0], cells(row, "td")[0]]));
  }
  const titles = cells(head, "th");
  return rows.map((row) => Object.fromEntries(cells(row, "td").map((cell, index) => [titles[index], cell])));
};

test("every table shows each value under its own title", async (t) => {
  const at = (second) => new Date(Date.UTC(2026, 0, 1, 0, 0, second)).toISOString();
  const queue = {
    name: "main", oldest_ready_at: at(1), execution: "running", next_scheduled_at: at(2), has_live_workers: true,
    latest_failure_or_abort_at: at(3),
  };
  const worker = {
    id: "worker-1", queue: "main", started_at: at(4), heartbeat_at: at(5), expires_at: at(6), metadata: "about it",
    stats: { complete: 1, retried: 2, failed: 3, aborted: 4, uptime_ms: 5000 },
  };
  const [{ id }] = queueJobs(1);
  const job = {
    id, queue: "main", name: "email", kind: "cron", cron_expr: "0 9 * * *", status: "complete", attempts: 2, refunds: 0,
    max_attempts: 3, priority: 7, dedupe_key: "one", enqueued_at: at(7), scheduled_at: at(8), started_at: at(9),
    completed_at: at(10), retried_at: at(11), updated_at: at(12), worker_id: "worker-2", error: "an error",
    payload: "a payload", result: "a result", meta: "its metadata",
  };
  const page = await bootDashboard(t, {
    tag: "titled-values-test",
    path: "/",
    fetch: async (url) => {
      if (url.endsWith("/queues")) return jsonResponse({ queues: [queue] });
      if (url.includes("/workers?")) return jsonResponse({ workers: [worker] });
      if (url.includes("/workers/")) return jsonResponse({ worker });
      return url.includes("/jobs?") ? jsonResponse({ jobs: [job] }) : jobBody(id, job);
    },
  });
  assert.deepEqual(tableContent(page.markup, "queues"), [{
    Name: "main", "Ready since": at(1), Execution: "Running", "Next scheduled": at(2), Workers: "Online",
    "Latest failure/abort": at(3),
  }]);

  await visit(page, "/queues/main");
  const listed = { ID: id, Name: "email", Status: "Complete", Attempts: "2/3", Scheduled: at(8), Completed: at(10) };
  assert.deepEqual(tableContent(page.markup, "workers"), [{
    Worker: "worker-1", Complete: "1", Retried: "2", Failed: "3", Aborted: "4", Uptime: "5s",
  }]);
  assert.deepEqual(tableContent(page.markup, "jobs"), [listed]);
  await clickOn(page, "button[data-kind]", { kind: "cron" });
  await settle();
  assert.deepEqual(tableContent(page.markup, "crons"), [{ ...listed, "Schedule (UTC)": "0 9 * * *" }]);

  await visit(page, "/queues/main/workers/worker-1");
  assert.deepEqual(tableContent(page.markup, "worker-details"), {
    ID: "worker-1", Queue: "main", Complete: "1", Retried: "2", Failed: "3", Aborted: "4", Uptime: "5s", Started: at(4),
    "Last heartbeat": at(5), Expires: at(6), Metadata: "&quot;about it&quot;",
  });
  await visit(page, `/queues/main/jobs/${id}`);
  assert.deepEqual(tableContent(page.markup, "job-details"), {
    ID: id, Name: "email", "Schedule (UTC)": "0 9 * * *", Status: "Complete", Attempts: "2/3", Priority: "7",
    "Dedupe key": "one", Enqueued: at(7), Scheduled: at(8), Started: at(9), Completed: at(10), Retried: at(11),
    "Last updated": at(12), Worker: "worker-2", Error: "an error", Payload: "&quot;a payload&quot;",
    Result: "&quot;a result&quot;", Metadata: "&quot;its metadata&quot;",
  });
});

test("the attempts shown leave out the claims that were given back", async (t) => {
  const [job] = queueJobs(1);
  // One attempt allowed, and spent on the last of thirteen claims: deploys stopped the first twelve.
  const interrupted = { ...job, attempts: 13, refunds: 12, max_attempts: 13 };
  const page = await bootDashboard(t, {
    tag: "refunded-attempts-test",
    path: "/queues/main",
    fetch: async (url) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      return url.includes("/jobs?") ? jsonResponse({ jobs: [interrupted] }) : jobBody(job.id, interrupted);
    },
  });
  assert.match(page.markup, /<td class="num">1\/1<\/td>/);
  await visit(page, `/queues/main/jobs/${job.id}`);
  assert.match(page.markup, /<th scope="row">Attempts<\/th><td>1\/1<\/td>/);

  // A deploy under way: this list comes from a replica that does not send them yet.
  delete interrupted.refunds;
  await visit(page, "/queues/main");
  assert.match(page.markup, /<td class="num">13\/13<\/td>/);
});

test("statistics the server cut short or could not read are not shown as never reported", async (t) => {
  let flags = { stats_truncated: true };
  const page = await bootDashboard(t, {
    tag: "unreadable-statistics-test",
    path: "/queues/main/workers/worker-1",
    fetch: async () => jsonResponse({ worker: { id: "worker-1", queue: "main", stats: '{"complete": 5', ...flags } }),
  });
  assert.match(page.markup, /<th scope="row">Complete<\/th><td><span class="truncated"[^>]*>… truncated<\/span><\/td>/);
  flags = { stats_unparsed: true };
  page.poll();
  await settle();
  assert.match(page.markup, /<th scope="row">Complete<\/th><td><span class="truncated"[^>]*>Unreadable<\/span><\/td>/);
  flags = {};
  page.poll();
  await settle();
  assert.match(page.markup, /<th scope="row">Complete<\/th><td>–<\/td>/);
});

test("Log Out ends the session and opens the sign-in page, or says why it could not", async (t) => {
  const posts = [];
  let answer = failedResponse(500, "internal server error");
  const page = await bootDashboard(t, {
    tag: "logout-test", root: "/admin", path: "/admin", auth: true,
    fetch: async (url, options = {}) => {
      if (options.method !== "POST") return jsonResponse({ queues: [] });
      posts.push(url);
      return answer;
    },
  });
  const logout = page.element("account-action-logout");
  await clickElement(page, logout, "button[data-account-action]");
  assert.deepEqual([page.assigned, logout.disabled], [[], false]);
  assert.equal(page.accountMessage.textContent, "internal server error");
  assert.equal(page.accountMessage.title, "internal server error");
  answer = jsonResponse({});
  await clickElement(page, logout, "button[data-account-action]");
  assert.deepEqual(posts, ["/admin/api/account/logout", "/admin/api/account/logout"]);
  assert.deepEqual(page.assigned, ["/admin/login"]);
});

test("the password form reports a mismatch and a refusal, and closes once the password has changed", async (t) => {
  const posts = [];
  let answer = failedResponse(403, "current password is incorrect");
  const page = await bootDashboard(t, {
    tag: "password-form-test", path: "/", auth: true,
    fetch: async (url, options = {}) => {
      if (options.method !== "POST") return jsonResponse({ queues: [] });
      posts.push([url, JSON.parse(options.body)]);
      return answer;
    },
  });
  const error = { textContent: "" };
  const submit = { disabled: false };
  const confirm = { value: "other" };
  const form = {
    elements: { current_password: { value: "old" }, new_password: { value: "new" } }, resets: 0,
    matches: (selector) => selector === "#password-form",
    querySelector: (selector) => ({ ".form-error": error, '[name="confirm_password"]': confirm })[selector] ?? submit,
    reset() { this.resets += 1; },
  };
  const send = () => page.handlers.get("submit")({ target: form, preventDefault() {} });
  const dialog = page.element("password-dialog");
  dialog.querySelector = (selector) => ({ form, ".form-error": error })[selector];
  error.textContent = "left from last time";
  await clickElement(page, page.element("account-action-password"), "button[data-account-action]");
  assert.deepEqual([dialog.hasAttribute("open"), form.resets, error.textContent], [true, 1, ""]);
  await send();
  assert.equal(error.textContent, "New passwords do not match.");
  assert.deepEqual(posts, []);

  confirm.value = "new";
  const refused = send();
  assert.equal(submit.disabled, true, "the form could be sent twice");
  await refused;
  assert.deepEqual(posts, [["/api/account/password", { current_password: "old", new_password: "new" }]]);
  assert.equal(error.textContent, "current password is incorrect");
  assert.deepEqual([dialog.hasAttribute("open"), submit.disabled, form.resets], [true, false, 1]);

  answer = jsonResponse({});
  await send();
  assert.deepEqual([error.textContent, dialog.hasAttribute("open"), form.resets], ["", false, 2]);
  assert.equal(page.document.activeElement, page.element("account-summary"), "the closed dialog left focus on nothing");
  assert.equal(page.accountMessage.textContent, "Password changed.");
  assert.equal(page.accountMessage.title, "Password changed.");
  page.runTimers();
  assert.equal(page.accountMessage.textContent, "", "the message never went away");
  assert.equal(page.accountMessage.title, "", "the message tooltip never went away");
});

test("a queue that could not be read keeps its row and link, beside those of the others", async (t) => {
  const page = await bootDashboard(t, {
    tag: "unavailable-queue-test",
    path: "/",
    fetch: async () => jsonResponse({
      queues: [
        { name: "main", execution: "running", has_live_workers: true },
        { name: "remote", error: "The database took too long to answer." },
      ],
    }),
  });
  const [, main, remote] = page.markup.split("<tr ");
  assert.match(main, /<a href="\/queues\/main"[\s\S]*>Running<[\s\S]*>Online</);
  // No job is ready, which is not to say that the queue does nothing.
  assert.doesNotMatch(main, /Idle/);
  assert.match(remote, /<a href="\/queues\/remote"[\s\S]*>Unavailable<\/span> The database took too long to answer\.</);
  assert.doesNotMatch(remote, /Online|None|–/);
});

test("a long error scrolls in a box of its own", async (t) => {
  const id = "77777777-7777-7777-7777-777777777777";
  const page = await bootDashboard(t, {
    tag: "error-box-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async () => jobBody(id, { status: "failed", error: "line\n".repeat(500) }),
  });
  assert.match(page.markup, /<div class="error-banner error-box" data-scroll-key="job-error">line/);
  const stylesheet = await readFile(new URL("../../dashboard/app.css", import.meta.url), "utf8");
  assert.match(stylesheet, /\n\.error-box \{ max-height: [\d.]+rem; overflow: auto; \}/);
});

test("the queue search narrows the overview, back on its first page", async (t) => {
  const queues = Array.from({ length: 60 }, (_, index) => ({ name: `${index < 3 ? "mail" : "queue"}-${index}`, execution: "idle" }));
  const page = await bootDashboard(t, {
    tag: "queue-search-test", path: "/", fetch: async () => jsonResponse({ queues }),
  });
  // Clicked twice before the page lands, which turns one page.
  const next = page.element("pager-queues-next");
  void clickElement(page, next, "button[data-page]");
  void clickElement(page, next, "button[data-page]");
  await settle();
  assert.match(page.markup, /Showing 26-50/);
  const input = page.element("queue-name-filter");
  input.value = "mail";
  page.handlers.get("input")({ target: input });
  page.runTimers();
  await settle();
  assert.match(page.markup, /Showing 1-3/);
  assert.match(page.markup, /mail-2/);
  assert.doesNotMatch(page.markup, /queue-59/);
});

for (const [name, requestTimeout] of [
  ["the server sets no limit", 0],
  ["the server's limit is short", 1_500],
  ["the page does not know the server's limit", null],
]) {
  test(`a read gets 35 seconds where ${name}`, async (t) => {
    const limits = [];
    t.mock.method(AbortSignal, "timeout", (delay) => {
      limits.push(delay);
      return new AbortController().signal;
    });
    await bootDashboard(t, {
      tag: `read-limit-${requestTimeout}-test`,
      path: "/",
      requestTimeout,
      fetch: async () => jsonResponse({ queues: [] }),
    });
    assert.deepEqual(limits, [35_000]);
  });
}

test("a browser without AbortSignal.any still cancels the read of a page being left", async (t) => {
  const { any } = AbortSignal;
  AbortSignal.any = undefined;
  t.after(() => { AbortSignal.any = any; });
  const page = await bootDashboard(t, {
    tag: "no-signal-any-test",
    path: "/",
    fetch: async (url, { signal }) => {
      if (url.endsWith("/queues")) return stalledRead(signal);
      return jsonResponse(url.includes("/workers?") ? { workers: [] } : { jobs: [] });
    },
  });
  await visit(page, "/queues/main");
  assert.match(page.markup, /class="page-content queue-page"/, "the stalled read held the page back");
});

test("a retry answered while the next page is still loading opens nothing", async (t) => {
  const [id, retriedAs] = queueJobs(2).map((job) => job.id);
  const answer = Promise.withResolvers();
  const page = await bootDashboard(t, {
    tag: "leaving-retry-test",
    path: `/queues/main/jobs/${id}`,
    fetch: async (url, options = {}) => {
      if (options.method === "POST") return answer.promise;
      return url.endsWith("/queues") ? stalledRead(options.signal) : jobBody(id);
    },
  });
  const retried = clickElement(page, page.element("action-retry"), "button[data-action]");
  await visit(page, "/");
  answer.resolve(jsonResponse({ retried: true, job_id: retriedAs }));
  await retried;
  await settle();
  assert.equal(page.location.pathname, "/", "the answer took the operator to the new job");
});

test("a second row clicked while the first one's page is loading opens instead", async (t) => {
  const jobs = queueJobs(2);
  const page = await bootDashboard(t, {
    tag: "second-row-test",
    path: "/queues/main",
    fetch: async (url, { signal }) => {
      if (url.includes("/workers?")) return jsonResponse({ workers: [] });
      if (url.includes("/jobs?")) return jsonResponse({ jobs });
      return url.endsWith(jobs[0].id) ? stalledRead(signal) : jobBody(jobs[1].id);
    },
  });
  for (const { id } of jobs) {
    const row = { dataset: { rowNav: `/queues/main/jobs/${id}` } };
    row.closest = (selector) => (selector === "tr[data-row-nav]" ? row : null);
    page.handlers.get("click")({ target: row, button: 0, preventDefault() {} });
    await settle();
  }
  assert.equal(page.location.pathname, `/queues/main/jobs/${jobs[1].id}`);
  assert.match(page.markup, new RegExp(`<h2>Job ${jobs[1].id}</h2>`));
});

test("a page turn marks its own table as changing, and no other", async (t) => {
  const page = await bootDashboard(t, {
    tag: "page-turn-frame-test",
    path: "/queues/main",
    fetch: async (url, { signal }) => {
      if (url.includes("cursor_")) return stalledRead(signal);
      if (url.includes("/workers?")) {
        const next_cursor = { started_at: "2026-01-01T00:00:00Z", id: "worker-1" };
        return jsonResponse({ workers: [{ id: "worker-1", stats: null }], next_cursor });
      }
      const jobs = queueJobs(25);
      return jsonResponse({ jobs, next_cursor: { enqueued_at: "2026-01-01T00:00:00Z", id: jobs.at(-1).id } });
    },
  });
  void clickElement(page, page.element("pager-workers-next"), "button[data-page]");
  assert.equal(page.element("pager-workers-next").getAttribute("aria-disabled"), "true");
  assert.equal(page.workersFrame.getAttribute("aria-busy"), "true", "the workers gave no sign that they were changing");
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), null, "a page of workers dimmed the jobs");
  void clickElement(page, page.element("pager-jobs-next"), "button[data-page]");
  assert.equal(page.jobsFrame.getAttribute("aria-busy"), "true", "the jobs gave no sign that they were changing");
});
