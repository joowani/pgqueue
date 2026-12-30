export const cursorView = () => ({
  cursor: null,
  history: [],
  start: 1,
  nextCursor: null,
  pageCount: 0,
  limit: 25,
});

// Where layout() divides the page's content into its parts, which a repaint replaces one at a time (see paint).
export const PART_BREAK = "<!-- part -->";

export const escapeHtml = (value) =>
  String(value).replace(/[&<>"']/g, (character) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  })[character]);

// Each unit takes over at 999.95 of the one below it, not at 1000: toFixed(1) rounds anything above that up to
// "1000.0K". Billions and trillions too, or a worker past a billion completions — under two weeks at 1,000 jobs a
// second — read "1000.0M", then "5000.0M".
const COMPACT_UNITS = [
  [999_950_000_000, 1e12, "T"],
  [999_950_000, 1e9, "B"],
  [999_950, 1e6, "M"],
  [10_000, 1e3, "K"],
];

// A number `parseJsonExactly` kept as its digits is not a JavaScript number: printed as those digits rather than
// compared, which would throw.
const exactNumber = (value) => (typeof value === "object" ? JSON.stringify(value) : null);

export const compact = (value) => {
  if (value == null) return "–";
  const exact = exactNumber(value);
  if (exact != null) return exact;
  for (const [floor, scale, unit] of COMPACT_UNITS) {
    if (value >= floor) return `${(value / scale).toFixed(1)}${unit}`;
  }
  return String(value);
};

// JSON numbers can lose digits as JavaScript numbers: a payload's `"user_id": 1234567890123456789` read as
// 1234567890123456800, and an operator copied the wrong id. Where the browser exposes each number's source text, one
// that would print other digits is kept as that text instead, which `JSON.stringify` prints verbatim. PostgreSQL keeps
// the zeros a fraction ends in, and those alone are no difference: 1.50 is the number 1.5.
const keepLossyNumbers =
  typeof JSON.rawJSON === "function"
    ? (_key, value, context) => {
        if (typeof value !== "number" || context?.source === undefined) return value;
        const digits = /^-?\d+\.\d+$/.test(context.source) ? context.source.replace(/\.?0+$/, "") : context.source;
        return String(value) === digits ? value : JSON.rawJSON(context.source);
      }
    : undefined;

export const parseJsonExactly = (text) => JSON.parse(text, keepLossyNumbers);

export const duration = (milliseconds) => {
  if (milliseconds == null) return "–";
  const exact = exactNumber(milliseconds);
  if (exact != null) return exact;
  // A consumer writes its own statistics, so an uptime can be anything.
  if (!Number.isFinite(milliseconds)) return String(milliseconds);
  const seconds = Math.floor(milliseconds / 1000);
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ${seconds % 60}s`;
  if (seconds < 86400) {
    return `${Math.floor(seconds / 3600)}h ${Math.floor((seconds % 3600) / 60)}m`;
  }
  return `${Math.floor(seconds / 86400)}d ${Math.floor((seconds % 86400) / 3600)}h`;
};

export const dashboardHome = (root) => root || "/";

export const dashboardUrl = (root, href) =>
  href === "/" ? dashboardHome(root) : root + href;

export const pageOf = (items, view) => {
  const lastOffset = items.length
    ? Math.floor((items.length - 1) / view.limit) * view.limit
    : 0;
  view.offset = Math.min(view.offset, lastOffset);
  return items.slice(view.offset, view.offset + view.limit);
};

export const resetCursor = (view) => {
  view.cursor = null;
  view.history = [];
  view.start = 1;
  view.nextCursor = null;
  view.pageCount = 0;
};

export const appendCursor = (params, cursor, timestampKey) => {
  if (!cursor) return;
  params.set(timestampKey, cursor.timestamp);
  params.set("cursor_id", cursor.id);
};

export const entryRequestKey = (view, kind) =>
  JSON.stringify([
    view.queue,
    kind,
    [...view.statuses].sort(),
    view.name,
    view.limit,
    view.cursor,
  ]);

const decodeSegment = (segment) => {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
};

export const parseRoute = (pathname, root) => {
  let path = pathname;
  if (root && (path === root || path.startsWith(`${root}/`))) {
    path = path.slice(root.length) || "/";
  }

  const workerMatch = path.match(/^\/queues\/([^/]+)\/workers\/([^/]+)$/);
  if (workerMatch) {
    return {
      view: "worker",
      queue: decodeSegment(workerMatch[1]),
      id: workerMatch[2],
    };
  }

  const jobMatch = path.match(/^\/queues\/([^/]+)\/jobs\/([^/]+)$/);
  if (jobMatch) {
    return {
      view: "job",
      queue: decodeSegment(jobMatch[1]),
      id: jobMatch[2],
    };
  }

  const queueMatch = path.match(/^\/queues\/([^/]+)$/);
  if (queueMatch) {
    return { view: "queue", queue: decodeSegment(queueMatch[1]), id: null };
  }

  return { view: "home", queue: null, id: null };
};

// Job names are at most 255 UTF-8 bytes — enqueue refuses a longer one, and the listing refuses a longer filter — so a
// filter past that can match nothing.
export const exceedsJobNameLimit = (name) => new TextEncoder().encode(name).length > 255;

// A filter no job name can match, which the listing refuses outright: past the length limit, or carrying a NUL, which
// PostgreSQL text cannot hold. Asked of the server, the refusal replaced the whole page — search box included — on
// every poll, and filters survive navigation, so only a reload or another queue cleared it.
export const matchesNoJobName = (name) => name.includes("\0") || exceedsJobNameLimit(name);

export const isSuggestionResponseCurrent = (view, requestId, prefix) =>
  view.suggestionRequest === requestId && view.query === prefix;

// calendar/numberingSystem are load-bearing: clockText pastes these parts into
// a fixed YYYY-MM-DD, and a locale default would render th-TH as Buddhist 2569
// or fa-IR in Persian digits, disagreeing with the ISO `datetime=` when()
// writes on the same element.
/** @type {Intl.DateTimeFormatOptions} */
const CALENDAR_OPTIONS = {
  calendar: "gregory",
  numberingSystem: "latn",
};

/** @type {Intl.DateTimeFormatOptions} */
const DATE_OPTIONS = {
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  ...CALENDAR_OPTIONS,
};

/** @type {Intl.DateTimeFormatOptions} */
const TIME_OPTIONS = {
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
  ...CALENDAR_OPTIONS,
};

// The engine can report a zone it then refuses: V8 resolves `Etc/Unknown` where it cannot detect one (an empty `TZ`,
// some minimal containers), and the formatters below threw on it while this module loaded, leaving the page on
// "Loading…" for good.
const usableTimeZone = (zone) => {
  try {
    new Intl.DateTimeFormat(undefined, { timeZone: zone });
    return zone;
  } catch {
    return "UTC";
  }
};

// Cached per time zone so repeated boots (in tests) avoid constructing fresh Intl formatters every time.
const clockFormatCache = new Map();
const clockFormats = (timeZone) => {
  let cached = clockFormatCache.get(timeZone);
  if (!cached) {
    cached = {
      date: new Intl.DateTimeFormat(undefined, { ...DATE_OPTIONS, timeZone }),
      time: new Intl.DateTimeFormat(undefined, { ...TIME_OPTIONS, timeZone }),
    };
    clockFormatCache.set(timeZone, cached);
  }
  return cached;
};

/* pgqueue dashboard — no-build-step vanilla JS SPA.
 * Routes:  /            queues overview
 *          /queues/:q          queue detail (workers, jobs, crons)
 *          /queues/:q/workers/:id worker detail
 *          /queues/:q/jobs/:id job detail (payload/result, retry/abort)
 * Data refreshes every 5s while visible; navigation uses pushState.
 */
export const startDashboard = (moduleUrl = import.meta.url) => {
  const ROOT = document.querySelector('meta[name="pgqueue-root"]')?.content || "";
  const DASHBOARD_USER = document.querySelector('meta[name="pgqueue-user"]')?.content || "anonymous";
  const AUTH_ENABLED = document.querySelector('meta[name="pgqueue-auth-enabled"]')?.content === "true";
  // The fingerprint the shell loaded this module with, `app.mjs?v=…`. `/static/` files are cached for an hour, and the
  // templates stamp every URL they link with it so an upgrade replaces them at once. The breadcrumb logo is the one
  // asset linked from here, and its bare URL was a cache entry no upgrade invalidated: the old logo, for up to an hour.
  const ASSET_VERSION = new URL(moduleUrl).searchParams.get("v");
  const ASSET_QUERY = ASSET_VERSION ? `?v=${encodeURIComponent(ASSET_VERSION)}` : "";
  const DASHBOARD_TIME_ZONE = usableTimeZone(Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC");
  const app = document.getElementById("app");
  // The one live region, kept outside #app by index.html so that no paint replaces it: a region a repaint swaps in, or
  // one unhidden in the same step that fills it, is often never read out.
  const announcer = document.getElementById("announcer");
  const REFRESH_MS = 5000;
  // How long the server gives a request; 0 where the dashboard sets no limit, mounted in an application.
  const REQUEST_TIMEOUT_MS = Number(document.querySelector('meta[name="pgqueue-request-timeout-ms"]')?.content) || 0;
  // Longer than the server takes to answer a read, at least 30 seconds, so that its own answer comes first.
  const READ_TIMEOUT_MS = Math.max(REQUEST_TIMEOUT_MS, 30000) + 5000;
  // Longer still: mounted in an application, a Retry's two lock waits and I/O timeout can take up to 70 seconds.
  const POST_TIMEOUT_MS = Math.max(READ_TIMEOUT_MS, 120000);
  const ACCOUNT_MESSAGE_MS = 10000;
  const SCROLL_IDLE_MS = 150;
  const PRESS_LIMIT_MS = 1000;

  // Module-level so it survives repaints: a paint can replace any part of #app, so no
  // per-table state can live in the DOM. Reset only when the queue changes.
  const queuesView = { name: "", offset: 0, limit: 25 };
  const workersView = { queue: null, ...cursorView() };
  const createEntryView = () => ({
    queue: null,
    ...cursorView(),
    statuses: new Set(),
    name: "",
    query: "",
    suggestions: [],
    suggestionIndex: -1,
    suggestionsOpen: false,
    // Monotonic, and deliberately not reset: it is what lets a landing response
    // recognise that it has been superseded.
    suggestionRequest: 0,
  });
  const entries = {
    job: { key: "jobs", view: createEntryView() },
    cron: { key: "crons", view: createEntryView() },
  };
  const activeEntry = () => entries[entryKind];
  // Keyed by page and table: the same table on another queue, or the details table of another job, is a different list,
  // and opened at whatever offset the last one had been scrolled to.
  const scrollPositions = new Map();
  const scrollSlot = (path, key) => `${path}#${key}`;
  let entryKind = "job";
  let queueSearchTimer;
  let suggestionTimer;
  let accountMessageTimer;

  const esc = escapeHtml;

  // The leading icon of an action button: stroked in the button's own color (see `.icon` in app.css) and hidden from
  // screen readers, since the label beside it says the same.
  const ICON_PATHS = {
    abort: '<circle cx="12" cy="12" r="9"/><path d="m5.7 5.7 12.6 12.6"/>',
    close: '<path d="M6 6l12 12M18 6 6 18"/>',
    logout: '<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9"/>',
    next: '<path d="m9 18 6-6-6-6"/>',
    password: '<rect x="4" y="11" width="16" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/>',
    previous: '<path d="m15 18-6-6 6-6"/>',
    retry: '<path d="M21 12a9 9 0 1 1-2.6-6.4L21 8M21 3v5h-5"/>',
  };
  const icon = (name) => `<svg class="icon" viewBox="0 0 24 24" aria-hidden="true">${ICON_PATHS[name]}</svg>`;

  // A status as a label. The API spells them in lowercase, which is also what the class names and filters use.
  const statusLabel = (status) => status.charAt(0).toUpperCase() + status.slice(1);

  // Every read a page issues shares one controller, so leaving the page cancels a render still waiting on the server.
  // Without it a stalled poll held the single render slot: a click to another page changed the URL but left the old
  // page on screen — its Retry and Abort refused, since they act only on the page that is rendered — until the stale
  // response landed or timed out. Leaving a page cancels no post: an action has to finish to be reported.
  let pageReads = new AbortController();
  const abandonPageReads = () => {
    pageReads.abort();
    pageReads = new AbortController();
  };

  // A server that goes silent, frozen or behind a dropped connection, never fails a request, so the page gives up on it
  // after a while. Without a limit, a read held the single render slot, so every later poll was skipped and the page
  // kept showing old data with no sign of it, and an action or a password change left its buttons off for good.
  const readSignal = () =>
    AbortSignal.any?.([pageReads.signal, AbortSignal.timeout(READ_TIMEOUT_MS)]) ?? pageReads.signal;

  const requestJson = async (path, { exact = false, ...options } = {}) => {
    const isRead = options.method === undefined;
    const signal = isRead ? readSignal() : AbortSignal.timeout?.(POST_TIMEOUT_MS);
    // Asked of the signal, not of the error: Safari ends a request, and Firefox an answer cut off after its headers,
    // with an AbortError whether the page was left or the server took too long.
    const timedOut = () => signal?.reason?.name === "TimeoutError";
    // What a failed request throws: `message`, unless the page gave up on the request itself.
    const requestError = (error, message) => {
      if (!timedOut()) return error?.name === "AbortError" ? error : new Error(message);
      const late = "The dashboard server did not answer in time.";
      return new Error(isRead ? late : `${late} Your request may still take effect.`);
    };
    const response = await fetch(`${ROOT}/api${path}`, {
      signal,
      ...options,
      // On reads too, not only on the actions that require it: the server answers a request carrying it without a Basic
      // challenge, which the browser would otherwise meet with its own credentials dialog in place of the redirect
      // below.
      headers: { "X-PGQueue-Request": "dashboard", ...options.headers },
    }).catch((error) => {
      // The browser's own words for it, "Failed to fetch" or "Load failed", say nothing an operator can act on.
      throw requestError(error, "The dashboard server could not be reached.");
    });
    // Without built-in authentication there is no login form to go to: the 401 came from the application's own
    // middleware, so it fails like any other request, and a reload by the user hands the page back to that middleware.
    // Reloading automatically would loop forever behind a middleware that guards only the API.
    if (response.status === 401 && AUTH_ENABLED) {
      // Never resolves, deliberately: the redirect is already under way and no caller should run on. Session expired,
      // or a password change killed it. Signing in returns to this page.
      const page = location.pathname.slice(ROOT.length);
      const next = page.startsWith("/queues/") ? `?next=${encodeURIComponent(page)}` : "";
      window.location.assign(`${ROOT}/login${next}`);
      return new Promise(() => {});
    }
    if (!response.ok) {
      const body = await response.json().catch((error) => {
        // Aborting a read can reject the body after fetch has already returned the response headers.
        if (error?.name === "AbortError" && !timedOut()) throw error;
        return {};
      });
      // The status goes with it: render() tells a page that is gone (a 404) from a refresh that failed (see
      // `retryableFailure`).
      throw Object.assign(new Error(body?.error || `The dashboard server answered with an error (${response.status}).`), {
        status: response.status,
      });
    }
    try {
      return exact ? parseJsonExactly(await response.text()) : await response.json();
    } catch (error) {
      // Not JSON, as when the application's own middleware sent an expired session on to its sign-in page. The parser's
      // words for it say nothing an operator can act on.
      throw requestError(error, "The dashboard server sent an answer this page could not read. Try reloading the page.");
    }
  };

  const api = (path) => requestJson(path);
  // For the views that print stored JSON bodies, where every digit the server sent has to survive (see
  // `parseJsonExactly`).
  const apiExact = (path) => requestJson(path, { exact: true });

  const post = (path, payload) =>
    requestJson(path, {
      method: "POST",
      headers: payload === undefined ? {} : { "Content-Type": "application/json" },
      body: payload === undefined ? undefined : JSON.stringify(payload),
    });

  // A `stats` document past the server's body cap arrives as the leading
  // characters of the stored JSON — a string, not an object — so `stats?.complete`
  // and every sibling below read `undefined` and render "–", indistinguishable
  // from a worker that reported nothing. `Consumer::heartbeat` is a public writer
  // of `stats`, so the cap is reachable, and `stats_truncated` is the server
  // saying which of the two it is: this is where that flag reaches the screen,
  // as jsonBlock does for `metadata`. One nested too deeply to read arrives as a
  // string too, whole, and `stats_unparsed` says so.
  const statCell = (worker, key, render = compact) => {
    if (worker.stats_truncated) {
      return '<span class="truncated" title="These statistics are too large to show here.">… truncated</span>';
    }
    if (worker.stats_unparsed) {
      return '<span class="truncated" title="These statistics are nested too deeply to show here.">Unreadable</span>';
    }
    return esc(render(worker.stats?.[key]));
  };

  // A timestamp is printed in two zones: the browser's for its text, UTC for its title.
  const localClock = clockFormats(DASHBOARD_TIME_ZONE);
  const utcClock = clockFormats("UTC");

  // Rust timestamps can include years outside 1..=9999, which ECMAScript
  // rejects, and every Intl formatter throws RangeError on that Invalid Date. That
  // escapes into render()'s catch, which the 5s poll then rebuilds forever, so
  // one bad timestamp would take every route down. when() stays total.
  const parsed = (iso) => {
    const date = new Date(iso);
    return Number.isNaN(date.getTime()) ? null : date;
  };

  const clockText = (clock, date) => {
    const parts = Object.fromEntries(
      clock.date
        .formatToParts(date)
        .filter((part) => part.type !== "literal")
        .map((part) => [part.type, part.value]),
    );
    const timeParts = Object.fromEntries(
      clock.time
        .formatToParts(date)
        .filter((part) => part.type !== "literal")
        .map((part) => [part.type, part.value]),
    );
    return `${parts.year}-${parts.month}-${parts.day} ${timeParts.hour}:${timeParts.minute}:${timeParts.second}`;
  };

  // The text is in the browser's zone, which nothing else on the page names, beside cron schedules written in UTC: a
  // `0 9 * * *` next to 18:00 read as a broken schedule in Seoul. So the title names the zone, and the same instant in
  // UTC.
  const when = (iso) => {
    if (!iso) return "–";
    const date = parsed(iso);
    if (!date) return `<time class="timestamp">${esc(iso)}</time>`;
    const title = `${DASHBOARD_TIME_ZONE} time; ${clockText(utcClock, date)} UTC`;
    return `<time class="timestamp" datetime="${esc(date.toISOString())}" title="${esc(title)}">` +
      `${esc(clockText(localClock, date))}</time>`;
  };

  const statusBadge = (status) =>
    `<span class="status ${esc(status)}"><span class="dot"></span>${esc(statusLabel(status))}</span>`;

  // A truncated body arrives as the leading characters of the stored JSON, as
  // a string, because the server refuses to move an unbounded payload off the
  // database. So does one nested too deeply to print indented, whole. Re-encoding
  // that string as JSON would quote and escape it, so it is printed as it came,
  // with a cut called out.
  //
  // `key` names the block for scroll restoration: a page that repaints on every heartbeat — a worker's, a running
  // job's — otherwise threw a long document back to its top each time.
  const jsonBlock = (row, field, key) => {
    const value = row[field];
    const open = `<pre class="blob" data-scroll-key="${esc(key)}">`;
    if (row[`${field}_truncated`]) return `${open}${esc(value)}<span class="truncated">… truncated</span></pre>`;
    if (row[`${field}_unparsed`]) return `${open}${esc(value)}</pre>`;
    return `${open}${value == null ? "–" : esc(JSON.stringify(value, null, 2))}</pre>`;
  };

  // Stored errors are capped at 1 MiB and this route cuts them further for the
  // browser. They are already strings, so only the visible cut is new. A long one
  // scrolls in a box of its own, as jsonBlock's do: a backtrace otherwise pushed
  // the payload and the result pages down.
  const errorBlock = (value, truncated) => {
    if (!value) return "–";
    const cut = truncated ? '<span class="truncated">… truncated</span>' : "";
    return `<div class="error-banner error-box" data-scroll-key="job-error">${esc(value)}${cut}</div>`;
  };

  // The attempts a job has spent, of those it was given. A claim that was given back, as a worker that shuts down does,
  // counts in both columns and in `refunds`: a job allowed one attempt and interrupted twelve times read 13/13. A list
  // from a replica that still runs 0.5.1 has no `refunds`.
  const attemptsText = ({ attempts, refunds = 0, max_attempts }) => `${attempts - refunds}/${max_attempts - refunds}`;

  // `value` is interpolated as HTML, because most callers pass a fragment they
  // built themselves (statusBadge, jsonBlock, errorBlock, a <span class="mono">).
  // Escaping is therefore the caller's job, and every call site that passes
  // server data directly wraps it in esc(). This is the only place in this file
  // where that responsibility inverts, so it is the one to check when adding a
  // row: an unescaped job name or dedupe key here is stored XSS.
  const detailRow = (label, value) =>
    `<tr><th scope="row">${label}</th><td>${value}</td></tr>`;

  const url = (href) => dashboardUrl(ROOT, href);

  // A paint can replace any part of #app, so focus survives a repaint only by id.
  // Every focusable control emitted by this file needs one, derived from its own
  // data so it is stable across repaints and across list reordering. Parts are
  // percent-encoded because ids may not contain whitespace and queue names may.
  // The exception is a scroll box — a long payload, a table taller than its
  // frame — which the browser makes a tab stop by itself once it overflows:
  // paint() finds it again by its data-scroll-key, so each needs a key unique
  // on its page instead. A list's box also takes the focus of a row that left
  // it, and carries `tabindex="-1"` for that.
  const domId = (...parts) => parts.map((part) => encodeURIComponent(part)).join("-");

  // `href` and `id` are escaped here; `text` is not, for the same reason
  // detailRow's `value` is not — callers pass markup (a <span class="mono">
  // wrapper) as often as a bare string. Every current call site escapes it.
  const link = (href, text, id, testId) =>
    `<a href="${esc(url(href))}" id="${esc(id)}" data-testid="${testId}" data-nav>${text}</a>`;

  // The current page's crumb names the page: paint() copies its title into the document's and moves focus to it after
  // a navigation, so it carries a fixed id, and `tabindex="-1"` to take focus from script without adding a tab stop.
  const CURRENT_CRUMB_ID = "breadcrumb-current";

  const breadcrumb = (href, label) => {
    const safeLabel = esc(label);
    const content = label === "PGQueue"
      ? `<img class="breadcrumb-logo" src="${esc(url(`/static/favicon.svg${ASSET_QUERY}`))}" alt="" ` +
        `width="20" height="20" aria-hidden="true"><span>${safeLabel}</span>`
      : safeLabel;
    return href
      ? `<li><a href="${esc(url(href))}" id="${esc(domId("breadcrumb", href))}" ` +
        `data-testid="${href === "/" ? "home" : "queue"}-open" data-nav title="${safeLabel}">${content}</a></li>`
      : `<li><span id="${CURRENT_CRUMB_ID}" aria-current="page" tabindex="-1" title="${safeLabel}">${content}</span></li>`;
  };

  // A click anywhere on a row opens its page, for a mouse alone. The link in the row does that for a keyboard: made
  // focusable as well, each row was a second tab stop to the same page, which a screen reader could not name.
  const rowNavAttrs = (href, id) =>
    `class="clickable-row" id="${esc(id)}" data-row-nav="${esc(url(href))}"`;

  // The queue page has two pagers, so each button names the list it pages: two "Next" buttons told a screen reader
  // nothing about which table either one moved.
  const PAGED_LISTS = { queues: "Queues", workers: "Workers", jobs: "Jobs", crons: "Cron Jobs" };

  const pagerMarkup = (name, first, last, hasPrevious, hasNext) => {
    const list = PAGED_LISTS[name];
    return `<div class="pager">
      <span class="pager-summary" id="${esc(domId("pager", name, "summary"))}">Showing ${first}-${last}</span>
      <div class="pager-controls">
        <button type="button" class="outline" id="${esc(domId("pager", name, "prev"))}" data-testid="${name}-previous"
                data-pager="${esc(name)}" data-page="-1" aria-label="Previous Page of ${esc(list)}"
                ${hasPrevious ? "" : "disabled"}>${icon("previous")}Previous</button>
        <button type="button" class="outline" id="${esc(domId("pager", name, "next"))}" data-testid="${name}-next"
                data-pager="${esc(name)}" data-page="1" aria-label="Next Page of ${esc(list)}"
                ${hasNext ? "" : "disabled"}>${icon("next")}Next</button>
      </div>
    </div>`;
  };

  const accountControls = () => AUTH_ENABLED
    ? `<span class="account-message" role="status" aria-live="polite"></span>
      <details class="account-menu">
        <summary id="account-summary" data-testid="account-open" title="Account actions">${esc(DASHBOARD_USER)}</summary>
        <ul>
          <li><button type="button" id="account-action-password" data-testid="password-change"
                      data-account-action="password">${icon("password")}Change Password</button></li>
          <li><button type="button" id="account-action-logout" data-testid="account-log-out"
                      data-account-action="logout">${icon("logout")}Log Out</button></li>
        </ul>
      </details>`
    : `<span title="Signed-in user">${esc(DASHBOARD_USER)}</span>`;

  // `.app-dialog` is the one dialog component: this form and the Abort confirmation (abortDialog) share its card.
  const passwordDialog = () => AUTH_ENABLED
    ? `<dialog class="app-dialog" id="password-dialog" aria-labelledby="password-dialog-title"
          aria-describedby="password-dialog-text">
        <article>
          <form id="password-form">
            <header><h2 id="password-dialog-title">Change Password</h2></header>
            <p id="password-dialog-text">The new password works on this server only, until the server restarts. To
              change the password for good, change it in the application's configuration.</p>
            <label for="current-password">Current password</label>
            <input id="current-password" data-testid="password-change-current" name="current_password" type="password"
                   autocomplete="current-password" required>
            <label for="new-password">New password</label>
            <input id="new-password" data-testid="password-change-new" name="new_password" type="password"
                   autocomplete="new-password" minlength="8" required>
            <label for="confirm-password">Confirm new password</label>
            <input id="confirm-password" data-testid="password-change-repeat" name="confirm_password" type="password"
                   autocomplete="new-password" minlength="8" required>
            <p class="form-error" role="alert"></p>
            <footer>
              <button type="button" class="secondary" id="password-cancel" data-testid="password-change-cancel"
                      data-account-action="cancel-password">${icon("close")}Cancel</button>
              <button type="submit" id="password-submit"
                      data-testid="password-change-submit">${icon("password")}Change Password</button>
            </footer>
          </form>
        </article>
      </dialog>`
    : "";

  // Abort stops a running handler where it is, and a retry can only run the job again from its start, so the button
  // asks first. Cancel comes first: showModal() focuses the first button, so a second Enter dismisses the question
  // rather than answering it.
  const abortDialog = (noun) => `<dialog class="app-dialog" id="abort-dialog" aria-labelledby="abort-dialog-title"
          aria-describedby="abort-dialog-text">
        <article>
          <div>
            <header><h2 id="abort-dialog-title">Abort This ${esc(noun)}?</h2></header>
            <p id="abort-dialog-text">A queued job will not run, and a running one stops where it is. A retry starts it
              over from the beginning.</p>
            <footer>
              <button type="button" class="secondary" id="abort-cancel" data-testid="job-abort-cancel"
                      data-close-dialog>${icon("close")}Cancel</button>
              <button type="button" id="abort-confirm" data-testid="job-abort-confirm"
                      data-confirm-abort>${icon("abort")}Abort</button>
            </footer>
          </div>
        </article>
      </dialog>`;

  // `.refresh-error` is filled by setRefreshError, never by markup, and read out
  // through the announcer rather than as a live region of its own. The page
  // content carries a scroll key because on a short or narrow screen it
  // scrolls as a whole (see app.css), and every poll that changed anything
  // threw it back to the top. Each of `parts` is one element, and the content holds nothing else, so the content's
  // children are the parts, in order.
  const layout = (crumbs, parts, pageClass = "") => `
    <header class="app-header">
      <nav class="breadcrumbs" aria-label="Breadcrumb">
        <ol>${crumbs.join("")}</ol>
      </nav>
      <div class="nav-context">
        <span class="refresh-error" hidden></span>
        ${accountControls()}
      </div>
    </header>
    ${passwordDialog()}
    <div class="page-content ${esc(pageClass)}" data-scroll-key="page">${PART_BREAK}${
      parts.map((part) => part.trim()).join(PART_BREAK)
    }${PART_BREAK}</div>`;

  const signalBadge = (value, tone = "") =>
    `<span class="signal${tone ? ` ${esc(tone)}` : ""}">${esc(value)}</span>`;

  const executionTone = (execution) => execution === "running"
    ? "running"
    : execution === "aborting" ? "aborted" : "";

  const homeView = async () => {
    const { queues } = await api("/queues");
    const queueNeedle = queuesView.name.trim().toLowerCase();
    const filteredQueues = queueNeedle
      ? queues.filter((queue) => queue.name.toLowerCase().includes(queueNeedle))
      : queues;
    const visibleQueues = pageOf(filteredQueues, queuesView);
    // Each queue may have a database of its own, so one that could not be read comes with an `error` instead.
    const signalCells = (q) => q.error
      ? `<td colspan="5">${signalBadge("Unavailable", "failed")} ${esc(q.error)}</td>`
      : `<td>${q.oldest_ready_at ? when(q.oldest_ready_at) : "–"}</td>
          <td class="queue-state">${signalBadge(statusLabel(q.execution), executionTone(q.execution))}</td>
          <td>${q.next_scheduled_at ? when(q.next_scheduled_at) : "–"}</td>
          <td class="queue-state">${signalBadge(q.has_live_workers ? "Online" : "None", q.has_live_workers ? "complete" : "failed")}</td>
          <td>${q.latest_failure_or_abort_at ? when(q.latest_failure_or_abort_at) : "–"}</td>`;
    const rows = visibleQueues
      .map(
        (q) => `<tr ${rowNavAttrs(`/queues/${encodeURIComponent(q.name)}`, domId("row-queue", q.name))}>
          <td class="queue-name" title="${esc(q.name)}">${link(
            `/queues/${encodeURIComponent(q.name)}`,
            esc(q.name),
            domId("link-queue", q.name),
            "queue-open",
          )}</td>
          ${signalCells(q)}
        </tr>`,
      )
      .join("");
    return layout(
      [breadcrumb(null, "PGQueue")],
      [`<section class="table-section queues-section">
        <h2>Queues</h2>
        <form class="table-search search-filter" aria-label="Search queues">
          <div class="search-field">
            <input type="search" id="queue-name-filter" data-testid="queues-search" placeholder="Search queue names"
                   aria-label="Search queues by name" autocomplete="off" spellcheck="false"
                   value="${esc(queuesView.name)}">
          </div>
        </form>
        <div class="table-frame">
          <div class="table-scroll" data-scroll-key="queues" tabindex="-1" role="region" aria-label="${PAGED_LISTS.queues}"><table class="data-table">
            <thead><tr><th>Name</th><th>Ready since</th><th>Execution</th>
            <th>Next scheduled</th><th>Workers</th><th>Latest failure/abort</th></tr></thead>
            <tbody>${rows || '<tr class="empty-row"><td colspan="6">No queues found.</td></tr>'}</tbody>
          </table></div>
          ${pagerMarkup(
            "queues",
            visibleQueues.length ? queuesView.offset + 1 : 0,
            queuesView.offset + visibleQueues.length,
            queuesView.offset > 0,
            queuesView.offset + visibleQueues.length < filteredQueues.length,
          )}
        </div>
      </section>`],
      "home-page",
    );
  };

  const STATUSES = ["queued", "running", "complete", "failed", "aborting", "aborted"];

  const queueView = async (name) => {
    const { view: entryView, key: entryKey } = activeEntry();
    // Captured, not re-read after the await: a Cron tab click landing mid-flight
    // would otherwise paint job rows under the cron header and pager.
    const kind = entryKind;
    // Both kinds at once: the switch shows the other kind's filters before queueView runs for it.
    for (const { view } of Object.values(entries)) {
      if (view.queue === name) continue;
      resetEntryView(view);
      view.queue = name;
    }
    const params = new URLSearchParams();
    if (entryView.statuses.size) params.set("status", [...entryView.statuses].join(","));
    if (entryView.name) params.set("name", entryView.name);
    params.set("kind", kind);
    params.set("limit", entryView.limit);
    appendCursor(params, entryView.cursor, "cursor_enqueued_at");

    if (workersView.queue !== name) {
      workersView.queue = name;
      resetCursor(workersView);
    }
    const workerParams = new URLSearchParams({ limit: String(workersView.limit) });
    appendCursor(workerParams, workersView.cursor, "cursor_started_at");

    const issuedEntryRequest = entryRequestKey(entryView, kind);
    const issuedWorkerCursor = workersView.cursor;

    const [workerPage, jobPage] = await Promise.all([
      api(`/queues/${encodeURIComponent(name)}/workers?${workerParams}`),
      // Answered here rather than asked: the listing refuses such a filter outright, and that refusal replaced the
      // whole page — search box included — on every poll until a reload.
      matchesNoJobName(entryView.name)
        ? { jobs: [], next_cursor: null }
        : api(`/queues/${encodeURIComponent(name)}/jobs?${params}`),
    ]);
    // The whole response is dropped, not just its cursor, or rows and pager get
    // built from state that has already moved — including a kind switch that
    // left this tab's own view untouched. The same goes for an answer render()
    // would hold back: Next would page on from rows nobody saw. `null` is a
    // contract with render(): discard this paint and reissue.
    if (
      repaintDeferred()
      || entryKind !== kind
      || entryRequestKey(entryView, kind) !== issuedEntryRequest
      || workersView.cursor !== issuedWorkerCursor
    ) {
      return null;
    }
    const { workers } = workerPage;
    const { jobs } = jobPage;
    const nextWorkerCursor = workerPage["next_cursor"];
    const nextJobCursor = jobPage["next_cursor"];
    workersView.nextCursor = nextWorkerCursor
      ? { timestamp: nextWorkerCursor.started_at, id: nextWorkerCursor.id }
      : null;
    workersView.pageCount = workers.length;
    entryView.nextCursor = nextJobCursor
      ? { timestamp: nextJobCursor.enqueued_at, id: nextJobCursor.id }
      : null;
    entryView.pageCount = jobs.length;

    const workerRows = workers
      .map(
        (w) => `<tr ${rowNavAttrs(`/queues/${encodeURIComponent(name)}/workers/${w.id}`, domId("row-worker", w.id))}>
          <td class="mono job-id">${link(
            `/queues/${encodeURIComponent(name)}/workers/${w.id}`,
            esc(w.id),
            domId("link-worker", w.id),
            "worker-open",
          )}</td>
          <td class="num">${statCell(w, "complete")}</td>
          <td class="num">${statCell(w, "retried")}</td>
          <td class="num">${statCell(w, "failed")}</td>
          <td class="num">${statCell(w, "aborted")}</td>
          <td class="num">${statCell(w, "uptime_ms", duration)}</td>
        </tr>`,
      )
      .join("");

    // The filters and the name search are the same controls for both kinds, ids included. The kind tab flips the active
    // kind before its listing lands, and until then they already belong to the new kind, focus with them.
    const tabs = STATUSES.map((status) => {
      const selected = entryView.statuses.has(status);
      return `<button type="button" id="${esc(domId("status-filter", status))}" data-testid="jobs-filter-${status}"
        data-status="${status}" aria-pressed="${selected}">${statusBadge(status)}</button>`;
    }).join("");

    const suggestionsOpen = entryView.suggestionsOpen && entryView.suggestions.length > 0;
    const suggestionId = (index) => `job-name-suggestion-${index}`;
    // role="presentation" on the <li> because a listbox may only own options,
    // and tabindex="-1" because an aria-activedescendant combobox keeps focus on
    // the input — the arrows listen there and nowhere else. The <ul> carries one
    // too: it scrolls past seven names, and Chrome and Firefox make a box that
    // overflows a tab stop, where a Tab out of the input landed and the arrows
    // scrolled the list instead of moving through it.
    const suggestions = suggestionsOpen
      ? `<ul class="name-suggestions" id="job-name-suggestions" role="listbox" aria-label="Matching Job Names" tabindex="-1">${entryView.suggestions.map((suggestion, index) =>
        `<li role="presentation"><button type="button" role="option" id="${suggestionId(index)}" data-testid="job-name-pick" data-job-name="${esc(suggestion)}" tabindex="-1" aria-selected="${index === entryView.suggestionIndex}">${esc(suggestion)}</button></li>`,
      ).join("")}</ul>`
      : "";
    // aria-controls and aria-activedescendant are emitted only alongside the
    // list they name, and the index is bounded by the array actually painted:
    // the arrows clamp to the options on screen, which can briefly outnumber it.
    const activeSuggestion = suggestionsOpen
      && entryView.suggestionIndex >= 0
      && entryView.suggestionIndex < entryView.suggestions.length
      ? ` aria-activedescendant="${suggestionId(entryView.suggestionIndex)}"`
      : "";

    // What a click on a row's status does to the filter, which it takes away again once that is on.
    const chipLabel = (status) => esc(entryView.statuses.has(status)
      ? `Remove ${statusLabel(status)} Filter`
      : `Filter by ${statusLabel(status)}`);
    const rows = jobs
      .map(
        (j) => `<tr ${rowNavAttrs(`/queues/${encodeURIComponent(name)}/jobs/${j.id}`, domId("row-entry", j.id))}>
          <td class="mono job-id">${link(
            `/queues/${encodeURIComponent(name)}/jobs/${j.id}`,
            esc(j.id),
            domId("link-entry", j.id),
            "job-open",
          )}</td>
          <td class="job-name"><span title="${esc(j.name)}">${esc(j.name)}</span></td>
          ${kind === "cron" ? `<td class="mono">${esc(j.cron_expr ?? "–")}</td>` : ""}
          <td><button type="button" class="status status-chip ${esc(j.status)}" id="${esc(domId("status-chip", j.id))}" data-testid="job-status-filter" data-status="${esc(j.status)}" title="${chipLabel(j.status)}" aria-label="${chipLabel(j.status)}"><span class="dot"></span>${esc(statusLabel(j.status))}</button></td>
          <td class="num">${attemptsText(j)}</td>
          <td>${when(j.scheduled_at)}</td>
          <td>${when(j.completed_at)}</td>
        </tr>`,
      )
      .join("");

    const emptyEntries = kind === "cron" ? "No cron jobs found." : "No jobs found.";

    // The One-Off/Cron switch is a pair of toggle buttons rather than tabs: the tab pattern promises arrow keys between
    // the tabs and a panel for each, which a screen reader announced for two buttons that only switch the list below.
    return layout(
      [breadcrumb("/", "PGQueue"), breadcrumb(null, `Queue ${name}`)],
      [`<section class="table-section workers-section">
        <h2>Workers</h2>
        <div class="table-frame">
          <div class="table-scroll" data-scroll-key="workers" tabindex="-1" role="region" aria-label="${PAGED_LISTS.workers}"><table class="data-table">
            <thead><tr><th>Worker</th><th class="num">Complete</th><th class="num">Retried</th>
            <th class="num">Failed</th><th class="num">Aborted</th><th class="num">Uptime</th></tr></thead>
            <tbody>${workerRows || '<tr class="empty-row"><td colspan="6">No workers found.</td></tr>'}</tbody>
          </table></div>
          ${pagerMarkup(
            "workers",
            workers.length ? workersView.start : 0,
            workers.length ? workersView.start + workers.length - 1 : 0,
            workersView.history.length > 0,
            Boolean(workersView.nextCursor),
          )}
        </div>
      </section>`,
      `<section class="jobs-section">
        <h2>Jobs</h2>
        <div class="job-toolbar">
          <div class="segmented kind-tabs" role="group" aria-label="Queue entries">
            <button type="button" id="kind-tab-job" data-testid="jobs-show-one-off" data-kind="job"
                    aria-pressed="${kind === "job"}">One-Off</button>
            <button type="button" id="kind-tab-cron" data-testid="jobs-show-cron" data-kind="cron"
                    aria-pressed="${kind === "cron"}">Cron</button>
          </div>
          <div class="filter-group" data-scroll-key="filters">
            <div class="segmented" role="group" aria-label="Filter jobs by status">${tabs}</div>
          </div>
          <form class="search-filter job-name-search" aria-label="Search by job name">
            <div class="search-field">
              <input type="search" id="job-name-filter" data-testid="jobs-search" placeholder="Search by job name"
                     aria-label="Search by job name" autocomplete="off" spellcheck="false"
                     role="combobox" aria-expanded="${suggestionsOpen}"
                     ${suggestionsOpen ? 'aria-controls="job-name-suggestions"' : ""}${activeSuggestion}
                     value="${esc(entryView.query)}">
            </div>
            ${suggestions}
          </form>
        </div>
        <div class="table-frame">
          <div class="table-scroll" data-scroll-key="${entryKey}" tabindex="-1" role="region" aria-label="${PAGED_LISTS[entryKey]}"><table class="data-table">
            <thead><tr><th>ID</th><th>Name</th>${kind === "cron" ? "<th>Schedule (UTC)</th>" : ""}<th>Status</th><th class="num">Attempts</th>
            <th>Scheduled</th><th>Completed</th></tr></thead>
            <tbody>${rows || `<tr class="empty-row"><td colspan="${kind === "cron" ? 7 : 6}">${emptyEntries}</td></tr>`}</tbody>
          </table></div>
          ${pagerMarkup(
            entryKey,
            jobs.length ? entryView.start : 0,
            jobs.length ? entryView.start + jobs.length - 1 : 0,
            entryView.history.length > 0,
            Boolean(entryView.nextCursor),
          )}
        </div>
      </section>`],
      "queue-page",
    );
  };

  const workerView = async (name, id) => {
    const { worker } = await apiExact(`/queues/${encodeURIComponent(name)}/workers/${id}`);

    return layout(
      [
        breadcrumb("/", "PGQueue"),
        breadcrumb(`/queues/${encodeURIComponent(name)}`, `Queue ${name}`),
        breadcrumb(null, `Worker ${worker.id}`),
      ],
      [`<div class="detail-heading"><h2>Worker ${esc(worker.id)}</h2></div>`,
      `<div class="table-frame"><div class="table-scroll" data-scroll-key="worker-details"><table class="data-table">
        ${detailRow("ID", `<span class="mono">${esc(worker.id)}</span>`)}
        ${detailRow("Queue", esc(worker.queue))}
        ${detailRow("Complete", statCell(worker, "complete"))}
        ${detailRow("Retried", statCell(worker, "retried"))}
        ${detailRow("Failed", statCell(worker, "failed"))}
        ${detailRow("Aborted", statCell(worker, "aborted"))}
        ${detailRow("Uptime", statCell(worker, "uptime_ms", duration))}
        ${detailRow("Started", when(worker.started_at))}
        ${detailRow("Last heartbeat", when(worker.heartbeat_at))}
        ${detailRow("Expires", when(worker.expires_at))}
        ${detailRow("Metadata", jsonBlock(worker, "metadata", "worker-metadata"))}
      </table></div></div>`],
      "detail-page",
    );
  };

  const jobView = async (name, id) => {
    const { job } = await apiExact(`/queues/${encodeURIComponent(name)}/jobs/${id}`);
    const isCron = job.kind === "cron";
    const detailLabel = isCron ? "Cron" : "Job";
    // `retried_at` is what the retry statement refuses a second retry on, so a
    // retried row stays unretryable for good.
    const retryable = ["complete", "failed", "aborted"].includes(job.status) && !job.retried_at;
    // A sweeper recovery remains abortable: an operator can still suppress its retry before recovery finishes.
    const abortable = ["queued", "running"].includes(job.status) ||
      (job.status === "aborting" && job.error === "swept" && job.result === "pgqueue:swept");

    return layout(
      [
        breadcrumb("/", "PGQueue"),
        breadcrumb(`/queues/${encodeURIComponent(name)}`, `Queue ${name}`),
        breadcrumb(null, `${detailLabel} ${job.id}`),
      ],
      [`<div class="detail-heading">
        <h2>${detailLabel} ${esc(job.id)}</h2>
        <div class="actions">
          <button type="button" id="action-retry" data-testid="job-retry" data-action="retry"
                  ${retryable ? "" : "disabled"}>${icon("retry")}Retry</button>
          <button type="button" class="secondary" id="action-abort" data-testid="job-abort" data-action="abort"
                  ${abortable ? "" : "disabled"}>${icon("abort")}Abort</button>
        </div>
      </div>`,
      `<div class="action-message" hidden>
        <span class="action-message-text"></span>
        <button type="button" class="secondary" id="action-message-dismiss" data-testid="message-dismiss"
                data-dismiss-action-message aria-label="Dismiss Message">${icon("close")}Dismiss</button>
      </div>`,
      `<div class="table-frame"><div class="table-scroll" data-scroll-key="job-details"><table class="data-table">
        ${detailRow("ID", `<span class="mono">${esc(job.id)}</span>`)}
        ${detailRow("Name", esc(job.name))}
        ${isCron ? detailRow("Schedule (UTC)", `<span class="mono">${esc(job.cron_expr ?? "–")}</span>`) : ""}
        ${detailRow("Status", statusBadge(job.status))}
        ${detailRow("Attempts", attemptsText(job))}
        ${detailRow("Priority", job.priority)}
        ${detailRow("Dedupe key", esc(job.dedupe_key ?? "–"))}
        ${detailRow("Enqueued", when(job.enqueued_at))}
        ${detailRow("Scheduled", when(job.scheduled_at))}
        ${detailRow("Started", when(job.started_at))}
        ${detailRow("Completed", when(job.completed_at))}
        ${detailRow("Retried", when(job.retried_at))}
        ${detailRow("Last updated", when(job.updated_at))}
        ${detailRow("Worker", `<span class="mono">${esc(job.worker_id ?? "–")}</span>`)}
        ${detailRow("Error", errorBlock(job.error, job.error_truncated))}
        ${detailRow("Payload", jsonBlock(job, "payload", "job-payload"))}
        ${detailRow("Result", jsonBlock(job, "result", "job-result"))}
        ${detailRow("Metadata", jsonBlock(job, "meta", "job-meta"))}
      </table></div></div>`,
      abortDialog(isCron ? "Cron Job" : "Job")],
      "detail-page",
    );
  };

  const errorView = (error) =>
    layout(
      [breadcrumb("/", "PGQueue"), breadcrumb(null, "Error")],
      [`<article class="error-banner">${esc(error.message || error)}</article>`],
    );

  const route = () => {
    const current = parseRoute(location.pathname, ROOT);
    if (current.view === "worker") {
      return { ...current, render: () => workerView(current.queue, current.id) };
    }
    if (current.view === "job") {
      return { ...current, render: () => jobView(current.queue, current.id) };
    }
    if (current.view === "queue") {
      return { ...current, render: () => queueView(current.queue) };
    }
    return { ...current, render: homeView };
  };

  let rendering = false;
  let renderRequested = false;
  let lastMarkup = null;
  // The header part of `lastMarkup` (see splitHeader): a repaint that brings the same one keeps the live header.
  let lastHeaderMarkup = null;
  // The rest of `lastMarkup`, split at PART_BREAK (see splitParts): a repaint that brings the same shell keeps the
  // page's content, and in it each part it brings again (see paint).
  let lastShellMarkup = null;
  let lastPartMarkups = [];
  // The parts on screen that a handler changed ahead of the paint that will draw them (see markStale).
  const staleParts = new Set();
  let renderedPath = null;
  // The path whose markup is on screen, the error page's included, which is what tells paint() a navigation from a
  // repaint of the same page.
  let paintedPath = null;
  // Set from a navigation's start until its page is painted (see markNavigating), with the action buttons it disabled.
  let navigationPending = false;
  let navigationDisabled = [];
  // The list whose search, filter, kind or page the operator changed, until its answer is on screen and read out (see
  // announceChangedList).
  let changedList = null;
  // The Abort button whose confirmation is open: a confirmed abort posts through it, a cancelled one hands focus back.
  let abortOpener = null;
  // The paths of the job pages whose Retry or Abort is waiting for its answer. Kept here, not on the button: a repaint
  // replaces the button mid-request.
  const actionsInFlight = new Set();
  // Whether an IME composition is open in one of the search inputs. A repaint
  // replaces the input, and the browser ends a composition whose input leaves
  // the document: a Japanese reading loses its conversion, a Korean syllable
  // splits in two.
  let composing = false;
  // A repaint replaces the text a selection lives in, so copying a payload off a page that repaints on every heartbeat
  // lost the selection mid-drag. Only a repaint of the page already shown waits — a navigation never does, not even
  // one that returns to that page before the next one painted — and it lands as soon as the selection collapses (the
  // `selectionchange` listener below).
  const selectingText = () => {
    if (navigationPending || location.pathname !== paintedPath) return false;
    const selection = document.getSelection?.();
    return Boolean(selection && !selection.isCollapsed && app.contains?.(selection.anchorNode));
  };
  // The gestures under way on the page, each the timer that takes it to have ended. A repaint replaces a box being
  // scrolled, which ends a wheel or touch scroll and its momentum, and it replaces a control held down, which then gets
  // no click. Like a selection, they hold back only a repaint of the page already shown. A scroll does not hold back
  // one an action has asked for, which clears `lastMarkup`: a filter or page turn scrolls its table back to the top
  // itself, and the event that raised held its answer back and then fetched it a second time.
  const gestures = { press: null, scroll: null };
  const hold = (gesture, ms) => {
    clearTimeout(gestures[gesture]);
    gestures[gesture] = setTimeout(() => {
      gestures[gesture] = null;
      resumeRender();
    }, ms);
  };
  const repaintDeferred = () =>
    composing
    || app.querySelector(".app-dialog[open]")
    // Firefox keeps the selection, out of sight, when a click moves the focus into a search box.
    || (selectingText() && !document.activeElement?.matches?.("#queue-name-filter, #job-name-filter"))
    || (
      !navigationPending
      && location.pathname === paintedPath
      && (gestures.press || (gestures.scroll && lastMarkup !== null))
    );
  // An action on the page gives the selection up instead. The repaint it asks for replaces the selected text anyway,
  // and a click on a button leaves a selection standing, so a filter, a page turn or an applied Abort otherwise waited
  // for the operator to click on some text and a poll to come round, while its state had already moved: a second
  // click on the filter undid it. Only a selection selectingText() counts: one inside a search box reads as collapsed,
  // and removing it moved the caret to the start.
  const dropSelection = () => {
    if (selectingText()) document.getSelection().removeAllRanges();
  };
  // Whether a failed read is worth another try rather than an answer about the page: no status is a request that got
  // no answer at all (the network, a restart) or a view that threw, and 5xx, 408 and 429 ask to be retried. Any other
  // 4xx — a purged job's 404 — is final.
  const retryableFailure = (error) => error?.status == null || error.status >= 500 || [408, 429].includes(error.status);
  // Which way the name suggestions open: down, where app.css hangs them, unless they do not fit there and there is more
  // room above. The room is measured in `.page-content`, which clips them, not read off the viewport: on a short or
  // narrow screen the page scrolls (see app.css), so the search box sits wherever the operator scrolled it to. Turned
  // up on every short viewport, the list opened into the page's scrolled-away top, under the header, as soon as the
  // jobs below the box were scrolled into view.
  const placeSuggestionList = () => {
    const list = app.querySelector(".name-suggestions");
    const search = list?.closest(".job-name-search")?.getBoundingClientRect();
    const port = list?.closest(".page-content")?.getBoundingClientRect();
    if (!search || !port) return;
    const below = port.bottom - search.bottom;
    const above = search.top - port.top;
    list.classList.toggle("above", list.offsetHeight > below && above > below);
  };
  // The app header layout() opens every page with, and the rest of the page after it. Nothing inside the header is a
  // <header> of its own, so the first closing tag is the header's.
  const splitHeader = (markup) => {
    const end = markup.indexOf("</header>") + "</header>".length;
    return end < "</header>".length ? ["", markup] : [markup.slice(0, end), markup.slice(end)];
  };
  // The page after its header, split into the parts of its content (see layout) and the shell around them: the dialog
  // before the content, and the content's own tags.
  const splitParts = (markup) => {
    const pieces = markup.split(PART_BREAK);
    return pieces.length < 3 ? [markup, []] : [pieces[0] + pieces.at(-1), pieces.slice(1, -1)];
  };
  const partOf = (element) => element?.closest(".page-content > *");
  // A table marked busy, a filter pressed, the buttons an action turned off: none of it is in the markup, so the paint
  // that draws the part it sits in rebuilds that part even when its markup comes back unchanged (see paint).
  const markStale = (element) => {
    const part = partOf(element);
    if (part) staleParts.add(part);
  };
  // Puts `nextMarkup`, a page for `issuedPath`, on screen unless it is there already, and carries across what the
  // markup does not hold. The error page comes through here too. Written straight into #app, it was rebuilt by every
  // poll that got the same answer — every poll, on a purged job's or a stopped worker's page left open — and each
  // rebuild closed the account menu, dropped focus and wiped an account message.
  const paint = (nextMarkup, issuedPath) => {
    if (nextMarkup === lastMarkup && staleParts.size === 0) return;
    const [headerMarkup, pageMarkup] = splitHeader(nextMarkup);
    const [shellMarkup, partMarkups] = splitParts(pageMarkup);
    // A header the paint would rebuild unchanged is kept as it is, with what it holds that its markup does not: the
    // account menu open, an account message, a refresh notice, and focus. Rebuilt, it took focus away from its crumb
    // or menu and gave it back on every poll that changed the page below, and a screen reader read that control out
    // again each time. Compared with the header last painted, not the live one, which carries that state.
    const keptHeader = headerMarkup === lastHeaderMarkup ? app.querySelector(".app-header") : null;
    // Not the first page this tab shows: the browser itself reports a page load.
    const navigated = paintedPath != null && issuedPath !== paintedPath;
    // Back, before the next page was painted, to the one still on screen.
    const returned = navigationPending && !navigated;
    paintedPath = issuedPath;
    // Below a kept header the same goes for the page's content, part by part: a part whose markup is the one last
    // painted, and that no handler marked since (see markStale), is kept. Rebuilt with the rest, the status filter or
    // job row that held focus lost it and got it back, read out again, on every poll that changed only the workers
    // table, which a live worker's uptime does every time. A page that markNavigating() marked busy is rebuilt whole.
    const content = app.querySelector(".page-content");
    const keptContent = keptHeader
      && !navigationPending
      && shellMarkup === lastShellMarkup
      && partMarkups.length === lastPartMarkups.length
      && content?.children.length === partMarkups.length
      ? content
      : null;
    const active = document.activeElement;
    const focusId = active?.id;
    const focusInApp = app.contains(active);
    // The scroll box that focus is on, or in. It has no id (see domId), so it is found again by its key.
    const focusScrollKey = focusInApp ? active.closest("[data-scroll-key]")?.dataset.scrollKey : undefined;
    const selectionStart = active?.selectionStart;
    const selectionEnd = active?.selectionEnd;
    // The text those offsets index into: committing a suggestion rewrites
    // the input, so the offsets are only replayable onto unchanged text.
    const selectionValue = active?.value;
    if (renderedPath != null) {
      app.querySelectorAll("[data-scroll-key]").forEach((element) => {
        scrollPositions.set(scrollSlot(renderedPath, element.dataset.scrollKey), {
          left: element.scrollLeft,
          top: element.scrollTop,
        });
      });
    }
    // None of this is in the generated markup — the browser sets <details
    // open> itself and both message nodes are written imperatively — so a
    // poll would otherwise wipe them. The nodes are moved, not copied, so
    // re-inserting the account message announces nothing new to its live
    // region. Their lifetime is owned elsewhere (setAccountMessage's timer,
    // navigate, popstate), since this restore alone would carry them forever.
    const accountMenuOpen = app.querySelector(".account-menu")?.hasAttribute("open");
    const accountMessage = app.querySelector(".account-message");
    const actionMessage = app.querySelector(".action-message:not([hidden])");
    if (keptContent) {
      partMarkups.forEach((markup, index) => {
        const part = keptContent.children[index];
        if (markup !== lastPartMarkups[index] || staleParts.has(part)) part.outerHTML = markup;
      });
    } else if (keptHeader) {
      while (keptHeader.nextSibling) keptHeader.nextSibling.remove();
      keptHeader.insertAdjacentHTML("afterend", pageMarkup);
    } else {
      app.innerHTML = nextMarkup;
      if (accountMenuOpen) app.querySelector(".account-menu")?.setAttribute("open", "");
      if (accountMessage?.textContent) {
        app.querySelector(".account-message")?.replaceWith(accountMessage);
      }
    }
    lastMarkup = nextMarkup;
    lastHeaderMarkup = headerMarkup;
    lastShellMarkup = shellMarkup;
    lastPartMarkups = partMarkups;
    staleParts.clear();
    // The page markNavigating() marked busy is gone, and its disabled buttons with it.
    navigationPending = false;
    navigationDisabled = [];
    // A tab's title, and so its history entry, names the page: every job opened with Cmd-click was a tab called
    // "PGQueue". The current crumb already holds the name.
    const pageName = app.querySelector(`#${CURRENT_CRUMB_ID}`)?.getAttribute("title") || "PGQueue";
    document.title = pageName === "PGQueue" ? pageName : `${pageName} | PGQueue`;
    // A kept part holds the message already.
    const messageSlot = app.querySelector(".action-message");
    if (actionMessage && messageSlot !== actionMessage) messageSlot?.replaceWith(actionMessage);
    // An action under way turned its button off, which the markup does not say,
    // so a repaint during the POST, as every heartbeat of a running job brings,
    // draws a live one that would send the action again.
    if (actionsInFlight.has(issuedPath)) {
      app.querySelectorAll("button[data-action]").forEach((button) => {
        if (button.disabled) return;
        button.disabled = true;
        markStale(button);
      });
    }
    app.querySelectorAll("[data-scroll-key]").forEach((element) => {
      const position = scrollPositions.get(scrollSlot(issuedPath, element.dataset.scrollKey));
      if (position?.left) element.scrollLeft = position.left;
      if (position?.top) element.scrollTop = position.top;
    });
    const crumb = app.querySelector(`#${CURRENT_CRUMB_ID}`);
    const scrollBox = focusScrollKey === undefined ? null : app.querySelector(`[data-scroll-key="${focusScrollKey}"]`);
    let nextActive = focusId ? document.getElementById(focusId) : (navigated ? null : scrollBox);
    // focus() on a disabled element is a no-op, so finding it is not enough
    // — focus would fall to <body>. A pager reaches this by working normally
    // (Next on the last page), and its sibling takes the paging over, unless
    // a poll left a single page and disabled both: then the crumb does. An
    // action reaches it once applied, or once the job moves on under a poll,
    // and hands focus to the page's crumb, which a repaint keeps (see
    // `keptHeader`): never to the other action, where after an applied Abort
    // the next Enter would run on Retry the job just aborted.
    if (nextActive?.disabled) {
      nextActive = nextActive.closest(".pager-controls")?.querySelector("button:not(:disabled)") ?? crumb;
    }
    // What held focus is gone, and focus fell to <body>, where a screen reader says nothing and a keyboard starts over.
    // The current crumb takes it, which names the page, a new one after a navigation. Only a row that left its list
    // under a poll hands it to that list, so that Tab goes on to the rows still there. A page being left has lost the
    // focus of its Retry or Abort already.
    if (!nextActive && (navigated || returned || focusInApp)) {
      nextActive = navigated || focusScrollKey === "page" ? crumb : scrollBox ?? crumb;
    }
    // Focus the kept header still holds is left alone: focusing it again is what a screen reader reads out.
    const moveFocus = nextActive != null && nextActive !== document.activeElement;
    // Focus moving onto the crumb reads its name out; otherwise the announcer does.
    if (navigated && !(moveFocus && nextActive.id === CURRENT_CRUMB_ID)) announce(pageName);
    if (moveFocus) {
      nextActive.focus({ preventScroll: true });
      // A box that no longer scrolls, such as that of a shorter error, takes no focus.
      if (document.activeElement !== nextActive) crumb?.focus({ preventScroll: true });
      // Only onto the input the offsets came from: a navigation can hand focus from a search box to the crumb.
      if (selectionStart != null && selectionEnd != null && nextActive.id === focusId) {
        if (nextActive.value === selectionValue) {
          nextActive.setSelectionRange(selectionStart, selectionEnd);
        } else {
          const caret = nextActive.value.length;
          nextActive.setSelectionRange(caret, caret);
        }
      }
    }
    // Once the page's scroll offset is back: that decides where the search box sits.
    placeSuggestionList();
    // The list is rebuilt as a fresh <ul>, so its scroll offset goes with the
    // old one and paintSuggestionSelection's scrollIntoView never re-runs.
    app
      .querySelector('.name-suggestions [role=option][aria-selected="true"]')
      ?.scrollIntoView({ block: "nearest" });
  };
  const render = async () => {
    // Deferred, not dropped, so the view re-syncs when the dialog closes or the
    // composition ends.
    if (rendering || repaintDeferred()) {
      renderRequested = true;
      return;
    }
    rendering = true;
    // This render answers every request made before it, a poll held back since then included.
    renderRequested = false;
    // route() reads nothing but the path, so the path is the whole identity of
    // the requested view — a navigation mid-flight invalidates the response.
    const issuedPath = location.pathname;
    try {
      const nextMarkup = await route().render();
      if (location.pathname !== issuedPath) {
        renderRequested = true;
        return;
      }
      if (nextMarkup == null) {
        renderRequested = true;
        return;
      }
      if (repaintDeferred()) {
        renderRequested = true;
        return;
      }
      // A navigation always repaints, even onto the markup already on screen, as when Back returns before the next
      // page painted: only a fresh paint takes away the busy page markNavigating() left.
      if (navigationPending) lastMarkup = null;
      paint(nextMarkup, issuedPath);
      announceChangedList();
      // A repaint brings an empty notice of its own; unchanged markup keeps the one a failed refresh filled.
      clearRefreshError();
      renderedPath = issuedPath;
    } catch (error) {
      // Cancelled by a navigation: the page it was for is gone, and the reissue below renders the one that replaced it.
      if (error?.name === "AbortError" || location.pathname !== issuedPath || repaintDeferred()) {
        renderRequested = true;
        return;
      }
      // A refresh of the page already on screen that did not get through leaves the page there, for the next poll to
      // retry. errorView in its place took down what only the page held — an unread action message, the account menu,
      // a search box mid-word — over a blip. A first load, a navigation and a final answer still get the error page.
      if (renderedPath === issuedPath && retryableFailure(error)) {
        setRefreshError(error);
        settleNavigation();
        return;
      }
      if (navigationPending) lastMarkup = null;
      const errorMarkup = errorView(error);
      const repeated = errorMarkup === lastMarkup;
      paint(errorMarkup, issuedPath);
      // The error page stands in for no page: a later failure replaces it, rather than counting as a refresh of it.
      renderedPath = null;
      // Read out when it appears, not on every poll that gets the same answer.
      if (!repeated) announce(error.message || String(error));
    } finally {
      rendering = false;
      if (renderRequested) void render();
    }
  };

  // Runs a repaint that was held back, once nothing holds it back any more. A caret move calls this too, so it acts
  // only when a repaint is waiting.
  const resumeRender = () => {
    if (renderRequested) void render();
  };

  const resetEntryView = (view) => {
    view.statuses.clear();
    view.name = "";
    view.query = "";
    view.suggestions = [];
    view.suggestionIndex = -1;
    view.suggestionsOpen = false;
    resetCursor(view);
  };

  // Filters and cursors deliberately survive navigation; queueView resets them
  // when the queue changes. The name suggestions and the action message must
  // not: an armed debounce would fire from a page with no search box, a list
  // left open was painted open again when Back or Forward returned to its page,
  // with nobody in its search box, and an action message would be carried by
  // render() into the next job page's slot.
  const navigate = (url) => {
    // The page being left stays on screen until the next one paints, so the second click of a double-click lands on
    // the same link or row, and pushed a second history entry for the page the first was already opening.
    if (url === location.pathname) return;
    clearTimeout(queueSearchTimer);
    closeNameSuggestions();
    clearActionMessage();
    abandonPageReads();
    markNavigating();
    history.pushState(null, "", url);
    void render();
  };

  // The page being left stays on screen until the next one's read lands (see `pageReads`), and its Retry and Abort
  // already refuse to act meanwhile, since they act only on the page rendered. Nothing said so: a click on a row did
  // nothing visible for as long as the server took, and a click on Abort was dropped without a word. So the page is
  // marked busy, which app.css dims after a beat, and its actions are disabled. The paint that lands replaces all of it
  // (see render); settleNavigation() undoes it for a navigation that ends on the page it left without repainting it.
  const markNavigating = () => {
    navigationPending = true;
    changedList = null;
    app.querySelector(".page-content")?.setAttribute("aria-busy", "true");
    for (const button of app.querySelectorAll("button[data-action]")) {
      if (button.disabled) continue;
      button.disabled = true;
      navigationDisabled.push(button);
    }
    // The question was about a job on the page being left.
    app.querySelector("#abort-dialog[open]")?.close();
  };

  const settleNavigation = () => {
    if (!navigationPending) return;
    navigationPending = false;
    app.querySelector(".page-content")?.removeAttribute("aria-busy");
    for (const button of navigationDisabled) button.disabled = false;
    navigationDisabled = [];
    // No paint takes care of the focus a disabled button lost (see `returned` in paint()).
    if (!app.contains(document.activeElement)) {
      app.querySelector(`#${CURRENT_CRUMB_ID}`)?.focus({ preventScroll: true });
    }
  };

  // A filter, a kind or a page turn shows only once its listing's read lands, and its control looked untouched until
  // then: on a slow listing a second, patient click on a status undid the first before either was seen. So the
  // control shows its new state at once, and the table it changes is marked busy, which app.css dims after a beat; the
  // paint that lands replaces both. That paint is forced, and rebuilds the part of the page they sit in, or a second
  // click that brings the listing back to the state on screen would match `lastMarkup`, or that part's last markup, be
  // skipped, and leave the table busy. A poll still waiting on the server was for the listing being replaced, so it is
  // cancelled rather than waited out.
  const markListingPending = (name, frame = app.querySelector(".jobs-section .table-frame")) => {
    changedList = name;
    frame?.setAttribute("aria-busy", "true");
    markStale(frame);
    lastMarkup = null;
    abandonPageReads();
  };

  const resetTableScroll = (name) => {
    scrollPositions.set(scrollSlot(renderedPath ?? location.pathname, name), { left: 0, top: 0 });
    const table = app.querySelector(`[data-scroll-key="${name}"]`);
    if (table) {
      table.scrollLeft = 0;
      table.scrollTop = 0;
    }
  };

  // Both halves are needed: clearTimeout covers the armed debounce, and bumping
  // the id is what makes the landing guard reject a request already on the wire
  // — otherwise a dismissed list reopens itself when the response arrives.
  const cancelSuggestionFetch = (view) => {
    clearTimeout(suggestionTimer);
    view.suggestionRequest += 1;
  };

  // `name` is committed exactly as given: the listing's filter is an exact match and a job name may carry edge
  // whitespace, so both typed queries and picked suggestions must preserve it.
  const chooseJobName = (name) => {
    const { view, key } = activeEntry();
    dropSelection();
    cancelSuggestionFetch(view);
    view.name = name;
    view.query = view.name;
    view.suggestions = [];
    view.suggestionIndex = -1;
    view.suggestionsOpen = false;
    resetCursor(view);
    resetTableScroll(key);
    markListingPending(key);
    // At once, like the rest of the control: the listing can take a while. Focus moves first, since the clicked option
    // may hold it and goes with the list.
    const input = suggestionCombobox();
    if (input) {
      input.value = name;
      input.focus();
    }
    removeSuggestionList();
    void render();
  };

  const modifiedClick = (event) =>
    event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0;

  const suggestionCombobox = () => app.querySelector(".job-name-search input[role=combobox]");

  // Not interchangeable with view.suggestions: loadJobNameSuggestions replaces
  // that array a render ahead of the markup. The arrows clamp to this list, the
  // paint marks it, and Enter commits from it.
  const suggestionOptions = () => app.querySelectorAll(".name-suggestions [role=option]");

  // The part the list was in is marked stale: the DOM no longer matches what
  // render() last painted, so identical next markup would be skipped. Only when
  // something was removed: this runs on every click, and every move of focus,
  // outside the search.
  const removeSuggestionList = () => {
    const list = app.querySelector(".name-suggestions");
    if (!list) return;
    markStale(list);
    list.remove();
    const input = suggestionCombobox();
    if (input) {
      input.setAttribute("aria-expanded", "false");
      input.removeAttribute("aria-controls");
      input.removeAttribute("aria-activedescendant");
    }
  };

  // Closes the list of either kind and cancels whatever would open it again: the
  // armed debounce, a request on the wire. The names stay behind, for the arrows
  // to reopen it from.
  const closeNameSuggestions = () => {
    for (const { view } of Object.values(entries)) {
      cancelSuggestionFetch(view);
      view.suggestionsOpen = false;
      view.suggestionIndex = -1;
    }
    removeSuggestionList();
  };

  const paintSuggestionSelection = (view) => {
    const options = suggestionOptions();
    options.forEach((option, index) => {
      option.setAttribute("aria-selected", String(index === view.suggestionIndex));
    });
    const input = suggestionCombobox();
    if (!input) return;
    const active = options[view.suggestionIndex];
    if (active) {
      input.setAttribute("aria-activedescendant", active.id);
      // The list is capped at 14rem while the server returns up to twenty names.
      active.scrollIntoView({ block: "nearest" });
    } else {
      input.removeAttribute("aria-activedescendant");
    }
  };

  const clearAccountMessage = () => {
    clearTimeout(accountMessageTimer);
    const status = app.querySelector(".account-message");
    if (!status) return;
    status.classList.remove("error");
    status.textContent = "";
    status.title = "";
  };

  const setAccountMessage = (text, isError) => {
    clearTimeout(accountMessageTimer);
    const status = app.querySelector(".account-message");
    if (!status) return;
    status.classList.toggle("error", isError);
    status.textContent = text;
    status.title = text;
    // The only thing that ever clears it: render() moves this node across every
    // repaint, so nothing in the render path resets it.
    accountMessageTimer = setTimeout(clearAccountMessage, ACCOUNT_MESSAGE_MS);
  };

  const clearActionMessage = () => {
    const message = app.querySelector(".action-message");
    if (!message) return;
    message.hidden = true;
    message.classList.remove("error");
    message.querySelector(".action-message-text").textContent = "";
  };

  // Reads `text` out through the announcer (see index.html). Emptied first and filled a beat later, because a region
  // set to the words it already holds is not read again, and the same refusal clicked twice should be heard twice.
  let announcementTimer;
  const announce = (text) => {
    if (!announcer) return;
    clearTimeout(announcementTimer);
    announcer.textContent = "";
    announcementTimer = setTimeout(() => {
      announcer.textContent = text;
    }, 100);
  };

  // Reads out what the list the operator changed shows now. A screen reader otherwise heard nothing after a page turn,
  // a filter or a search; a poll stays silent.
  const announceChangedList = () => {
    const list = changedList;
    changedList = null;
    if (list === null) return;
    const empty = app.querySelector(`[data-scroll-key="${list}"] .empty-row`)?.textContent;
    const summary = app.querySelector(`#${domId("pager", list, "summary")}`)?.textContent;
    // Neither is there once another page took the list's place, as when a search was typed into while it was left.
    if (empty || summary) announce(empty ?? `${PAGED_LISTS[list]}: ${summary}`);
  };

  const setActionMessage = (text, isError) => {
    const message = app.querySelector(".action-message");
    if (!message) return;
    message.classList.toggle("error", isError);
    message.querySelector(".action-message-text").textContent = text;
    message.hidden = false;
    announce(text);
  };

  // The header notice render() fills instead of painting errorView over the page, and empties once a refresh succeeds.
  const setRefreshError = (error) => {
    const notice = app.querySelector(".refresh-error");
    if (!notice) return;
    const text = `Refresh failed: ${error?.message || String(error)}`;
    // Written only when it changes, so a server that stays down is not announced again on every poll.
    if (notice.textContent !== text) {
      notice.textContent = text;
      notice.title = text;
      announce(text);
    }
    notice.hidden = false;
  };

  const clearRefreshError = () => {
    const notice = app.querySelector(".refresh-error");
    if (!notice || notice.hidden) return;
    notice.hidden = true;
    notice.textContent = "";
    notice.title = "";
  };

  const loadJobNameSuggestions = async () => {
    const { view } = activeEntry();
    const prefix = view.query;
    const requestId = view.suggestionRequest + 1;
    view.suggestionRequest = requestId;
    const { queue } = route();
    if (!queue) return;
    const params = new URLSearchParams({ kind: entryKind, prefix });
    // The same status filter the listing sends, so a suggestion can never name
    // a job the listing beside it then filters away.
    if (view.statuses.size) params.set("status", [...view.statuses].join(","));
    try {
      const { names } = await api(
        `/queues/${encodeURIComponent(queue)}/job-names?${params}`,
      );
      if (!isSuggestionResponseCurrent(view, requestId, prefix)) return;
      view.suggestions = names;
      view.suggestionIndex = -1;
      // Nothing to open, and Escape stays with the search box's own clear.
      if (names.length === 0) return;
      // Shown only to someone still in this search box. Focus that moves on to
      // something else cancels the request (the `focusin` listener below), but
      // focus can also leave for nowhere, as when a phone's keyboard is put
      // away, and the list then opened over the rows with no input to dismiss it
      // from. The names stay, for the arrows.
      if (document.activeElement?.id !== "job-name-filter") return;
      view.suggestionsOpen = true;
      void render();
    } catch {
      // No suggestions, then: the list closed with the keystroke that asked for them.
    }
  };

  // Moves focus to the page's crumb once an action has reported, unless the operator has moved on: the action disables
  // its own button for the post, and focus fell from there to <body>, leaving a keyboard at the top of the page. The
  // outcome itself is read out by the announcer (see setActionMessage). Not to the message's Dismiss: a repaint
  // rebuilds the page around the message, which took focus from Dismiss and gave it back, read out again, on every
  // poll of a running job; the crumb is in the header a repaint keeps.
  const focusAfterAction = (action) => {
    const active = document.activeElement;
    if (active && active !== document.body && active.id !== action.id) return;
    app.querySelector(`#${CURRENT_CRUMB_ID}`)?.focus({ preventScroll: true });
  };

  // Posts the Retry or Abort `action` names for the job on screen, and reports the outcome. A click on Retry comes
  // here directly, and one on Abort once its confirmation is answered; the click handler has checked both.
  const runAction = async (action) => {
    const { queue, id } = route();
    // Now, not before the repaint below: the post is awaited, and a selection made meanwhile is a newer one.
    dropSelection();
    clearActionMessage();
    // Every message below describes *this* job, and jobView is the only view
    // with a slot to paint one into, so a report must not land after leaving,
    // nor while Back to this job has yet to paint it over the page left for.
    const issuedPath = location.pathname;
    const stillHere = () => location.pathname === issuedPath && paintedPath === issuedPath;
    actionsInFlight.add(issuedPath);
    action.disabled = true;
    let navigated = false;
    let applied = false;
    try {
      const result = await post(
        `/queues/${encodeURIComponent(queue)}/jobs/${id}/${action.dataset.action}`,
      );
      // stillHere() for the reason every message below carries it: this is a
      // report about the job the operator was looking at, and one that lands
      // after they have left would throw away wherever they went for a job
      // page they never asked for. Falling through instead treats the retry
      // as applied, which repaints whatever page they are on now.
      if (action.dataset.action === "retry" && result.job_id && stillHere()) {
        navigated = true;
        navigate(`${ROOT}/queues/${encodeURIComponent(queue)}/jobs/${result.job_id}`);
        return;
      }
      // `false` is the server declining, not failing: the retry statement
      // guards on `retried_at IS NULL` and abort only reaches a live job. The
      // page it was clicked from is up to 5s stale, so say which it was. A
      // retry also declines while a live job holds the same dedupe key — the
      // one cause that leaves this page exactly as it was, so leaving it out
      // blamed a retry or a status change the operator could see had not
      // happened, on every click.
      if (result.retried === false) {
        if (stillHere()) setActionMessage(
          "This job was not retried: it has already been retried, its status changed, or a live job holds its " +
            "dedupe key.",
          true,
        );
      } else if (result.aborted === false) {
        if (stillHere()) setActionMessage(
          "This job was not aborted: it had already finished or been aborted.",
          true,
        );
      } else {
        // Drop the cache: the repaint below reads an API that may not have
        // caught up, and identical markup is skipped — which would leave the
        // button this handler disabled dead until some other field changed.
        applied = true;
        lastMarkup = null;
        markStale(action);
        // A read already on its way predates the action, and would paint the old status beside the message below.
        abandonPageReads();
        // An applied abort otherwise changed one status badge, and nothing was read out at all.
        if (action.dataset.action === "abort" && stillHere()) setActionMessage("Abort requested.", false);
      }
      void render();
    } catch (error) {
      // Inline, not errorView: replacing #app destroys the job detail, and the
      // next poll wipes the error before it can be read.
      if (stillHere()) setActionMessage(error.message || String(error), true);
    } finally {
      // Re-armed only on endings that leave the job as the operator found it.
      // navigate() merely *starts* the repaint, so this node is still on screen
      // while route() already answers with the new job; an enabled Retry here
      // posts against the job just created. Applied aborts are drawn disabled.
      actionsInFlight.delete(issuedPath);
      // A navigation started meanwhile owns the buttons of the page it is leaving: the button stays disabled with the
      // rest, and settleNavigation() re-enables it if that page comes back.
      if (!navigated && !applied) {
        if (navigationPending) navigationDisabled.push(action);
        else action.disabled = false;
      }
      // A repaint of this job's page during the POST replaced this node, so the
      // line above went to a detached button while its successor stays
      // force-disabled — or kept it, and disabled the other button beside it.
      // That state is not in lastMarkup, so force a paint or those buttons stay
      // dead. An applied action forced its own above.
      if (!navigated && !applied && stillHere() && (!action.isConnected || staleParts.has(partOf(action)))) {
        lastMarkup = null;
        void render();
      }
      if (!navigated && stillHere()) focusAfterAction(action);
    }
  };

  const closeAccountMenu = () => app.querySelector(".account-menu[open]")?.removeAttribute("open");

  app.addEventListener("click", async (event) => {
    const accountAction = event.target.closest("button[data-account-action]");
    if (accountAction) {
      event.preventDefault();
      clearAccountMessage();
      const dialog = app.querySelector("#password-dialog");
      if (accountAction.dataset.accountAction === "password") {
        closeAccountMenu();
        dialog?.querySelector("form")?.reset();
        const error = dialog?.querySelector(".form-error");
        if (error) error.textContent = "";
        dialog?.showModal();
      } else if (accountAction.dataset.accountAction === "cancel-password") {
        dialog?.close();
      } else if (accountAction.dataset.accountAction === "logout") {
        accountAction.disabled = true;
        try {
          await post("/account/logout");
          window.location.assign(`${ROOT}/login`);
        } catch (error) {
          accountAction.disabled = false;
          setAccountMessage(error.message, true);
        }
      }
      return;
    }
    const dismiss = event.target.closest("button[data-dismiss-action-message]");
    if (dismiss) {
      event.preventDefault();
      const hadFocus = document.activeElement === dismiss;
      clearActionMessage();
      // Hiding the button drops its focus to <body>. The page's crumb takes it rather than Retry, where after an
      // applied Abort the next Enter would run again the job just aborted.
      if (hadFocus) app.querySelector(`#${CURRENT_CRUMB_ID}`)?.focus({ preventScroll: true });
      return;
    }
    const nav = event.target.closest("a[data-nav]");
    if (nav) {
      // An unconditional preventDefault() would take Cmd-click and Shift-click
      // away from every link in the app.
      if (modifiedClick(event)) return;
      event.preventDefault();
      navigate(nav.getAttribute("href"));
      return;
    }
    const nameOption = event.target.closest("button[data-job-name]");
    const tab = event.target.closest("button[data-status]");
    const kindTab = event.target.closest("button[data-kind]");
    const pagerButton = event.target.closest("button[data-page]");
    // Not on a page being left: the list has no answer to wait for there, its read would cancel the one of the page on
    // its way (see markListingPending), and Back would return to a list the operator never saw.
    if (navigationPending && (nameOption || tab || kindTab || pagerButton)) return;
    if (nameOption) {
      event.preventDefault();
      chooseJobName(nameOption.dataset.jobName);
      return;
    }
    if (tab) {
      event.preventDefault();
      const { view: entryView, key: entryKey } = activeEntry();
      const { status } = tab.dataset;
      if (entryView.statuses.has(status)) {
        entryView.statuses.delete(status);
      } else {
        entryView.statuses.add(status);
      }
      resetCursor(entryView);
      resetTableScroll(entryKey);
      // A status chip in a row toggles the same filter, so the filter's own button shows it either way. It takes the
      // chip's focus too: the chip's row may not be in the new listing, and focus fell to <body> with it.
      const filter = app.querySelector(`#${domId("status-filter", status)}`);
      filter?.setAttribute("aria-pressed", String(entryView.statuses.has(status)));
      if (tab !== filter && document.activeElement === tab) filter?.focus({ preventScroll: true });
      markListingPending(entryKey);
      // Emptied rather than re-asked: the names answered the old filter, and the
      // arrows fall back to this array whenever no list is on screen. Re-asking
      // would pop the list open unbidden. The next keystroke asks again.
      entryView.suggestions = [];
      entryView.suggestionIndex = -1;
      dropSelection();
      void render();
      return;
    }
    if (kindTab) {
      event.preventDefault();
      if (kindTab.dataset.kind !== entryKind) {
        entryKind = kindTab.dataset.kind;
        for (const kind of Object.keys(entries)) {
          app.querySelector(`#kind-tab-${kind}`)?.setAttribute("aria-pressed", String(kind === entryKind));
        }
        const { view: { statuses, query }, key } = activeEntry();
        app.querySelectorAll(".segmented button[data-status]").forEach((button) => {
          button.setAttribute("aria-pressed", String(statuses.has(button.dataset.status)));
        });
        const input = suggestionCombobox();
        if (input) input.value = query;
        markListingPending(key);
      }
      dropSelection();
      void render();
      return;
    }
    const rowNav = event.target.closest("tr[data-row-nav]");
    if (rowNav) {
      if (modifiedClick(event)) return;
      // A drag that selects text inside one row ends in a click on that row, and following it threw the selection away:
      // nothing in a listing could be copied. So a selection reaching into the row holds the click back, and one
      // anywhere else does not. A click on text already selected only clears it, as it does elsewhere on the page, and
      // the next click opens the row.
      const selection = document.getSelection?.();
      if (selection && !selection.isCollapsed && selection.containsNode?.(rowNav, true)) return;
      navigate(rowNav.dataset.rowNav);
      return;
    }
    if (pagerButton && !pagerButton.disabled) {
      event.preventDefault();
      // Off until the page it asked for paints, which replaces it: a second Enter would page twice. aria-disabled, not
      // `disabled`, which took focus from the button and left the paint no id to hand it back to, so a keyboard paging
      // through a listing landed on <body> after every page.
      if (pagerButton.getAttribute("aria-disabled") === "true") return;
      const name = pagerButton.dataset.pager;
      const direction = Number(pagerButton.dataset.page);
      if (name === "queues") {
        queuesView.offset = Math.max(0, queuesView.offset + direction * queuesView.limit);
      } else {
        // The pager of the kind just switched away from stays on screen until the other one's listing lands.
        const view = { workers: workersView, [activeEntry().key]: activeEntry().view }[name];
        if (!view) return;
        if (direction > 0 && view.nextCursor) {
          view.history.push({ cursor: view.cursor, start: view.start });
          view.cursor = view.nextCursor;
          view.start += view.pageCount;
          // render() is async and is what refreshes these; clearing now stops a
          // second click from re-using the stale cursor and paging twice.
          view.nextCursor = null;
          view.pageCount = 0;
        } else if (direction < 0 && view.history.length) {
          const previous = view.history.pop();
          view.cursor = previous.cursor;
          view.start = previous.start;
          view.nextCursor = null;
          view.pageCount = 0;
        }
      }
      resetTableScroll(name);
      pagerButton.setAttribute("aria-disabled", "true");
      markListingPending(name, pagerButton.closest(".table-frame"));
      dropSelection();
      void render();
      return;
    }
    // Before the action branch: the confirmation's own buttons carry no `data-action`.
    const confirmAbort = event.target.closest("button[data-confirm-abort]");
    if (confirmAbort) {
      event.preventDefault();
      // Taken before the dialog closes, so its `close` handler hands focus back to nothing: the post below disables the
      // opener, and its outcome decides where focus goes.
      const opener = abortOpener;
      abortOpener = null;
      app.querySelector("#abort-dialog")?.close();
      if (opener) await runAction(opener);
      return;
    }
    const closeDialog = event.target.closest("button[data-close-dialog]");
    if (closeDialog) {
      event.preventDefault();
      closeDialog.closest("dialog")?.close();
      return;
    }
    const action = event.target.closest("button[data-action]");
    if (action && !action.disabled) {
      event.preventDefault();
      // Navigation changes the URL before its response replaces the previous job's buttons. One under an open
      // confirmation closes it (see markNavigating).
      if (location.pathname !== renderedPath) return;
      if (action.dataset.action === "abort") {
        abortOpener = action;
        app.querySelector("#abort-dialog")?.showModal();
        return;
      }
      await runAction(action);
    }
  });

  app.addEventListener("submit", async (event) => {
    if (event.target.matches("#password-form")) {
      event.preventDefault();
      const form = event.target;
      const error = form.querySelector(".form-error");
      const currentPassword = form.elements.current_password.value;
      const newPassword = form.elements.new_password.value;
      const confirmPassword = form.querySelector('[name="confirm_password"]');
      if (newPassword !== confirmPassword.value) {
        error.textContent = "New passwords do not match.";
        return;
      }
      const submit = form.querySelector('button[type="submit"]');
      submit.disabled = true;
      error.textContent = "";
      try {
        await post("/account/password", {
          current_password: currentPassword,
          new_password: newPassword,
        });
        form.reset();
        app.querySelector("#password-dialog")?.close();
        setAccountMessage("Password changed.", false);
      } catch (submitError) {
        error.textContent = submitError.message;
      } finally {
        submit.disabled = false;
      }
      return;
    }
    if (!event.target.matches(".search-filter")) return;
    event.preventDefault();
    // On a page being left, no more than a click does there (see the click handler).
    if (!event.target.matches(".job-name-search") || navigationPending) return;
    const { view } = activeEntry();
    // Read back out of the painted list, not view.suggestions — see
    // suggestionOptions. Escape and outside clicks remove the list entirely, so
    // there is nothing to read and the typed query stands.
    const selected = suggestionOptions()[view.suggestionIndex]?.dataset.jobName;
    chooseJobName(selected ?? view.query);
  });

  app.addEventListener("keydown", (event) => {
    // Space clicks a button on its release, and only the button it was pressed on.
    if (event.key === " ") hold("press", PRESS_LIMIT_MS);
    if (event.target.matches("#job-name-filter")) {
      // Mid-composition the keys belong to the IME: the arrows pick its
      // candidates and Escape cancels it. Safari flags some of those keydowns
      // only through keyCode 229, the code for a key the IME consumed.
      if (event.isComposing || event.keyCode === 229) return;
      const { view } = activeEntry();
      // Clamped to what is painted; state stands in only when nothing is, which
      // is how the arrows reopen a list Escape or an outside click removed.
      const options = suggestionOptions();
      const count = options.length || view.suggestions.length;
      if (["ArrowDown", "ArrowUp"].includes(event.key) && count && !navigationPending) {
        event.preventDefault();
        const delta = event.key === "ArrowDown" ? 1 : -1;
        view.suggestionIndex = Math.max(
          -1,
          Math.min(count - 1, view.suggestionIndex + delta),
        );
        view.suggestionsOpen = true;
        // Repainting a removed list is a no-op, so with nothing on screen the
        // highlight has to come from a render instead.
        if (options.length) {
          paintSuggestionSelection(view);
        } else {
          void render();
        }
        return;
      }
      if (event.key === "Escape") {
        // Cancelled ahead of the open check rather than inside it:
        // suggestionsOpen only goes true when a response lands, so the first
        // request for a prefix sits on the wire with nothing yet on screen, and
        // an Escape that skipped the cancel let that response open the very
        // list it dismissed. preventDefault stays behind the check — with no
        // list to close, Escape belongs to the search input's own clear.
        cancelSuggestionFetch(view);
        if (view.suggestionsOpen) {
          event.preventDefault();
          view.suggestionsOpen = false;
          // The highlight goes with the list: the arrows never write it into
          // the input, so a surviving index is invisible and Enter would
          // commit it.
          view.suggestionIndex = -1;
          removeSuggestionList();
        }
        return;
      }
    }
    // The keys above listen on the input alone, but a click on the list's scroll
    // bar can focus the list, where Escape then did nothing. From anywhere in the
    // search it closes the list, and hands focus back to the input.
    if (event.key === "Escape" && event.target.closest(".job-name-search")) {
      event.preventDefault();
      suggestionCombobox()?.focus();
      closeNameSuggestions();
    }
  });

  app.addEventListener("input", (event) => {
    dropSelection();
    if (event.target.id === "queue-name-filter") {
      queuesView.name = event.target.value;
      queuesView.offset = 0;
      resetTableScroll("queues");
      clearTimeout(queueSearchTimer);
      if (!navigationPending) {
        changedList = "queues";
        queueSearchTimer = setTimeout(render, 250);
      }
    }
    if (event.target.id === "job-name-filter") {
      const { view, key } = activeEntry();
      const shown = parseRoute(paintedPath ?? location.pathname, ROOT);
      // When navigating to another queue, queueView has already reassigned `view.queue`; do not leak the old queue's
      // input into the destination queue.
      if (shown.view !== "queue" || view.queue !== shown.queue) return;
      const committed = view.name;
      view.query = event.target.value;
      if (view.query !== view.name) view.name = "";
      // Invalidate the request and the painted options immediately. Keyboard
      // selection reads the DOM, which otherwise keeps the previous prefix's
      // names selectable until the next response repaints it.
      cancelSuggestionFetch(view);
      view.suggestions = [];
      view.suggestionIndex = -1;
      view.suggestionsOpen = false;
      removeSuggestionList();
      // Only a keystroke that drops the committed filter changes the listing. Typing to see suggestions turned the next
      // poll of page 2 into page 1, with the way back to it gone.
      if (view.name !== committed) {
        resetCursor(view);
        resetTableScroll(key);
        // Not left to the suggestion timer below, which focus moving on cancels. On a page being left, Back lists the
        // jobs again.
        if (!navigationPending) {
          markListingPending(key);
          void render();
        }
      }
      if (view.query && !navigationPending) suggestionTimer = setTimeout(loadJobNameSuggestions, 250);
    }
  });

  document.addEventListener("click", (event) => {
    if (!event.target.closest(".account-menu")) closeAccountMenu();
    if (!event.target.closest(".job-name-search")) closeNameSuggestions();
  });

  // Escape closes the account menu from wherever focus is: Safari leaves it on <body> when the menu is clicked open.
  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || !app.querySelector(".account-menu[open]")) return;
    event.preventDefault();
    closeAccountMenu();
    app.querySelector("#account-summary")?.focus();
  });

  // Focus that moves on out of the search or the account menu closes its list, as a click elsewhere
  // does: a Tab otherwise left the list open over the rows below, where Escape no
  // longer reached it, and an answer landing after the Tab opened it there.
  // `focusin`, not `focusout`: Safari, and Firefox on macOS, do not focus a
  // button that is clicked, so a click on an option takes focus out of the
  // search to nowhere, and closing on that would pull the list out from under
  // the click.
  document.addEventListener("focusin", (event) => {
    if (!event.target.closest?.(".account-menu")) closeAccountMenu();
    if (!event.target.closest?.(".job-name-search")) closeNameSuggestions();
  });

  // `close` does not bubble, hence the capture phase.
  app.addEventListener(
    "close",
    (event) => {
      if (!event.target.matches?.(".app-dialog")) return;
      // Focus goes back to what opened the dialog, or it fell to <body>. The password form's own button went with the
      // account menu, closed as the form opened, so the menu's summary takes it; a confirmed abort has already taken
      // its opener (see the click handler).
      const opener = event.target.id === "password-dialog" ? app.querySelector("#account-summary") : abortOpener;
      abortOpener = null;
      if (opener?.isConnected && !opener.disabled) opener.focus();
      resumeRender();
    },
    true,
  );

  // Composition events bubble. The input a composition started in is never
  // replaced while it is open, so its end always reaches this listener.
  app.addEventListener("compositionstart", () => {
    composing = true;
  });
  app.addEventListener("compositionend", () => {
    composing = false;
    resumeRender();
  });
  // A repaint selectingText() held back lands once the selection collapses, not up to a poll later.
  document.addEventListener("selectionchange", resumeRender);
  // `scroll` does not bubble, hence the capture phase. A pause ends the scroll rather than `scrollend`, which Safari
  // only gained in 26.2.
  app.addEventListener("scroll", () => hold("scroll", SCROLL_IDLE_MS), { capture: true, passive: true });
  // A press on a scroll bar may never report its release, hence the limit. The click follows the release, so the hold
  // ends just after it.
  app.addEventListener("pointerdown", () => hold("press", PRESS_LIMIT_MS));
  // Only the release of what is held down ends the hold: another key let go of during a press ended it early, and with
  // nothing held it started one, which threw away an answer landing at that moment and fetched it again.
  for (const release of ["pointerup", "pointercancel", "keyup"]) {
    document.addEventListener(release, (event) => {
      if (gestures.press && (event.type !== "keyup" || event.key === " ")) hold("press", 0);
    });
  }

  // Back and Forward leave the page just as navigate() does, with no click for
  // the document handler to catch.
  window.addEventListener("popstate", () => {
    clearTimeout(queueSearchTimer);
    closeNameSuggestions();
    clearActionMessage();
    abandonPageReads();
    markNavigating();
    void render();
  });
  // A page left for the sign-in page is never repainted (see requestJson), and a browser that kept it for Back shows it
  // as it was, signed out or not. WebKit keeps one served over plain HTTP, `no-store` or not.
  window.addEventListener("pageshow", (event) => {
    if (event.persisted) window.location.reload();
  });
  // A poll that comes due while the last render is still waiting on the server is skipped. Queued, it started the
  // moment that one ended, so every open tab queried a slow server without a pause.
  setInterval(() => {
    if (document.visibilityState === "visible" && !rendering) void render();
  }, REFRESH_MS);
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "visible") void render();
  });
  void render();
};

if (typeof document !== "undefined") startDashboard();
