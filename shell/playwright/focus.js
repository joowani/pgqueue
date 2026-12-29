/* global ObjC, Application, $ */
// Watch only applications launched by this wrapper. A deliberate click or Command-Tab lets the user inspect
// the browser. Interactive commands stop watching after launch. All others stop when the parent exits.
ObjC.import('AppKit');
ObjC.import('CoreGraphics');
ObjC.import('unistd');

const system = Application.currentApplication();
system.includeStandardAdditions = true;

const HID = 1;
const MOUSE_BUTTONS = [1, 2, 3, 4, 25, 26];
const FLAGS_CHANGED = 12;
const COMMAND = 1 << 20;
const TICK = 0.05;

function chosen(pid, commandHeldAt) {
  const age = (type) => $.CGEventSourceSecondsSinceLastEventType(HID, type);
  if (age(FLAGS_CHANGED) < TICK && Date.now() - commandHeldAt < 2 * TICK * 1000) return true;
  if (!MOUSE_BUTTONS.some((type) => age(type) < TICK)) return false;

  // A click in another app should not count as a request to switch to this one.
  const point = $.CGEventGetLocation($.CGEventCreate($()));
  const options = $.kCGWindowListOptionOnScreenOnly | $.kCGWindowListExcludeDesktopElements;
  const windows = ObjC.deepUnwrap(ObjC.castRefToObject($.CGWindowListCopyWindowInfo(options, 0))) ?? [];
  const hit = windows.find(({ kCGWindowAlpha: alpha, kCGWindowBounds: { X, Y, Width, Height } }) =>
    alpha > 0 && point.x >= X && point.x < X + Width && point.y >= Y && point.y < Y + Height,
  );
  if (!hit) return false;
  if (hit.kCGWindowOwnerPID === pid) return true;
  const app = $.NSRunningApplication.runningApplicationWithProcessIdentifier(hit.kCGWindowOwnerPID);
  return !app.isNil() && ObjC.unwrap(app.bundleIdentifier) === 'com.apple.dock';
}

function run(argv) {
  const [parent, seconds] = argv.map(Number);
  const workspace = $.NSWorkspace.sharedWorkspace;
  const children = new Map();
  let keeper = workspace.frontmostApplication;
  let commandHeldAt = 0;

  // Look this up on launch so restoring focus usually needs no process table read.
  function owned(pid) {
    if (!children.has(pid)) {
      const parents = new Map();
      for (const line of system.doShellScript('ps -axo pid=,ppid=').split(/[\r\n]+/)) {
        const [child, owner] = line.trim().split(/\s+/).map(Number);
        parents.set(child, owner);
      }
      let owner = parents.get(pid);
      while (owner > 1 && owner !== parent) owner = parents.get(owner);
      children.set(pid, owner === parent);
    }
    return children.get(pid);
  }

  const observe = (name, handler) =>
    workspace.notificationCenter.addObserverForNameObjectQueueUsingBlock(name, $(), $.NSOperationQueue.mainQueue,
      (event) => handler(event.userInfo.objectForKey($.NSWorkspaceApplicationKey)));
  observe($.NSWorkspaceWillLaunchApplicationNotification, (app) => owned(Number(app.processIdentifier)));
  observe($.NSWorkspaceDidTerminateApplicationNotification, (app) => children.delete(Number(app.processIdentifier)));
  observe($.NSWorkspaceDidActivateApplicationNotification, (app) => {
    const pid = Number(app.processIdentifier);
    if (!keeper.isNil() && Number(keeper.processIdentifier) === pid) return;
    if (!owned(pid) || chosen(pid, commandHeldAt) || keeper.isNil() || keeper.terminated) {
      keeper = app;
    } else if (app.active) {
      keeper.activateWithOptions($.NSApplicationActivateIgnoringOtherApps);
    }
  });

  // The shell waits for this acknowledgement, then execs Playwright without changing PID.
  if (Number($.getppid()) !== parent) throw new Error('Focus guard lost its parent');
  $.NSFileHandle.fileHandleWithStandardOutput.writeData(ObjC.wrap('ready\n').dataUsingEncoding($.NSUTF8StringEncoding));
  if (keeper.isNil()) return;
  const deadline = seconds ? Date.now() + seconds * 1000 : Infinity;
  while (Number($.getppid()) === parent && Date.now() < deadline) {
    if ((Number($.NSEvent.modifierFlags) & COMMAND) !== 0) commandHeldAt = Date.now();
    $.NSRunLoop.currentRunLoop.runUntilDate($.NSDate.dateWithTimeIntervalSinceNow(TICK));
  }
}
