const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { test } = require("node:test");
const vm = require("node:vm");

const source = fs.readFileSync(path.join(__dirname, "../static/app.js"), "utf8");

function loadWorkbench(fetch = () => new Promise(() => {})) {
  const elements = new Map();
  function select(name) {
    if (!elements.has(name)) elements.set(name, {
      style: {},
      open: false,
      listeners: {},
      querySelectorAll() { return []; },
      setAttribute() {},
      addEventListener(event, listener) { this.listeners[event] = listener; },
      showModal() { this.open = true; },
      close() { this.open = false; },
      replaceChildren() { this.innerHTML = ""; },
    });
    return elements.get(name);
  }
  const context = vm.createContext({
    document: { querySelector: select, documentElement: { dataset: {} }, addEventListener() {} },
    window: { addEventListener() {} },
    location: { hash: "" },
    matchMedia: () => ({ matches: false }),
    setInterval() {},
    fetch,
    FormData: class { *[Symbol.iterator]() {} },
  });
  vm.runInContext(source, context);
  return { select, context, modal: vm.runInContext("modal", context) };
}

test("a delayed channel preview cannot replace another setting", async () => {
  let resolvePreview;
  const { select, modal, context } = loadWorkbench((url) => new Promise((resolve) => {
    if (url === "/api/preview-channel") resolvePreview = resolve;
  }));
  vm.runInContext('s = { config: { target: "" } }; configureChannel(true);', context);
  const preview = select("#form").onsubmit({ preventDefault() {} });
  select("#back").onclick();
  modal("编辑等待时间", "user input", "保存", () => {});
  select("#dlg").listeners.close();
  resolvePreview({ ok: true, json: async () => ({ channel: "1234567890", title: "Old preview" }) });
  await preview;
  assert.equal(select("#mt").textContent, "编辑等待时间");
  assert.equal(select("#fields").innerHTML, "user input");
});

test("listener switch confirms the displayed engine even if state refreshes", async () => {
  const calls = [];
  const { select, context } = loadWorkbench(async (url, options) => {
    if (url !== "/api/listener-engine") return new Promise(() => {});
    calls.push(JSON.parse(options.body));
    return { ok: true, json: async () => ({ ok: true }) };
  });
  vm.runInContext('notify = () => {}; refresh = async () => {}; s = { listener_engine: "kurigram" }; handlers.switchListener();', context);
  assert.equal(select("#mt").textContent, "切换到 TDL 监听");
  assert.match(select("#fields").innerHTML, /TDL Clone/);
  assert.equal(calls.length, 0);
  vm.runInContext('s.listener_engine = "tdl";', context);
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(calls, [{ engine: "tdl", previous: "kurigram", confirmed: true }]);
});

test("clone mode confirms the displayed setting even after a refresh", async () => {
  const calls = [];
  const { select, context } = loadWorkbench(async (url, options) => {
    if (url !== "/api/clone-media") return new Promise(() => {});
    calls.push(JSON.parse(options.body));
    return { ok: true, json: async () => ({ ok: true }) };
  });
  vm.runInContext('notify = () => {}; refresh = async () => {}; s = { clone_media_mode: "auto" }; handlers.switchMedia();', context);
  assert.match(select("#fields").innerHTML, /流量/);
  assert.equal(calls.length, 0);
  vm.runInContext('s.clone_media_mode = "upload";', context);
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(calls, [{ mode: "upload", previous: "auto", confirmed: true }]);
});

test("queue cleanup previews selected counts before sending confirmation", async () => {
  const calls = [];
  const { select, context } = loadWorkbench(async (url, options) => {
    if (url !== "/api/queue-cleanup") return new Promise(() => {});
    const body = JSON.parse(options.body);
    calls.push(body);
    return { ok: true, json: async () => body.confirmed ? { total: 5 } : {
      counts: { review: 2, held: 3 }, total: 5, snapshot: "preview-snapshot",
    } };
  });
  let selected = [];
  context.FormData = class { *[Symbol.iterator]() { yield* selected; } };
  vm.runInContext('notify = () => {}; handlers.queueCleanup();', context);
  assert.equal(select("#mt").textContent, "清理任务队列");
  assert.match(select("#fields").innerHTML, /普通待核对.*待映射编辑/);
  await select("#form").onsubmit({ preventDefault() {} });
  assert.equal(calls.length, 0);
  assert.match(select("#error").textContent, /请选择至少一种/);
  selected = [["review", "1"], ["held", "1"]];
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(calls, [{ categories: ["review", "held"] }]);
  const copy = select("#fields").innerHTML;
  assert.match(copy, /共清理 5 项/);
  assert.match(copy, /普通待核对<\/span><span>2 项/);
  assert.match(copy, /待映射编辑<\/span><span>3 项/);
  assert.match(copy, /放弃这次等待同步/);
  assert.equal(select("#submit").textContent, "确认清理");
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(calls[1], { categories: ["review", "held"], snapshot: "preview-snapshot", confirmed: true });
});

test("held reviews point to the Bot and the queue has one cleanup entry", async () => {
  const item = {
    id: 24, type: "forward", label: "自动复制", status: "待核对", bucket: "review",
    can_resolve: false, resolution_hint: "请到 Telegram Bot 的任务详情绑定已有目标帖。",
  };
  const { select, context } = loadWorkbench((url) => url.startsWith("/api/queue-task?")
    ? Promise.resolve({ ok: true, json: async () => item })
    : new Promise(() => {}));
  context.URLSearchParams = URLSearchParams;
  context.auditItem = item;
  const list = () => vm.runInContext(
    'renderQueue({ items: [auditItem], counts: {}, pages: 1 }, (_, rows) => rows.join(""))', context,
  );
  assert.equal(list().match(/data-act="queueCleanup"/g).length, 1);
  await vm.runInContext('page = "jobs"; s = { tasks: { items: [auditItem], counts: {}, pages: 1 } }; draw();', context);
  assert.match(select("#page").innerHTML, /data-act="queueCleanup"[^>]*>清理任务队列<\/button>/);
  await vm.runInContext('page = "jobs"; queueDetail("forward:24");', context);
  assert.doesNotMatch(select("#fields").innerHTML, /data-act="resolve"/);
  assert.match(select("#fields").innerHTML, /Telegram Bot.*绑定已有目标帖/);
  item.can_resolve = true;
  item.resolution_hint = "";
  assert.doesNotMatch(list(), /data-act="resolve"/);
  await vm.runInContext('queueDetail("forward:24");', context);
  assert.doesNotMatch(select("#fields").innerHTML, /data-act="resolve"/);
});

test("mapping retention explains the starting date and validates the number", () => {
  const { select, context } = loadWorkbench();
  vm.runInContext("mappings = { retention_days: 7, page: 1 }; handlers.mappingRetention();", context);
  const copy = select("#fields").innerHTML;
  assert.match(copy, /从 Bot 确认目标帖已发出时开始算/);
  assert.match(copy, /填 0 可以永久保留/);
  const input = select("#mappingRetentionDays");
  const messages = [];
  input.setCustomValidity = (message) => messages.push(message);
  input.oninvalid();
  input.oninput();
  assert.deepEqual(messages, ["请输入 0 到 36500 之间的整数。", ""]);
});

test("skipping an automatic post requires a second click and sends its job ID", async () => {
  const calls = [];
  const { select, context } = loadWorkbench(async (url, options) => {
    if (url !== "/api/resolve-copy") return new Promise(() => {});
    calls.push(JSON.parse(options.body));
    return { ok: true, json: async () => ({ notice: "ok" }) };
  });
  vm.runInContext('notify = () => {}; refresh = async () => {}; handlers.resolveCopy("skip:24");', context);
  assert.equal(select("#submit").textContent, "确认跳过");
  assert.equal(calls.length, 0);
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(calls, [{ id: "24", action: "skip", confirmed: true }]);
});

test("polling uses the current download state even when the item is outside the queue page", async () => {
  const item = { id: 77, type: "download", state: "working", status: "执行中", label: "原帖下载" };
  const { select, context } = loadWorkbench(async (url) => {
    if (url.startsWith("/api/queue-task?")) return { ok: true, json: async () => item };
    return new Promise(() => {});
  });
  context.URLSearchParams = URLSearchParams;
  await vm.runInContext('queueDetail("download:77")', context);
  assert.match(select("#mt").textContent, /执行中/);
  Object.assign(item, { state: "done", status: "已完成" });
  await vm.runInContext("queueDetail(liveDetail.key, false, true)", context);
  assert.match(select("#mt").textContent, /已完成/);
  vm.runInContext('handlers.queueDownload("restart:77")', context);
  assert.match(select("#fields").innerHTML, /创建新的下载任务，已暂存的文件会保留/);
});

test("a temporary error reading the paused task keeps polling and disables stale controls", async () => {
  let reads = 0;
  const { select, context } = loadWorkbench(async (url) => {
    if (url === "/api/download-control") return { ok: true, json: async () => ({ state: "paused" }) };
    if (!url.startsWith("/api/queue-task?")) return new Promise(() => {});
    reads++;
    if (reads === 2) return { ok: false, status: 503, json: async () => ({ error: "详情暂不可用" }) };
    return { ok: true, json: async () => ({
      id: 8, type: "download", label: "原帖下载", status: reads === 1 ? "执行中" : "已暂停",
      state: reads === 1 ? "working" : "paused",
    }) };
  });
  context.URLSearchParams = URLSearchParams;
  const pause = { disabled: false };
  select("#fields").querySelectorAll = () => [pause];
  await vm.runInContext('queueDetail("download:8")', context);
  await vm.runInContext('handlers.queueDownload("pause:8")', context);
  assert.equal(pause.disabled, true);
  assert.equal(select("#error").textContent, "详情暂不可用");
  await vm.runInContext("queueDetail(liveDetail.key, false, true)", context);
  assert.equal(reads, 3);
  assert.equal(select("#error").textContent, "");
  assert.match(select("#mt").textContent, /已暂停/);
  assert.match(select("#fields").innerHTML, /恢复下载/);
});

test("leaving the queue during a pause closes the old drawer and retires its request", async () => {
  let finish;
  const { select, context } = loadWorkbench(async (url) => {
    if (url === "/api/download-control") return new Promise(resolve => { finish = resolve; });
    if (!url.startsWith("/api/queue-task?")) return new Promise(() => {});
    return { ok: true, json: async () => ({
      id: 8, type: "download", label: "原帖下载", status: "执行中", state: "working",
    }) };
  });
  context.URLSearchParams = URLSearchParams;
  vm.runInContext('page = "jobs"; draw = () => {}; setNavigation = () => {};', context);
  await vm.runInContext('queueDetail("download:8")', context);
  const pending = vm.runInContext('handlers.queueDownload("pause:8")', context);
  vm.runInContext('go("home")', context);
  finish({ ok: true, json: async () => ({ state: "paused" }) });
  await pending;
  assert.equal(select("#dlg").open, false);
  assert.equal(vm.runInContext("liveDetail", context), null);
});

test("a late pause response cannot replace a newer form", async () => {
  let finish;
  const { select, context, modal } = loadWorkbench((url) => {
    if (url === "/api/download-control") return new Promise((resolve) => { finish = resolve; });
    if (url.startsWith("/api/queue-task?")) return Promise.resolve({ ok: true, json: async () => ({
      id: 8, type: "download", status: "执行中", state: "working", label: "原帖下载",
    }) });
    return new Promise(() => {});
  });
  context.URLSearchParams = URLSearchParams;
  await vm.runInContext('queueDetail("download:8")', context);
  const pending = vm.runInContext('handlers.queueDownload("pause:8")', context);
  modal("新建转发", "new source", "确认", () => {});
  finish({ ok: true, json: async () => ({ state: "paused" }) });
  await pending;
  assert.equal(select("#mt").textContent, "新建转发");
  assert.equal(select("#fields").innerHTML, "new source");
});

test("automatic sync settings list each target interval and the global wait", () => {
  const { select, context } = loadWorkbench();
  vm.runInContext(`
    page = "settings";
    s = {
      config: { target: "1098765432", sync_intervals: { 1098765432: 5, 1098765433: 0 }, edit_window: 3 },
      channel_names: { 1098765432: "新闻归档", 1098765433: "图片备份" },
      sources: [],
    };
    draw();
    handlers.syncInterval("1098765432");
  `, context);
  const settings = select("#page").innerHTML;
  assert.match(settings, /新闻归档（1098765432）<\/td><td>5 秒/);
  assert.match(settings, /图片备份（1098765433）<\/td><td>不等待/);
  assert.match(settings, /所有频道<\/span>.*3 秒.*设置编辑等待时间/);
  assert.equal(select("#mt").textContent, "设置频道发送间隔");
  assert.match(select("#fields").innerHTML, /填 0 表示这个频道不额外等待/);
  assert.equal(select("#back").textContent, "取消");
});

test("global edit wait can be saved and refreshed with no target channels", async () => {
  const state = { config: { target: "", sync_intervals: {}, edit_window: 0 }, tasks: { page: 1 }, sources: [] };
  const requests = [];
  const { select, context } = loadWorkbench(async (url, options) => {
    if (url === "/api/sync-pacing") {
      const change = JSON.parse(options.body);
      requests.push(change);
      state.config.edit_window = change.seconds;
      return { ok: true, json: async () => ({ ok: true }) };
    }
    if (url.startsWith("/api/state?")) return { ok: true, json: async () => state };
    return new Promise(() => {});
  });
  const notices = [];
  context.URLSearchParams = URLSearchParams;
  context.initialState = state;
  context.recordNotice = (message) => notices.push(message);
  context.FormData = class { *[Symbol.iterator]() { yield ["seconds", "3"]; } };
  vm.runInContext(`
    signedIn = true;
    page = "settings";
    s = initialState;
    notify = recordNotice;
    draw();
    handlers.editWindow();
  `, context);
  const settings = select("#page").innerHTML;
  assert.match(settings, /还没有设置目标频道/);
  assert.match(settings, /所有频道<\/span>.*不等待.*设置编辑等待时间/);
  assert.match(select("#fields").innerHTML, /适用于所有频道/);
  assert.match(select("#fields").innerHTML, /填 0 表示收到编辑后直接安排同步/);
  const input = select('#fields input[name="seconds"]');
  input.oninvalid();
  assert.equal(select("#error").textContent, "请输入 0 到 3600 之间的整数，单位为秒。");
  input.oninput();
  assert.equal(select("#error").textContent, "");
  await select("#form").onsubmit({ preventDefault() {} });
  assert.deepEqual(requests, [{ seconds: 3, previous: 0 }]);
  assert.deepEqual(notices, ["编辑等待时间已保存。"]);
  assert.match(select("#page").innerHTML, /所有频道<\/span>.*3 秒/);
});

for (const succeeds of [true, false]) {
  test(`late ${succeeds ? "success" : "failure"} leaves the new dialog intact`, async () => {
    const { select, modal } = loadWorkbench();
    const dialog = select("#dlg");
    let complete;
    modal("A", "", "save", () => new Promise((resolve, reject) => {
      complete = succeeds ? resolve : () => reject(Error("old error"));
    }));
    const oldRequest = select("#form").onsubmit({ preventDefault() {} });
    select("#back").onclick();
    modal("B", "user input", "save", () => {});
    dialog.listeners.close(); // The browser may deliver the old close event after reopening.
    select("#submit").disabled = true; // A request from B owns the current button.
    complete();
    await oldRequest;
    assert.equal(dialog.open, true);
    assert.equal(select("#fields").innerHTML, "user input");
    assert.equal(select("#error").textContent, "");
    assert.equal(select("#submit").disabled, true);
  });
}
