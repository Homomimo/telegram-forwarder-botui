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
