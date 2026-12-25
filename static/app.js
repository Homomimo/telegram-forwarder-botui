"use strict";
const $ = (s) => document.querySelector(s),
  esc = (x) =>
    String(x ?? "").replace(
      /[&<>"']/g,
      (c) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[c],
    );
const pageIcons = {
  home: "LayoutDashboard",
  jobs: "ListTodo",
  history: "History",
  mappings: "Waypoints",
  pairs: "ArrowRightLeft",
  staged: "FolderClosed",
  settings: "Settings2",
};
function ico(name, size = 18) {
  return `<canvas data-icon="${name}" style="width:${size}px;height:${size}px" aria-hidden="true"></canvas>`;
}
function paintIcons() {
  if (!document.querySelectorAll) return;
  for (const canvas of document.querySelectorAll("canvas[data-icon]")) {
    canvas.width = canvas.height = 54;
    const ctx = canvas.getContext("2d");
    ctx.scale(2.25, 2.25);
    ctx.strokeStyle = getComputedStyle(canvas).color;
    ctx.lineCap = ctx.lineJoin = "round";
    ctx.lineWidth = 1.8;
    for (const [tag, shape] of iconShapes[canvas.dataset.icon] || []) {
      if (tag === "path") {
        ctx.stroke(new Path2D(shape.d));
        continue;
      }
      ctx.beginPath();
      if (tag === "circle") ctx.arc(shape.cx, shape.cy, shape.r, 0, Math.PI * 2);
      if (tag === "rect") ctx.roundRect(shape.x, shape.y, shape.width, shape.height, Number(shape.rx || 0));
      if (tag === "line") {
        ctx.moveTo(shape.x1, shape.y1);
        ctx.lineTo(shape.x2, shape.y2);
      }
      if (tag === "polyline") {
        const points = shape.points.split(/[ ,]+/);
        for (let i = 0; i < points.length; i += 2) ctx.lineTo(points[i], points[i + 1]);
      }
      ctx.stroke();
    }
  }
}
// Sample the live counters in this session only. No invented history on first load.
const samples = [];
function plotTrends() {
  if (!document.querySelectorAll || samples.length < 2) return;
  for (const canvas of document.querySelectorAll("canvas[data-series]")) {
    const values = samples.map((sample) => sample[canvas.dataset.series]);
    const low = Math.min(...values);
    const high = Math.max(...values);
    const ctx = canvas.getContext("2d");
    const color = getComputedStyle(canvas).color;
    const step = canvas.width / (values.length - 1);
    const y = (value) => {
      if (high === low) return high ? canvas.height / 2 : canvas.height - 7;
      return canvas.height - 7 - ((value - low) * (canvas.height - 16)) / (high - low);
    };
    ctx.beginPath();
    ctx.moveTo(0, y(values[0]));
    for (let i = 1; i < values.length; i++) {
      const mid = (i - 0.5) * step;
      ctx.bezierCurveTo(mid, y(values[i - 1]), mid, y(values[i]), i * step, y(values[i]));
    }
    ctx.lineWidth = 5;
    ctx.strokeStyle = color;
    ctx.stroke();
    ctx.lineTo(canvas.width, canvas.height);
    ctx.lineTo(0, canvas.height);
    const gradient = ctx.createLinearGradient(0, 0, 0, canvas.height);
    gradient.addColorStop(0, color);
    gradient.addColorStop(1, "transparent");
    ctx.globalAlpha = 0.15;
    ctx.fillStyle = gradient;
    ctx.fill();
  }
}
const pair = (k, v, url) =>
  `<div class="pair"><span>${k}</span><span>${url ? `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${esc(v)}</a>` : esc(v)}</span></div>`;
function notify(t) {
  $("#toast").textContent = t;
  $("#toast").classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => $("#toast").classList.remove("show"), 3200);
}
async function act(a, p = {}) {
  let res = await fetch("/api/" + a, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Relay-Request": "1",
      "X-CSRF-Token": csrf,
    },
    body: JSON.stringify(p),
  });
  let obj = await res.json();
  if (res.status === 401) {
    loginScreen("会话已过期，请重新登录。");
    throw Error("请重新登录");
  }
  if (!res.ok) throw Error(obj.error || "操作失败");
  await refresh(true);
  return obj;
}
const field = (t, name, placeholder = "", val = "") =>
  `<label>${t}<input required name="${name}" placeholder="${esc(placeholder)}" value="${esc(val)}" autocomplete="off"></label>`;
const nameField = (value = "") =>
  `<label>频道备注（可选）<input name="name" value="${esc(value)}" placeholder="例如：资料归档" autocomplete="off"></label>`;
function markedId(id) {
  // Valid channel IDs fit safely within JavaScript's exact integer range.
  const n = Number(id);
  return String(n > 0 ? -(1000000000000 + n) : n);
}
const secondsLabel = (seconds) => seconds ? `${seconds} 秒` : "不等待";
const syncSendHint = "同一个目标频道，两次自动发送或更新至少隔这么久。一个相册算一次。每个频道单独计时。";
const syncEditHint = "原帖每改一次，就重新计时。等这段时间里没有再改，Bot 就同步最新内容。";
const syncSecondsError = "请输入 0 到 3600 之间的整数，单位为秒。";
function channelLabel(id) {
  if (!id) return "未设置";
  const marked = markedId(id);
  const bare = -Number(marked) - 1000000000000;
  const name = s.channel_names?.[bare] || s.channel_names?.[marked];
  const display = bare > 0 ? String(bare) : String(id);
  return name ? `${name}（${display}）` : display;
}
let modalRevision = 0;
let liveDetail = null;
function modal(title, html, ok, fn, back = "关闭") {
  if (!$("#dlg").open) retireLogin();
  liveDetail = null;
  modalRevision++;
  $("#dlg").className = "";
  $("#mt").textContent = title;
  $("#fields").scrollTop = 0;
  $("#fields").innerHTML = html;
  $("#error").textContent = "";
  $("#submit").hidden = !fn;
  $("#submit").disabled = false;
  $("#submit").style.display = fn ? "" : "none";
  $("#submit").textContent = ok || "确认";
  $("#back").textContent = back;
  callback = fn;
  if (!$("#dlg").open) $("#dlg").showModal();
}
function accountCards() {
  return `<section class="card">${head("账号登录")}<div class="authgrid">${[
    "tdl",
    "kurigram",
  ]
    .map((k, i) => {
      const saved = s.accounts?.[k];
      const action = btn(
        i ? "kurigramLogin" : "tdlLogin",
        saved ? "重新扫码登录" : "扫码登录",
      );
      return `<div class="authcard"><div class="cardhead"><span class="authmark">${i ? "KG" : "TD"}</span>${tag(saved ? "on" : "off", saved ? "会话已保存" : "未配置")}</div><h3>${i ? "Kurigram 用户会话" : "TDL 转发账号"}</h3><p class="hint">${i ? "默认监听新帖和编辑，也可用于手动转发。" : "负责自动发布、编辑同步和下载，也可切换为监听账号。"}</p>${s.listener_engine === (i ? "kurigram" : "tdl") ? `<p class="note">监听状态：${esc(s.listener_status)}</p>` : ""}${saved ? "<small>会话已保存不代表授权有效；失效后可重新扫码。</small>" : ""}<div class="card-actions">${action}</div></div>`;
    })
    .join("")}</div></section>`;
}

let s,
  page = "home",
  callback,
  fetching = false,
  toastTimer;
let mappings = null,
  mappingError = "",
  mappingRequest = 0;
let staged = null,
  stagedError = "",
  stagedRequest = 0;
let stagedView = "files",
  downloadHistory = null,
  downloadHistoryError = "",
  downloadHistoryRequest = 0;
let stagedLayout = "grid";
let queueFilter = "all", queuePage = 1, queueDetailRequest = 0;
let stateRequest = 0;
const queueFilters = { all: "全部", forward: "转发", download: "下载", review: "待核对", held: "待映射编辑" };
const queueCleanupLabels = { review: "普通待核对", held: "待映射编辑" };
try {
  if (localStorage.getItem("relay-staged-layout") === "list") stagedLayout = "list";
} catch {}
const pages = {
  home: "工作台",
  jobs: "任务队列",
  history: "转发记录",
  mappings: "源帖映射",
  pairs: "频道配对",
  staged: "文件暂存区",
  settings: "工作台设置",
};
function go(k) {
  const destination = Object.hasOwn(pages, k) ? k : "home";
  if (destination !== page) {
    // Browser history can change pages even while a modal request is in flight.
    queueDetailRequest++;
    if (liveDetail) {
      liveDetail = null;
      $("#dlg").close();
    }
  }
  const queueChanged = (k === "home" || k === "jobs") && page !== k;
  const enteringMappings = k === "mappings" && page !== k;
  const enteringHistory = destination === "history" && page !== destination;
  const enteringStaged = k === "staged" && page !== k;
  if (enteringStaged) stagedView = "files";
  page = destination;
  location.hash = page;
  setNavigation(false);
  draw();
  if (queueChanged && s) queuePage = 1;
  if ((queueChanged || enteringHistory) && s) refresh(true);
  if (enteringMappings) loadMappings(1);
  if (enteringStaged) loadStaged(1);
}
window.addEventListener("hashchange", () => {
  if (signedIn) go(location.hash.slice(1));
});
const btn = (a, t, style = "", id = "") =>
  `<button type="button" class="btn ${style}" data-act="${a}" data-id="${esc(id)}">${t}</button>`;
const head = (t, extra = "") =>
  `<div class="cardhead"><h2>${t}</h2>${extra}</div>`;
const tag = (k, t) => `<span class="tag ${k}">${esc(t)}</span>`;
const queueState = {
  active: "blue", waiting: "orange", paused: "gray", review: "red", done: "green", failed: "red",
};
const queueName = (job) => queueFilters[job.type] + (job.id == null ? "" : " #" + job.id);

const statuses = {
  all: "全部",
  active: "执行中",
  waiting: "等待中",
  review: "待核对",
  paused: "已暂停",
  failed: "失败",
};
let queueStatus = "all";
let queueRoute = "";
let updatedAt = 0;

function countdown(deadline, limitOnly = false) {
  const seconds = Math.ceil((deadline - Date.now()) / 1000);
  if (seconds <= 0) return limitOnly ? "限流已到期" : "等待重试结果";
  const minutes = String(Math.floor(seconds / 60)).padStart(2, "0");
  const remaining = `${minutes}:${String(seconds % 60).padStart(2, "0")}`;
  return limitOnly ? "剩余 " + remaining : remaining + " 后重试";
}

function taskProgress(item, at) {
  if (item.blocked_by) {
    return `等待前序任务 ${btn("queueDetail", "#" + esc(item.blocked_by), "link", "forward:" + item.blocked_by)} 完成`;
  }
  if (item.retry_in != null) {
    const deadline = at + item.retry_in * 1000;
    const download = item.type === "download";
    const completed = download && item.count ? `已完成 ${item.completed}/${item.count} 项 · ` : "";
    return `${completed}<span class="orange">${esc(item.wait_reason || "等待重试")} <time data-deadline="${deadline}" data-limit-only="${download}">${countdown(deadline, download)}</time></span>`;
  }
  if (item.type === "download" && item.count > 0 && item.bucket === "active") {
    const percent = Math.min(100, Math.round((100 * item.completed) / item.count));
    return `<div class="row blue"><div class="meter"><i style="width:${percent}%"></i></div>${percent}%</div>${esc(item.progress)}`;
  }
  return esc(item.progress || item.resolution_hint || item.reason || item.status);
}
setInterval(() => {
  for (const el of document.querySelectorAll("time[data-deadline]")) {
    el.textContent = countdown(Number(el.dataset.deadline), el.dataset.limitOnly === "true");
  }
}, 1000);

function taskRow(item) {
  const source = item.source || item.link || "—";
  const target = item.type === "download" ? "文件暂存区" : item.target || "—";
  const action = item.bucket === "review" ? "处理" : "详情";
  const key = item.type + ":" + item.id;
  const shades = ["#8864dc", "#4279df", "#15988e", "#445576", "#cd7939", "#b95594"];
  const color = shades[Array.from(source).reduce((sum, c) => sum + c.codePointAt(0), 0) % shades.length];
  const state = item.blocked_by && item.bucket === "waiting" ? "gray" : queueState[item.bucket] || "gray";
  const rateLimited = item.type === "forward" && item.retry_in != null && /限流|慢速模式/.test(item.wait_reason);
  const open = item.id == null ? "" : `data-act="queueDetail" data-id="${esc(key)}"`;
  return `<div class="task" ${open}>
   <div><span class="id">${item.id == null ? "—" : "#" + esc(item.id)}</span><small>${esc(item.label)}</small></div>
   <div class="route">
    <div class="symbol" style="--shade:${color}">${ico(item.type === "download" ? "Download" : "Radio")}</div>
    <span class="origin" title="${esc(source)}">${esc(source)}</span>${ico("ArrowRight", 16)}
    <span title="${esc(target)}">${esc(target)}</span>
   </div>
   <span class="state ${state}"><i class="dot"></i>${rateLimited ? "限流等待" : esc(item.status)}</span>
   <div class="reason">${taskProgress(item, updatedAt)}</div>
   <div class="action">${open ? btn("queueDetail", action + ico("ChevronRight", 14), item.bucket === "review" ? "link red" : "link", key) : ""}</div>
  </div>`;
}

function renderQueue(view, mode = "full") {
  const counts = view.tab_counts || view.counts;
  const tabs = Object.entries(statuses)
    .filter(
      ([key]) =>
        key === queueStatus ||
        counts[key] ||
        key === "all" ||
        (queueFilter !== "held" && ["active", "waiting", "review"].includes(key)),
    )
    .map(
      ([key, title]) =>
        `<button type="button" class="tab ${queueStatus === key ? "active" : ""}" aria-pressed="${queueStatus === key}" data-act="queueStatus" data-id="${key}">${title}<span>${counts[key] || 0}</span></button>`,
    )
    .join("");
  const downloadControls = view.downloads_configured && ["all", "download"].includes(queueFilter);
  const indicators = [];
  if (view.forward_stopping && queueFilter !== "download") indicators.push("转发队列正在停止。");
  if (downloadControls && view.download_paused) indicators.push("下载队列当前暂停。");
  if (downloadControls && view.download_storage_warning) indicators.push(view.download_storage_warning);
  if (view.followups && queueFilter !== "download") indicators.push(`已合并后续编辑 ${view.followups} 项。`);
  const held =
    view.held_edits && queueFilter !== "held"
      ? btn("queueFilter", `待映射编辑 ${view.held_edits} 项`, "link", "held")
      : "";
  const filterLabel = queueRoute ? "已选配对" : queueFilters[queueFilter];
  const filter = btn(
    "filter",
    ico("ListFilter", 16) + (queueFilter === "all" ? "筛选" : filterLabel),
    queueFilter === "all" ? "" : "blue",
  );
  const full = mode !== "compact";
  const title = full
    ? "全部任务"
    : `任务队列<button class="gray" data-act="jobs" aria-label="打开全部任务">${ico("ArrowUpRight", 16)}</button>`;
  const empty =
    queueFilter === "held"
      ? "目前没有等待同步的编辑。"
      : queueFilter === "download" && !view.downloads_configured
        ? "文件暂存区尚未配置。"
        : "当前筛选下队列为空。";
  const pager = [];
  const current = view.page || 1;
  if (view.pages > 1) {
    if (current > 1) pager.push(btn("queuePage", ico("ChevronLeft", 15) + '<span class="sr-only">上一页</span>', "", current - 1));
    for (let n = Math.max(1, current - 1); n <= Math.min(view.pages, current + 1); n++) {
      pager.push(btn("queuePage", n, current === n ? "active" : "", n));
    }
    if (current < view.pages) pager.push(btn("queuePage", ico("ChevronRight", 15) + '<span class="sr-only">下一页</span>', "", current + 1));
  }
  const controls = [btn("queueCleanup", "清理任务队列")];
  if (downloadControls)
    controls.push(
      view.download_paused
        ? btn("queueDownloadAll", "恢复全部下载", "", "resume-all")
        : btn("queueDownloadAll", "暂停全部下载", "", "pause-all"),
    );
  return `<section class="panel">
    <div class="section spread"><h2 class="left">${title}</h2><div class="actions">${held}${filter}</div></div>
    <div class="tabs" role="group" aria-label="任务状态">${tabs}</div>
    ${indicators.length ? `<p class="note">${indicators.map(esc).join(" ")}</p>` : ""}
    <div class="task labels"><div>任务编号</div><div>来源频道　→　目标位置</div><div>状态</div><div>进度 / 等待原因</div><div>操作</div></div>
    ${view.items.map(taskRow).join("") || `<div class="empty">${ico("Inbox", 30)}${empty}</div>`}
    <div class="spread footer"><span>共 ${view.total ?? view.items.length} 项任务${view.pages > 1 ? ` · ${current}/${view.pages} 页` : ""}</span><div class="queue-pages">${pager.join("")}</div></div>
    ${full ? `<div class="queue-tools actions">${controls.join("")}</div>` : ""}
  </section>`;
}

function metrics(tasks) {
  const cards = [
    ["today", "今日送达消息", "Send", "blue", s.today_forwarded],
    ["active", "执行中", "Activity", "green", tasks.counts.active],
    ["waiting", "等待中", "Clock3", "orange", tasks.counts.waiting],
    ["review", "待核对", "CircleAlert", "red", tasks.counts.review],
  ];
  return `<div class="cards">${cards
    .map(
      ([key, label, icon, color, value]) =>
        `<button class="metric ${queueStatus === key ? "selected" : ""}" data-act="${key === "today" ? "history" : "metric"}" data-id="${key}" style="--shade:var(--${color})" title="${key === "today" ? "按本地日期统计已确认送达的目标消息条数" : "筛选" + label}">
      <span class="row"><span class="symbol">${ico(icon)}</span>${label}</span>
      <span class="spread"><strong>${value == null ? "—" : value.toLocaleString()}</strong><canvas data-series="${key}" class="spark" width="330" height="106" aria-hidden="true"></canvas></span>
    </button>`,
    )
    .join("")}</div>`;
}
let renderedNav = "";
function drawSidebar() {
  $("#version").textContent = s.version;
  $("#engine").textContent = "已同步";
  $("#publisher").textContent = s.accounts?.tdl ? "会话已保存" : "未配置";
  const listener = s.listener_status || "未启用监听";
  $("#listener").textContent = listener;
  $("#listener").className = listener.endsWith("已连接") ? "green" : "orange";
  const counts = s.tasks?.counts;
  const total = counts
    ? Object.values(counts).reduce((sum, n) => sum + n, 0) + (s.tasks.failed_downloads || 0)
    : 0;
  const groups = { home: "工作空间", mappings: "资源管理", settings: "系统" };
  const nav = Object.entries(pages)
    .map(([key, label]) => {
      const group = groups[key] ? `<div class="group">${groups[key]}</div>` : "";
      const number = key === "jobs" ? `<span class="num">${total}</span>` : "";
      return `${group}<button type="button" class="nav ${key === page ? "active" : ""}" ${key === page ? 'aria-current="page"' : ""} data-act="${key}">${ico(pageIcons[key])}${label}${number}</button>`;
    })
    .join("");
  if (renderedNav !== nav) {
    $("#nav").innerHTML = nav;
    renderedNav = nav;
  }
}
function queueOptions() {
  const fields = Object.entries(queueFilters)
    .filter(([key]) => key !== "review")
    .map(([key, label]) => `<option value="${key}" ${key === queueFilter ? "selected" : ""}>${label}</option>`)
    .join("");
  const routes = s.pairing.rows.map(({source, target}) => {
    const key = source + ":" + target;
    const label = channelLabel(source) + " → " + channelLabel(target);
    return `<option value="${esc(key)}" ${key === queueRoute ? "selected" : ""}>${esc(label)}</option>`;
  });
  const routePicker = routes.length
    ? `<label>转发频道配对<select name="route"><option value="">全部频道</option>${routes.join("")}</select></label>`
    : "";
  modal(
    "筛选任务",
    `<label>任务类型<select name="type">${fields}</select></label>${routePicker}`,
    "应用筛选",
    ({ type, route }) => handlers.queueFilter(type, route),
    "取消",
  );
  if (routePicker) {
    const type = $('#fields select[name="type"]');
    const route = $('#fields select[name="route"]');
    type.onchange = () => {
      route.disabled = !["all", "forward"].includes(type.value);
      if (type.value !== "forward") route.value = "";
    };
    route.onchange = () => {
      if (route.value) type.value = "forward";
    };
    type.onchange();
  }
}

function searchTasks() {
  if (!s) return;
  modal(
    "搜索任务或频道",
    `<label>任务编号或频道名称<input type="search" id="term" autocomplete="off" placeholder="输入编号可跨页查看任务"></label><p class="hint">按名称匹配当前页任务、频道配置和最近 100 条转发记录。</p><div id="hits"></div>`,
    null,
    null,
  );
  const input = $("#term");
  function update() {
    const term = input.value.trim().toLowerCase().replace(/^#/, "");
    const matches = (...fields) =>
      fields.some((field) =>
        String(field ?? "")
          .toLowerCase()
          .includes(term),
      );
    const found = [];
    const numeric = /^[1-9]\d{0,18}$/.test(term);
    if (numeric) {
      for (const type of ["forward", "download"]) {
        found.push(btn("queueDetail", `查看${queueFilters[type]}任务 #${term}`, "hit", type + ":" + term));
      }
    }
    for (const item of s.tasks.items) {
      if (item.id != null && !numeric && matches(item.id, item.label, item.source, item.link, item.target)) {
        found.push(
          btn(
            "queueDetail",
            esc(`${queueName(item)}　${item.source || item.link || ""} → ${item.type === "download" ? "文件暂存区" : item.target || "—"}`),
            "hit",
            item.type + ":" + item.id,
          ),
        );
      }
    }
    const channels = new Set([s.config.target, ...s.sources].filter(Boolean).map(channelLabel));
    for (const route of s.pairing.rows) {
      const from = channelLabel(route.source),
        to = channelLabel(route.target);
      if (term && matches(from, to)) found.push(btn("pairs", esc(`频道配对　${from} → ${to}`), "hit"));
    }
    for (const name of channels) {
      if (term && matches(name)) found.push(btn("settings", esc("频道设置　" + name), "hit"));
    }
    for (const row of s.history) {
      if (term && matches(row.id, row.job_id, row.source_label, row.target_label, row.from)) {
        found.push(
          btn("detail", esc(`记录 #${row.id}　${row.source_label} → ${row.target_label}`), "hit", row.id),
        );
      }
    }
    $("#hits").innerHTML = found.join("") || '<p class="hint">没有匹配结果</p>';
  }
  input.oninput = update;
  input.focus();
  update();
}
function queueCleanup() {
  const fields = Object.entries(queueCleanupLabels)
    .map(([kind, label]) => `<label class="queue-cleanup-choice"><input type="checkbox" name="${kind}" value="1"> ${label}</label>`)
    .join("");
  modal("清理任务队列", `<p>选择一项或多项，再预览清理数量。</p>${fields}`, "预览清理数量", async (form) => {
    const categories = Object.keys(queueCleanupLabels).filter((kind) => form[kind] === "1");
    if (!categories.length) throw Error("请选择至少一种要清理的记录。");
    const revision = modalRevision;
    const { counts, total, snapshot } = await act("queue-cleanup", { categories });
    if (revision !== modalRevision || !$("#dlg").open) return;
    const rows = categories.map((kind) => pair(queueCleanupLabels[kind], `${counts[kind]} 项`)).join("");
    if (!total) {
      modal("清理数量", rows + "<p>当前所选范围没有可清理的记录。</p>", null, null);
      return;
    }
    let detail = `<p>共清理 ${esc(total)} 项。</p>${rows}`;
    if (counts.held) detail += "<p>清理待映射编辑会放弃这次等待同步。</p>";
    detail += "<p>频道帖子和已确认的映射会保留。</p>";
    modal("确认清理任务队列", detail, "确认清理", async () => {
      const result = await act("queue-cleanup", { categories, snapshot, confirmed: true });
      notify(`已清理 ${result.total} 项`);
    }, "取消");
  }, "取消");
}

function telegramTaskLink(value) {
  try {
    const url = new URL(value);
    return url.protocol === "https:" && url.host === "t.me" && !url.username && !url.password ? url.href : "";
  } catch { return ""; }
}

const downloadTimestamp = (value) => value ? new Date(value * 1000).toLocaleString() : "未记录";

async function queueDetail(key, inHistory = false, background = false) {
  if (background && (liveDetail?.key !== key || liveDetail.busy || !$("#dlg").open)) return;
  // Keep polling the visible drawer if a request for its replacement fails.
  if (liveDetail) liveDetail.busy = true;
  const [type, id] = key.split(":");
  const epoch = authEpoch, request = ++queueDetailRequest;
  const origin = page, revision = modalRevision;
  const opened = $("#dlg").open;
  const isCurrent = () => epoch === authEpoch && request === queueDetailRequest &&
    (inHistory ? page === "staged" && stagedView === "history"
      : page === origin) && revision === modalRevision && opened === $("#dlg").open;
  try {
    const response = await fetch("/api/queue-task?" + new URLSearchParams({ type, id }), { cache: "no-store" });
    if (!isCurrent()) return;
    if (response.status === 401) return loginScreen("会话已过期，请重新登录");
    const item = await response.json();
    if (!isCurrent()) return;
    if (background && response.status === 400) {
      modal("任务详情", `<p>${esc(item.error || "任务已离开队列。")}</p>`, null, null);
      return;
    }
    if (!response.ok) throw Error(item.error || "任务详情暂不可用");
    let content = pair("类型", item.label) + pair("来源", item.source || "—");
    if (type === "forward") {
      content += pair(item.bucket === "held" ? "目标频道" : "目标", item.target, telegramTaskLink(item.target_url));
      if (item.link) content += pair("原帖链接", item.link, telegramTaskLink(item.link));
      if (item.bucket === "held") {
        content += pair("原帖消息 ID", item.message_id);
        if (item.created_at) content += pair("开始等待时间", new Date(item.created_at * 1000).toLocaleString());
        content += `<p>${esc(item.reason)}</p>`;
      } else if (item.bucket === "review") {
        if (item.confirmed != null) content += pair("已确认送达", `${item.confirmed}/${item.count} 条`);
        if (item.target_url) content += pair("核对位置", "打开目标频道", telegramTaskLink(item.target_url));
        if (!item.can_retry_edit && !item.recovering_receipt) content += "<p>请到目标频道核对投递结果。</p>";
        content += (item.target_posts || []).map((url) => pair("已确认目标帖", url, telegramTaskLink(url))).join("");
        if (item.resolution_hint) content += `<p>${esc(item.resolution_hint)}</p>`;
        const controls = [];
        if (item.can_retry) controls.push(btn("resolveCopy", "重试原帖…", "", "retry:" + id));
        if (item.can_retry_edit) controls.push(btn("retryEdit", "重试编辑…", "", id));
        if (item.can_skip) controls.push(btn("resolveCopy", "跳过此帖…", "", "skip:" + id));
        if (controls.length) content += `<div class="actions">${controls.join("")}</div>`;
      } else if (item.status === "等待相册补齐") {
        content += `<p>核对相册后可在 Bot 使用 /queue album ${esc(id)} &lt;实际项数&gt;。</p>`;
      }
    } else {
      if (inHistory || item.created_at) content += pair("提交时间", downloadTimestamp(item.created_at));
      if (inHistory || item.finished_at) content += pair(inHistory ? "完成时间" : "结束时间", downloadTimestamp(item.finished_at));
      content += (item.links || []).map((url) => pair("原帖链接", url, telegramTaskLink(url))).join("");
      if (item.result && (item.state === "failed" || !item.retry_in) && item.result !== item.progress) {
        content += `<p>${esc(item.result)}</p>`;
      }
      const controls = [];
      if (inHistory) {
        if (item.state === "done") controls.push(btn("clearDownloadRecord", "清理这条记录…", "", id));
      } else {
        if (["pending", "working"].includes(item.state)) controls.push(btn("queueDownload", "暂停下载", "", "pause:" + id));
        if (["paused", "failed"].includes(item.state)) controls.push(btn("queueDownload", "恢复下载", "", "resume:" + id));
        if (["paused", "failed", "done"].includes(item.state)) controls.push(btn("queueDownload", "重新下载…", "", "restart:" + id));
        if (["paused", "failed"].includes(item.state)) controls.push(btn("queueDownload", "放弃任务并清理…", "", "discard:" + id));
      }
      if (controls.length) content += `<div class="actions">${controls.join("")}</div>`;
    }
    if (item.progress || item.blocked_by) {
      content = `<div class="note reason">${taskProgress(item, Date.now())}</div>` + content;
    }
    const title = queueName(item) + " · " + item.status;
    if (background) {
      $("#mt").textContent = title;
      $("#error").textContent = "";
      if (liveDetail.content !== content) {
        const top = $("#fields").scrollTop;
        $("#fields").innerHTML = content;
        $("#fields").scrollTop = top;
      }
    } else {
      modal(title, content, null, null);
      $("#dlg").className = "drawer";
    }
    if (!inHistory) liveDetail = { key, content, state: item.state, busy: false };
  } catch (error) {
    if (!isCurrent()) return;
    if (liveDetail) liveDetail.busy = false;
    const message = error.message || "任务详情暂不可用";
    if ($("#dlg").open) $("#error").textContent = message;
    else notify(message);
  }
}
function table(names, rows, empty) {
  return rows.length
    ? `<div class="tablebox"><table><thead><tr>${names.map((n) => `<th>${n}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table></div>`
    : `<p class="hint">${empty}</p>`;
}

function draw() {
  if (!s) return;
  drawSidebar();
  $("#breadcrumb").textContent = pages[page];
  const { tasks, config, history } = s;
  const card = (title, body, extra = "") =>
    `<section class="card">${head(title, extra)}${body}</section>`;
  const sourceCell = (label, link) => `${esc(label)}<small class="cellSub">${esc(link)}</small>`;
  const records = (rows) =>
    table(
      ["任务 / 记录", "源频道", "目标频道", "发送路径", "结果", ""],
      rows.map(
        (r) =>
          `<tr><td>${r.job_id ? "#" + esc(r.job_id) + " / " : ""}${esc(r.id)}<small class="cellSub">${esc({ web: "网页", bot: "Bot", monitor: "自动监听" }[r.origin] || "")}</small></td><td>${sourceCell(r.source_label, r.from)}</td><td>${esc(r.target_label)}</td><td>${esc(r.route || "旧记录")}</td><td>${tag(r.success ? "done" : r.unconfirmed ? "review" : "failed", r.success ? "已完成" : r.unconfirmed ? "待核对" : "失败")}</td><td>${btn("detail", "详情", "", r.id)}</td></tr>`,
      ),
      "暂无转发记录。",
    );
  let body = "";
  if (page === "home") {
    body = metrics(tasks) + renderQueue(tasks, "compact");
    if (s.admission?.pending || s.admission?.warning || s.admission?.health.failed) {
      body = card("监听与存储", renderAdmission(s.admission, true),
        btn("settings", "查看详情")) + body;
    }
  } else if (page === "jobs") {
    body = renderQueue(tasks);
  } else if (page === "history") {
    const today = s.today_forwarded == null ? "—" : esc(s.today_forwarded.toLocaleString());
    body = card("最近 100 条转发记录",
      `<p class="hint"><strong>今日已送达 ${today} 条目标消息</strong> · 按本地日期统计全部保留记录中的已确认消息</p>` + records(history),
      btn("clearForwardHistory", "清空转发记录…"));
  } else if (page === "mappings") {
    let content = mappingError ? `<p role="alert">${esc(mappingError)}</p>` : "";
    if (mappings) {
      const post = (channel, id, url) => {
        const label = `消息 #${esc(id)}`;
        const link = url
          ? `<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${label}</a>`
          : label;
        return `${link}<small class="cellSub">${esc(channel)}</small>`;
      };
      const rows = mappings.rows.map((row) => {
        const source = post(row.source_label, row.source_message, row.source_url);
        const target = post(row.target_label, row.target_message, row.target_url);
        const confirmed = row.confirmed_at ? new Date(row.confirmed_at * 1000).toLocaleString() : "—";
        const status = esc(confirmed);
        return `<tr><td>${source}</td><td>${target}</td><td>${status}</td></tr>`;
      });
      const { page: current, pages: totalPages, total } = mappings;
      const previous = current > 1 ? btn("mappingPage", "上一页", "", current - 1) : "";
      const next = current < totalPages ? btn("mappingPage", "下一页", "", current + 1) : "";
      content += table(["源帖", "目标帖", "确认时间"], rows, "暂无源帖映射。");
      content += `<div class="actions">${previous}<span>第 ${current}/${totalPages} 页 · 共 ${total} 条</span>${next}</div>`;
    } else if (!mappingError) {
      content = '<p class="hint" role="status">正在读取源帖映射…</p>';
    }
    const clear = mappings?.confirmed_total && !mappingError ? btn("clearMappings", "清理已确认映射…") : "";
    if (mappings && !mappingError) {
      const days = mappings.retention_days;
      body += card("映射保留时间", pair("当前设置", days ? `保留 ${days} 天` : "永久保留"),
        btn("mappingRetention", "设置映射保留天数"));
    }
    body += card("源帖与目标帖", content, btn("mappingPage", "刷新", "", mappings?.page || 1) + clear);
  } else if (page === "staged") {
    body = stagedView === "history" ? renderDownloadHistory() : renderStaged();
  } else if (page === "pairs") {
    const { strict, rows, missing } = s.pairing;
    const status = strict ? "严格一对一已启用" : "准备切换 · 自动复制仍使用默认目标频道";
    const waiting = !strict && missing.length
      ? `<p class="hint">尚未启用配对的现有监听源：${missing.map((id) => esc(channelLabel(id))).join("、")}</p>` : "";
    let modeAction = "";
    if (strict) modeAction = btn("deactivatePairs", "关闭严格一对一…");
    else if (!missing.length && rows.some((row) => row.enabled)) modeAction = btn("activatePairs", "启用严格一对一");
    body += card(status, waiting + table(["源频道", "目标频道", "状态", "操作"], rows.map((row) =>
      `<tr><td>${esc(channelLabel(row.source))}</td><td>${esc(channelLabel(row.target))}</td><td>${row.enabled ? "启用" : "暂停"}</td><td><div class="actions">${btn("editPair", "更改目标", "", row.source)}${btn("togglePair", row.enabled ? "暂停" : "恢复", "", row.source)}${btn("deletePair", "删除", "", row.source)}</div></td></tr>`
    ), "尚未配置频道配对。"), `<div class="actions">${btn("addPair", "新增配对")}${modeAction}</div>`);
  } else {
    if (s.admission) body += card("监听与存储", renderAdmission(s.admission));
    const intervals = Object.entries(config.sync_intervals).map(([target, seconds]) =>
      `<tr><td>${esc(channelLabel(target))}</td><td>${secondsLabel(seconds)}</td><td>${btn("syncInterval", "设置间隔", "", target)}</td></tr>`
    );
    const nextListener = s.listener_engine === "kurigram" ? "TDL" : "Kurigram";
    const autoMedia = s.clone_media_mode !== "upload";
    body += card("自动同步",
      (s.listener_engine ? `<div class="pair channel"><span>监听状态</span><div class="actions"><span>${esc(s.listener_status)}</span>${btn("switchListener", `切换到 ${nextListener} 监听`)}</div></div>` +
        pair("发布与编辑", "TDL Clone") +
        `<div class="pair channel"><span>媒体发送</span><div class="actions"><span>${autoMedia ? "自动选择" : "强制重新上传"}</span>${btn("switchMedia", autoMedia ? "切换到强制重新上传" : "切换到自动选择")}</div></div>` +
        '<p class="hint">同一目标频道按原帖顺序发布，队首异常时暂停后续新帖。</p>' : "") +
      `<h3>频道发送间隔</h3><p class="hint">${syncSendHint}</p>` +
      table(["目标频道", "发送间隔", "操作"], intervals, "还没有设置目标频道。配置默认目标或频道配对后，就可以在这里设置发送间隔。") +
      `<h3>编辑等待时间</h3><div class="pair channel"><span>所有频道</span><div class="actions"><span>${secondsLabel(config.edit_window)}</span>${btn("editWindow", "设置编辑等待时间")}</div></div>` +
      `<p class="hint">${syncEditHint}</p><p class="hint">保存后立即生效，Bot 和 WebUI 共用设置。Telegram 要求等得更久时，以 Telegram 的等待时间为准。</p>`
    );
    body += card(
      "默认目标频道",
      pair("当前目标", channelLabel(config.target)),
      `<div class="actions">${config.target ? btn("rename", "编辑备注", "", config.target) : ""}${btn("target", "更改目标")}</div>`,
    );
    if (!s.pairing?.strict) body += card(
      "监听源",
      s.sources.length
        ? s.sources
            .map(
              (id) =>
                `<div class="pair channel"><span>${esc(channelLabel(id))}</span><div class="actions">${btn("rename", "编辑备注", "", id)}${btn("removeSource", "移除", "", id)}</div></div>`,
            )
            .join("")
        : '<p class="hint">尚未配置监听源。</p>',
      btn("addSource", "添加来源"),
    );
    body += accountCards();
  }
  const title = page === "mappings" ? "自动复制的源帖映射" : pages[page];
  const description = page === "mappings"
    ? "可在 Telegram Bot 中用原帖链接手动同步。"
    : page === "pairs" ? "自动复制按配对发送。手动和批量转发使用默认目标。"
    : page === "staged" ? "预览由 Bot 下载暂存的图片和视频。" : "";
  const updated = updatedAt ? new Date(updatedAt).toLocaleTimeString("zh-CN", { hour12: false }) : "—";
  const subtitle = description || "更新于 " + updated;
  const controls =
    page === "staged"
      ? ""
      : `<div class="actions">
       <button class="iconbtn" data-act="queueRefresh" aria-label="刷新状态">${ico("RefreshCw", 17)}</button>
       ${btn("new", ico("Plus", 17) + "新建转发", "primary")}</div>`;
  const tabsLeft = $("#page .tabs")?.scrollLeft || 0;
  const focused = document.activeElement?.closest("#page button[data-act]");
  $("#page").innerHTML =
    `<div class="spread pagehead"><div class="left"><h1>${title}</h1><span class="sub">${subtitle}</span></div>${controls}</div>
       <div class="stack">${body}</div>`;
  if ($("#page .tabs")) $("#page .tabs").scrollLeft = tabsLeft;
  if (focused) {
    const buttons = document.querySelectorAll("#page button[data-act]");
    const replacement = Array.from(buttons).find((button) =>
      button.dataset.act === focused.dataset.act && button.dataset.id === focused.dataset.id
    );
    replacement?.focus({ preventScroll: true });
  }
  paintIcons();
  plotTrends();
  stopStagedThumbnails();
  if (page === "staged" && !mediaDialog.open) loadStagedThumbnails();
}
function renderAdmission({ health, last_ok, warning, persistence, pending, rows, damage = {} }, compact = false) {
  const space = health.free == null ? "" : " · 可用 " + stagedSize(health.free);
  const checked = health.at ? " · " + downloadTimestamp(health.at) : "";
  let html = pair("数据卷", health.status + space + checked);
  if (!compact || health.failed) {
    if (health.queue) html += pair("队列数据库", health.queue);
    if (health.mapping) html += pair("映射数据库", health.mapping);
    if (health.failed && last_ok) {
      html += pair("上次正常检测", downloadTimestamp(last_ok.at) + " · 可用 " + stagedSize(last_ok.free)
        + " · 队列" + last_ok.queue + " · 映射" + last_ok.mapping);
    }
    if (!warning && persistence) html += pair("告警记录", persistence);
  }
  if (warning) html += `<p role="alert">${esc(warning)}</p>`;
  if (pending) html += `<p role="alert">${esc(pending)} 项监听异常待核对，请检查监听进度和目标帖。</p>`;
  if (compact) return html;
  for (const [backup, count] of Object.entries(damage)) {
    html += pair("隔离备份", backup) + btn("ackDamage", `确认已核对 ${Number(count)} 项…`, "", backup);
  }
  if (rows.length === 20) html += '<p class="hint">显示最近 20 项，未恢复的异常优先。</p>';
  return html + table(["时间 / 类型", "源帖 → 目标频道", "异常原因", "核对结果"], rows.map((row) => {
    const mode = {monitor_edit: "编辑", monitor_copy: "复制", listener_cursor: "监听游标", queue_start: "启动"}[row.mode];
    const posts = row.ids.length ? "/" + row.ids.join(", ") : "";
    const route = row.mode === "queue_start" ? "持久化队列" : row.source + posts + " → " + row.target;
    const result = tag(row.confirmed ? "done" : "review", row.confirmed ? "已恢复" : "待核对");
    const links = row.destinations.length ? " · 目标帖 " + row.destinations.join(", ") : "";
    const detail = row.confirmed ? downloadTimestamp(row.confirmed) + links : "";
    return `<tr><td>${esc(downloadTimestamp(row.at))}<small class="cellSub">${mode}</small></td>
      <td>${esc(route)}</td><td>${esc(row.error)}</td>
      <td>${result}<small class="cellSub">${esc(row.status)} ${esc(detail)}</small></td></tr>`;
  }), Object.keys(damage).length ? "请核对上方隔离备份。" : "暂无监听入队异常。");
}

function stagedSize(size) {
  if (size < 1024) return `${size} B`;
  if (size < 1024 ** 2) return `${(size / 1024).toFixed(1)} KB`;
  return `${(size / 1024 ** 2).toFixed(1)} MB`;
}
const stagedUrl = (file) => "/api/staged-media/" + encodeURIComponent(file.id);
const stagedDownloadUrl = (file) => stagedUrl(file) + "?download=1";
const stagedImage = (file) => file.mime.startsWith("image/");
function setStagedLayout(layout) {
  if ((layout !== "list" && layout !== "grid") || layout === stagedLayout) return;
  stagedLayout = layout;
  const media = $("#page .staged-media");
  if (media) {
    stopStagedThumbnails();
    media.dataset.layout = layout;
    media.innerHTML = renderStagedItems(staged.items);
    if (!mediaDialog.open) loadStagedThumbnails();
  }
  for (const button of document.querySelectorAll('#page [data-act="stagedLayout"]'))
    button.setAttribute("aria-pressed", String(button.dataset.id === layout));
  try { localStorage.setItem("relay-staged-layout", layout); } catch {}
}

function renderStagedItems(files) {
  return files.map((file) => {
    const type = stagedImage(file) ? "图片" : "视频";
    let thumbnail = "";
    if (stagedLayout === "grid") {
      const preview = stagedImage(file)
        ? `<img src="${stagedUrl(file)}" loading="lazy" alt="">`
        : '<canvas class="video-thumbnail" aria-hidden="true" hidden></canvas><span class="video-mark" aria-hidden="true">▶</span>';
      thumbnail = `<span class="thumbnail" aria-hidden="true">${preview}</span>`;
    }
    return `<article class="media-card">
      <button type="button" class="media-open" data-act="previewMedia" data-id="${esc(file.id)}" aria-label="预览${type}：${esc(file.name)}">${thumbnail}<span class="media-name">${esc(file.name)}<small>${type} · ${stagedSize(file.size)}</small></span></button>
      <a class="btn media-download" href="${stagedDownloadUrl(file)}" download aria-label="下载 ${esc(file.name)}">下载</a>
    </article>`;
  }).join("");
}

function renderStaged() {
  let content = '<p class="hint" role="status">正在读取暂存文件…</p>';
  let layoutControls = "";
  if (stagedError) content = `<p class="err" role="alert">${esc(stagedError)}</p>`;
  else if (staged && !staged.configured) content = '<p class="hint">文件暂存区尚未配置。请为容器挂载 /downloads。</p>';
  else if (staged && !staged.items.length) content = '<p class="hint">暂无可预览文件。请先在 Bot 点「📥 下载暂存」。</p>';
  else if (staged) {
    const { page: current, pages: totalPages, total } = staged;
    const nav = totalPages > 1
      ? `<div class="actions pagination">${current > 1 ? btn("stagedPage", "上一页", "", current - 1) : ""}<span>第 ${current} / ${totalPages} 页</span>${current < totalPages ? btn("stagedPage", "下一页", "", current + 1) : ""}</div>`
      : "";
    const options = [["grid", "网格"], ["list", "列表"]];
    layoutControls = `<div class="media-layout" role="group" aria-label="文件排列方式">${options.map(([layout, label]) =>
      `<button type="button" class="btn" data-act="stagedLayout" data-id="${layout}" aria-pressed="${layout === stagedLayout}">${label}</button>`).join("")}</div>`;
    content = `<p class="hint">${total} 个文件</p><div class="staged-media" data-layout="${stagedLayout}">${renderStagedItems(staged.items)}</div>${nav}`;
  }
  const controls = `<div class="actions">${layoutControls}${btn("stagedPage", "刷新", "", staged?.page || 1)}${btn("stagedHistory", "下载记录")}</div>`;
  return `<section class="card staging-panel">${head("已下载文件", controls)}${content}</section>`;
}

function renderDownloadHistory() {
  const history = downloadHistory;
  let content = '<p class="hint" role="status">正在读取下载记录…</p>';
  if (downloadHistoryError) {
    content = `<p class="err" role="alert">${esc(downloadHistoryError)}</p>`;
  } else if (history && !history.configured) {
    content = '<p class="hint">文件暂存区尚未配置。</p>';
  } else if (history) {
    const { page: current, pages: totalPages, items } = history;
    const rows = items.map((item) =>
      `<tr><td>下载 #${esc(item.id)}<small class="cellSub">${esc(item.label)}</small></td><td>${esc(item.source || item.link || "—")}</td><td>${esc(downloadTimestamp(item.finished_at))}</td><td>${btn("downloadHistoryDetail", "详情", "", item.id)}</td></tr>`
    );
    content = table(["下载任务", "来源", "完成时间", "操作"], rows, "暂无已完成的下载。");
    if (totalPages > 1) {
      const previous = current > 1 ? btn("downloadHistoryPage", "上一页", "", current - 1) : "";
      const next = current < totalPages ? btn("downloadHistoryPage", "下一页", "", current + 1) : "";
      content += `<div class="actions pagination">${previous}<span>第 ${current} / ${totalPages} 页</span>${next}</div>`;
    }
  }
  const clear = history?.total && !downloadHistoryError ? btn("clearDownloadHistory", "清理全部记录…") : "";
  const controls = `<div class="actions">${clear}${btn("downloadHistoryPage", "刷新", "", history?.page || 1)}${btn("stagedFiles", "返回已下载文件")}</div>`;
  return `<section class="card staging-panel">${head("下载记录", controls)}${content}</section>`;
}

let stopStagedThumbnails = () => {};
function loadStagedThumbnails() {
  const thumbnails = [...document.querySelectorAll("#page canvas.video-thumbnail[hidden]:not([data-thumbnail-tried])")];
  if (!thumbnails.length) return;
  const controller = new AbortController();
  const pending = [];
  let active = false;
  async function queueThumbnails() {
    if (active) return;
    active = true;
    while (pending.length && !controller.signal.aborted) {
      const canvas = pending.shift();
      const id = canvas.closest(".media-open").dataset.id;
      await drawVideoThumbnail(canvas, stagedUrl({ id }), controller.signal);
      if (!controller.signal.aborted) canvas.dataset.thumbnailTried = "";
    }
    active = false;
  }
  let observer;
  if ("IntersectionObserver" in window) {
    observer = new IntersectionObserver((entries) => {
      for (const { target, isIntersecting } of entries) {
        if (!isIntersecting) continue;
        observer.unobserve(target);
        pending.push(target.querySelector(".video-thumbnail"));
      }
      queueThumbnails();
    });
    thumbnails.forEach((canvas) => observer.observe(canvas.closest(".thumbnail")));
  } else {
    pending.push(...thumbnails);
    queueThumbnails();
  }
  stopStagedThumbnails = () => {
    observer?.disconnect();
    controller.abort();
    stopStagedThumbnails = () => {};
  };
}

function drawVideoThumbnail(canvas, url, signal) {
  return new Promise((resolve) => {
    const video = document.createElement("video");
    video.preload = "metadata";
    video.muted = true;
    video.playsInline = true;

    function finish() {
      clearTimeout(timeout);
      signal.removeEventListener("abort", finish);
      video.onloadedmetadata = video.onloadeddata = video.onseeked = video.onerror = null;
      video.removeAttribute("src");
      video.load();
      resolve();
    }
    function drawFrame() {
      if (video.seeking || video.readyState < 2 || !video.videoWidth || !video.videoHeight) return;
      try {
        const scale = Math.min(1, 320 / video.videoWidth, 180 / video.videoHeight);
        canvas.width = Math.max(1, Math.round(video.videoWidth * scale));
        canvas.height = Math.max(1, Math.round(video.videoHeight * scale));
        canvas.getContext("2d").drawImage(video, 0, 0, canvas.width, canvas.height);
        canvas.hidden = false;
      } catch {
        // Keep the play icon if the browser cannot provide a frame.
      }
      finish();
    }
    const timeout = setTimeout(finish, 10000);
    signal.addEventListener("abort", finish, { once: true });
    video.onerror = finish;
    video.onloadeddata = video.onseeked = drawFrame;
    video.onloadedmetadata = () => {
      if (Number.isFinite(video.duration) && video.duration > 0) {
        try { video.currentTime = Math.min(1, video.duration / 3); } catch { drawFrame(); }
      } else {
        drawFrame();
      }
    };
    video.src = url;
  });
}

async function loadStaged(number) {
  const epoch = authEpoch;
  const request = ++stagedRequest;
  stagedError = "";
  try {
    const response = await fetch(`/api/staged-files?page=${encodeURIComponent(number)}`, { cache: "no-store" });
    if (epoch !== authEpoch || request !== stagedRequest) return;
    if (response.status === 401) return loginScreen("会话已过期，请重新登录");
    if (!response.ok) throw Error();
    const result = await response.json();
    if (epoch !== authEpoch || request !== stagedRequest) return;
    staged = result;
    if (page === "staged" && result.items.some((file) => !stagedImage(file))) {
      // Warm only the player script. Media downloads wait until a card is visible or opened.
      loadArtPlayer().catch(() => {});
    }
  } catch {
    if (epoch !== authEpoch || request !== stagedRequest) return;
    stagedError = "文件暂存区暂不可用，请刷新重试。";
  }
  if (page === "staged" && stagedView === "files") draw();
}

async function loadDownloadHistory(number) {
  const epoch = authEpoch, request = ++downloadHistoryRequest;
  downloadHistoryError = "";
  try {
    const response = await fetch("/api/download-history?" + new URLSearchParams({ page: number }), { cache: "no-store" });
    if (epoch !== authEpoch || request !== downloadHistoryRequest) return;
    if (response.status === 401) return loginScreen("会话已过期，请重新登录");
    if (!response.ok) throw Error();
    const result = await response.json();
    if (epoch !== authEpoch || request !== downloadHistoryRequest) return;
    downloadHistory = result;
  } catch {
    if (epoch !== authEpoch || request !== downloadHistoryRequest) return;
    downloadHistoryError = "下载记录暂时无法读取，请刷新重试。";
  }
  if (page === "staged" && stagedView === "history") draw();
}

function confirmDownloadHistoryClear(id) {
  const history = downloadHistory;
  if (!id && !history?.total) return;
  const selection = id ? { id } : { snapshot: history.snapshot };
  const description = id ? `清理下载记录 #${esc(id)}？` : `清理你的 ${history.total} 条已完成下载记录？`;
  modal(id ? "清理下载记录" : "清理全部下载记录",
    `<p>${description}下载好的文件可在「文件暂存区」查看。</p>`, "确认清理", async () => {
      const { removed } = await act("clear-download-history", { ...selection, confirmed: true });
      await loadDownloadHistory(history?.page || 1);
      notify(removed ? `已清理 ${removed} 条下载记录。` : "所选记录已不在下载记录中。");
    }, "取消");
}
let artScript, mediaPlayer, mediaEpoch = 0;
const mediaDialog = $("#media-dialog");
const mediaBody = $("#media-body");
function loadArtPlayer() {
  if (window.Artplayer) return Promise.resolve(window.Artplayer);
  if (!artScript) artScript = new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = "/vendor/artplayer.js";
    function unavailable() {
      artScript = null;
      script.remove();
      reject(Error("播放器加载失败"));
    }
    script.onload = () => window.Artplayer ? resolve(window.Artplayer) : unavailable();
    script.onerror = unavailable;
    document.head.append(script);
  });
  return artScript;
}
function disposeMedia() {
  mediaEpoch++;
  mediaPlayer?.destroy();
  mediaPlayer = null;
  mediaBody.replaceChildren();
}
function mediaStatus(text) {
  const message = document.createElement("p");
  message.className = "media-status";
  message.setAttribute("role", "status");
  message.textContent = text;
  mediaBody.append(message);
}
async function showStagedFile(file) {
  stopStagedThumbnails();
  disposeMedia();
  const epoch = mediaEpoch;
  const image = stagedImage(file);
  $("#media-title").textContent = file.name;
  mediaDialog.classList.toggle("image-only", image);
  $("#media-header").hidden = image;
  if (image) {
    const dismiss = document.createElement("button");
    dismiss.type = "button";
    dismiss.className = "image-dismiss";
    dismiss.setAttribute("aria-label", "关闭图片预览");
    dismiss.onclick = () => mediaDialog.close();
    const picture = new Image();
    picture.alt = file.name;
    picture.onerror = () => {
      if (epoch !== mediaEpoch) return;
      dismiss.classList.add("media-status");
      dismiss.textContent = "图片暂不可用，点击关闭。";
    };
    picture.src = stagedUrl(file);
    dismiss.append(picture);
    mediaBody.append(dismiss);
    if (!mediaDialog.open) mediaDialog.showModal();
    dismiss.focus();
    return;
  }
  $("#media-download").href = stagedDownloadUrl(file);
  $("#media-download").setAttribute("aria-label", `下载 ${file.name}`);
  $("#media-detail").textContent = `视频 · ${stagedSize(file.size)}`;
  if (!mediaDialog.open) mediaDialog.showModal();
  mediaStatus("正在加载播放器…");
  try {
    const ArtPlayer = await loadArtPlayer();
    if (epoch !== mediaEpoch || !mediaDialog.open) return;
    const box = document.createElement("div");
    box.className = "player-box";
    mediaBody.replaceChildren(box);
    mediaPlayer = new ArtPlayer({
      container: box, url: stagedUrl(file), lang: "zh-cn", theme: "#5284fd",
      setting: true, playbackRate: true, fullscreen: true,
      moreVideoAttr: { playsInline: true, preload: "auto" },
    });
    mediaPlayer.on("video:error", () => {
      if (epoch === mediaEpoch && !mediaBody.querySelector(".media-status"))
        mediaStatus("当前浏览器无法播放此视频，或文件已从暂存区清理。");
    });
  } catch {
    if (epoch !== mediaEpoch) return;
    mediaBody.replaceChildren();
    mediaStatus("播放器加载失败，请关闭预览后重试。");
  }
}
$("#media-close").onclick = () => mediaDialog.close();
mediaDialog.addEventListener("close", () => {
  if (mediaDialog.open) return;
  disposeMedia();
  if (signedIn && page === "staged") loadStagedThumbnails();
});
async function loadMappings(number) {
  const epoch = authEpoch;
  const request = ++mappingRequest;
  mappingError = "";
  try {
    const response = await fetch(`/api/mappings?page=${encodeURIComponent(number)}`, { cache: "no-store" });
    if (epoch !== authEpoch || request !== mappingRequest) return;
    if (response.status === 401) return loginScreen("会话已过期，请重新登录");
    if (!response.ok) throw Error();
    const result = await response.json();
    if (epoch !== authEpoch || request !== mappingRequest) return;
    mappings = result;
  } catch {
    if (epoch !== authEpoch || request !== mappingRequest) return;
    mappingError = "源帖映射暂不可用，请刷新重试。";
  }
  if (page === "mappings") draw();
}
async function refresh(force = false) {
  if (!signedIn || (fetching && !force)) return;
  const epoch = authEpoch, request = ++stateRequest;
  const query = new URLSearchParams({ queue_filter: queueFilter, queue_page: queuePage });
  query.set("queue_status", queueStatus);
  query.set("compact", "1");
  if (queueRoute) query.set("queue_route", queueRoute);
  if (page === "home") query.set("queue_size", "6");
  if (page === "home" || page === "history") {
    query.set("day_start", String(new Date().setHours(0,0,0,0)/1000));
  }
  fetching = true;
  try {
    const res = await fetch("/api/state?" + query, { cache: "no-store" });
    if (epoch !== authEpoch || request !== stateRequest) return;
    if (res.status === 401) return loginScreen("会话已过期，请重新登录");
    if (res.status === 503) {
      $("#engine").textContent = "队列暂不可用，正在重试";
      const diagnostics = await fetch("/api/storage", { cache: "no-store" });
      if (epoch !== authEpoch || request !== stateRequest) return;
      if (diagnostics.status === 401) return loginScreen("会话已过期，请重新登录");
      if (!diagnostics.ok) throw Error();
      const admission = await diagnostics.json();
      if (epoch !== authEpoch || request !== stateRequest) return;
      s = null;
      $("#page").innerHTML = `<section class="card">${head("监听与存储")}
        <p role="alert">队列暂不可用，恢复后将自动刷新。</p>${renderAdmission(admission)}</section>`;
      return;
    }
    if (!res.ok) throw Error();
    const next = await res.json();
    if (epoch !== authEpoch || request !== stateRequest) return;
    updatedAt = Date.now();
    if (next.today_forwarded != null) {
      samples.push({ today: next.today_forwarded, ...next.tasks.counts });
      if (samples.length > 20) samples.shift();
    }
    s = next;
    queuePage = next.tasks.page;
    if (page === "staged" && $("#page .staging-panel")) {
      drawSidebar();
      paintIcons();
    } else draw();
    if (liveDetail) queueDetail(liveDetail.key, false, true);
  } catch {
    if (epoch === authEpoch && request === stateRequest) $("#engine").textContent = "连接中断，正在重试";
  } finally {
    if (request === stateRequest) fetching = false;
  }
}
function newTask() {
  const target = s.config.target;
  if (!target) return handlers.target();
  const key = Array.from(crypto.getRandomValues(new Uint8Array(16)), (n) =>
    n.toString(16).padStart(2, "0"),
  ).join("");
  modal(
    "新建转发",
    `<div class="note">目标频道：${esc(channelLabel(target))} · 相册整组发送，?single 仅发选中成员。</div><label>任务类型<select name="kind" id="kind"><option value="link">链接或相册</option><option value="range">历史范围</option></select></label>${field("源帖链接", "src", "https://t.me/channel_name/123")}<small id="taskSourceLabel" hidden></small><label id="endRow" hidden>结束消息 ID<input name="end" inputmode="numeric"></label>`,
    "确认入队",
    async (p) => {
      const r = await act("submit", { ...p, target, key });
      notify("已入队 #" + r.id);
    },
  );
  $("#kind").onchange = (e) => {
    $("#endRow").hidden = e.target.value !== "range";
  };
  $('#fields input[name="src"]').oninput = (e) => {
    const match = e.target.value.trim().match(/^https?:\/\/t\.me\/(?:c\/([1-9]\d{0,11})|([a-z][a-z0-9_]{0,31}))\/[1-9]\d{0,9}\/?(?:\?single)?$/i);
    const preview = $("#taskSourceLabel");
    preview.hidden = !match;
    preview.textContent = match ? `源频道：${match[1] ? channelLabel(match[1]) : "@" + match[2]}` : "";
  };
}
function configureChannel(isTarget) {
  const previous = s.config.target;
  const title = isTarget ? "更改目标频道" : "添加监听源";
  const op = isTarget ? "target" : "add-source";
  const key = isTarget ? "target" : "source";
  const initial = isTarget && previous ? markedId(previous) : "";
  modal(
    title,
    field(
      "频道 ID、@用户名或链接",
      key,
      "https://t.me/c/1234567890/",
      initial,
    ) +
      `<small>支持公开频道、私有频道和原帖链接，不接受邀请链接。</small>`,
    "识别频道",
    async (p) => {
      const dialogGeneration = modalRevision;
      const preview = await act("preview-channel", { channel: p[key] });
      if (modalRevision !== dialogGeneration || !$("#dlg").open) return false;
      const id = preview.channel;
      const resolved = preview.title ? pair("频道名称", preview.title) : "";
      modal(
        title,
        resolved +
          pair("Telegram ID", markedId(id)) +
          pair("频道裸 ID", id) +
          '<p class="hint">已识别频道 ID，尚未验证监听或发帖权限。</p>' +
          nameField(
            preview.name || Array.from(preview.title).slice(0, 48).join(""),
          ),
        "确认保存",
        ({ name }) =>
          act(op, { [key]: id, name, ...(isTarget ? { previous } : {}) }),
      );
      return false;
    },
  );
}
function savePair(action, revision, fields = {}) {
  return act("channel-pair", { action, revision, confirmed: true, ...fields });
}
function editPair(id) {
  const { revision, rows } = s.pairing;
  const row = rows.find((item) => item.source === id);
  if (id && !row) return;
  const label = row ? "更改配对目标" : "新增频道配对";
  const source = row ? pair("源频道", channelLabel(row.source)) : field("源频道", "source", "频道 ID、@用户名或链接");
  modal(label, source + field("目标频道", "target", "频道 ID、@用户名或链接", row ? markedId(row.target) : ""),
    "识别频道", async (p) => {
      const dialogGeneration = modalRevision;
      const resolve = (channel) => act("preview-channel", { channel });
      const src = row ? { channel: row.source } : await resolve(p.source);
      const dst = await resolve(p.target);
      if (modalRevision !== dialogGeneration || !$("#dlg").open) return false;
      const display = (info) => info.title ? `${info.title}（${info.channel}）` : channelLabel(info.channel);
      modal(label, pair("源频道", display(src)) + pair("目标频道", display(dst)) +
        '<p class="hint">请核对频道。Bot 尚未验证读写权限。</p>', "确认保存",
        () => savePair(row ? "edit" : "add", revision, {
          source: src.channel, target: dst.channel, source_title: src.title || "", target_title: dst.title || "",
        }));
      return false;
    });
}
function confirmPair(id, action) {
  const { rows, revision } = s.pairing;
  const row = rows.find((item) => item.source === id);
  if (!row) return;
  const label = action === "delete" ? "删除" : row.enabled ? "暂停" : "恢复";
  modal(`${label}频道配对`, pair("源频道", channelLabel(row.source)) + pair("目标频道", channelLabel(row.target)),
    `确认${label}`, () => savePair(action, revision, { source: id }));
}
function editSyncPacing(target) {
  const title = target ? "设置频道发送间隔" : "设置编辑等待时间";
  const label = target ? "发送间隔" : "编辑等待时间";
  const value = target ? s.config.sync_intervals[target] : s.config.edit_window;
  const scope = target ? pair("目标频道", channelLabel(target)) : '<p class="hint">适用于所有频道</p>';
  const hint = target ? "填 0 表示这个频道不额外等待。" : "填 0 表示收到编辑后直接安排同步。";
  const channel = target ? s.channel_names?.[target] || target : "";
  const input = `<label>${label}（秒）<input type="number" name="seconds" min="0" max="3600" step="1" value="${esc(value)}" required aria-describedby="sync-pace-hint"></label>`;
  modal(title, scope + input + `<p class="hint" id="sync-pace-hint">${hint}</p>`, "保存", async ({ seconds }) => {
    await act("sync-pacing", { seconds: Number(seconds), previous: value, ...(target ? { target } : {}) });
    notify(target ? `${channel}的发送间隔已保存。` : "编辑等待时间已保存。");
  }, "取消");
  const seconds = $('#fields input[name="seconds"]');
  seconds.oninvalid = () => { $("#error").textContent = syncSecondsError; };
  seconds.oninput = () => { $("#error").textContent = ""; };
}
const handlers = {
  retryEdit: (id) => {
    modal(`重试编辑任务 #${id}`, "<p>重新读取原帖最新内容并更新已有目标帖。</p>", "确认重试编辑", async () => {
      const result = await act("retry-edit", { id, confirmed: true });
      notify(result.notice);
    }, "取消");
  },
  resolveCopy: (value) => {
    const [action, id] = value.split(":");
    const skip = action === "skip";
    const label = skip ? "跳过" : "重试";
    const message = skip ? "将永久跳过此帖或整组相册，后续帖子可以继续发布。频道消息会保留。"
      : "请核实目标频道未收到此帖。确认后将按原顺序重试。";
    modal(`${label}转发任务 #${id}`, `<p>${message}</p>`, "确认" + label, async () => {
      const result = await act("resolve-copy", { id, action, confirmed: true });
      notify(result.notice);
    });
  },
  search: searchTasks,
  filter: queueOptions,
  metric: (status) => {
    queueFilter = "all";
    queueRoute = "";
    return handlers.queueStatus(status);
  },
  queueStatus: (status) => {
    if (!Object.hasOwn(statuses, status)) return;
    queueStatus = status;
    queuePage = 1;
    return refresh(true);
  },
  queueFilter: (filter, route = "") => {
    if (!Object.hasOwn(queueFilters, filter)) return;
    queueFilter = filter;
    queueRoute = filter === "forward" ? route : "";
    queueStatus = "all";
    queuePage = 1;
    return refresh(true);
  },
  queuePage: (number) => { queuePage = Number(number); return refresh(true); },
  queueRefresh: () => refresh(true),
  queueDetail,
  queueCleanup,
  queueDownloadAll: (action) => {
    act("download-control", { action }).then(() => notify(action === "pause-all" ? "下载队列已暂停" : "下载队列已恢复"))
      .catch((error) => notify(error.message));
  },
  queueDownload: (key) => {
    const [action, id] = key.split(":");
    if (action === "discard") {
      return modal("放弃下载任务 #" + id, "<p>将删除这个任务的临时文件和下载进度。确认后无法继续此任务。</p>",
        "确认放弃并清理", async () => {
          await act("download-control", { action, id, confirmed: true });
          notify("已放弃下载任务并清理临时文件。");
        });
    }
    if (action === "restart") {
      const finished = liveDetail?.state === "done";
      return modal(
        "重新下载 #" + id,
        finished ? "<p>将创建新的下载任务，已暂存的文件会保留。</p>" : "<p>将清除这个未完成任务的进度，从第 1 项开始下载。</p>",
        "确认重新下载", () => act("download-control", { action, id, confirmed: true }),
      );
    }
    const revision = modalRevision;
    const epoch = authEpoch;
    const origin = page;
    const request = ++queueDetailRequest;
    const ownsDrawer = () => request === queueDetailRequest && revision === modalRevision && epoch === authEpoch &&
      page === origin && $("#dlg").open;
    // An in-flight poll belongs to the state before this action.
    if (liveDetail) {
      liveDetail.busy = true;
      // A failed follow-up read must not leave stale controls actionable.
      liveDetail.content = null;
      for (const button of $("#fields").querySelectorAll('[data-act="queueDownload"]')) button.disabled = true;
    }
    return act("download-control", { action, id }).then(() => {
      if (!ownsDrawer() || !liveDetail) return;
      liveDetail.busy = false;
      return queueDetail(liveDetail.key, false, true);
    }).catch((error) => {
      if (!ownsDrawer()) return;
      if (liveDetail) liveDetail.busy = false;
      $("#error").textContent = error.message;
    });
  },
  stagedLayout: setStagedLayout,
  stagedPage: loadStaged,
  stagedHistory: () => {
    stagedView = "history";
    draw();
    return loadDownloadHistory(1);
  },
  stagedFiles: () => {
    stagedView = "files";
    draw();
    return loadStaged(staged?.page || 1);
  },
  downloadHistoryPage: loadDownloadHistory,
  downloadHistoryDetail: (id) => queueDetail("download:" + id, true),
  clearDownloadRecord: confirmDownloadHistoryClear,
  clearDownloadHistory: () => confirmDownloadHistoryClear(),
  clearForwardHistory: () =>
    modal("清空转发记录",
      "<p>清空所有管理员共用的转发记录？清理范围是全部本地转发记录，包括这页没有显示的记录。</p>",
      "确认清空", async () => {
        await act("clear-forward-history", { confirmed: true });
        notify("已清空转发记录。");
      }, "取消"),
  previewMedia: (id) => {
    const files = staged?.items || [];
    const file = files.find((item) => item.id === id);
    if (!file) return;
    showStagedFile(file);
  },
  addPair: () => editPair(),
  editPair,
  switchMedia: () => {
    const previous = s.clone_media_mode;
    const mode = previous === "upload" ? "auto" : "upload";
    const detail = mode === "auto" ? "优先复用 Telegram 媒体引用，引用不可用时尝试重新上传。" :
      "下载媒体到服务器再上传，会使用额外的流量和临时磁盘空间。";
    modal(mode === "auto" ? "切换到自动选择" : "切换到强制重新上传",
      `<p>${detail}从下一次 TDL Clone 开始生效，仅修改文案时保留原媒体。</p>`, "确认切换", async () => {
        await act("clone-media", { mode, previous, confirmed: true });
        notify("已更新媒体发送方式。");
      });
  },
  switchListener: () => {
    const previous = s.listener_engine;
    const engine = previous === "kurigram" ? "tdl" : "kurigram";
    const name = engine === "tdl" ? "TDL" : "Kurigram";
    modal(`切换到 ${name} 监听`, "<p>新帖、编辑和断线补拉将由该账号监听，请确认它能读取所有源频道。已入队任务保留，发布与编辑仍由 TDL Clone 执行。</p>",
      "确认切换", async () => {
        await act("listener-engine", { engine, previous, confirmed: true });
        notify("已切换监听引擎。");
      });
  },
  syncInterval: (id) => editSyncPacing(id),
  editWindow: () => editSyncPacing(),
  togglePair: (id) => confirmPair(id, "toggle"),
  deletePair: (id) => confirmPair(id, "delete"),
  activatePairs: () => {
    const { revision } = s.pairing;
    modal("启用严格一对一", "<p>切换后自动复制按频道配对发送。手动和批量转发继续使用默认目标，已入队任务保留原目标。</p>",
      "确认启用", () => savePair("activate", revision));
  },
  deactivatePairs: () => {
    const { pairing: { revision }, sources, config: { target } } = s;
    const labels = sources.map(channelLabel).join("、") || "未设置";
    const idle = !target || !sources.some((id) => markedId(id) !== markedId(target));
    modal("关闭严格一对一",
      "<p>确认后恢复默认目标频道。已保存的配对、源帖映射和已入队任务会保留。</p>" +
      pair("旧版监听源", labels) + pair("默认目标频道", channelLabel(target)) +
      (idle ? '<p class="hint">当前配置下，关闭后不会自动转发。</p>' : ""),
      "确认关闭", () => savePair("deactivate", revision));
  },
  mappingPage: (id) => loadMappings(id),
  mappingRetention: () => {
    if (!mappings || mappingError) return;
    const previous = mappings.retention_days, currentPage = mappings.page;
    modal(
      "设置映射保留天数",
      `<label>保留天数<input id="mappingRetentionDays" name="days" type="number" min="0" max="36500" step="1" required value="${esc(previous)}"></label>` +
      "<p>从 Bot 确认目标帖已发出时开始算。填 0 可以永久保留。</p>" +
      "<p>缩短保留时间后，已经超过新期限的记录会在接下来的检查中清理。帖子会保留，Bot 将无法再通过这些记录找到目标帖来同步编辑。</p>",
      "确认保存",
      async ({ days }) => {
        await act("mapping-retention", { days: Number(days), previous, confirmed: true });
        await loadMappings(currentPage);
        notify("已保存。Bot 和 WebUI 都会使用这个设置。");
      },
      "取消",
    );
    const input = $("#mappingRetentionDays");
    input.oninvalid = () => input.setCustomValidity("请输入 0 到 36500 之间的整数。");
    input.oninput = () => input.setCustomValidity("");
  },
  ackDamage: (backup) =>
    modal(
      "确认已核对隔离备份",
      `<p>请先核对数据卷中的备份文件及相关目标帖。</p><p class="cellSub">${esc(backup)}</p>
       <p>确认只会解除这份备份的隔离提示。其他告警和备份文件会保留，系统不会重发消息。</p>`,
      "已人工核对",
      async () => {
        await act("acknowledge-damage", { confirmed: true, backup });
        notify("已记录核对结果。");
      },
    ),
  clearMappings: () =>
    modal(
      "清理已确认的源帖映射",
      "<p>源帖和目标帖会保留。清理后，已有对应关系将无法用于自动编辑同步或手动同步。已复制的帖子不会因此重发。</p><p>手动清理也会删除未恢复编辑所需的映射，请先核对监听告警。</p>",
      "确认清理",
      async () => {
        const { removed } = await act("clear-mappings", { confirmed: true });
        await loadMappings(1);
        notify(`已清理 ${removed} 条源帖映射`);
      },
    ),
  new: () => newTask(),
  target: () => configureChannel(true),
  rename: (id) => {
    const previous = s.channel_names[id] || "";
    modal(
      "编辑频道备注",
      `<p>频道 ID：${esc(id)}</p>` +
        nameField(previous) +
        "<small>留空可清除备注。</small>",
      "保存",
      (p) => act("channel-name", { channel: id, name: p.name, previous }),
    );
  },
  addSource: () => configureChannel(false),
  removeSource: (id) =>
    modal(
      "移除监听源",
      `<p>停止监听 ${esc(channelLabel(id))}，不会删除已有帖子。</p>`,
      "移除",
      () => act("remove-source", { source: id }),
    ),
  detail: (id) => {
    const r = s.history.find((x) => String(x.id) === id);
    if (!r) return;
    const members = r.members || [];
    const links = members.map(([src, dst]) => {
      const confirmed = Number.isInteger(dst) && dst > 0 && dst < 2 ** 31;
      const url = confirmed && r.target_post_base
        ? `${r.target_post_base}/${dst}${r.album ? "?single" : ""}` : "";
      const result = url ? "查看目标消息 " + dst
        : confirmed ? "目标消息 " + dst : dst === 0 ? "待核对" : "未发送";
      return pair("源消息 " + src, result, url);
    });
    const legacy = !members.some(([, dst]) => dst > 0) && r.legacy_target_url
      ? pair("目标帖", "查看目标消息", r.legacy_target_url) : "";
    modal(
      "转发记录 " + id,
      pair("源频道", r.source_label) + pair("目标频道", r.target_label) +
        `<p>${esc(r.from)}</p><p>${esc(r.route || "")} ${esc(r.error || "")}</p>` +
        (r.album_groups || [])
          .map((ids) => pair("源相册分组", ids.join("、")))
          .join("") +
        legacy + links.join(""),
      null,
      null,
    );
  },
  tdlLogin: () => openLogin("tdl"),
  kurigramLogin: () => openLogin("kurigram"),
};
document.addEventListener("click", (e) => {
  if (!e.target.closest("#account")) $("#account").open = false;
  const b = e.target.closest("[data-act]");
  if (!b) return;
  const a = b.dataset.act;
  if (Object.hasOwn(pages, a)) {
    if ($("#dlg").open) $("#dlg").close();
    go(a);
    window.scrollTo(0,0);
  }
  else if (Object.hasOwn(handlers, a)) handlers[a](b.dataset.id);
});
let loginTicket = null,
  generation = 0;
async function authPost(op, p) {
  let r = await fetch("/api/login/" + op, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Relay-Request": "1",
      "X-CSRF-Token": csrf,
    },
    body: JSON.stringify(p),
  });
  let obj = await r.json();
  if (r.status === 401) {
    loginScreen("会话已过期，请重新登录。");
    throw Error("请重新登录");
  }
  if (!r.ok) throw Error(obj.error || "登录请求失败");
  return obj;
}
function openLogin(provider) {
  const userLogin = provider === "kurigram",
    replace = Boolean(s.accounts?.[provider]),
    title =
      (userLogin ? "Kurigram" : "TDL") + (replace ? " 重新扫码登录" : " 扫码登录");
  const steps =
    "<p>在已登录的 Telegram 手机上打开「设置 → 设备 → 连接桌面设备」，扫描本窗口的二维码并确认。</p>";
  let my;
  const applicationFields = userLogin
    ? `<details><summary>使用其他 Telegram 应用凭据（可选）</summary>
       <p class="hint">默认使用${replace ? "当前会话保存的凭据" : "容器配置的凭据"}。如需更换，请同时填写两项。</p>
       <label>API ID<input name="api_id" inputmode="numeric" pattern="[1-9][0-9]{0,9}" autocomplete="off"></label>
       <label>API Hash<input name="api_hash" type="password" pattern="[0-9A-Fa-f]{32}" autocomplete="off"></label></details>`
    : "";
  modal(
    title,
    (replace
      ? '<p class="note">新账号验证成功后才替换原会话，取消、超时或失败均保留原凭据。建议使用原 Telegram 账号重新授权，以保留频道权限和编辑能力。</p><p class="hint">如有任务正在执行，请先暂停队列并等待任务结束；保存时会等待当前任务完成。</p>'
      : "") +
      steps +
      applicationFields,
    replace ? "确认并生成二维码" : "生成二维码",
    async (p) => {
      const { flow } = await authPost("start", { provider, replace, ...p });
      if (my !== generation || !$("#dlg").open) {
        await authPost("cancel", { flow });
        return false;
      }
      loginTicket = flow;
      modal(title, "<p>正在连接 Telegram…</p>", null, null);
      pollLogin(my, flow, title);
      return false;
    },
  );
  my = ++generation;
}
async function pollLogin(my, flow, title) {
  let last = "";
  while (my === generation && $("#dlg").open) {
    try {
      const v = await authPost("poll", { flow });
      if (my !== generation || !$("#dlg").open) return;
      if (v.phase === "scan") {
        if (last !== "scan")
          modal(
            title,
            '<p>打开手机 Telegram → 设置 → 设备，扫码并确认。</p><canvas class="authqr" aria-label="Telegram 设备登录二维码"></canvas><small id="qrtime"></small>',
            null,
            null,
          );
        const c = $(".authqr"),
          n = v.qr.length;
        c.width = c.height = n * 6;
        const g = c.getContext("2d");
        g.fillStyle = "#fff";
        g.fillRect(0, 0, c.width, c.height);
        g.fillStyle = "#111";
        v.qr.forEach((row, y) =>
          [...row].forEach((b, x) => {
            if (b === "1") g.fillRect(x * 6, y * 6, 6, 6);
          }),
        );
        $("#qrtime").textContent = `会话剩余 ${v.remaining} 秒 · 请勿分享截图`;
      } else if (v.phase === "saving" && last !== "saving") {
        modal(
          title,
          "<p>验证成功，正在安全保存会话。若有任务正在执行，将等待其结束；请勿关闭窗口。</p>",
          null,
          null,
        );
      } else if (v.phase === "password" && last !== "password") {
        modal(
          title,
          '<label>Telegram 两步验证密码<input name="password" type="password" required maxlength="256" autocomplete="off"></label><small>仅用于本次验证，不会保存。</small>',
          "验证",
          async (p) => {
            await authPost("password", { flow, password: p.password });
            if (my !== generation || !$("#dlg").open) return false;
            modal(title, "<p>正在验证…</p>", null, null);
            return false;
          },
        );
      } else if (["done", "expired", "failed", "cancelled"].includes(v.phase)) {
        loginTicket = null;
        modal(
          title,
          `<p>${esc(v.error || { done: title.includes("Kurigram") ? "会话已保存。" : "已授权。可在自动同步设置中查看监听状态。", expired: "登录已超时，请重新开始。", cancelled: "登录已取消。" }[v.phase])}</p>`,
          null,
          null,
        );
        await refresh(true);
        return;
      }
      last = v.phase;
    } catch (e) {
      if (my === generation && $("#dlg").open) {
        modal(title, `<p>${esc(e.message)}。关闭后重试。</p>`, null, null);
      }
      return;
    }
    await new Promise((r) => setTimeout(r, 800));
  }
}
function retireLogin() {
  generation++;
  if (loginTicket) {
    authPost("cancel", { flow: loginTicket }).catch(() => {});
    loginTicket = null;
  }
}
$("#dlg").addEventListener("close", () => {
  if ($("#dlg").open) return;
  liveDetail = null;
  modalRevision++;
  retireLogin();
  $("#fields").replaceChildren();
  callback = null;
});
$("#form").onsubmit = async (e) => {
  e.preventDefault();
  if (!callback) return;
  const revision = modalRevision;
  const ownsDialog = () => revision === modalRevision && $("#dlg").open;
  $("#submit").disabled = true;
  try {
    const keepOpen = await callback(Object.fromEntries(new FormData(e.target)));
    if (keepOpen !== false && ownsDialog()) $("#dlg").close();
  } catch (err) {
    if (ownsDialog()) $("#error").textContent = err.message;
  } finally {
    if (ownsDialog()) $("#submit").disabled = false;
  }
};
$("#back").onclick = $("#close").onclick = () => $("#dlg").close();
function setNavigation(open) {
  document.body.classList.toggle("open", open);
  const visible = matchMedia("(max-width: 990px)").matches
    ? open
    : !document.body.classList.contains("collapsed");
  $("#menu").setAttribute("aria-expanded", String(visible));
}
function setTheme(dark) {
  document.documentElement.dataset.theme = dark ? "dark" : "light";
  $("#theme").setAttribute("aria-pressed", String(dark));
  $("#theme").setAttribute("aria-label", dark ? "浅色模式" : "深色模式");
  $("#theme").innerHTML = ico(dark ? "Sun" : "Moon");
  paintIcons();
  if (s) draw();
}
let savedTheme;
try {
  savedTheme = localStorage.getItem("relay-theme");
} catch {}
setTheme(savedTheme ? savedTheme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches);
$("#theme").onclick = () => {
  const dark = document.documentElement.dataset.theme !== "dark";
  setTheme(dark);
  try {
    localStorage.setItem("relay-theme", dark ? "dark" : "light");
  } catch {}
};
$("#menu").onclick = () => {
  if (matchMedia("(max-width: 990px)").matches) {
    setNavigation(!document.body.classList.contains("open"));
  } else {
    document.body.classList.toggle("collapsed");
    $("#menu").setAttribute("aria-expanded", String(!document.body.classList.contains("collapsed")));
  }
};
$("#shade").onclick = () => setNavigation(false);
document.addEventListener("keydown", (event) => {
  if (
    event.key === "/" &&
    signedIn &&
    s &&
    !$("#dlg").open &&
    !mediaDialog.open &&
    !event.target.closest("input,select,textarea")
  ) {
    event.preventDefault();
    searchTasks();
  }
  if (event.key === "Escape") $("#account").open = false;
  if (
    event.key === "Escape" &&
    document.body.classList.contains("open") &&
    !$("#dlg").open &&
    !mediaDialog.open
  ) {
    setNavigation(false);
    $("#menu").focus();
  }
});
let csrf = "",
  signedIn = false,
  authEpoch = 0;
function loginScreen(message = "") {
  signedIn = false;
  authEpoch++;
  csrf = "";
  s = null;
  queueFilter = queueStatus = "all";
  queueRoute = "";
  queuePage = 1;
  updatedAt = 0;
  samples.length = 0;
  $("#account").open = false;
  page = "home";
  mappings = null;
  mappingError = "";
  staged = null;
  stagedError = "";
  stagedView = "files";
  downloadHistory = null;
  downloadHistoryError = "";
  stopStagedThumbnails();
  setNavigation(false);
  if ($("#dlg").open) $("#dlg").close();
  if (mediaDialog.open) mediaDialog.close();
  $("#workspace").hidden = true;
  $("#gate").hidden = false;
  $("#page").replaceChildren();
  $("#nav").replaceChildren();
  renderedNav = "";
  $("#loginerr").textContent = message;
}
async function enter() {
  signedIn = true;
  authEpoch++;
  $("#gate").hidden = true;
  $("#workspace").hidden = false;
  go(location.hash.slice(1));
  await refresh(true);
}
async function boot() {
  try {
    if (location.hash.startsWith("#login=")) {
      const code = location.hash.slice("#login=".length);
      history.replaceState(null, "", location.pathname + location.search);
      const response = await fetch("/api/auth/bot-link", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Relay-Request": "1" },
        body: JSON.stringify({ code }),
      });
      if (response.status === 401) return loginScreen("登录链接已失效，请回 Bot 获取新链接。");
      if (!response.ok) throw Error();
      csrf = (await response.json()).csrf;
      return await enter();
    }
    const r = await fetch("/api/auth/session", { cache: "no-store" });
    if (!r.ok) throw Error();
    const v = await r.json();
    if (!v.authenticated) return loginScreen();
    csrf = v.csrf || "";
    await enter();
  } catch {
    loginScreen("无法连接服务器，请检查连接后重试。");
  }
}
$("#out").onclick = async () => {
  try {
    if (loginTicket) {
      await authPost("cancel", { flow: loginTicket }).catch(() => {});
      loginTicket = null;
    }
    const r = await fetch("/api/auth/logout", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Relay-Request": "1",
        "X-CSRF-Token": csrf,
      },
      body: "{}",
    });
    if (!r.ok && r.status !== 401) throw Error();
    loginScreen("已退出登录。");
  } catch {
    notify("退出失败，请重试。");
  }
};
boot();
setInterval(() => {
  if (signedIn && !document.hidden) refresh();
}, 2500);
