/* 前端渲染冒烟：用最小 DOM 桩执行 app.js，校验收尾相关文案与按钮状态。
   运行：node tests/render_smoke.js
*/
const fs = require("fs");
const path = require("path");
const vm = require("vm");

const src = fs.readFileSync(path.join(__dirname, "..", "app", "static", "app.js"), "utf8");

function makeEl(id) {
  const el = {
    id,
    textContent: "",
    className: "",
    disabled: false,
    classList: { add() {}, remove() {} },
    appendChild(child) { el.children.push(child); },
    addEventListener() {},
    children: [],
  };
  let html = "";
  Object.defineProperty(el, "innerHTML", {
    get() { return html; },
    set(v) { html = v; el.children = []; }, // 与浏览器一致：重设 innerHTML 清空子节点
  });
  return el;
}

const els = {};
const listeners = {};
const doc = {
  getElementById(id) {
    if (!els[id]) els[id] = makeEl(id);
    return els[id];
  },
  createElement(tag) { return makeEl(tag); },
};

let stateQueue = [];
const ctx = {
  document: doc,
  console,
  setTimeout: (fn) => 0,
  clearTimeout: () => {},
  setInterval: () => 0,
  fetch: async () => ({ ok: true, status: 200, json: async () => stateQueue.shift() }),
};
ctx.window = ctx;
vm.createContext(ctx);
vm.runInContext(src, ctx);

function setState(s) {
  stateQueue.push(s);
  return ctx.refresh();
}

let pass = 0, fail = 0;
function check(name, cond, detail = "") {
  if (cond) { pass++; console.log(`  [PASS] ${name}`); }
  else { fail++; console.log(`  [FAIL] ${name} ${detail}`); }
}

const base = {
  server_time: "2026-11-23T10:00:00.000000+00:00",
  window_seconds: 30,
  rollout_pct: 20,
  finished: false,
};

function round(overrides = {}) {
  return Object.assign({
    id: 7, seq: 3, rollout_pct: 20, new_n: 2, old_n: 8,
    status: "open", opened_at: "2026-11-23T09:59:30.000000+00:00",
    deadline_at: "2026-11-23T10:00:00.000000+00:00", closed_at: null,
    decision_note: "", seconds_left: 12, deadline_passed: false,
    all_received: false,
    progress: {
      new: { total: 2, received: 0, pending: 2, success: 0, fail: 0, late: 0, fail_rate: null },
      old: { total: 8, received: 0, pending: 8, success: 0, fail: 0, late: 0, fail_rate: null },
    },
    requests: Array.from({ length: 10 }, (_, i) => ({
      request_id: 100 + i, idx: i, label: `R3-${i + 1}`, version: i < 2 ? "new" : "old", receipt: null,
    })),
  }, overrides);
}

(async () => {
  const open = round();
  await setState({ ...base, current: open, latest: open, rounds: [open] });
  check("进行中显示剩余秒数与回填按钮",
    els["round-banner"].textContent.includes("剩余 12 秒") && els["req-tbody"].children.length === 10);
  check("进行中可确认/可置超时/不可再开轮",
    els["btn-confirm"].disabled === false && els["btn-expire"].disabled === false && els["btn-open"].disabled === true);

  const pastOpen = round({ deadline_passed: true, seconds_left: 0 });
  await setState({ ...base, current: pastOpen, latest: pastOpen, rounds: [pastOpen] });
  check("刚过截止(仍 open)提示等待自动超时", els["round-banner"].textContent.includes("已到截止时间"));
  check("刚过截止(仍 open)禁用确认", els["btn-confirm"].disabled === true);
  check("刚过截止(仍 open)回填按钮改为晚到补录",
    els["req-tbody"].children[0].innerHTML.includes("补录成功") &&
    els["req-tbody"].children[0].innerHTML.includes("晚到仅留档"));

  const expired = round({
    status: "expired", seconds_left: 0, deadline_passed: true,
    closed_at: "2026-11-23T10:00:31.000000+00:00",
    decision_note: "超过 30 秒未收齐回执，留在 20% 档，可重开采样",
  });
  expired.requests = expired.requests.map((q, i) => i === 0
    ? { ...q, receipt: { success: false, late: true, received_at: "2026-11-23T10:00:31.000000+00:00" } }
    : q);
  expired.progress.new.late = 1;
  await setState({ ...base, current: null, latest: expired, rounds: [expired] });
  check("无进行中轮次时展示最近一轮", els["current-panel"].className !== "hidden");
  check("最近轮次标题提示已关闭可补录", els["round-heading"].textContent.includes("最近轮次"));
  check("超时后提示可在原档重开", els["btn-open"].disabled === false);
  check("超时后不可确认/置超时", els["btn-confirm"].disabled === true && els["btn-expire"].disabled === true);
  check("晚到回执在统计中单列", els["new-stat"].innerHTML.includes("晚到回执 1 笔"));
  check("晚到回执在放量依据中说明不计入", els["basis"].innerHTML.includes("不计入有效进度"));
  check("历史表不再重复展示当前展示轮",
    els["history-tbody"].children.length === 0);

  const confirmed = round({
    id: 8, seq: 4,
    status: "confirmed", seconds_left: 0, deadline_passed: true,
    closed_at: "2026-11-23T09:59:40.000000+00:00",
    decision_note: "30s 内收齐 10 笔；满足条件，放量 20% -> 30%",
  });
  confirmed.progress.new.received = 2;
  confirmed.progress.old.received = 8;
  await setState({ ...base, rollout_pct: 30, current: null, latest: confirmed, rounds: [open, confirmed] });
  check("历史表展示除当前展示轮以外的轮次", els["history-tbody"].children.length === 1);
  check("当前展示轮（#4）不重复出现在历史表，旧轮 #3 保留",
    !els["history-tbody"].children[0].innerHTML.includes("#4") &&
    els["history-tbody"].children[0].innerHTML.includes("#3"));

  console.log(`\n结果：${pass} 通过 / ${fail} 失败`);
  process.exit(fail ? 1 : 0);
})().catch((e) => { console.error(e); process.exit(1); });
