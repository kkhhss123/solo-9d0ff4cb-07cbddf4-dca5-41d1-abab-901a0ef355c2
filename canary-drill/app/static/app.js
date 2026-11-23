/* 灰度演练台前端：1 秒轮询 /api/state，逐笔回填成败。

收尾操作（确认放量 / 置超时）同一时间只允许一个在途：点击后立即锁住按钮并暂停轮询渲染，
收到服务端结论后再刷新，避免两个窗口互相覆盖提示。服务端仍以"先成功关闭的一方"为准。
*/
let state = null;
const inflight = { decision: false, open: false, receipts: 0 };

const $ = (id) => document.getElementById(id);
const busy = () => inflight.decision || inflight.open;

async function api(path, method = "GET", body) {
  const resp = await fetch(path, {
    method,
    headers: { "Content-Type": "application/json" },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok || data.ok === false) {
    const err = new Error(data.error || `HTTP ${resp.status}`);
    err.payload = data;
    err.status = resp.status;
    throw err;
  }
  return data;
}

function pctText(rate) {
  return rate === null ? "–" : `${(rate * 100).toFixed(0)}%`;
}

function statusText(s) {
  return {
    open: "进行中",
    confirmed: "已确认放量",
    rejected: "超标留在原档",
    expired: "超时留在原档",
  }[s] || s;
}

function renderStat(el, stat) {
  el.innerHTML = `
    <div class="stat-line">有效回收 <b>${stat.received}/${stat.total}</b>，待回 ${stat.pending}</div>
    <div class="stat-line">成功 ${stat.success}，失败 ${stat.fail}，失败率 <b>${pctText(stat.fail_rate)}</b></div>
    ${stat.late ? `<div class="late">晚到回执 ${stat.late} 笔（仅留档，不计入有效进度）</div>` : ""}
  `;
}

function receiptButtons(q, late) {
  // late=true 时按钮文案改为"补录"，提示该回执只会留档、不计入有效进度。
  const label = late ? "补录" : "回填";
  return `<button data-id="${q.request_id}" data-success="1" class="ok">${label}成功</button>
          <button data-id="${q.request_id}" data-success="0" class="fail">${label}失败</button>`;
}

function renderRound(round, isCurrent) {
  $("round-title").textContent =
    `#${round.seq}（发出档位 ${round.rollout_pct}%，新版 ${round.new_n} 笔 / 旧版 ${round.old_n} 笔）`;

  const banner = round.status === "open"
    ? (round.deadline_passed
        ? "已到截止时间，等待自动置超时；此刻起的回执按晚到留档"
        : `进行中，剩余 ${round.seconds_left} 秒（窗口 ${state.window_seconds} 秒）`)
    : `已结束：${statusText(round.status)}`;
  $("round-banner").className = `banner ${round.status}`;
  $("round-banner").textContent = banner;

  renderStat($("new-stat"), round.progress.new);
  renderStat($("old-stat"), round.progress.old);

  const taking = round.status === "open" && !round.deadline_passed;
  const tbody = $("req-tbody");
  tbody.innerHTML = "";
  round.requests.forEach((q) => {
    const tr = document.createElement("tr");
    let statusCell, actionCell;
    if (!q.receipt) {
      if (taking) {
        statusCell = `<span class="pending">待回执</span>`;
        actionCell = receiptButtons(q, false);
      } else if (round.status === "open") {
        statusCell = `<span class="pending">待回执（已过截止）</span>`;
        actionCell = receiptButtons(q, true) + ` <span class="muted">晚到仅留档</span>`;
      } else {
        statusCell = `<span class="pending">未回执</span>`;
        actionCell = receiptButtons(q, true) + ` <span class="muted">晚到仅留档</span>`;
      }
    } else {
      const kind = q.receipt.success ? "ok" : "fail";
      const tag = q.receipt.success ? "成功" : "失败";
      statusCell = `<span class="${kind}">${tag}${q.receipt.late ? "（晚到，仅留档）" : ""}</span>`;
      actionCell = `<span class="muted">首个回执已锁定</span>`;
    }
    tr.innerHTML = `<td>${q.idx + 1}</td><td>${q.label}</td><td>${q.version === "new" ? "新版" : "旧版"}</td><td>${statusCell}</td><td>${actionCell}</td>`;
    tbody.appendChild(tr);
  });

  const basis = $("basis");
  const n = round.progress.new, o = round.progress.old;
  const lateTotal = n.late + o.late;
  basis.innerHTML = `
    <li>窗口 ${state.window_seconds} 秒内有效回执：${n.received + o.received}/10（新版 ${n.received}/${n.total}，旧版 ${o.received}/${o.total}）${round.all_received ? "，<b>已收齐</b>" : "，未收齐"}</li>
    <li>新版失败率 ${pctText(n.fail_rate)}，旧版失败率 ${pctText(o.fail_rate)}；要求新版 ≤ 旧版</li>
    ${lateTotal ? `<li class="late">晚到回执 ${lateTotal} 笔：已留档，不计入有效进度与判定</li>` : ""}
    <li>满足条件确认后：${state.rollout_pct}% → ${Math.min(100, state.rollout_pct + 10)}%${Math.min(100, state.rollout_pct + 10) === 100 ? "（到 100% 停止）" : ""}</li>
    <li>超时或超标：留在 ${state.rollout_pct}% 原档，可重新开采样；轮次结论与档位由先成功关闭的一方决定</li>
    ${isCurrent ? "" : `<li>本轮回执以首个为准；轮次关闭后补录一律标为晚到</li>`}
    ${round.decision_note ? `<li><b>判定记录：</b>${round.decision_note}</li>` : ""}
  `;
}

function render() {
  if (!state) return;
  $("rollout-pct").textContent = `${state.rollout_pct}%${state.finished ? "（已到 100%，停止）" : ""}`;
  $("server-time").textContent = `服务器时间 ${state.server_time.replace("T", " ").replace("+00:00", " UTC")}`;

  const cur = state.current;
  const shown = cur || state.latest;
  $("btn-open").disabled = !!cur || state.finished || busy();
  $("btn-confirm").disabled = !cur || cur.deadline_passed || busy();
  $("btn-expire").disabled = !cur || busy();
  $("btn-confirm").textContent = inflight.decision
    ? "等待服务端结论…"
    : "确认放量（需窗口内收齐且新版失败率 ≤ 旧版）";

  const panel = $("current-panel");
  if (!shown) {
    panel.classList.add("hidden");
  } else {
    panel.classList.remove("hidden");
    $("round-heading").textContent = cur ? "当前轮次" : "最近轮次（已关闭，可补录晚到回执）";
    renderRound(shown, !!cur);
  }

  const hist = $("history-tbody");
  hist.innerHTML = "";
  state.rounds.forEach((r) => {
    if (shown && r.id === shown.id) return;
    const tr = document.createElement("tr");
    tr.innerHTML = `<td>#${r.seq}</td><td>${r.rollout_pct}%</td><td>${r.new_n} / ${r.old_n}</td>
      <td>${statusText(r.status)}</td><td>${r.decision_note || "–"}</td>`;
    hist.appendChild(tr);
  });
}

async function refresh() {
  if (inflight.decision || inflight.open) return; // 收尾在途时不覆盖页面提示与按钮状态
  try {
    state = await api("/api/state");
    render();
  } catch (e) {
    $("global-msg").className = "msg err";
    $("global-msg").textContent = e.message;
  }
}

function flash(msg, kind = "ok") {
  const el = $("global-msg");
  el.className = `msg ${kind}`;
  el.textContent = msg;
  clearTimeout(flash.timer);
  flash.timer = setTimeout(() => (el.textContent = ""), 5000);
}

function closedMessage(e) {
  const p = e.payload || {};
  if (p.closed) {
    return `轮次已关闭（${statusText(p.status)}），本轮结论与档位已由先成功关闭的一方确定，本次操作未生效`;
  }
  return e.message;
}

function errKind(e) {
  return e.status === 503 ? "warn" : "err";
}

$("btn-open").onclick = async () => {
  inflight.open = true;
  render();
  try { await api("/api/rounds/open", "POST"); flash("已开新一轮采样"); }
  catch (e) { flash(e.message, errKind(e)); }
  finally { inflight.open = false; }
  refresh();
};

$("btn-confirm").onclick = async () => {
  if (inflight.decision) return;
  const rid = state.current.id;
  inflight.decision = true;
  render();
  try {
    const d = await api(`/api/rounds/${rid}/confirm`, "POST");
    flash(`确认成功，新档 ${d.next_pct}%`);
  } catch (e) {
    flash(closedMessage(e), errKind(e));
  } finally {
    inflight.decision = false;
  }
  refresh();
};

$("btn-expire").onclick = async () => {
  if (inflight.decision) return;
  const rid = state.current.id;
  inflight.decision = true;
  render();
  try {
    await api(`/api/rounds/${rid}/expire`, "POST");
    flash("轮次已置超时，留在原档，可重开采样");
  } catch (e) {
    flash(closedMessage(e), errKind(e));
  } finally {
    inflight.decision = false;
  }
  refresh();
};

$("req-tbody").addEventListener("click", async (ev) => {
  const btn = ev.target.closest("button[data-id]");
  if (!btn) return;
  if (inflight.receipts > 0) return;
  inflight.receipts += 1;
  try {
    const d = await api(`/api/requests/${btn.dataset.id}/receipt`, "POST", {
      success: btn.dataset.success === "1",
    });
    if (d.late) flash("该回执晚到：已留档但不计入本轮有效进度", "warn");
  } catch (e) { flash(e.message, errKind(e)); }
  finally { inflight.receipts -= 1; }
  refresh();
});

refresh();
setInterval(refresh, 1000);
