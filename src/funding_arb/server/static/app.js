(() => {
  "use strict";

  const state = {
    env: "demo",
    simulated: true,
    authToken: localStorage.getItem("funding_arb_dashboard_token") || "",
    targetMode: "notional", // "notional" | "base"
    tasks: [],
    expandedTaskFills: new Set(),
    taskFillsCache: new Map(),
    ws: null,
    wsReconnectTimer: null,
  };

  function escapeHtml(raw) {
    return String(raw ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function showToast(message, type = "ok") {
    const container = document.getElementById("toast-container");
    const el = document.createElement("div");
    el.className = `toast ${type === "error" ? "toast-error" : "toast-ok"}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.remove();
    }, 4200);
  }

  function authHeaders() {
    const headers = { "Content-Type": "application/json" };
    if (state.authToken) {
      headers["X-Dashboard-Token"] = state.authToken;
    }
    return headers;
  }

  async function apiFetch(url, options = {}) {
    const opts = {
      ...options,
      headers: {
        ...authHeaders(),
        ...(options.headers || {}),
      },
    };
    const resp = await fetch(url, opts);
    if (resp.status === 401) {
      openAuthModal();
      throw new Error("未授权：请输入有效的 DASHBOARD_TOKEN");
    }
    const text = await resp.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = text;
      }
    }
    if (!resp.ok) {
      const detail =
        data && typeof data === "object" && data.detail ? data.detail : `HTTP ${resp.status}`;
      throw new Error(detail);
    }
    return data;
  }

  function openAuthModal() {
    document.getElementById("btn-auth-modal").classList.remove("hidden");
    document.getElementById("auth-modal").classList.remove("hidden");
  }

  function closeAuthModal() {
    document.getElementById("auth-modal").classList.add("hidden");
  }

  function updateEnvUi(env, simulated) {
    state.env = env;
    state.simulated = simulated;
    const badge = document.getElementById("env-badge");
    const banner = document.getElementById("live-warning-banner");
    if (simulated || env === "demo") {
      badge.className = "badge badge-demo";
      badge.textContent = "OKX DEMO (模拟盘)";
      banner.classList.add("hidden");
    } else {
      badge.className = "badge badge-live";
      badge.textContent = "OKX LIVE (实盘警示)";
      banner.classList.remove("hidden");
    }
  }

  function updateAccountHealthUi(health) {
    if (!health) return;
    document.getElementById("kpi-equity").textContent =
      health.total_equity_usd != null ? `${health.total_equity_usd} U` : "--";
    document.getElementById("kpi-avail").textContent =
      health.available_margin_usd != null ? `${health.available_margin_usd} U` : "--";
    document.getElementById("kpi-mgn-ratio").textContent =
      health.margin_ratio != null ? `${health.margin_ratio}x` : "--";
  }

  async function loadStatus() {
    try {
      const data = await apiFetch("/api/status");
      updateEnvUi(data.env, data.simulated);
      updateAccountHealthUi(data.account_health);
      document.getElementById("kpi-active-tasks").textContent = String(data.active_task_count);
      document.getElementById("risk-monitor-toggle").checked = Boolean(data.risk_monitor_enabled);
      if (data.auth_required) {
        document.getElementById("btn-auth-modal").classList.remove("hidden");
      }
    } catch (err) {
      showToast(err.message, "error");
    }
  }

  function formatCountdown(nextTsMs) {
    if (!nextTsMs) return "--";
    const diffSec = Math.max(0, Math.floor((Number(nextTsMs) - Date.now()) / 1000));
    const h = String(Math.floor(diffSec / 3600)).padStart(2, "0");
    const m = String(Math.floor((diffSec % 3600) / 60)).padStart(2, "0");
    const s = String(diffSec % 60).padStart(2, "0");
    return `${h}:${m}:${s}`;
  }

  function refreshCountdowns() {
    document.querySelectorAll("[data-next-funding-ts]").forEach((el) => {
      const ts = el.getAttribute("data-next-funding-ts");
      el.textContent = formatCountdown(ts);
    });
  }

  async function loadPortfolio(refresh = true) {
    const tbody = document.getElementById("portfolio-tbody");
    const warnEl = document.getElementById("portfolio-warning");
    try {
      const data = await apiFetch(`/api/portfolio?refresh=${refresh ? "true" : "false"}`);
      updateEnvUi(data.env, data.simulated);
      updateAccountHealthUi(data.account_health);
      document.getElementById("pf-total-notional").textContent = data.total_arb_notional_usdt;
      document.getElementById("pf-total-delta").textContent = data.total_net_delta_usdt;
      document.getElementById("pf-weighted-apr").textContent =
        data.weighted_net_apr_pct != null ? `${data.weighted_net_apr_pct}%` : "--";

      if (data.warning) {
        warnEl.textContent = data.warning;
        warnEl.classList.remove("hidden");
      } else {
        warnEl.classList.add("hidden");
      }

      if (!data.pairs || data.pairs.length === 0) {
        tbody.innerHTML = '<tr><td colspan="11" class="empty-cell">当前账户暂无配对套利持仓</td></tr>';
        return;
      }

      tbody.innerHTML = data.pairs
        .map((p) => {
          const dirTag =
            p.direction === "positive"
              ? '<span class="tag tag-pos">正套</span>'
              : '<span class="tag tag-neg">反套</span>';
          const deltaCls = p.delta_warning ? "text-warn" : "";
          const aprCls = p.is_rate_inverted ? "text-neg" : "text-pos";
          const invertedBadge = p.is_rate_inverted
            ? ' <span class="tag tag-danger">费率倒挂</span>'
            : "";
          const frStr =
            p.funding_rate_pct != null
              ? `${p.funding_rate_pct}% / ${p.predicted_rate_pct ?? "--"}%`
              : "--";
          const netAprStr = p.net_apr_pct != null ? `${p.net_apr_pct}%` : "--";
          return `
            <tr>
              <td>
                <strong>${escapeHtml(p.base_ccy)}</strong>
                <div class="kpi-label mono">${escapeHtml(p.spot_symbol)} / ${escapeHtml(p.perp_symbol)}</div>
              </td>
              <td>${dirTag}</td>
              <td class="num">${escapeHtml(p.spot_base)}</td>
              <td class="num">${escapeHtml(p.spot_liability_base)}</td>
              <td class="num">${escapeHtml(p.perp_base)}</td>
              <td class="num ${deltaCls}">
                ${escapeHtml(p.net_delta_base)} (${escapeHtml(p.net_delta_usdt)} U)
              </td>
              <td class="num">${escapeHtml(frStr)}</td>
              <td class="num" data-next-funding-ts="${escapeHtml(p.next_funding_ts_ms || "")}">
                ${formatCountdown(p.next_funding_ts_ms)}
              </td>
              <td class="num">${escapeHtml(p.borrow_apr_pct)}%</td>
              <td class="num ${aprCls}">${escapeHtml(netAprStr)}${invertedBadge}</td>
              <td>
                <button
                  type="button"
                  class="btn btn-warn btn-sm btn-prefill-close"
                  data-spot="${escapeHtml(p.spot_symbol)}"
                  data-perp="${escapeHtml(p.perp_symbol)}"
                  data-dir="${escapeHtml(p.direction)}"
                  data-qty="${escapeHtml(p.recommended_close_qty_base)}"
                >一键带入平仓</button>
              </td>
            </tr>
          `;
        })
        .join("");

      tbody.querySelectorAll(".btn-prefill-close").forEach((btn) => {
        btn.addEventListener("click", async () => {
          prefillTaskForm({
            spotSymbol: btn.dataset.spot,
            perpSymbol: btn.dataset.perp,
            direction: btn.dataset.dir,
            action: "close",
            targetBaseQty: btn.dataset.qty,
          });
          await previewCurrentForm();
          showToast(`已带入 ${btn.dataset.perp} 平仓数量 ${btn.dataset.qty}，请确认预览后启动`);
        });
      });
    } catch (err) {
      tbody.innerHTML = `<tr><td colspan="11" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
    }
  }

  async function runScanner() {
    const tbody = document.getElementById("scan-tbody");
    const direction = document.getElementById("scan-direction").value;
    const minVol = document.getElementById("scan-min-vol").value.trim();
    const holdingDays = document.getElementById("scan-holding-days").value.trim();
    const feeBps = document.getElementById("scan-fee-bps").value.trim();
    const top = document.getElementById("scan-top").value;

    tbody.innerHTML = '<tr><td colspan="10" class="empty-cell">正在扫描 OKX 全市场资金费率...</td></tr>';
    try {
      const params = new URLSearchParams({
        top: String(top),
        min_volume: minVol,
        direction,
        fee_bps: feeBps,
        holding_days: holdingDays,
      });
      const rows = await apiFetch(`/api/scan?${params.toString()}`);
      if (!rows || rows.length === 0) {
        tbody.innerHTML = '<tr><td colspan="10" class="empty-cell">未找到符合筛选条件的套利机会</td></tr>';
        return;
      }
      tbody.innerHTML = rows
        .map((r) => {
          const dirTag =
            r.direction === "positive"
              ? '<span class="tag tag-pos">正套</span>'
              : '<span class="tag tag-neg">反套</span>';
          const netCls = Number(r.net_apr_pct) >= 0 ? "text-pos" : "text-neg";
          const volM = (Number(r.volume_24h_usdt) / 1e6).toFixed(2);
          return `
            <tr
              data-spot="${escapeHtml(r.spot_symbol)}"
              data-perp="${escapeHtml(r.perp_symbol)}"
              data-dir="${escapeHtml(r.direction)}"
            >
              <td>${escapeHtml(r.rank)}</td>
              <td class="mono"><strong>${escapeHtml(r.perp_symbol)}</strong></td>
              <td>${dirTag}</td>
              <td class="num">${escapeHtml(r.funding_rate_pct)}%</td>
              <td class="num">${escapeHtml(r.interval_hours)}h</td>
              <td class="num">${escapeHtml(r.gross_funding_apr_pct)}%</td>
              <td class="num">${escapeHtml(r.borrow_cost_apr_pct)}%</td>
              <td class="num ${netCls}"><strong>${escapeHtml(r.net_apr_pct)}%</strong></td>
              <td class="num">${escapeHtml(r.breakeven_days ?? "--")}</td>
              <td class="num">${escapeHtml(volM)}</td>
            </tr>
          `;
        })
        .join("");

      tbody.querySelectorAll("tr[data-perp]").forEach((tr) => {
        tr.addEventListener("click", () => {
          prefillTaskForm({
            spotSymbol: tr.dataset.spot,
            perpSymbol: tr.dataset.perp,
            direction: tr.dataset.dir,
            action: "open",
          });
          showToast(`已填充 ${tr.dataset.perp} (${tr.dataset.dir === "positive" ? "正套" : "反套"})`);
        });
      });
    } catch (err) {
      tbody.innerHTML = `<tr><td colspan="10" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function setTargetMode(mode) {
    state.targetMode = mode;
    const btnNotional = document.getElementById("tab-target-notional");
    const btnBase = document.getElementById("tab-target-base");
    const wrapNotional = document.getElementById("target-notional-wrap");
    const wrapBase = document.getElementById("target-base-wrap");
    if (mode === "base") {
      btnBase.classList.add("active");
      btnNotional.classList.remove("active");
      wrapBase.classList.remove("hidden");
      wrapNotional.classList.add("hidden");
    } else {
      btnNotional.classList.add("active");
      btnBase.classList.remove("active");
      wrapNotional.classList.remove("hidden");
      wrapBase.classList.add("hidden");
    }
  }

  function prefillTaskForm({
    spotSymbol,
    perpSymbol,
    direction,
    action,
    makerLeg,
    targetBaseQty,
    targetNotionalUsdt,
    taskId,
    sourceOpenTaskId,
    singleSliceUsdt,
    hedgeThresholdUsdt,
    maxUnhedgedSec,
    adverseMoveBps,
    minBasisBps,
    takerMode,
    maxSlippageBps,
    hardMaxUsdt,
    leverage,
  }) {
    if (spotSymbol) document.getElementById("f-spot-symbol").value = spotSymbol;
    if (perpSymbol) document.getElementById("f-perp-symbol").value = perpSymbol;
    if (direction) document.getElementById("f-direction").value = direction;
    if (action) document.getElementById("f-action").value = action;
    if (makerLeg) document.getElementById("f-maker-leg").value = makerLeg;
    if (singleSliceUsdt != null) document.getElementById("f-single-slice").value = singleSliceUsdt;
    if (hedgeThresholdUsdt != null) {
      document.getElementById("f-hedge-threshold").value = hedgeThresholdUsdt;
    }
    if (maxUnhedgedSec != null) document.getElementById("f-max-unhedged-sec").value = maxUnhedgedSec;
    if (adverseMoveBps != null) document.getElementById("f-adverse-bps").value = adverseMoveBps;
    if (minBasisBps != null) document.getElementById("f-min-basis-bps").value = minBasisBps;
    if (takerMode) document.getElementById("f-taker-mode").value = takerMode;
    if (maxSlippageBps != null) document.getElementById("f-max-slippage").value = maxSlippageBps;
    if (hardMaxUsdt != null) document.getElementById("f-hard-max").value = hardMaxUsdt;
    if (leverage != null) document.getElementById("f-leverage").value = leverage;

    if (targetBaseQty) {
      setTargetMode("base");
      document.getElementById("f-target-base").value = targetBaseQty;
    } else if (targetNotionalUsdt) {
      setTargetMode("notional");
      document.getElementById("f-target-notional").value = targetNotionalUsdt;
    }
    document.getElementById("f-task-id").value = taskId || "";
    document.getElementById("task-form").dataset.sourceOpenTaskId = sourceOpenTaskId || "";
    document.getElementById("task-form").scrollIntoView({ behavior: "smooth", block: "nearest" });
  }

  function buildTaskPayloadFromForm() {
    const taskId = document.getElementById("f-task-id").value.trim();
    const payload = {
      env: state.env,
      spot_symbol: document.getElementById("f-spot-symbol").value.trim().toUpperCase(),
      perp_symbol: document.getElementById("f-perp-symbol").value.trim().toUpperCase(),
      direction: document.getElementById("f-direction").value,
      action: document.getElementById("f-action").value,
      maker_leg: document.getElementById("f-maker-leg").value,
      target_notional_usdt:
        state.targetMode === "notional"
          ? document.getElementById("f-target-notional").value.trim()
          : null,
      target_base_qty:
        state.targetMode === "base"
          ? document.getElementById("f-target-base").value.trim()
          : null,
      exchange: {
        leverage: Number(document.getElementById("f-leverage").value),
      },
      quoting: {
        single_slice_usdt: document.getElementById("f-single-slice").value.trim(),
        min_acceptable_basis_bps: document.getElementById("f-min-basis-bps").value.trim(),
      },
      hedging: {
        hedge_threshold_usdt: document.getElementById("f-hedge-threshold").value.trim(),
        max_unhedged_sec: Number(document.getElementById("f-max-unhedged-sec").value),
        adverse_move_bps: document.getElementById("f-adverse-bps").value.trim(),
        taker_order_type: document.getElementById("f-taker-mode").value,
        max_slippage_bps: document.getElementById("f-max-slippage").value.trim(),
      },
      risk: {
        hard_max_unhedged_usdt: document.getElementById("f-hard-max").value.trim(),
      },
    };
    if (taskId) {
      payload.task_id = taskId;
    }
    const source = document.getElementById("task-form").dataset.sourceOpenTaskId;
    if (payload.action === "close" && source) payload.source_open_task_id = source;
    return payload;
  }

  function renderPreview(preview) {
    const box = document.getElementById("preview-box");
    box.classList.remove("hidden");
    box.innerHTML = `
      <div>
        <strong>双腿执行蓝图预览</strong> ·
        <span class="mono">${escapeHtml(preview.task_id)}</span> ·
        <span class="tag ${preview.direction === "positive" ? "tag-pos" : "tag-neg"}">${escapeHtml(preview.direction.toUpperCase())} / ${escapeHtml(preview.action.toUpperCase())}</span> ·
        目标: <strong class="mono">${escapeHtml(preview.target_display)}</strong>
      </div>
      <div class="preview-grid">
        <div class="preview-leg">
          <div><strong>[MAKER 挂单腿]</strong> ${escapeHtml(preview.maker_leg.inst_type.toUpperCase())} · ${escapeHtml(preview.maker_leg.symbol)}</div>
          <div class="mono">Side=${escapeHtml(preview.maker_leg.side.toUpperCase())} | Order=${escapeHtml(preview.maker_leg.order_type)} | AutoBorrow=${escapeHtml(preview.maker_leg.auto_borrow_repay)} | ReduceOnly=${escapeHtml(preview.maker_leg.reduce_only)}</div>
        </div>
        <div class="preview-leg">
          <div><strong>[TAKER 对冲腿]</strong> ${escapeHtml(preview.taker_leg.inst_type.toUpperCase())} · ${escapeHtml(preview.taker_leg.symbol)}</div>
          <div class="mono">Side=${escapeHtml(preview.taker_leg.side.toUpperCase())} | Order=${escapeHtml(preview.taker_leg.order_type)} | AutoBorrow=${escapeHtml(preview.taker_leg.auto_borrow_repay)} | ReduceOnly=${escapeHtml(preview.taker_leg.reduce_only)}</div>
        </div>
      </div>
    `;
  }

  async function previewCurrentForm() {
    const payload = buildTaskPayloadFromForm();
    try {
      const preview = await apiFetch("/api/tasks/preview", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      renderPreview(preview);
      return preview;
    } catch (err) {
      showToast(`预览校验失败: ${err.message}`, "error");
      return null;
    }
  }

  function stateBadgeClass(st) {
    if (st === "RUNNING" || st === "HEDGING" || st === "TAIL_SWEEPING") return "tag-info";
    if (st === "COMPLETED") return "tag-pos";
    if (st === "PAUSED_BASIS" || st === "PAUSED_RISK") return "tag-warn";
    if (st === "HALTED" || st === "EMERGENCY_UNWIND") return "tag-danger";
    return "tag-info";
  }

  function renderTasks(tasks) {
    state.tasks = tasks || [];
    const activeCount = state.tasks.filter((t) => t.is_active).length;
    document.getElementById("kpi-active-tasks").textContent = String(activeCount);

    const container = document.getElementById("tasks-list");
    if (state.tasks.length === 0) {
      container.innerHTML = '<div class="empty-cell">暂无运行中或历史任务</div>';
      renderLiveFillsTape([]);
      return;
    }

    const allRecentFills = [];
    container.innerHTML = state.tasks
      .map((t) => {
        if (t.recent_fills) {
          allRecentFills.push(...t.recent_fills);
        }
        const feesText = Object.entries(t.total_fees_by_ccy || {})
          .map(([ccy, amt]) => `${amt} ${ccy}`)
          .join(", ") || "0";
        const isExpanded = state.expandedTaskFills.has(t.task_id);
        const cachedFills = state.taskFillsCache.get(t.task_id) || t.recent_fills || [];
        const drawerHtml = isExpanded
          ? `
            <div class="task-fills-drawer">
              <div class="table-wrap">
                <table class="data-table">
                  <thead>
                    <tr>
                      <th>Fill ID</th><th>角色</th><th>合约</th><th>方向</th>
                      <th class="num">成交价</th><th class="num">数量</th><th class="num">手续费</th><th>时间</th>
                    </tr>
                  </thead>
                  <tbody>
                    ${
                      cachedFills.length === 0
                        ? '<tr><td colspan="8" class="empty-cell">暂无成交流水</td></tr>'
                        : cachedFills
                            .map(
                              (f) => `
                            <tr>
                              <td class="mono">${escapeHtml(f.fill_id)}</td>
                              <td>${escapeHtml(f.leg_role.toUpperCase())}</td>
                              <td class="mono">${escapeHtml(f.symbol)}</td>
                              <td>${escapeHtml(f.side.toUpperCase())}</td>
                              <td class="num">${escapeHtml(f.fill_price)}</td>
                              <td class="num">${escapeHtml(f.fill_qty_base)}</td>
                              <td class="num">${escapeHtml(f.fee)} ${escapeHtml(f.fee_ccy)}</td>
                              <td class="mono">${new Date(f.ts_ms).toLocaleTimeString()}</td>
                            </tr>`
                            )
                            .join("")
                    }
                  </tbody>
                </table>
              </div>
            </div>
          `
          : "";

        return `
          <div class="task-card ${t.is_active ? "task-active" : ""}">
            <div class="task-card-top">
              <div class="task-title-group">
                <span class="task-id-label">${escapeHtml(t.task_id)}</span>
                <span class="tag ${stateBadgeClass(t.state)}">${escapeHtml(t.state)}</span>
                <span class="tag ${t.direction === "positive" ? "tag-pos" : "tag-neg"}">
                  ${escapeHtml(t.direction.toUpperCase())} · ${escapeHtml(t.action.toUpperCase())}
                </span>
                <span class="mono">${escapeHtml(t.spot_symbol)} ↔ ${escapeHtml(t.perp_symbol)}</span>
                <span class="kpi-label">目标: <strong class="mono">${escapeHtml(t.target_display)}</strong></span>
              </div>
              <div class="task-actions-group">
                <button type="button" class="btn btn-ghost btn-sm btn-toggle-fills" data-id="${escapeHtml(t.task_id)}">
                  ${isExpanded ? "收起明细" : `成交明细 (${escapeHtml(t.fill_count)})`}
                </button>
                ${
                  t.is_active
                    ? `<button type="button" class="btn btn-danger btn-sm btn-stop-task" data-id="${escapeHtml(t.task_id)}">优雅停止</button>`
                    : ""
                }
                ${
                  t.can_resume
                    ? `<button type="button" class="btn btn-primary btn-sm btn-resume-task" data-id="${escapeHtml(t.task_id)}">断点续跑</button>`
                    : ""
                }
                ${
                  t.can_create_close
                    ? `<button type="button" class="btn btn-warn btn-sm btn-close-draft" data-id="${escapeHtml(t.task_id)}">一键反手平仓</button>`
                    : ""
                }
              </div>
            </div>

            <div class="progress-row">
              <div class="progress-track">
                <div class="progress-fill" style="width: ${Math.min(100, Number(t.progress_pct || 0))}%"></div>
              </div>
              <span class="mono">${escapeHtml(t.progress_pct)}%</span>
            </div>

            <div class="task-metrics-grid">
              <div class="metric-cell exposure-highlight">
                <div class="metric-label">未对冲净敞口 (币 / U)</div>
                <div class="metric-val">${escapeHtml(t.unhedged_net_base)} (${escapeHtml(t.unhedged_net_usdt ?? "--")} U)</div>
              </div>
              <div class="metric-cell">
                <div class="metric-label">实时跨腿基差</div>
                <div class="metric-val">${t.current_basis_bps != null ? `${escapeHtml(t.current_basis_bps)} bps` : "--"}</div>
              </div>
              <div class="metric-cell">
                <div class="metric-label">当前 Maker 挂单价</div>
                <div class="metric-val">${escapeHtml(t.active_maker_order_price ?? "--")}</div>
              </div>
              <div class="metric-cell">
                <div class="metric-label">Maker 成交 / 均价</div>
                <div class="metric-val">${escapeHtml(t.gross_maker_filled_base)} @ ${escapeHtml(t.maker_avg_price ?? "--")}</div>
              </div>
              <div class="metric-cell">
                <div class="metric-label">Taker 成交 / 均价</div>
                <div class="metric-val">${escapeHtml(t.gross_taker_filled_base)} @ ${escapeHtml(t.taker_avg_price ?? "--")}</div>
              </div>
              <div class="metric-cell">
                <div class="metric-label">累计手续费</div>
                <div class="metric-val">${escapeHtml(feesText)}</div>
              </div>
            </div>
            ${t.last_error ? `<div class="inline-alert" style="margin-top:8px;margin-bottom:0">${escapeHtml(t.last_error)}</div>` : ""}
            ${drawerHtml}
          </div>
        `;
      })
      .join("");

    container.querySelectorAll(".btn-stop-task").forEach((btn) => {
      btn.addEventListener("click", async () => {
        try {
          await apiFetch(`/api/tasks/${encodeURIComponent(btn.dataset.id)}/stop`, {
            method: "POST",
            body: JSON.stringify({ reason: "manual_stop" }),
          });
          showToast(`已触发优雅停止: ${btn.dataset.id}`);
          await loadTasks();
        } catch (err) {
          showToast(err.message, "error");
        }
      });
    });

    container.querySelectorAll(".btn-resume-task").forEach((btn) => {
      btn.addEventListener("click", async () => {
        try {
          await apiFetch(`/api/tasks/${encodeURIComponent(btn.dataset.id)}/resume`, {
            method: "POST",
          });
          showToast(`已启动断点续跑: ${btn.dataset.id}`);
          await loadTasks();
        } catch (err) {
          showToast(err.message, "error");
        }
      });
    });

    container.querySelectorAll(".btn-close-draft").forEach((btn) => {
      btn.addEventListener("click", async () => {
        try {
          const resp = await apiFetch(
            `/api/tasks/${encodeURIComponent(btn.dataset.id)}/create-close`,
            { method: "POST" }
          );
          const d = resp.draft;
          prefillTaskForm({
            taskId: d.task_id,
            sourceOpenTaskId: d.source_open_task_id,
            spotSymbol: d.spot_symbol,
            perpSymbol: d.perp_symbol,
            direction: d.direction,
            action: d.action,
            makerLeg: d.maker_leg,
            targetBaseQty: d.target_base_qty,
            singleSliceUsdt: d.quoting?.single_slice_usdt,
            hedgeThresholdUsdt: d.hedging?.hedge_threshold_usdt,
            maxUnhedgedSec: d.hedging?.max_unhedged_sec,
            adverseMoveBps: d.hedging?.adverse_move_bps,
            minBasisBps: d.quoting?.min_acceptable_basis_bps,
            takerMode: d.hedging?.taker_order_type,
            maxSlippageBps: d.hedging?.max_slippage_bps,
            hardMaxUsdt: d.risk?.hard_max_unhedged_usdt,
            leverage: d.exchange?.leverage,
          });
          renderPreview(resp.preview);
          showToast(`已生成 ${btn.dataset.id} 平仓草稿 (${d.target_base_qty})，请确认后启动`);
        } catch (err) {
          showToast(err.message, "error");
        }
      });
    });

    container.querySelectorAll(".btn-toggle-fills").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const id = btn.dataset.id;
        if (state.expandedTaskFills.has(id)) {
          state.expandedTaskFills.delete(id);
          renderTasks(state.tasks);
          return;
        }
        state.expandedTaskFills.add(id);
        try {
          const fills = await apiFetch(`/api/tasks/${encodeURIComponent(id)}/fills`);
          state.taskFillsCache.set(id, fills);
        } catch (err) {
          showToast(err.message, "error");
        }
        renderTasks(state.tasks);
      });
    });

    renderLiveFillsTape(allRecentFills);
  }

  function renderLiveFillsTape(fills) {
    const tbody = document.getElementById("live-fills-tbody");
    const sorted = [...fills].sort((a, b) => b.ts_ms - a.ts_ms).slice(0, 30);
    if (sorted.length === 0) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty-cell">等待成交回报...</td></tr>';
      return;
    }
    tbody.innerHTML = sorted
      .map(
        (f) => `
          <tr>
            <td class="mono">${new Date(f.ts_ms).toLocaleTimeString()}</td>
            <td class="mono">${escapeHtml(f.task_id)}</td>
            <td><span class="tag ${f.leg_role === "maker" ? "tag-pos" : "tag-info"}">${escapeHtml(f.leg_role.toUpperCase())}</span></td>
            <td class="mono">${escapeHtml(f.symbol)}</td>
            <td>${escapeHtml(f.side.toUpperCase())}</td>
            <td class="num">${escapeHtml(f.fill_price)}</td>
            <td class="num">${escapeHtml(f.fill_qty_base)}</td>
            <td class="num">${escapeHtml(f.notional_usdt)}</td>
            <td class="num">${escapeHtml(f.fee)} ${escapeHtml(f.fee_ccy)}</td>
          </tr>
        `
      )
      .join("");
  }

  async function loadTasks() {
    try {
      const tasks = await apiFetch("/api/tasks");
      renderTasks(tasks);
    } catch (err) {
      showToast(err.message, "error");
    }
  }

  function setWsUi(statusClass, text) {
    const el = document.getElementById("ws-status");
    el.className = `ws-pill ${statusClass}`;
    document.getElementById("ws-status-text").textContent = text;
  }

  function connectDashboardWs() {
    if (state.wsReconnectTimer) {
      clearTimeout(state.wsReconnectTimer);
      state.wsReconnectTimer = null;
    }
    if (state.ws) {
      try {
        state.ws.close();
      } catch {
        // ignore
      }
    }
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const qs = state.authToken ? `?token=${encodeURIComponent(state.authToken)}` : "";
    const wsUrl = `${proto}//${window.location.host}/ws/dashboard${qs}`;
    setWsUi("ws-connecting", "连接中...");
    const ws = new WebSocket(wsUrl);
    state.ws = ws;

    ws.onopen = () => {
      setWsUi("ws-connected", "WS 实时已连接");
    };
    ws.onmessage = (evt) => {
      try {
        const msg = JSON.parse(evt.data);
        if (msg.type === "dashboard_snapshot") {
          updateEnvUi(msg.env, msg.simulated);
          renderTasks(msg.tasks || []);
        }
      } catch {
        // ignore malformed frame
      }
    };
    ws.onclose = (evt) => {
      if (evt.code === 4401) {
        setWsUi("ws-disconnected", "WS 未授权");
        openAuthModal();
        return;
      }
      setWsUi("ws-disconnected", "已断开，重连中");
      state.wsReconnectTimer = setTimeout(connectDashboardWs, 2500);
    };
    ws.onerror = () => {
      setWsUi("ws-disconnected", "连接异常");
    };
  }

  function bindEvents() {
    document.getElementById("tab-target-notional").addEventListener("click", () => {
      setTargetMode("notional");
    });
    document.getElementById("tab-target-base").addEventListener("click", () => {
      setTargetMode("base");
    });
    document.getElementById("btn-refresh-portfolio").addEventListener("click", () => {
      loadPortfolio(true);
    });
    document.getElementById("btn-refresh-tasks").addEventListener("click", loadTasks);
    document.getElementById("scan-form").addEventListener("submit", (e) => {
      e.preventDefault();
      runScanner();
    });
    document.getElementById("btn-preview-task").addEventListener("click", previewCurrentForm);
    document.getElementById("task-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const payload = buildTaskPayloadFromForm();
      if (!state.simulated) {
        const ok = window.confirm(
          `[实盘确认] 即将在 OKX LIVE 环境启动 ${payload.spot_symbol} / ${payload.perp_symbol} (${payload.direction} / ${payload.action}) 任务，确认执行？`
        );
        if (!ok) return;
      }
      try {
        const snap = await apiFetch("/api/tasks", {
          method: "POST",
          body: JSON.stringify(payload),
        });
        showToast(`后台任务已启动: ${snap.task_id}`);
        await loadTasks();
      } catch (err) {
        showToast(`启动失败: ${err.message}`, "error");
      }
    });

    document.getElementById("risk-monitor-toggle").addEventListener("change", async (e) => {
      try {
        await apiFetch("/api/portfolio/risk-monitor", {
          method: "POST",
          body: JSON.stringify({ enabled: e.target.checked }),
        });
        showToast(e.target.checked ? "已开启后台持仓风控告警" : "已关闭后台持仓风控告警");
      } catch (err) {
        e.target.checked = !e.target.checked;
        showToast(err.message, "error");
      }
    });

    document.getElementById("btn-auth-modal").addEventListener("click", openAuthModal);
    document.getElementById("btn-auth-submit").addEventListener("click", async () => {
      const tok = document.getElementById("auth-token-input").value.trim();
      state.authToken = tok;
      localStorage.setItem("funding_arb_dashboard_token", tok);
      closeAuthModal();
      await bootstrap();
    });
  }

  async function bootstrap() {
    await loadStatus();
    await Promise.all([loadPortfolio(true), loadTasks()]);
    connectDashboardWs();
  }

  document.addEventListener("DOMContentLoaded", () => {
    bindEvents();
    bootstrap();
    setInterval(refreshCountdowns, 1000);
    setInterval(() => loadStatus(), 15000);
  });
})();
