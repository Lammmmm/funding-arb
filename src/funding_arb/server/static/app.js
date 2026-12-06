(() => {
  "use strict";

  const state = {
    venue: "okx",
    availableVenues: ["okx"],
    venueInitialized: false,
    venueSwitchSeq: 0,
    scanCacheByVenue: {},
    env: "demo",
    simulated: true,
    authToken: localStorage.getItem("funding_arb_dashboard_token") || "",
    targetMode: "notional", // "notional" | "base"
    tasks: [],
    expandedTaskFills: new Set(),
    taskFillsCache: new Map(),
    ws: null,
    wsReconnectTimer: null,
    premiumModal: {
      open: false,
      spotSymbol: "",
      perpSymbol: "",
      window: "7d",
    },
    detailModal: {
      open: false,
      spotSymbol: "",
      perpSymbol: "",
      direction: "positive",
      makerLeg: "spot",
      feesEdited: false,
      lastData: null,
    },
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

  function withVenue(url, venue = state.venue) {
    if (!venue) return url;
    const sep = url.includes("?") ? "&" : "?";
    return `${url}${sep}venue=${encodeURIComponent(venue)}`;
  }

  function venueLabel() {
    return state.venue === "binance" ? "Binance" : "OKX";
  }

  function renderVenueSwitcher() {
    const switcher = document.getElementById("venue-switcher");
    if (!switcher) return;
    const avail = Array.isArray(state.availableVenues) ? state.availableVenues : ["okx"];
    switcher.classList.toggle("hidden", avail.length <= 1);
    switcher.querySelectorAll(".venue-tab").forEach((btn) => {
      const btnVenue = btn.dataset.venue;
      const enabled = avail.includes(btnVenue);
      btn.classList.toggle("hidden", !enabled);
      const isActive = btnVenue === state.venue;
      btn.classList.toggle("active", isActive);
      btn.setAttribute("aria-selected", isActive ? "true" : "false");
    });
  }

  function applyVenueUi(venue, forceResetSymbols = false) {
    const v = String(venue || "okx").toLowerCase() === "binance" ? "binance" : "okx";
    const changed = !state.venueInitialized || state.venue !== v;
    state.venue = v;
    state.venueInitialized = true;
    const label = venueLabel();

    renderVenueSwitcher();

    document.title = `Funding-Arb · ${label} 低敞口套利控制台`;
    const brandSub = document.getElementById("brand-sub");
    if (brandSub) {
      brandSub.textContent =
        v === "binance"
          ? "Binance PAPI / Classic 低敞口正反套执行终端"
          : "OKX V5 低敞口正反套执行终端";
    }
    const liveBannerVenue = document.getElementById("live-banner-venue");
    if (liveBannerVenue) {
      liveBannerVenue.textContent = `${label} LIVE 实盘环境`;
    }
    const pfTitle = document.getElementById("portfolio-title");
    if (pfTitle) {
      pfTitle.textContent = `当前 ${label} 套利持仓对冲看板`;
    }
    const pfDesc = document.getElementById("portfolio-desc");
    if (pfDesc) {
      pfDesc.textContent =
        v === "binance"
          ? "自动配对 Spot/Margin 净持仓（含借币负债）与 USDT 永续合约仓位（基础币），实时检查双腿净敞口偏差"
          : "自动配对 Spot/Margin 净持仓（含借币负债）与 USDT-SWAP 合约仓位（折合基础币），实时检查双腿净敞口偏差";
    }
    const scanTitle = document.getElementById("scan-title");
    if (scanTitle) {
      scanTitle.textContent = `${label} 实盘公开资金费率`;
    }
    const pfEmpty = document.getElementById("portfolio-empty-cell");
    if (pfEmpty) {
      pfEmpty.textContent =
        v === "binance" ? "正在加载 Binance 账户持仓..." : "正在加载 OKX 统一账户持仓...";
    }
    const scanEmpty = document.getElementById("scan-empty-cell");
    if (scanEmpty) {
      scanEmpty.textContent = `点击「扫描机会」获取 ${label} 全市场排行`;
    }
    const acctWrap = document.getElementById("account-mode-wrap");
    if (acctWrap) {
      acctWrap.classList.toggle("hidden", v !== "binance");
    }

    if (changed || forceResetSymbols) {
      const spotInput = document.getElementById("f-spot-symbol");
      const perpInput = document.getElementById("f-perp-symbol");
      const taskIdInput = document.getElementById("f-task-id");
      if (v === "binance") {
        if (spotInput && (forceResetSymbols || !spotInput.value || spotInput.value === "BTC-USDT")) {
          spotInput.value = "BTCUSDT";
        }
        if (
          perpInput &&
          (forceResetSymbols || !perpInput.value || perpInput.value === "BTC-USDT-SWAP")
        ) {
          perpInput.value = "BTCUSDT";
        }
        if (taskIdInput) {
          taskIdInput.placeholder = "例如 bn-eth-pos-open-001";
        }
      } else {
        if (spotInput && (forceResetSymbols || !spotInput.value || spotInput.value === "BTCUSDT")) {
          spotInput.value = "BTC-USDT";
        }
        if (perpInput && (forceResetSymbols || !perpInput.value || perpInput.value === "BTCUSDT")) {
          perpInput.value = "BTC-USDT-SWAP";
        }
        if (taskIdInput) {
          taskIdInput.placeholder = "例如 okx-eth-pos-open-001";
        }
      }
    }
  }

  function updateEnvUi(env, simulated) {
    state.env = env;
    state.simulated = simulated;
    const badge = document.getElementById("env-badge");
    const banner = document.getElementById("live-warning-banner");
    const label = venueLabel();
    if (simulated || env === "demo") {
      badge.className = "badge badge-demo";
      badge.textContent = state.venue === "binance" ? "BINANCE TESTNET (模拟盘)" : "OKX DEMO (模拟盘)";
      banner.classList.add("hidden");
    } else {
      badge.className = "badge badge-live";
      badge.textContent = `${label.toUpperCase()} LIVE (实盘警示)`;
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

  function applyStatusSnapshot(data) {
    if (!data) return;
    if (Array.isArray(data.available_venues) && data.available_venues.length > 0) {
      state.availableVenues = data.available_venues;
    }
    applyVenueUi(data.venue || state.venue);
    updateEnvUi(data.env, data.simulated);
    updateAccountHealthUi(data.account_health);
    document.getElementById("kpi-active-tasks").textContent = String(data.active_task_count);
    document.getElementById("risk-monitor-toggle").checked = Boolean(data.risk_monitor_enabled);
    if (data.auth_required) {
      document.getElementById("btn-auth-modal").classList.remove("hidden");
    }
  }

  async function loadStatus(requestedVenue = state.venue) {
    const reqVenue = requestedVenue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const data = await apiFetch(withVenue("/api/status", reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return null;
      }
      applyStatusSnapshot(data);
      return data;
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        showToast(err.message, "error");
      }
      return null;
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

  function formatSignedPct(val, digits = null) {
    if (val == null || val === "") return "--";
    let str = String(val).trim();
    if (digits != null) {
      const num = Number(str);
      if (Number.isFinite(num)) {
        str = num.toFixed(digits);
      }
    }
    if (str.startsWith("-")) return `${str}%`;
    if (/^0(?:\.0+)?$/.test(str)) return `${str}%`;
    return `+${str}%`;
  }

  function formatSignedBps(val) {
    if (val == null || val === "") return "--";
    const str = String(val).trim();
    if (str.startsWith("-")) return `${str} bps`;
    if (/^0(?:\.0+)?$/.test(str)) return `${str} bps`;
    return `+${str} bps`;
  }

  function premiumColorClass(val) {
    if (val == null || val === "") return "";
    const n = Number(val);
    if (!Number.isFinite(n) || n === 0) return "";
    return n > 0 ? "text-pos" : "text-neg";
  }

  function renderPremiumCell(item) {
    if (item.premium_pct == null) {
      return '<span class="kpi-label">--</span>';
    }
    const cls = premiumColorClass(item.premium_pct);
    const tip = `现货参考价: ${item.spot_price ?? "--"} / 合约参考价: ${item.perp_price ?? "--"}`;
    return `
      <div class="${cls}" title="${escapeHtml(tip)}">
        <strong>${escapeHtml(formatSignedPct(item.premium_pct))}</strong>
      </div>
      <div class="premium-sub">${escapeHtml(formatSignedBps(item.premium_bps))}</div>
    `;
  }

  function renderHistoricalPremiumCell(item) {
    const avg24 = formatSignedPct(item.premium_24h_avg_pct, 2);
    const avg7d = formatSignedPct(item.premium_7d_avg_pct, 2);
    const pctBadge =
      item.premium_7d_percentile != null
        ? `<span class="percentile-badge" title="7日历史分位">P${escapeHtml(item.premium_7d_percentile)}</span>`
        : "";
    const rangeTip =
      item.premium_7d_min_pct != null && item.premium_7d_max_pct != null
        ? `7d 区间: ${formatSignedPct(item.premium_7d_min_pct)} ~ ${formatSignedPct(item.premium_7d_max_pct)}`
        : "点击查看历史溢价曲线";
    const hasBoth = Boolean(item.spot_symbol && item.perp_symbol);
    const chartBtn = hasBoth
      ? `<button type="button" class="btn btn-ghost btn-xs btn-open-premium" data-spot="${escapeHtml(item.spot_symbol)}" data-perp="${escapeHtml(item.perp_symbol)}">曲线</button>`
      : "";
    return `
      <div title="${escapeHtml(rangeTip)}">${escapeHtml(avg24)} / ${escapeHtml(avg7d)}</div>
      <div class="premium-sub">${pctBadge}${chartBtn}</div>
    `;
  }

  function formatShortTime(tsMs) {
    const d = new Date(Number(tsMs));
    const mm = String(d.getMonth() + 1).padStart(2, "0");
    const dd = String(d.getDate()).padStart(2, "0");
    const hh = String(d.getHours()).padStart(2, "0");
    const mi = String(d.getMinutes()).padStart(2, "0");
    return `${mm}-${dd} ${hh}:${mi}`;
  }

  function bindPremiumButtons(root) {
    root.querySelectorAll(".btn-open-premium").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        openPremiumModal(btn.dataset.spot, btn.dataset.perp, "7d");
      });
    });
  }

  function renderPremiumSvgChart(data) {
    const wrap = document.getElementById("premium-chart-wrap");
    const readout = document.getElementById("pm-hover-readout");
    const pts = data.points || [];
    if (pts.length === 0) {
      wrap.innerHTML = '<div class="empty-cell">暂无对齐的历史溢价 K 线数据</div>';
      readout.textContent = "暂无历史时间序列点";
      return;
    }

    const W = 820;
    const H = 260;
    const padL = 62;
    const padR = 16;
    const padT = 16;
    const padB = 28;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;

    const vals = pts.map((p) => Number(p.premium_pct));
    let minV = Math.min(...vals, 0);
    let maxV = Math.max(...vals, 0);
    if (data.avg_premium_pct != null) {
      const avgV = Number(data.avg_premium_pct);
      minV = Math.min(minV, avgV);
      maxV = Math.max(maxV, avgV);
    }
    const span = maxV - minV || 0.05;
    minV -= span * 0.1;
    maxV += span * 0.1;
    const yRange = maxV - minV || 0.1;

    const xAt = (i) =>
      pts.length === 1 ? padL + innerW / 2 : padL + (i / (pts.length - 1)) * innerW;
    const yAt = (v) => padT + ((maxV - v) / yRange) * innerH;

    const coords = pts.map((p, i) => ({
      x: xAt(i),
      y: yAt(Number(p.premium_pct)),
      pt: p,
    }));

    const linePoints = coords.map((c) => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(" ");
    const zeroY = yAt(0);
    const baseLineY = Math.max(padT, Math.min(padT + innerH, zeroY));
    const areaPoints =
      `${coords[0].x.toFixed(1)},${baseLineY.toFixed(1)} ` +
      linePoints +
      ` ${coords[coords.length - 1].x.toFixed(1)},${baseLineY.toFixed(1)}`;

    const yTicks = 5;
    const gridLines = [];
    for (let i = 0; i <= yTicks; i++) {
      const v = minV + (i / yTicks) * yRange;
      const y = yAt(v);
      gridLines.push(
        `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#253347" stroke-dasharray="2,3" />` +
          `<text x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="#8b9bb4" font-size="10" font-family="monospace">${v >= 0 ? "+" : ""}${v.toFixed(3)}%</text>`
      );
    }

    const zeroLineHtml =
      zeroY >= padT && zeroY <= padT + innerH
        ? `<line x1="${padL}" y1="${zeroY.toFixed(1)}" x2="${W - padR}" y2="${zeroY.toFixed(1)}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="4,4" />`
        : "";

    let avgLineHtml = "";
    if (data.avg_premium_pct != null) {
      const avgY = yAt(Number(data.avg_premium_pct));
      if (avgY >= padT && avgY <= padT + innerH) {
        avgLineHtml =
          `<line x1="${padL}" y1="${avgY.toFixed(1)}" x2="${W - padR}" y2="${avgY.toFixed(1)}" stroke="#f59e0b" stroke-width="1" stroke-dasharray="5,3" />` +
          `<text x="${W - padR - 4}" y="${(avgY - 4).toFixed(1)}" text-anchor="end" fill="#fbbf24" font-size="10" font-family="monospace">均值 ${formatSignedPct(data.avg_premium_pct)}</text>`;
      }
    }

    const xLabelIndices = Array.from(
      new Set([0, Math.floor((pts.length - 1) / 3), Math.floor(((pts.length - 1) * 2) / 3), pts.length - 1])
    );
    const xLabelsHtml = xLabelIndices
      .map((idx) => {
        const anchor = idx === 0 ? "start" : idx === pts.length - 1 ? "end" : "middle";
        return `<text x="${xAt(idx).toFixed(1)}" y="${H - 8}" text-anchor="${anchor}" fill="#8b9bb4" font-size="10" font-family="monospace">${escapeHtml(formatShortTime(pts[idx].ts_ms))}</text>`;
      })
      .join("");

    wrap.innerHTML = `
      <svg class="premium-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
        <defs>
          <linearGradient id="premAreaGrad" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stop-color="#38bdf8" stop-opacity="0.32" />
            <stop offset="100%" stop-color="#38bdf8" stop-opacity="0.03" />
          </linearGradient>
        </defs>
        ${gridLines.join("")}
        ${zeroLineHtml}
        ${avgLineHtml}
        <polygon points="${areaPoints}" fill="url(#premAreaGrad)" />
        <polyline fill="none" stroke="#38bdf8" stroke-width="1.8" points="${linePoints}" />
        ${xLabelsHtml}
        <line id="pm-crosshair-line" x1="0" y1="${padT}" x2="0" y2="${padT + innerH}" stroke="#e6edf7" stroke-width="1" stroke-dasharray="2,2" visibility="hidden" />
        <circle id="pm-crosshair-dot" cx="0" cy="0" r="3.5" fill="#38bdf8" stroke="#0b1017" stroke-width="1.5" visibility="hidden" />
        <rect id="pm-hover-overlay" x="${padL}" y="${padT}" width="${innerW}" height="${innerH}" fill="transparent" style="cursor:crosshair" />
      </svg>
    `;

    const lastPt = pts[pts.length - 1];
    const defaultReadout = `最新K线 ${formatShortTime(lastPt.ts_ms)} | 现货 ${lastPt.spot_price} | 合约 ${lastPt.perp_price} | 溢价 ${formatSignedPct(lastPt.premium_pct)} (${formatSignedBps(lastPt.premium_bps)})`;
    readout.textContent = defaultReadout;

    const overlay = document.getElementById("pm-hover-overlay");
    const chLine = document.getElementById("pm-crosshair-line");
    const chDot = document.getElementById("pm-crosshair-dot");
    const svg = wrap.querySelector("svg");

    overlay.addEventListener("mousemove", (evt) => {
      const rect = svg.getBoundingClientRect();
      if (!rect.width) return;
      const svgX = ((evt.clientX - rect.left) / rect.width) * W;
      const ratio = Math.max(0, Math.min(1, (svgX - padL) / innerW));
      const idx = Math.round(ratio * (coords.length - 1));
      const item = coords[idx];
      chLine.setAttribute("x1", item.x.toFixed(1));
      chLine.setAttribute("x2", item.x.toFixed(1));
      chLine.setAttribute("visibility", "visible");
      chDot.setAttribute("cx", item.x.toFixed(1));
      chDot.setAttribute("cy", item.y.toFixed(1));
      chDot.setAttribute("visibility", "visible");
      const p = item.pt;
      readout.textContent = `${new Date(p.ts_ms).toLocaleString()} | 现货 ${p.spot_price} | 合约 ${p.perp_price} | 溢价 ${formatSignedPct(p.premium_pct)} (${formatSignedBps(p.premium_bps)})`;
    });

    overlay.addEventListener("mouseleave", () => {
      chLine.setAttribute("visibility", "hidden");
      chDot.setAttribute("visibility", "hidden");
      readout.textContent = defaultReadout;
    });
  }

  async function loadPremiumHistory(refresh = false) {
    const { spotSymbol, perpSymbol, window: win } = state.premiumModal;
    if (!spotSymbol || !perpSymbol) return;

    const errEl = document.getElementById("pm-error");
    const wrap = document.getElementById("premium-chart-wrap");
    const tbody = document.getElementById("premium-history-tbody");
    errEl.classList.add("hidden");
    wrap.innerHTML = `<div class="empty-cell">正在加载 ${escapeHtml(venueLabel())} 历史溢价 K 线...</div>`;

    document.querySelectorAll(".pm-win-btn").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.window === win);
    });

    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const params = new URLSearchParams({
        spot_symbol: spotSymbol,
        perp_symbol: perpSymbol,
        window: win,
        refresh: refresh ? "true" : "false",
      });
      const data = await apiFetch(withVenue(`/api/premium/history?${params.toString()}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
      document.getElementById("pm-subtitle").textContent =
        `${data.perp_symbol} vs ${data.spot_symbol} · 周期 ${data.window.toUpperCase()} (${data.bar}, ${data.sample_count} 根对齐 K 线)`;

      const curEl = document.getElementById("pm-kpi-current");
      curEl.className = `metric-val ${premiumColorClass(data.current_premium_pct)}`;
      curEl.textContent =
        data.current_premium_pct != null
          ? `${formatSignedPct(data.current_premium_pct)} (${formatSignedBps(data.current_premium_bps)})`
          : "--";

      document.getElementById("pm-kpi-prices").textContent =
        `${data.current_spot_price ?? "--"} / ${data.current_perp_price ?? "--"}`;

      const avgEl = document.getElementById("pm-kpi-avg");
      avgEl.className = `metric-val ${premiumColorClass(data.avg_premium_pct)}`;
      avgEl.textContent =
        data.avg_premium_pct != null
          ? `${formatSignedPct(data.avg_premium_pct)} (${formatSignedBps(data.avg_premium_bps)})`
          : "--";

      const medEl = document.getElementById("pm-kpi-median");
      medEl.className = `metric-val ${premiumColorClass(data.median_premium_pct)}`;
      medEl.textContent =
        data.median_premium_pct != null
          ? `${formatSignedPct(data.median_premium_pct)} (${formatSignedBps(data.median_premium_bps)})`
          : "--";

      document.getElementById("pm-kpi-minmax").textContent =
        data.min_premium_pct != null && data.max_premium_pct != null
          ? `${formatSignedPct(data.min_premium_pct)} ~ ${formatSignedPct(data.max_premium_pct)}`
          : "--";

      const hint =
        data.current_premium_pct == null
          ? "--"
          : Number(data.current_premium_pct) > 0
            ? "合约升水 (利好正套开仓)"
            : Number(data.current_premium_pct) < 0
              ? "合约贴水 (利好反套开仓/正套平仓)"
              : "平水";
      document.getElementById("pm-kpi-percentile").textContent =
        data.current_percentile != null ? `P${data.current_percentile} · ${hint}` : hint;

      renderPremiumSvgChart(data);

      const recent = [...(data.points || [])].reverse().slice(0, 24);
      if (recent.length === 0) {
        tbody.innerHTML = '<tr><td colspan="5" class="empty-cell">暂无历史数据</td></tr>';
      } else {
        tbody.innerHTML = recent
          .map(
            (p) => `
            <tr>
              <td class="mono">${escapeHtml(new Date(p.ts_ms).toLocaleString())}</td>
              <td class="num">${escapeHtml(p.spot_price)}</td>
              <td class="num">${escapeHtml(p.perp_price)}</td>
              <td class="num ${premiumColorClass(p.premium_pct)}">${escapeHtml(formatSignedPct(p.premium_pct))}</td>
              <td class="num ${premiumColorClass(p.premium_pct)}">${escapeHtml(formatSignedBps(p.premium_bps))}</td>
            </tr>
          `
          )
          .join("");
      }
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
      wrap.innerHTML = '<div class="empty-cell text-neg">历史溢价加载失败</div>';
      tbody.innerHTML = `<tr><td colspan="5" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function openPremiumModal(spotSymbol, perpSymbol, initialWindow = "7d") {
    state.premiumModal.open = true;
    state.premiumModal.spotSymbol = spotSymbol;
    state.premiumModal.perpSymbol = perpSymbol;
    state.premiumModal.window = initialWindow;
    document.getElementById("pm-title").textContent = `${perpSymbol} vs ${spotSymbol} 溢价走势`;
    document.getElementById("premium-modal").classList.remove("hidden");
    loadPremiumHistory(false);
  }

  function closePremiumModal() {
    state.premiumModal.open = false;
    document.getElementById("premium-modal").classList.add("hidden");
  }

  function bindDetailButtons(root) {
    root.querySelectorAll(".btn-open-detail").forEach((btn) => {
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        openDetailModal({
          spotSymbol: btn.dataset.spot,
          perpSymbol: btn.dataset.perp,
          direction: btn.dataset.dir || "positive",
        });
      });
    });
  }

  function formatDurationLabel(days, hours, periods) {
    if (days == null) return "无法回本 (净收益 <= 0)";
    if (Number(days) === 0) return "0 天 (开仓基差已覆盖)";
    const hStr = hours != null ? `${hours}h` : "--";
    const pStr = periods != null ? `${periods}期` : "--";
    return `${days} 天 (${hStr} / ${pStr})`;
  }

  function renderFundingHistorySvgChart(points, direction) {
    const wrap = document.getElementById("dm-funding-chart-wrap");
    const readout = document.getElementById("dm-funding-hover");
    const pts = points || [];
    if (pts.length === 0) {
      wrap.innerHTML = '<div class="empty-cell">暂无近 7 天资金费率结算记录</div>';
      readout.textContent = "暂无资金费率结算历史";
      return;
    }

    const W = 880;
    const H = 200;
    const padL = 62;
    const padR = 16;
    const padT = 16;
    const padB = 26;
    const innerW = W - padL - padR;
    const innerH = H - padT - padB;

    const vals = pts.map((p) => Number(p.realized_rate_pct));
    let minV = Math.min(...vals, 0);
    let maxV = Math.max(...vals, 0);
    const span = maxV - minV || 0.02;
    minV -= span * 0.1;
    maxV += span * 0.1;
    const yRange = maxV - minV || 0.04;

    const yAt = (v) => padT + ((maxV - v) / yRange) * innerH;
    const zeroY = yAt(0);
    const stepW = innerW / pts.length;
    const barW = Math.max(2, Math.min(18, stepW * 0.72));

    const yTicks = 4;
    const gridLines = [];
    for (let i = 0; i <= yTicks; i++) {
      const v = minV + (i / yTicks) * yRange;
      const y = yAt(v);
      gridLines.push(
        `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#253347" stroke-dasharray="2,3" />` +
          `<text x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="#8b9bb4" font-size="10" font-family="monospace">${v >= 0 ? "+" : ""}${v.toFixed(4)}%</text>`
      );
    }

    const barsHtml = pts
      .map((p, idx) => {
        const v = Number(p.realized_rate_pct);
        const cx = padL + (idx + 0.5) * stepW;
        const x = cx - barW / 2;
        const yVal = yAt(v);
        const y = Math.min(zeroY, yVal);
        const h = Math.max(1.5, Math.abs(zeroY - yVal));
        const favorable = direction === "positive" ? v > 0 : v < 0;
        const fill = v === 0 ? "#64748b" : favorable ? "#10b981" : "#f87171";
        return `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${barW.toFixed(1)}" height="${h.toFixed(1)}" fill="${fill}" opacity="0.88" rx="1" />`;
      })
      .join("");

    const xLabelIndices = Array.from(
      new Set([0, Math.floor((pts.length - 1) / 3), Math.floor(((pts.length - 1) * 2) / 3), pts.length - 1])
    );
    const xLabelsHtml = xLabelIndices
      .map((idx) => {
        const cx = padL + (idx + 0.5) * stepW;
        const anchor = idx === 0 ? "start" : idx === pts.length - 1 ? "end" : "middle";
        return `<text x="${cx.toFixed(1)}" y="${H - 7}" text-anchor="${anchor}" fill="#8b9bb4" font-size="10" font-family="monospace">${escapeHtml(formatShortTime(pts[idx].ts_ms))}</text>`;
      })
      .join("");

    wrap.innerHTML = `
      <svg class="premium-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
        ${gridLines.join("")}
        <line x1="${padL}" y1="${zeroY.toFixed(1)}" x2="${W - padR}" y2="${zeroY.toFixed(1)}" stroke="#94a3b8" stroke-width="1" stroke-dasharray="4,4" />
        ${barsHtml}
        ${xLabelsHtml}
        <line id="dm-bar-line" x1="0" y1="${padT}" x2="0" y2="${padT + innerH}" stroke="#e6edf7" stroke-width="1" stroke-dasharray="2,2" visibility="hidden" />
        <rect id="dm-bar-overlay" x="${padL}" y="${padT}" width="${innerW}" height="${innerH}" fill="transparent" style="cursor:crosshair" />
      </svg>
    `;

    const lastPt = pts[pts.length - 1];
    const defaultReadout = `最近结算 ${new Date(lastPt.ts_ms).toLocaleString()} | 资金费率 ${formatSignedPct(lastPt.realized_rate_pct)} | 共 ${pts.length} 期`;
    readout.textContent = defaultReadout;

    const overlay = document.getElementById("dm-bar-overlay");
    const line = document.getElementById("dm-bar-line");
    const svg = wrap.querySelector("svg");

    overlay.addEventListener("mousemove", (evt) => {
      const rect = svg.getBoundingClientRect();
      if (!rect.width) return;
      const svgX = ((evt.clientX - rect.left) / rect.width) * W;
      const rawIdx = Math.floor(((svgX - padL) / innerW) * pts.length);
      const idx = Math.max(0, Math.min(pts.length - 1, rawIdx));
      const cx = padL + (idx + 0.5) * stepW;
      line.setAttribute("x1", cx.toFixed(1));
      line.setAttribute("x2", cx.toFixed(1));
      line.setAttribute("visibility", "visible");
      const p = pts[idx];
      readout.textContent = `${new Date(p.ts_ms).toLocaleString()} | 资金费率 ${formatSignedPct(p.funding_rate_pct)} | 实际结算 ${formatSignedPct(p.realized_rate_pct)}`;
    });

    overlay.addEventListener("mouseleave", () => {
      line.setAttribute("visibility", "hidden");
      readout.textContent = defaultReadout;
    });
  }

  async function loadOpportunityDetail(refresh = false) {
    const dm = state.detailModal;
    if (!dm.perpSymbol) return;

    const errEl = document.getElementById("dm-error");
    const warnEl = document.getElementById("dm-cost-warning");
    errEl.classList.add("hidden");
    warnEl.classList.add("hidden");

    const direction = document.getElementById("dm-direction").value;
    const makerLeg = document.getElementById("dm-maker-leg").value;
    const notional = document.getElementById("dm-notional").value.trim() || "2000";
    const slice = document.getElementById("dm-slice").value.trim() || "500";
    const makerFeeRaw = document.getElementById("dm-maker-fee").value.trim();
    const takerFeeRaw = document.getElementById("dm-taker-fee").value.trim();

    dm.direction = direction;
    dm.makerLeg = makerLeg;

    const params = new URLSearchParams({
      perp_symbol: dm.perpSymbol,
      spot_symbol: dm.spotSymbol,
      direction,
      maker_leg: makerLeg,
      notional_usdt: notional,
      slice_usdt: slice,
      refresh: refresh ? "true" : "false",
    });
    if (dm.feesEdited && makerFeeRaw) params.set("maker_fee_bps", makerFeeRaw);
    if (dm.feesEdited && takerFeeRaw) params.set("taker_fee_bps", takerFeeRaw);

    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const data = await apiFetch(withVenue(`/api/opportunity/detail?${params.toString()}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
      dm.lastData = data;

      document.getElementById("dm-title").textContent = `${data.perp_symbol} 费率历史与开仓成本测算`;
      const dirBadge =
        data.direction === "positive"
          ? '<span class="tag tag-pos">正套 (买现+空永续)</span>'
          : '<span class="tag tag-neg">反套 (借卖现+多永续)</span>';
      const label = venueLabel();
      const spotBadge = data.has_spot_market
        ? `<span class="tag tag-info">${escapeHtml(label)} 现货 ${escapeHtml(data.spot_symbol)}</span>`
        : `<span class="tag tag-warn">无 ${escapeHtml(label)} 现货 (仅永续)</span>`;
      document.getElementById("dm-badges").innerHTML = `${dirBadge}${spotBadge}`;

      if (!dm.feesEdited) {
        document.getElementById("dm-maker-fee").value = data.cost_estimate.maker_fee_bps;
        document.getElementById("dm-taker-fee").value = data.cost_estimate.taker_fee_bps;
      }

      const rateEl = document.getElementById("dm-kpi-rate");
      rateEl.className = `metric-val ${premiumColorClass(data.current_funding_rate_pct)}`;
      rateEl.textContent = `${formatSignedPct(data.current_funding_rate_pct)} / ${
        data.predicted_funding_rate_pct != null ? formatSignedPct(data.predicted_funding_rate_pct) : "--"
      }`;

      document.getElementById("dm-kpi-interval").textContent =
        `${data.interval_hours}h · ${formatCountdown(data.next_funding_ts_ms)}`;
      document.getElementById("dm-kpi-borrow").textContent = `${data.borrow_apr_pct}%`;
      const feeSourceLabel =
        data.fee_source === "account"
          ? "账户实际费率"
          : data.fee_source === "custom"
            ? "自定义费率"
            : data.fee_source === "binance_default_lv0"
              ? "Binance Lv0 默认"
              : "OKX Lv1 默认";
      document.getElementById("dm-kpi-fee-source").textContent =
        `${feeSourceLabel} (现 ${data.fee_rates_spot_maker_bps}/${data.fee_rates_spot_taker_bps} · 约 ${data.fee_rates_swap_maker_bps}/${data.fee_rates_swap_taker_bps} bps)`;

      const winLabels = { "1d": "近 1 天 (1d)", "3d": "近 3 天 (3d)", "7d": "近 7 天 (7d)" };
      document.getElementById("dm-windows-tbody").innerHTML = (data.windows || [])
        .map((w) => {
          const cumCls = Number(w.directional_cumulative_rate_pct) >= 0 ? "text-pos" : "text-neg";
          const netCls = Number(w.net_apr_pct) >= 0 ? "text-pos" : "text-neg";
          return `
            <tr>
              <td><strong>${escapeHtml(winLabels[w.window] || w.window)}</strong></td>
              <td class="num">${escapeHtml(w.settlement_count)} 期 (${escapeHtml(w.covered_days)}d)</td>
              <td class="num ${cumCls}">${escapeHtml(formatSignedPct(w.directional_cumulative_rate_pct))}</td>
              <td class="num">${escapeHtml(formatSignedPct(w.avg_rate_pct))}</td>
              <td class="num">${escapeHtml(formatSignedPct(w.min_rate_pct))} ~ ${escapeHtml(formatSignedPct(w.max_rate_pct))}</td>
              <td class="num">${escapeHtml(w.consistency_pct)}% (${escapeHtml(w.favorable_count)}/${escapeHtml(w.settlement_count)})</td>
              <td class="num ${netCls}"><strong>${escapeHtml(w.net_apr_pct)}%</strong></td>
              <td class="num ${netCls}">${escapeHtml(w.daily_net_profit_usdt)} U</td>
            </tr>
          `;
        })
        .join("");

      renderFundingHistorySvgChart(data.history_points, data.direction);

      const ce = data.cost_estimate;
      if (ce.warning) {
        warnEl.textContent = ce.warning;
        warnEl.classList.remove("hidden");
      }

      document.getElementById("dm-cost-spot-book").textContent =
        ce.spot_best_bid != null
          ? `${ce.spot_best_bid} / ${ce.spot_best_ask} (${ce.spot_spread_bps} bps)`
          : `无 ${venueLabel()} 现货盘口`;
      document.getElementById("dm-cost-perp-book").textContent =
        ce.perp_best_bid != null
          ? `${ce.perp_best_bid} / ${ce.perp_best_ask} (${ce.perp_spread_bps} bps)`
          : "--";
      document.getElementById("dm-cost-open-fee").textContent =
        `${ce.open_fee_bps} bps (${ce.open_fee_usdt} U)`;
      document.getElementById("dm-cost-slippage").textContent =
        `${ce.open_taker_slippage_bps} bps (${ce.open_taker_slippage_usdt} U · 切片 ${ce.clip_usdt}U)`;
      document.getElementById("dm-cost-open-friction").textContent =
        `${ce.open_friction_cost_bps} bps (${ce.open_friction_cost_usdt} U)`;

      const basisEl = document.getElementById("dm-cost-open-basis");
      if (ce.open_net_with_basis_bps != null) {
        basisEl.className = `metric-val ${Number(ce.open_net_with_basis_bps) <= 0 ? "text-pos" : ""}`;
        basisEl.textContent =
          `${ce.open_net_with_basis_bps} bps (${ce.open_net_with_basis_usdt} U · 基差 ${formatSignedBps(ce.entry_basis_bps)})`;
      } else {
        basisEl.className = "metric-val";
        basisEl.textContent = "-- (无现货对)";
      }

      document.getElementById("dm-cost-roundtrip").textContent =
        `${ce.round_trip_friction_cost_bps} bps (${ce.round_trip_friction_cost_usdt} U)`;

      document.getElementById("dm-breakeven-tbody").innerHTML = (data.breakeven_scenarios || [])
        .map((s) => {
          const posCls = Number(s.daily_net_bps) > 0 ? "text-pos" : "text-neg";
          const basisBe =
            s.open_with_basis_breakeven_days != null
              ? `${s.open_with_basis_breakeven_days} 天`
              : ce.open_net_with_basis_bps == null
                ? "--"
                : "无法回本";
          return `
            <tr>
              <td><strong>${escapeHtml(s.label)}</strong></td>
              <td class="num ${posCls}">${escapeHtml(s.net_apr_pct)}%</td>
              <td class="num ${posCls}">${escapeHtml(formatSignedBps(s.daily_net_bps))} / ${escapeHtml(s.daily_net_profit_usdt)} U</td>
              <td class="num">${escapeHtml(formatDurationLabel(s.open_breakeven_days, s.open_breakeven_hours, s.open_breakeven_periods))}</td>
              <td class="num">${escapeHtml(basisBe)}</td>
              <td class="num">${escapeHtml(formatDurationLabel(s.round_trip_breakeven_days, s.round_trip_breakeven_hours, s.round_trip_breakeven_periods))}</td>
            </tr>
          `;
        })
        .join("");

      const recentHist = [...(data.history_points || [])].reverse().slice(0, 30);
      const histTbody = document.getElementById("dm-history-tbody");
      if (recentHist.length === 0) {
        histTbody.innerHTML = '<tr><td colspan="3" class="empty-cell">暂无结算记录</td></tr>';
      } else {
        histTbody.innerHTML = recentHist
          .map(
            (pt) => `
            <tr>
              <td class="mono">${escapeHtml(new Date(pt.ts_ms).toLocaleString())}</td>
              <td class="num ${premiumColorClass(pt.funding_rate_pct)}">${escapeHtml(formatSignedPct(pt.funding_rate_pct))}</td>
              <td class="num ${premiumColorClass(pt.realized_rate_pct)}">${escapeHtml(formatSignedPct(pt.realized_rate_pct))}</td>
            </tr>
          `
          )
          .join("");
      }
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  }

  function openDetailModal({ spotSymbol, perpSymbol, direction = "positive" }) {
    const dm = state.detailModal;
    dm.open = true;
    dm.perpSymbol = perpSymbol;
    dm.spotSymbol =
      spotSymbol || (state.venue === "binance" ? perpSymbol : `${perpSymbol.split("-")[0]}-USDT`);
    dm.direction = direction || "positive";
    dm.makerLeg = "spot";
    dm.feesEdited = false;

    const formNotional = document.getElementById("f-target-notional").value.trim() || "2000";
    const formSlice = document.getElementById("f-single-slice").value.trim() || "500";
    document.getElementById("dm-direction").value = dm.direction;
    document.getElementById("dm-maker-leg").value = "spot";
    document.getElementById("dm-notional").value = formNotional;
    document.getElementById("dm-slice").value = formSlice;
    document.getElementById("dm-maker-fee").value = "";
    document.getElementById("dm-taker-fee").value = "";
    document.getElementById("dm-title").textContent = `${perpSymbol} 费率历史与开仓成本测算`;
    document.getElementById("detail-modal").classList.remove("hidden");
    loadOpportunityDetail(false);
  }

  function closeDetailModal() {
    state.detailModal.open = false;
    document.getElementById("detail-modal").classList.add("hidden");
  }

  async function loadPortfolio(refresh = true) {
    const tbody = document.getElementById("portfolio-tbody");
    const warnEl = document.getElementById("portfolio-warning");
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const data = await apiFetch(
        withVenue(`/api/portfolio?refresh=${refresh ? "true" : "false"}`, reqVenue)
      );
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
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
        tbody.innerHTML = '<tr><td colspan="13" class="empty-cell">当前账户暂无配对套利持仓</td></tr>';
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
              <td class="num">${renderPremiumCell(p)}</td>
              <td class="num">${renderHistoricalPremiumCell(p)}</td>
              <td class="num">${escapeHtml(frStr)}</td>
              <td class="num" data-next-funding-ts="${escapeHtml(p.next_funding_ts_ms || "")}">
                ${formatCountdown(p.next_funding_ts_ms)}
              </td>
              <td class="num">${escapeHtml(p.borrow_apr_pct)}%</td>
              <td class="num ${aprCls}">${escapeHtml(netAprStr)}${invertedBadge}</td>
              <td>
                <div style="display:flex;gap:6px;flex-wrap:wrap">
                  <button
                    type="button"
                    class="btn btn-secondary btn-sm btn-open-detail"
                    data-spot="${escapeHtml(p.spot_symbol)}"
                    data-perp="${escapeHtml(p.perp_symbol)}"
                    data-dir="${escapeHtml(p.direction)}"
                  >详情</button>
                  <button
                    type="button"
                    class="btn btn-warn btn-sm btn-prefill-close"
                    data-spot="${escapeHtml(p.spot_symbol)}"
                    data-perp="${escapeHtml(p.perp_symbol)}"
                    data-dir="${escapeHtml(p.direction)}"
                    data-qty="${escapeHtml(p.recommended_close_qty_base)}"
                  >一键带入平仓</button>
                </div>
              </td>
            </tr>
          `;
        })
        .join("");

      bindPremiumButtons(tbody);
      bindDetailButtons(tbody);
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
      tbody.innerHTML = `<tr><td colspan="13" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
    }
  }

  function renderScanRows(rows) {
    const tbody = document.getElementById("scan-tbody");
    if (!rows || rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="13" class="empty-cell">未找到符合筛选条件的套利机会</td></tr>';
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
              <td class="num">${renderPremiumCell(r)}</td>
              <td class="num">${renderHistoricalPremiumCell(r)}</td>
              <td class="num">${escapeHtml(r.gross_funding_apr_pct)}%</td>
              <td class="num">${escapeHtml(r.borrow_cost_apr_pct)}%</td>
              <td class="num ${netCls}"><strong>${escapeHtml(r.net_apr_pct)}%</strong></td>
              <td class="num">${escapeHtml(r.breakeven_days ?? "--")}</td>
              <td class="num">${escapeHtml(volM)}</td>
              <td>
                <button
                  type="button"
                  class="btn btn-secondary btn-xs btn-open-detail"
                  data-spot="${escapeHtml(r.spot_symbol)}"
                  data-perp="${escapeHtml(r.perp_symbol)}"
                  data-dir="${escapeHtml(r.direction)}"
                >详情</button>
              </td>
            </tr>
          `;
      })
      .join("");

    bindPremiumButtons(tbody);
    bindDetailButtons(tbody);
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
  }

  async function runScanner() {
    const tbody = document.getElementById("scan-tbody");
    const direction = document.getElementById("scan-direction").value;
    const minVol = document.getElementById("scan-min-vol").value.trim();
    const holdingDays = document.getElementById("scan-holding-days").value.trim();
    const feeBps = document.getElementById("scan-fee-bps").value.trim();
    const top = document.getElementById("scan-top").value;
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;

    tbody.innerHTML = `<tr><td colspan="13" class="empty-cell">正在扫描 ${escapeHtml(venueLabel())} 全市场资金费率与溢价...</td></tr>`;
    try {
      const params = new URLSearchParams({
        top: String(top),
        min_volume: minVol,
        direction,
        fee_bps: feeBps,
        holding_days: holdingDays,
      });
      const rows = await apiFetch(withVenue(`/api/scan?${params.toString()}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
      state.scanCacheByVenue[reqVenue] = rows || [];
      renderScanRows(rows);
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        tbody.innerHTML = `<tr><td colspan="13" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
      }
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
        ...(state.venue === "binance"
          ? { account_mode: document.getElementById("f-account-mode").value }
          : {}),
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
      const preview = await apiFetch(withVenue("/api/tasks/preview"), {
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
          await apiFetch(withVenue(`/api/tasks/${encodeURIComponent(btn.dataset.id)}/stop`), {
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
          await apiFetch(withVenue(`/api/tasks/${encodeURIComponent(btn.dataset.id)}/resume`), {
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
            withVenue(`/api/tasks/${encodeURIComponent(btn.dataset.id)}/create-close`),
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
        const reqVenue = state.venue;
        const reqSeq = state.venueSwitchSeq;
        try {
          const fills = await apiFetch(
            withVenue(`/api/tasks/${encodeURIComponent(id)}/fills`, reqVenue)
          );
          if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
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
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const tasks = await apiFetch(withVenue("/api/tasks", reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
      renderTasks(tasks);
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        showToast(err.message, "error");
      }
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
    const wsParams = new URLSearchParams();
    wsParams.set("venue", state.venue);
    if (state.authToken) {
      wsParams.set("token", state.authToken);
    }
    const wsUrl = `${proto}//${window.location.host}/ws/dashboard?${wsParams.toString()}`;
    setWsUi("ws-connecting", "连接中...");
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    const ws = new WebSocket(wsUrl);
    state.ws = ws;

    ws.onopen = () => {
      if (state.ws !== ws || reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
      setWsUi("ws-connected", `WS 实时已连接 (${venueLabel()})`);
    };
    ws.onmessage = (evt) => {
      if (state.ws !== ws || reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
      try {
        const msg = JSON.parse(evt.data);
        if (msg.type === "dashboard_snapshot") {
          if (msg.venue && msg.venue !== state.venue) return;
          updateEnvUi(msg.env, msg.simulated);
          renderTasks(msg.tasks || []);
        }
      } catch {
        // ignore malformed frame
      }
    };
    ws.onclose = (evt) => {
      if (state.ws !== ws || reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
      if (evt.code === 4401) {
        setWsUi("ws-disconnected", "WS 未授权");
        openAuthModal();
        return;
      }
      setWsUi("ws-disconnected", "已断开，重连中");
      state.wsReconnectTimer = setTimeout(connectDashboardWs, 2500);
    };
    ws.onerror = () => {
      if (state.ws !== ws || reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
      setWsUi("ws-disconnected", "连接异常");
    };
  }

  async function switchVenue(targetVenue) {
    const v = String(targetVenue || "").trim().toLowerCase();
    if (!v || !state.availableVenues.includes(v) || v === state.venue) {
      return;
    }

    closePremiumModal();
    closeDetailModal();

    state.venueSwitchSeq += 1;
    state.venue = v;
    localStorage.setItem("funding_arb_selected_venue", v);
    try {
      const nextUrl = new URL(window.location.href);
      nextUrl.searchParams.set("venue", v);
      window.history.replaceState(null, "", nextUrl.toString());
    } catch {
      // ignore history errors
    }

    // Clear stale DOM from previous venue before fetching the newly selected venue
    document.getElementById("kpi-equity").textContent = "--";
    document.getElementById("kpi-avail").textContent = "--";
    document.getElementById("kpi-mgn-ratio").textContent = "--";
    document.getElementById("kpi-active-tasks").textContent = "0";
    document.getElementById("pf-total-notional").textContent = "--";
    document.getElementById("pf-total-delta").textContent = "--";
    document.getElementById("pf-weighted-apr").textContent = "--";
    const warnEl = document.getElementById("portfolio-warning");
    warnEl.textContent = "";
    warnEl.classList.add("hidden");
    const previewBox = document.getElementById("preview-box");
    previewBox.innerHTML = "";
    previewBox.classList.add("hidden");

    state.expandedTaskFills.clear();
    state.taskFillsCache.clear();
    renderTasks([]);
    document.getElementById("f-task-id").value = "";
    document.getElementById("task-form").dataset.sourceOpenTaskId = "";

    applyVenueUi(v, true);

    document.getElementById("portfolio-tbody").innerHTML =
      `<tr><td id="portfolio-empty-cell" colspan="13" class="empty-cell">正在加载 ${escapeHtml(venueLabel())} 账户持仓...</td></tr>`;

    const cachedScan = state.scanCacheByVenue[v];
    if (Array.isArray(cachedScan) && cachedScan.length > 0) {
      renderScanRows(cachedScan);
    } else {
      document.getElementById("scan-tbody").innerHTML =
        `<tr><td id="scan-empty-cell" colspan="13" class="empty-cell">点击「扫描机会」获取 ${escapeHtml(venueLabel())} 全市场排行</td></tr>`;
    }

    connectDashboardWs();
    await loadStatus(v);
    await Promise.all([loadPortfolio(true), loadTasks()]);
    showToast(`已切换至 ${venueLabel()} 单所套利控制台`);
  }

  function bindEvents() {
    document.querySelectorAll("#venue-switcher .venue-tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        switchVenue(btn.dataset.venue);
      });
    });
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
    document.getElementById("btn-view-form-detail").addEventListener("click", () => {
      const spotSym = document.getElementById("f-spot-symbol").value.trim().toUpperCase();
      const perpSym = document.getElementById("f-perp-symbol").value.trim().toUpperCase();
      const dir = document.getElementById("f-direction").value;
      if (!perpSym) {
        showToast("请先填写永续合约交易对", "error");
        return;
      }
      openDetailModal({ spotSymbol: spotSym, perpSymbol: perpSym, direction: dir });
    });

    document.getElementById("dm-cost-form").addEventListener("submit", (e) => {
      e.preventDefault();
      loadOpportunityDetail(false);
    });
    document.getElementById("dm-direction").addEventListener("change", () => {
      loadOpportunityDetail(false);
    });
    document.getElementById("dm-maker-leg").addEventListener("change", (e) => {
      const last = state.detailModal.lastData;
      if (!state.detailModal.feesEdited && last) {
        if (e.target.value === "spot") {
          document.getElementById("dm-maker-fee").value = last.fee_rates_spot_maker_bps;
          document.getElementById("dm-taker-fee").value = last.fee_rates_swap_taker_bps;
        } else {
          document.getElementById("dm-maker-fee").value = last.fee_rates_swap_maker_bps;
          document.getElementById("dm-taker-fee").value = last.fee_rates_spot_taker_bps;
        }
      }
      loadOpportunityDetail(false);
    });
    ["dm-maker-fee", "dm-taker-fee"].forEach((id) => {
      document.getElementById(id).addEventListener("input", () => {
        const m = document.getElementById("dm-maker-fee").value.trim();
        const t = document.getElementById("dm-taker-fee").value.trim();
        state.detailModal.feesEdited = Boolean(m || t);
      });
    });
    document.getElementById("btn-dm-refresh").addEventListener("click", () => {
      loadOpportunityDetail(true);
    });
    document.getElementById("btn-dm-close").addEventListener("click", closeDetailModal);
    document.getElementById("btn-dm-premium").addEventListener("click", () => {
      const { spotSymbol, perpSymbol } = state.detailModal;
      closeDetailModal();
      openPremiumModal(spotSymbol, perpSymbol, "7d");
    });
    document.getElementById("btn-dm-prefill").addEventListener("click", () => {
      const dm = state.detailModal;
      const notional = document.getElementById("dm-notional").value.trim();
      const slice = document.getElementById("dm-slice").value.trim();
      prefillTaskForm({
        spotSymbol: dm.spotSymbol,
        perpSymbol: dm.perpSymbol,
        direction: document.getElementById("dm-direction").value,
        action: "open",
        makerLeg: document.getElementById("dm-maker-leg").value,
        targetNotionalUsdt: notional,
        singleSliceUsdt: slice,
      });
      closeDetailModal();
      showToast(`已带入 ${dm.perpSymbol} 参数到下单表单`);
    });
    document.getElementById("detail-modal").addEventListener("click", (e) => {
      if (e.target.id === "detail-modal") {
        closeDetailModal();
      }
    });

    document.getElementById("btn-view-form-premium").addEventListener("click", () => {
      const spotSym = document.getElementById("f-spot-symbol").value.trim().toUpperCase();
      const perpSym = document.getElementById("f-perp-symbol").value.trim().toUpperCase();
      if (!spotSym || !perpSym) {
        showToast("请先填写现货和永续合约交易对", "error");
        return;
      }
      openPremiumModal(spotSym, perpSym, "7d");
    });

    document.querySelectorAll(".pm-win-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.premiumModal.window = btn.dataset.window;
        loadPremiumHistory(false);
      });
    });
    document.getElementById("btn-pm-refresh").addEventListener("click", () => {
      loadPremiumHistory(true);
    });
    document.getElementById("btn-pm-close").addEventListener("click", closePremiumModal);
    document.getElementById("premium-modal").addEventListener("click", (e) => {
      if (e.target.id === "premium-modal") {
        closePremiumModal();
      }
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        if (state.detailModal.open) closeDetailModal();
        if (state.premiumModal.open) closePremiumModal();
      }
    });

    document.getElementById("btn-preview-task").addEventListener("click", previewCurrentForm);
    document.getElementById("task-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const payload = buildTaskPayloadFromForm();
      if (!state.simulated) {
        const ok = window.confirm(
          `[实盘确认] 即将在 ${venueLabel()} LIVE 环境启动 ${payload.spot_symbol} / ${payload.perp_symbol} (${payload.direction} / ${payload.action}) 任务，确认执行？`
        );
        if (!ok) return;
      }
      try {
        const snap = await apiFetch(withVenue("/api/tasks"), {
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
        await apiFetch(withVenue("/api/portfolio/risk-monitor"), {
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
    let initial = null;
    try {
      initial = await apiFetch("/api/status");
    } catch (err) {
      showToast(err.message, "error");
      return;
    }

    const serverDefault = String(initial.venue || "okx").toLowerCase();
    const avail =
      Array.isArray(initial.available_venues) && initial.available_venues.length > 0
        ? initial.available_venues.map((x) => String(x).toLowerCase())
        : [serverDefault];
    state.availableVenues = avail;

    let preferred = "";
    try {
      preferred = String(new URLSearchParams(window.location.search).get("venue") || "")
        .trim()
        .toLowerCase();
    } catch {
      preferred = "";
    }
    if (!preferred) {
      preferred = String(localStorage.getItem("funding_arb_selected_venue") || "")
        .trim()
        .toLowerCase();
    }

    if (preferred && avail.includes(preferred) && preferred !== serverDefault) {
      state.venue = preferred;
      applyVenueUi(preferred, true);
      await loadStatus(preferred);
    } else {
      state.venue = serverDefault;
      applyStatusSnapshot(initial);
    }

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
