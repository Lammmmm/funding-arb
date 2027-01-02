(() => {
  "use strict";

  const state = {
    venue: "okx",
    availableVenues: ["okx"],
    venueInitialized: false,
    venueSwitchSeq: 0,
    scanCacheByVenue: {},
    scanner: {
      refreshTimer: null,
      inFlight: false,
      queriesByVenue: {},
      errorByVenue: {},
      endedAtByVenue: {}, // when the last scan ended, failed or not
      dataAtByVenue: {}, // when the scan behind the rows began
    },
    advancedManual: {
      hardMax: false,
      singleSlice: false,
      hedgeThreshold: false,
      maxUnhedgedSec: false,
      adverseBps: false,
      minBasisBps: false,
      takerMode: false,
      maxSlippage: false,
      leverage: false,
      marginLeverage: false,
    },
    taskRecommend: {
      timer: null,
      seq: 0,
      byKey: Object.create(null),
      lastData: null,
    },
    spotManual: false,
    env: "demo",
    simulated: true,
    authToken: localStorage.getItem("funding_arb_dashboard_token") || "",
    targetMode: "notional", // "notional" | "base"
    tasks: [],
    premiumWatches: [],
    activeTaskCardOrderByVenue: Object.create(null),
    expandedTaskFills: new Set(),
    collapsedTaskBooks: new Set(),
    taskFillsCache: new Map(),
    marketHedgeArmedUntil: new Map(),
    marketHedgeSubmitting: new Set(),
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
      mode: "opportunity",
      oppLoaded: false,
      spotSymbol: "",
      perpSymbol: "",
      direction: "positive",
      makerLeg: "spot",
      feesEdited: false,
      lastData: null,
    },
    capital: {
      preset: "balanced",
      params: null,
      lastData: null,
      pollTimer: null,
      inFlight: false,
    },
    accountOverview: {
      inFlight: false,
      lastData: null,
      lastFetchedMs: 0,
    },
  };

  const SCAN_YIELD_HEADING_OKX = "每 1 万 U 每天净赚 ↓ / 净 APR";
  const SCAN_METHOD_OKX = "评级 A 及以上的币固定排在最前，有多少显示多少，级别高的在上；掉出 A 的再留 10 分钟。其余按当前费率每天净赚降序：资金费取最近一期与过去 24 小时实际中较低的一个，减去借币利息。费率通常几天内回落，历史上当时就借得到的币，做一笔平均只赚到约 1.3 天的当前费率。手续费只付一次，不计入排名，见「回本」天数。「评级」看的是扣完手续费后历史上同类开仓能不能赚，所以可能和每天净赚不一致。默认费率的正套排在最后，已持仓的币始终显示。";
  const SCAN_REFRESH_MS = 30000;
  // Two refreshes and the slow scan that reads the margin tiers anew fit in here.
  const SCAN_OLD_MS = 90000;
  const CAPITAL_STORAGE_KEY = "funding_arb_capital_params_v1";
  const CAPITAL_PRESETS = {
    conservative: {
      target_margin_ratio: "3.00",
      reserve_margin_pct: "15",
      stress_price_move_pct: "50",
      stress_basis_shock_pct: "3",
    },
    balanced: {
      target_margin_ratio: "2.00",
      reserve_margin_pct: "10",
      stress_price_move_pct: "30",
      stress_basis_shock_pct: "2",
    },
    aggressive: {
      target_margin_ratio: "1.50",
      reserve_margin_pct: "5",
      stress_price_move_pct: "20",
      stress_basis_shock_pct: "1.5",
    },
  };

  // Workspaces retain their DOM, inputs and background subscriptions for the session.
  const workspaceScroll = new Map();
  let activeWorkspace = null;

  function showWorkspace(name, { historyMode = "push", focus = true, restore = false } = {}) {
    const pages = [...document.querySelectorAll("[data-workpage]")];
    const page = pages.find((el) => el.dataset.workpage === name) || pages[0];
    if (!page) return;
    if (activeWorkspace) workspaceScroll.set(activeWorkspace, window.scrollY);
    activeWorkspace = page.dataset.workpage;
    pages.forEach((el) => { el.hidden = el !== page; });
    document.querySelectorAll("[data-page-link]").forEach((link) => {
      if (link.dataset.pageLink === activeWorkspace) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    });
    const hash = `#${activeWorkspace}`;
    if (window.location.hash !== hash && historyMode !== "none") {
      window.history[historyMode === "replace" ? "replaceState" : "pushState"](
        window.history.state, "", hash
      );
    }
    window.scrollTo({ top: restore ? (workspaceScroll.get(activeWorkspace) || 0) : 0, behavior: "instant" });
    if (focus) page.querySelector("h1").focus({ preventScroll: true });
    scheduleScannerRefresh();
    loadAutoSnipe();
    refreshPositionEarnings();
    loadClosedPositions();
    loadPnlCalendar();
    if (
      state.venueInitialized &&
      activeWorkspace === "leverage" &&
      (!state.accountOverview.lastData ||
        (state.accountOverview.lastData.stream_mode !== "ws" &&
          Date.now() - state.accountOverview.lastFetchedMs > 15000))
    ) {
      loadAccountOverview(false);
    }
  }

  function syncWorkspaceVenue(venue) {
    document.body.dataset.consoleVenue = venue;
  }

  function revealWorkspaceTarget(id) {
    const target = document.getElementById(id);
    if (!target) return;
    const page = target.closest("[data-workpage]");
    if (page) showWorkspace(page.dataset.workpage, { focus: false });
    let parent = target.parentElement;
    while (parent && parent !== page) {
      if (parent.tagName === "DETAILS") parent.open = true;
      parent = parent.parentElement;
    }
    if (!target.matches("input, select, textarea, button, a[href], [tabindex]")) target.tabIndex = -1;
    target.focus({ preventScroll: true });
    target.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  function bindWorkspaceNavigation() {
    window.history.scrollRestoration = "manual";
    showWorkspace(window.location.hash.slice(1), { historyMode: "replace", focus: false });
    document.querySelectorAll("[data-page-link], .workspace-shortcut").forEach((link) => {
      link.addEventListener("click", (event) => {
        if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        showWorkspace(link.hash.slice(1));
      });
    });
    // Back/forward and manually edited fragments only update presentation.
    const restoreWorkspace = () => showWorkspace(window.location.hash.slice(1), {
      historyMode: "none", restore: true,
    });
    window.addEventListener("popstate", restoreWorkspace);
    window.addEventListener("hashchange", restoreWorkspace);
  }

  function defaultCapitalParams() {
    return {
      target_margin_ratio: "2.00",
      planned_perp_leverage: "3",
      planned_margin_leverage: "3",
      reserve_margin_pct: "10",
      spot_collateral_discount: "0.85",
      assumed_perp_mmr_pct: "",
      assumed_margin_mmr_pct: "",
      stress_price_move_pct: "30",
      stress_basis_shock_pct: "2",
      max_arb_leverage_cap: "",
    };
  }

  function loadSavedCapitalParams() {
    const defaults = defaultCapitalParams();
    try {
      const raw = localStorage.getItem(CAPITAL_STORAGE_KEY);
      if (!raw) {
        state.capital.params = defaults;
        state.capital.preset = "balanced";
        return;
      }
      const parsed = JSON.parse(raw);
      state.capital.params = { ...defaults, ...(parsed.params || {}) };
      state.capital.preset = parsed.preset || detectCapitalPreset(state.capital.params);
    } catch {
      state.capital.params = defaults;
      state.capital.preset = "balanced";
    }
  }

  function detectCapitalPreset(p) {
    for (const [key, cfg] of Object.entries(CAPITAL_PRESETS)) {
      if (
        String(p.target_margin_ratio) === cfg.target_margin_ratio &&
        String(p.reserve_margin_pct) === cfg.reserve_margin_pct &&
        String(p.stress_price_move_pct) === cfg.stress_price_move_pct &&
        String(p.stress_basis_shock_pct) === cfg.stress_basis_shock_pct
      ) {
        return key;
      }
    }
    return "custom";
  }

  function saveCapitalParams() {
    try {
      localStorage.setItem(
        CAPITAL_STORAGE_KEY,
        JSON.stringify({
          preset: state.capital.preset,
          params: state.capital.params,
        })
      );
    } catch {
      // ignore storage errors
    }
  }

  // Retain saved monitor parameters after removing their editing UI.
  function readCapitalParams() {
    if (!state.capital.params) loadSavedCapitalParams();
    const defaults = defaultCapitalParams();
    const params = Object.fromEntries(Object.entries(defaults).map(([key, fallback]) => [
      key, String(state.capital.params[key] ?? fallback).trim() || fallback,
    ]));
    state.capital.params = params;
    state.capital.preset = detectCapitalPreset(params);
    saveCapitalParams();
    return params;
  }

  function buildCapitalQueryString(refresh = true) {
    const p = readCapitalParams();
    const qs = new URLSearchParams({
      refresh: refresh ? "true" : "false",
      target_margin_ratio: p.target_margin_ratio,
      planned_perp_leverage: p.planned_perp_leverage,
      planned_margin_leverage: p.planned_margin_leverage,
      reserve_margin_pct: p.reserve_margin_pct,
      spot_collateral_discount: p.spot_collateral_discount,
      stress_price_move_pct: p.stress_price_move_pct,
      stress_basis_shock_pct: p.stress_basis_shock_pct,
    });
    if (p.assumed_perp_mmr_pct) qs.set("assumed_perp_mmr_pct", p.assumed_perp_mmr_pct);
    if (p.assumed_margin_mmr_pct) qs.set("assumed_margin_mmr_pct", p.assumed_margin_mmr_pct);
    if (p.max_arb_leverage_cap) qs.set("max_arb_leverage_cap", p.max_arb_leverage_cap);
    return qs.toString();
  }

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

    syncWorkspaceVenue(v);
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
    const capTitle = document.getElementById("capital-title");
    if (capTitle) {
      capTitle.textContent = `${label} 全仓账户资金与杠杆安全监控`;
    }
    const pfDesc = document.getElementById("portfolio-desc");
    if (pfDesc) {
      pfDesc.textContent =
        v === "binance"
          ? "自动配对 Spot/Margin 净持仓（含借币负债）与 USDT 永续合约仓位，统一按参考价折算为 U，悬停金额查看币数量"
          : "自动配对 Spot/Margin 净持仓（含借币负债）与 USDT-SWAP 合约仓位，统一按参考价折算为 U，悬停金额查看币数量";
    }
    const scanTitle = document.getElementById("scan-title");
    if (scanTitle) {
      scanTitle.textContent = `${label} 实盘公开资金费率`;
      document.getElementById("scan-method").textContent = v === "okx"
        ? SCAN_METHOD_OKX
        : "按净 APR 降序。";
      document.getElementById("scan-yield-heading").textContent = v === "okx" ? SCAN_YIELD_HEADING_OKX : "净 APR";
      document.getElementById("scan-margin-heading").textContent = v === "okx" ? "梯度与建议" : "历史溢价";
      document.getElementById("scan-table").classList.toggle("scan-no-rating", v !== "okx");
    }
    syncCollateralFilter();
    document.getElementById("portfolio-table").classList.toggle("pf-no-margin", v !== "okx");
    const pfEmpty = document.getElementById("portfolio-empty-cell");
    if (pfEmpty) {
      pfEmpty.colSpan = portfolioColumns(v);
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
      state.spotManual = false;
    }
    updateAdvancedSummaryText();
    updateTaskBorrowWarning();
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

  function updateAccountHealthUi(health, safetyLevel = null) {
    if (!health) return;
    document.getElementById("kpi-equity").textContent =
      health.total_equity_usd != null ? `${health.total_equity_usd} U` : "--";
    document.getElementById("kpi-avail").textContent =
      health.available_margin_usd != null ? `${health.available_margin_usd} U` : "--";
    const mgnEl = document.getElementById("kpi-mgn-ratio");
    mgnEl.textContent = health.margin_ratio != null ? `${health.margin_ratio}x` : "--";
    mgnEl.classList.remove("text-pos", "text-warn", "text-neg");
    if (safetyLevel === "safe") mgnEl.classList.add("text-pos");
    else if (safetyLevel === "warning") mgnEl.classList.add("text-warn");
    else if (safetyLevel === "danger" || safetyLevel === "critical") mgnEl.classList.add("text-neg");
  }

  function formatUsdNum(val) {
    if (val == null || val === "") return "--";
    const n = Number(val);
    if (!Number.isFinite(n)) return `${val} U`;
    return `${n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 })} U`;
  }

  function resetCapitalMonitorUi(statusText = "正在检测...") {
    const panel = document.getElementById("capital-monitor-panel");
    if (panel) {
      panel.classList.remove("panel-safety-critical", "panel-safety-danger");
    }
    const badge = document.getElementById("cap-safety-badge");
    if (badge) {
      badge.className = "badge safety-unknown";
      badge.textContent = statusText;
    }
    document.getElementById("cap-mode-badge").textContent = "--";
    document.getElementById("cap-sync-meta").textContent = "同步中...";
    document.getElementById("cap-alert").classList.add("hidden");
  }

  function renderAccountCapital(data) {
    if (!data) return;
    state.capital.lastData = data;
    const panel = document.getElementById("capital-monitor-panel");
    const badge = document.getElementById("cap-safety-badge");
    const modeBadge = document.getElementById("cap-mode-badge");
    const alertEl = document.getElementById("cap-alert");

    panel.classList.remove("panel-safety-critical", "panel-safety-danger");
    if (data.safety_level === "critical") panel.classList.add("panel-safety-critical");
    else if (data.safety_level === "danger") panel.classList.add("panel-safety-danger");

    const badgeCls =
      data.safety_level === "safe"
        ? "safety-safe"
        : data.safety_level === "warning"
          ? "safety-warning"
          : data.safety_level === "danger"
            ? "safety-danger"
            : data.safety_level === "critical"
              ? "safety-critical"
              : "safety-unknown";
    badge.className = `badge ${badgeCls}`;
    badge.textContent = data.safety_label || "未知";
    modeBadge.textContent = `${data.account_mode_label || data.account_mode || "--"}`;

    const tsStr = data.ts_ms ? new Date(Number(data.ts_ms)).toLocaleTimeString() : "--";
    document.getElementById("cap-sync-meta").textContent = `最近同步 ${tsStr}`;
    const policy = data.execution_policy;
    if (policy) {
      state.capital.params = {
        ...(state.capital.params || defaultCapitalParams()),
        target_margin_ratio: policy.post_open,
        reserve_margin_pct: policy.reserve_pct,
      };
    }
    const executionNote = document.getElementById("cap-execution-note");
    if (executionNote) {
      executionNote.hidden = !policy;
      executionNote.textContent = policy
        ? `与实际风控同步：开仓后维持率 ≥ ${policy.post_open}x，基础预留 ${policy.reserve_pct}%；所有者去重后的预占名义本金 ${fmtRisk(policy.reserved_notional_usd)} USD。循环市价抢币任务可通过“实际风控”查看实际杠杆与完整目标的批准结果。`
        : "";
    }

    if (data.error || !data.credentials_configured) {
      alertEl.textContent = data.error || "API 密钥未配置，无法获取账户保证金监控";
      alertEl.className = "inline-alert";
      alertEl.classList.remove("hidden");
      document.getElementById("cap-reasons-list").innerHTML =
        `<li class="reason-warn">${escapeHtml(alertEl.textContent)}</li>`;
      return;
    }

    if (data.safety_level === "critical" || data.safety_level === "danger") {
      alertEl.textContent = (data.safety_reasons || []).join("；") || data.safety_label;
      alertEl.className = "inline-alert alert-danger";
      alertEl.classList.remove("hidden");
    } else if (data.warning) {
      alertEl.textContent = data.warning;
      alertEl.className = "inline-alert";
      alertEl.classList.remove("hidden");
    } else {
      alertEl.classList.add("hidden");
    }

    updateAccountHealthUi(
      {
        total_equity_usd: data.total_equity_usd,
        available_margin_usd: data.available_margin_usd,
        margin_ratio: data.margin_ratio,
      },
      data.safety_level
    );

    // Gauge 1: Maintenance Margin Load
    const mmrPct = Math.min(100, Math.max(0, Number(data.mmr_utilization_pct || 0)));
    document.getElementById("cap-mgn-ratio-val").textContent =
      data.margin_ratio != null ? `${data.margin_ratio}x` : "无负债 (∞)";
    document.getElementById("cap-mmr-pct-val").textContent = `${data.mmr_utilization_pct ?? "0.0"}%`;
    const mmrBar = document.getElementById("cap-mmr-bar");
    mmrBar.style.width = `${mmrPct.toFixed(1)}%`;
    mmrBar.className = `gauge-fill ${
      data.safety_level === "critical" || data.safety_level === "danger"
        ? "gauge-fill-danger"
        : data.safety_level === "warning"
          ? "gauge-fill-warn"
          : "gauge-fill-ok"
    }`;
    const targetRatio = Number(data.params?.target_margin_ratio || 2);
    const targetPct = targetRatio > 0 ? Math.min(100, Math.max(0, 100 / targetRatio)) : 50;
    const marker = document.getElementById("cap-mmr-target-marker");
    marker.style.left = `${targetPct.toFixed(1)}%`;
    marker.title = `目标安全维持率 ${targetRatio.toFixed(2)}x (MMR负载 ${targetPct.toFixed(1)}%)`;

    document.getElementById("cap-liq-ratio-val").textContent = `${data.liquidation_margin_ratio || "1.00"}x`;
    document.getElementById("cap-liq-buffer-val").textContent = formatUsdNum(data.liquidation_buffer_usd);
    document.getElementById("cap-max-pump-val").textContent =
      data.max_survivable_pump_pct != null ? `+${data.max_survivable_pump_pct}%` : "∞ (无仓位)";

    // Gauge 2: IMR Stacked Bar
    const adjEq = Number(data.adjusted_equity_usd || 0);
    const imrUsd = Number(data.initial_margin_usd || 0);
    const resUsd = Number(data.reserve_margin_usd || 0);
    const depUsd = Number(data.deployable_margin_usd || 0);
    let usedPct = 0;
    let resPct = 0;
    let freePct = 0;
    if (adjEq > 0) {
      usedPct = Math.min(100, Math.max(0, (imrUsd / adjEq) * 100));
      const remPct = Math.max(0, 100 - usedPct);
      const availSum = Math.max(0.0001, resUsd + depUsd);
      const availShare = Math.min(remPct, (Math.max(0, Number(data.available_margin_usd || 0)) / adjEq) * 100);
      resPct = availShare * (resUsd / availSum);
      freePct = Math.max(0, availShare - resPct);
    }
    document.getElementById("cap-imr-pct-val").textContent = `${data.imr_utilization_pct ?? "0.0"}%`;
    document.getElementById("cap-avail-margin-val").textContent = formatUsdNum(data.available_margin_usd);
    document.getElementById("cap-imr-used-bar").style.width = `${usedPct.toFixed(1)}%`;
    document.getElementById("cap-imr-reserve-bar").style.width = `${resPct.toFixed(1)}%`;
    document.getElementById("cap-imr-free-bar").style.width = `${freePct.toFixed(1)}%`;
    document.getElementById("cap-imr-usd-val").textContent = formatUsdNum(data.initial_margin_usd);
    document.getElementById("cap-reserve-usd-val").textContent = formatUsdNum(data.reserve_margin_usd);
    document.getElementById("cap-deployable-margin-val").textContent = formatUsdNum(data.deployable_margin_usd);

    // 4 KPI cells
    document.getElementById("cap-eq-val").textContent =
      `${formatUsdNum(data.adjusted_equity_usd)} / ${formatUsdNum(data.total_equity_usd)}`;
    document.getElementById("cap-haircut-sub").textContent =
      `有效折算比 ${data.collateral_ratio_pct ?? "100.0"}% · 质押折扣损耗 ${formatUsdNum(data.collateral_haircut_usd)}`;

    document.getElementById("cap-lev-val").textContent =
      `${data.arb_leverage ?? "0.00"}x / ${data.gross_leverage ?? "0.00"}x`;
    document.getElementById("cap-lev-sub").textContent =
      `套利规模 ${formatUsdNum(data.total_arb_notional_usd)} · 借币杠杆 ${data.liability_leverage ?? "0.00"}x`;

    const deltaEl = document.getElementById("cap-delta-lev-val");
    deltaEl.textContent = `${data.net_delta_leverage ?? "0.00"}x (${formatUsdNum(data.abs_net_delta_usd)})`;
    deltaEl.className = `metric-val ${
      Number(data.net_delta_leverage || 0) >= 0.3
        ? "text-neg"
        : Number(data.net_delta_leverage || 0) >= 0.1
          ? "text-warn"
          : "text-pos"
    }`;
    document.getElementById("cap-delta-sub").textContent = `净有向偏差 ${formatUsdNum(data.net_delta_usd)}`;

    document.getElementById("cap-mmr-usd-val").textContent =
      `${formatUsdNum(data.maintenance_margin_usd)} (${data.empirical_portfolio_mmr_pct != null ? `${data.empirical_portfolio_mmr_pct}%` : "--"})`;
    const rateSrcLabel =
      data.mmr_rate_source === "custom"
        ? "自定义"
        : data.mmr_rate_source === "empirical"
          ? "持仓实测"
          : "默认";
    document.getElementById("cap-mmr-rate-sub").textContent =
      `测算费率(${rateSrcLabel}): 永续 ${data.effective_perp_mmr_pct ?? "1.50"}% · 借币 ${data.effective_margin_mmr_pct ?? "5.00"}%`;

    // Reasons list
    const reasonCls =
      data.safety_level === "critical" || data.safety_level === "danger"
        ? "reason-danger"
        : data.safety_level === "warning"
          ? "reason-warn"
          : "reason-safe";
    const reasons = data.safety_reasons || [];
    document.getElementById("cap-reasons-list").innerHTML =
      reasons.length > 0
        ? reasons.map((r) => `<li class="${reasonCls}">${escapeHtml(r)}</li>`).join("")
        : '<li class="reason-safe">账户处于安全区间</li>';

    // Breakdown grid
    document.getElementById("cap-usdt-free").textContent = formatUsdNum(data.free_usdt_usd);
    document.getElementById("cap-spot-long").textContent = formatUsdNum(data.total_spot_long_usd);
    document.getElementById("cap-spot-liab").textContent = formatUsdNum(data.total_spot_liability_usd);
    document.getElementById("cap-perp-notional").textContent = formatUsdNum(data.total_perp_notional_usd);
    document.getElementById("cap-ord-froz").textContent = formatUsdNum(data.order_frozen_margin_usd);
    document.getElementById("cap-active-rem").textContent = formatUsdNum(data.active_open_tasks_remaining_usdt);
  }

  async function loadAccountCapital(refresh = true) {
    const authModal = document.getElementById("auth-modal");
    if (authModal && !authModal.classList.contains("hidden")) {
      return null;
    }
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    let query;
    try {
      query = buildCapitalQueryString(refresh);
    } catch {
      return null;
    }
    state.capital.inFlight = true;
    try {
      const data = await apiFetch(withVenue(`/api/account/capital?${query}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return null;
      }
      renderAccountCapital(data);
      return data;
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        const alertEl = document.getElementById("cap-alert");
        if (alertEl) {
          alertEl.textContent = `资金监控更新失败: ${err.message}`;
          alertEl.className = "inline-alert alert-danger";
          alertEl.classList.remove("hidden");
        }
      }
      return null;
    } finally {
      state.capital.inFlight = false;
    }
  }

  function scheduleCapitalPoll() {
    if (state.capital.pollTimer) {
      clearTimeout(state.capital.pollTimer);
    }
    const hasActive = (state.tasks || []).some((t) => t.is_active);
    const delayMs = hasActive ? 5000 : 10000;
    state.capital.pollTimer = setTimeout(async () => {
      if (!document.hidden) {
        await loadAccountCapital(true);
      }
      scheduleCapitalPoll();
    }, delayMs);
  }

  function aoFmtUsdt(val, { signed = false, suffix = " USDT" } = {}) {
    if (val == null || val === "") return "--";
    const num = Number(val);
    if (!Number.isFinite(num)) return `${val}${suffix}`;
    const norm = Math.abs(num) < 1e-9 ? 0 : num;
    const digits = norm !== 0 && Math.abs(norm) < 0.01 ? 4 : 2;
    const absStr = Math.abs(norm).toLocaleString("en-US", {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
    if (norm < 0) return `-${absStr}${suffix}`;
    if (signed && norm > 0) return `+${absStr}${suffix}`;
    return `${absStr}${suffix}`;
  }

  function aoSignedClass(val) {
    if (val == null || val === "") return "";
    const n = Number(val);
    if (!Number.isFinite(n) || Math.abs(n) < 1e-9) return "";
    return n > 0 ? "text-pos" : "text-neg";
  }

  function aoInterestClass(val) {
    if (val == null || val === "") return "";
    const n = Number(val);
    if (!Number.isFinite(n) || Math.abs(n) < 1e-9) return "";
    return n > 0 ? "text-warn" : "text-pos";
  }

  function renderAccountOverview(data) {
    if (!data) return;
    state.accountOverview.lastData = data;
    state.accountOverview.lastFetchedMs = Date.now();

    const syncEl = document.getElementById("ao-sync-meta");
    if (syncEl) {
      const tsStr = data.generated_ts_ms
        ? new Date(Number(data.generated_ts_ms)).toLocaleTimeString()
        : "--";
      syncEl.textContent = `最近同步 ${tsStr}`;
    }

    const streamEl = document.getElementById("ao-stream-badge");
    if (streamEl) {
      if (data.stream_mode === "ws") {
        streamEl.textContent = "● WS 实时推送";
        streamEl.className = "tag mono ao-stream-ws";
      } else {
        streamEl.textContent = "REST 快照";
        streamEl.className = "tag mono";
      }
    }

    const warnEl = document.getElementById("ao-warning");
    if (warnEl) {
      const warnList = Array.isArray(data.warnings) ? data.warnings.filter(Boolean) : [];
      if (warnList.length > 0) {
        warnEl.textContent = warnList.join("；");
        warnEl.className = "inline-alert";
        warnEl.classList.remove("hidden");
      } else {
        warnEl.classList.add("hidden");
      }
    }

    const val = data.valuation || {};
    const pillEl = document.getElementById("ao-safety-pill");
    if (pillEl) {
      const lvl = val.safety_level || "unknown";
      const cls =
        lvl === "safe"
          ? "safety-safe"
          : lvl === "warning"
            ? "safety-warning"
            : lvl === "danger"
              ? "safety-danger"
              : lvl === "critical"
                ? "safety-critical"
                : "safety-unknown";
      pillEl.className = `badge ${cls}`;
      pillEl.textContent = val.safety_label || "未知";
    }

    const totalEl = document.getElementById("ao-total-usdt");
    if (totalEl) {
      totalEl.textContent =
        val.total_usdt != null ? aoFmtUsdt(val.total_usdt) : "-- USDT";
    }

    const metaEl = document.getElementById("ao-valuation-meta");
    if (metaEl) {
      const items = [];
      if (val.trading_equity_usdt != null) {
        items.push(`<span class="ao-meta-item">交易账户 <strong>${escapeHtml(aoFmtUsdt(val.trading_equity_usdt))}</strong></span>`);
      }
      if (val.funding_account_usdt != null && Number(val.funding_account_usdt) !== 0) {
        items.push(`<span class="ao-meta-item">资金账户 <strong>${escapeHtml(aoFmtUsdt(val.funding_account_usdt))}</strong></span>`);
      }
      if (val.earn_account_usdt != null && Number(val.earn_account_usdt) !== 0) {
        items.push(`<span class="ao-meta-item">理财账户 <strong>${escapeHtml(aoFmtUsdt(val.earn_account_usdt))}</strong></span>`);
      }
      if (val.classic_account_usdt != null && Number(val.classic_account_usdt) !== 0) {
        items.push(`<span class="ao-meta-item">经典账户 <strong>${escapeHtml(aoFmtUsdt(val.classic_account_usdt))}</strong></span>`);
      }
      if (val.trading_equity_usd != null) {
        items.push(`<span class="ao-meta-item">OKX 净值 <strong>${escapeHtml(aoFmtUsdt(val.trading_equity_usd, { suffix: " USD" }))}</strong></span>`);
      }
      if (val.usdt_usd_rate != null) {
        items.push(`<span class="ao-meta-item">USDT/USD <strong>${escapeHtml(val.usdt_usd_rate)}</strong></span>`);
      }
      if (val.unrealized_pnl_usd != null) {
        items.push(`<span class="ao-meta-item">未实现盈亏 <strong class="${aoSignedClass(val.unrealized_pnl_usd)}">${escapeHtml(aoFmtUsdt(val.unrealized_pnl_usd, { signed: true, suffix: " USD" }))}</strong></span>`);
      }
      if (val.accrued_unpaid_interest_usdt != null && Number(val.accrued_unpaid_interest_usdt) > 0) {
        items.push(`<span class="ao-meta-item">未结累计利息 <strong class="text-warn">${escapeHtml(aoFmtUsdt(val.accrued_unpaid_interest_usdt))}</strong></span>`);
      }
      metaEl.innerHTML = items.length > 0 ? items.join("") : "<span>暂无账户估值明细</span>";
    }

    // Yesterday
    const y = data.yesterday || {};
    const yWinEl = document.getElementById("ao-yday-window");
    if (yWinEl) yWinEl.textContent = y.date ? `${y.date}（北京时间）` : "--";
    const yRoeEl = document.getElementById("ao-yday-roe");
    if (yRoeEl) {
      if (y.daily_roe_pct != null) {
        yRoeEl.textContent = `日化 ${formatSignedPct(y.daily_roe_pct, 2)} · 年化 ${formatSignedPct(y.annualized_roe_pct, 2)}`;
        yRoeEl.classList.remove("hidden");
      } else {
        yRoeEl.classList.add("hidden");
      }
    }
    const yFundEl = document.getElementById("ao-yday-funding");
    if (yFundEl) {
      yFundEl.textContent = aoFmtUsdt(y.funding_usdt, { signed: true });
      yFundEl.className = `metric-val ${aoSignedClass(y.funding_usdt)}`;
    }
    const yIntEl = document.getElementById("ao-yday-interest");
    if (yIntEl) {
      yIntEl.textContent = aoFmtUsdt(y.interest_usdt);
      yIntEl.className = `metric-val ${aoInterestClass(y.interest_usdt)}`;
    }
    const yNetEl = document.getElementById("ao-yday-net");
    if (yNetEl) {
      yNetEl.textContent = aoFmtUsdt(y.net_pnl_usdt, { signed: true });
      yNetEl.className = `metric-val ${aoSignedClass(y.net_pnl_usdt)}`;
    }
    const yFeeEl = document.getElementById("ao-yday-fee-note");
    if (yFeeEl) {
      if (y.trading_fee_usdt != null && Number(y.trading_fee_usdt) !== 0) {
        yFeeEl.textContent = `系统成交手续费 ${aoFmtUsdt(y.trading_fee_usdt)} · 扣费后净盈亏 ${aoFmtUsdt(y.net_after_fees_usdt, { signed: true })}`;
        yFeeEl.classList.remove("hidden");
      } else {
        yFeeEl.classList.add("hidden");
      }
    }
    const yCoins = Array.isArray(y.coins) ? y.coins : [];
    const yMetaEl = document.getElementById("ao-yday-drawer-meta");
    if (yMetaEl) yMetaEl.textContent = `${yCoins.length} 个币种`;
    const yTbody = document.getElementById("ao-yday-tbody");
    const yTfoot = document.getElementById("ao-yday-tfoot");
    if (yTbody) {
      if (yCoins.length === 0) {
        yTbody.innerHTML = '<tr><td colspan="5" class="empty-cell">昨日无资金费或借息流水</td></tr>';
        if (yTfoot) yTfoot.innerHTML = "";
      } else {
        yTbody.innerHTML = yCoins
          .map((c) => {
            const statusTag = c.is_active_position
              ? '<span class="tag tag-info">持仓中</span>'
              : '<span class="tag">已平仓</span>';
            const fTitle = c.funding_count ? ` title="结算 ${escapeHtml(c.funding_count)} 笔"` : "";
            const iParts = [];
            if (c.interest_count) iParts.push(`计息 ${c.interest_count} 次`);
            if (c.interest_coin != null) iParts.push(`原币 ${c.interest_coin} ${c.base_ccy}`);
            const iTitle = iParts.length > 0 ? ` title="${escapeHtml(iParts.join(" · "))}"` : "";
            return `<tr>
              <td class="mono"><strong>${escapeHtml(c.base_ccy)}</strong></td>
              <td class="num mono ${aoSignedClass(c.funding_usdt)}"${fTitle}>${escapeHtml(aoFmtUsdt(c.funding_usdt, { signed: true }))}</td>
              <td class="num mono ${aoInterestClass(c.interest_usdt)}"${iTitle}>${escapeHtml(aoFmtUsdt(c.interest_usdt))}</td>
              <td class="num mono ${aoSignedClass(c.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(c.net_pnl_usdt, { signed: true }))}</td>
              <td>${statusTag}</td>
            </tr>`;
          })
          .join("");
        if (yTfoot) {
          yTfoot.innerHTML = `<tr>
            <td>合计 (${yCoins.length})</td>
            <td class="num mono ${aoSignedClass(y.funding_usdt)}">${escapeHtml(aoFmtUsdt(y.funding_usdt, { signed: true }))}</td>
            <td class="num mono ${aoInterestClass(y.interest_usdt)}">${escapeHtml(aoFmtUsdt(y.interest_usdt))}</td>
            <td class="num mono ${aoSignedClass(y.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(y.net_pnl_usdt, { signed: true }))}</td>
            <td></td>
          </tr>`;
        }
      }
    }

    // Last 4H
    const l4 = data.last_4h || {};
    const l4WinEl = document.getElementById("ao-last4h-window");
    if (l4WinEl) l4WinEl.textContent = l4.window_label || "--";
    const l4FundEl = document.getElementById("ao-last4h-funding");
    if (l4FundEl) {
      l4FundEl.textContent = aoFmtUsdt(l4.funding_usdt, { signed: true });
      l4FundEl.className = `metric-val ${aoSignedClass(l4.funding_usdt)}`;
    }
    const l4IntEl = document.getElementById("ao-last4h-interest");
    if (l4IntEl) {
      l4IntEl.textContent = aoFmtUsdt(l4.interest_usdt);
      l4IntEl.className = `metric-val ${aoInterestClass(l4.interest_usdt)}`;
    }
    const l4NetEl = document.getElementById("ao-last4h-net");
    if (l4NetEl) {
      l4NetEl.textContent = aoFmtUsdt(l4.net_pnl_usdt, { signed: true });
      l4NetEl.className = `metric-val ${aoSignedClass(l4.net_pnl_usdt)}`;
    }
    const l4Coins = Array.isArray(l4.coins) ? l4.coins : [];
    const l4MetaEl = document.getElementById("ao-last4h-drawer-meta");
    if (l4MetaEl) l4MetaEl.textContent = `${l4Coins.length} 个币种`;
    const l4Tbody = document.getElementById("ao-last4h-tbody");
    const l4Tfoot = document.getElementById("ao-last4h-tfoot");
    if (l4Tbody) {
      if (l4Coins.length === 0) {
        l4Tbody.innerHTML = '<tr><td colspan="4" class="empty-cell">上个 4H 窗口无资金费或借息流水</td></tr>';
        if (l4Tfoot) l4Tfoot.innerHTML = "";
      } else {
        l4Tbody.innerHTML = l4Coins
          .map((c) => {
            const cyc = c.interval_hours ? ` <span class="tag">${escapeHtml(c.interval_hours)}H</span>` : "";
            const fTitle = c.funding_count ? ` title="结算 ${escapeHtml(c.funding_count)} 笔"` : "";
            const iParts = [];
            if (c.interest_count) iParts.push(`计息 ${c.interest_count} 次`);
            if (c.interest_coin != null) iParts.push(`原币 ${c.interest_coin} ${c.base_ccy}`);
            const iTitle = iParts.length > 0 ? ` title="${escapeHtml(iParts.join(" · "))}"` : "";
            return `<tr>
              <td class="mono"><strong>${escapeHtml(c.base_ccy)}</strong>${cyc}</td>
              <td class="num mono ${aoSignedClass(c.funding_usdt)}"${fTitle}>${escapeHtml(aoFmtUsdt(c.funding_usdt, { signed: true }))}</td>
              <td class="num mono ${aoInterestClass(c.interest_usdt)}"${iTitle}>${escapeHtml(aoFmtUsdt(c.interest_usdt))}</td>
              <td class="num mono ${aoSignedClass(c.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(c.net_pnl_usdt, { signed: true }))}</td>
            </tr>`;
          })
          .join("");
        if (l4Tfoot) {
          l4Tfoot.innerHTML = `<tr>
            <td>合计 (${l4Coins.length})</td>
            <td class="num mono ${aoSignedClass(l4.funding_usdt)}">${escapeHtml(aoFmtUsdt(l4.funding_usdt, { signed: true }))}</td>
            <td class="num mono ${aoInterestClass(l4.interest_usdt)}">${escapeHtml(aoFmtUsdt(l4.interest_usdt))}</td>
            <td class="num mono ${aoSignedClass(l4.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(l4.net_pnl_usdt, { signed: true }))}</td>
          </tr>`;
        }
      }
    }

    // Next 4H
    const n4 = data.next_4h || {};
    const n4WinEl = document.getElementById("ao-next4h-window");
    if (n4WinEl) n4WinEl.textContent = n4.window_label || "--";
    const n4CdEl = document.getElementById("ao-next4h-countdown");
    if (n4CdEl) {
      n4CdEl.setAttribute("data-next-funding-ts", n4.settle_ts_ms ? String(n4.settle_ts_ms) : "");
      refreshCountdowns();
    }
    const n4FundEl = document.getElementById("ao-next4h-funding");
    if (n4FundEl) {
      n4FundEl.textContent = aoFmtUsdt(n4.funding_usdt, { signed: true });
      n4FundEl.className = `metric-val ${aoSignedClass(n4.funding_usdt)}`;
    }
    const n4IntEl = document.getElementById("ao-next4h-interest");
    if (n4IntEl) {
      n4IntEl.textContent = aoFmtUsdt(n4.interest_usdt);
      n4IntEl.className = `metric-val ${aoInterestClass(n4.interest_usdt)}`;
    }
    const n4NetEl = document.getElementById("ao-next4h-net");
    if (n4NetEl) {
      n4NetEl.textContent = aoFmtUsdt(n4.net_pnl_usdt, { signed: true });
      n4NetEl.className = `metric-val ${aoSignedClass(n4.net_pnl_usdt)}`;
    }
    const n4DefEl = document.getElementById("ao-next4h-deferred-note");
    if (n4DefEl) {
      if (Number(n4.deferred_8h_count || 0) > 0) {
        n4DefEl.textContent = `注：另有 ${n4.deferred_8h_count} 个 8H 币种将在本 4H 窗口之后结算，下笔预计资金费 ${aoFmtUsdt(n4.deferred_next_funding_usdt, { signed: true })}`;
        n4DefEl.classList.remove("hidden");
      } else {
        n4DefEl.classList.add("hidden");
      }
    }
    const n4Coins = Array.isArray(n4.coins) ? n4.coins : [];
    const n4MetaEl = document.getElementById("ao-next4h-drawer-meta");
    if (n4MetaEl) n4MetaEl.textContent = `${n4Coins.length} 个币种`;
    const n4Tbody = document.getElementById("ao-next4h-tbody");
    const n4Tfoot = document.getElementById("ao-next4h-tfoot");
    if (n4Tbody) {
      if (n4Coins.length === 0) {
        n4Tbody.innerHTML = '<tr><td colspan="5" class="empty-cell">当前无预计资金费或借币利息持仓</td></tr>';
        if (n4Tfoot) n4Tfoot.innerHTML = "";
      } else {
        n4Tbody.innerHTML = n4Coins
          .map((c) => {
            const cyc = c.interval_hours ? ` <span class="tag">${escapeHtml(c.interval_hours)}H</span>` : "";
            const deferredHint =
              !c.settles_in_window && c.next_settlement_est_usdt != null
                ? `<div class="kpi-label">本4H不结 · 下笔 ${escapeHtml(aoFmtUsdt(c.next_settlement_est_usdt, { signed: true }))}</div>`
                : "";
            const fTitle = c.funding_rate_pct != null ? ` title="当期费率 ${escapeHtml(c.funding_rate_pct)}%"` : "";
            const iParts = [];
            if (c.borrow_apr_pct != null) iParts.push(`借币年化 ${c.borrow_apr_pct}%`);
            if (c.remaining_interest_hours != null) iParts.push(`待计息 ${c.remaining_interest_hours}h`);
            const iTitle = iParts.length > 0 ? ` title="${escapeHtml(iParts.join(" · "))}"` : "";
            return `<tr>
              <td class="mono"><strong>${escapeHtml(c.base_ccy)}</strong>${cyc}${deferredHint}</td>
              <td class="num mono">${escapeHtml(c.arb_notional_usdt != null ? aoFmtUsdt(c.arb_notional_usdt, { suffix: " U" }) : "--")}</td>
              <td class="num mono ${aoSignedClass(c.funding_usdt)}"${fTitle}>${escapeHtml(aoFmtUsdt(c.funding_usdt, { signed: true }))}</td>
              <td class="num mono ${aoInterestClass(c.interest_usdt)}"${iTitle}>${escapeHtml(aoFmtUsdt(c.interest_usdt))}</td>
              <td class="num mono ${aoSignedClass(c.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(c.net_pnl_usdt, { signed: true }))}</td>
            </tr>`;
          })
          .join("");
        if (n4Tfoot) {
          n4Tfoot.innerHTML = `<tr>
            <td>合计 (${n4Coins.length})</td>
            <td></td>
            <td class="num mono ${aoSignedClass(n4.funding_usdt)}">${escapeHtml(aoFmtUsdt(n4.funding_usdt, { signed: true }))}</td>
            <td class="num mono ${aoInterestClass(n4.interest_usdt)}">${escapeHtml(aoFmtUsdt(n4.interest_usdt))}</td>
            <td class="num mono ${aoSignedClass(n4.net_pnl_usdt)}">${escapeHtml(aoFmtUsdt(n4.net_pnl_usdt, { signed: true }))}</td>
          </tr>`;
        }
      }
    }
  }

  async function loadAccountOverview(refresh = false) {
    if (!refresh && state.accountOverview.inFlight) return null;
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    state.accountOverview.inFlight = true;
    const btn = document.getElementById("btn-refresh-account-overview");
    if (btn) btn.disabled = true;
    try {
      const data = await apiFetch(
        withVenue(`/api/account/overview?refresh=${refresh ? "true" : "false"}`, reqVenue)
      );
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return null;
      }
      renderAccountOverview(data);
      return data;
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        const warnEl = document.getElementById("ao-warning");
        if (warnEl) {
          warnEl.textContent = `账户资产与盈亏加载失败: ${err.message}`;
          warnEl.className = "inline-alert alert-danger";
          warnEl.classList.remove("hidden");
        }
      }
      return null;
    } finally {
      state.accountOverview.inFlight = false;
      if (btn) btn.disabled = false;
    }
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

  function signedRateColorClass(val) {
    if (val == null || val === "") return "";
    const n = Number(val);
    if (!Number.isFinite(n) || n === 0) return "";
    return n > 0 ? "text-pos" : "text-neg";
  }

  function resolveBasisVisual(premiumPct, { direction = null, action = "open", basisFloatingPnlUsd = null } = {}) {
    if (premiumPct == null || premiumPct === "") {
      return { cls: "", word: "平水", shortWord: "平水", tag: "", favorable: null };
    }
    const n = Number(premiumPct);
    if (!Number.isFinite(n)) {
      return { cls: "", word: "--", shortWord: "--", tag: "", favorable: null };
    }
    const word = n < 0 ? "永续贴水" : n > 0 ? "永续升水" : "平水";
    const shortWord = n < 0 ? "贴水" : n > 0 ? "升水" : "平水";

    if (action === "holding" || basisFloatingPnlUsd != null) {
      const floatN = basisFloatingPnlUsd != null ? Number(basisFloatingPnlUsd) : NaN;
      const cls = !Number.isFinite(floatN) || floatN === 0 ? "" : floatN > 0 ? "text-pos" : "text-neg";
      return { cls, word, shortWord, tag: word, favorable: Number.isFinite(floatN) ? floatN >= 0 : null };
    }

    if (n === 0 || (direction !== "positive" && direction !== "negative")) {
      return { cls: "", word, shortWord, tag: word, favorable: null };
    }
    const isNeg = direction === "negative";
    const isOpen = action !== "close";
    const favorable = isOpen
      ? (isNeg ? n < 0 : n > 0)
      : (isNeg ? n > 0 : n < 0);
    const dirText = isNeg ? "反套" : "正套";
    const actText = isOpen ? "开" : "平";
    const outcomeText = favorable ? "有利" : "亏损";
    return {
      cls: favorable ? "text-pos" : "text-neg",
      word,
      shortWord,
      tag: `${shortWord} · ${actText}${dirText}${outcomeText}`,
      favorable,
    };
  }

  function formatSignedUsdAmount(val) {
    if (val == null || val === "") return "--";
    const num = Number(val);
    if (!Number.isFinite(num)) return String(val);
    const fixed = Math.abs(num).toFixed(2);
    if (num > 0) return `+${fixed} U`;
    if (num < 0) return `-${fixed} U`;
    return "0.00 U";
  }

  function formatBpsCompact(val) {
    if (val == null || val === "") return "--";
    const num = Number(val);
    if (!Number.isFinite(num)) return String(val);
    const sign = num > 0 ? "+" : "";
    return `${sign}${num.toFixed(1)}bp`;
  }

  function portfolioColumns(venue = state.venue) {
    return venue === "okx" ? 9 : 6;
  }

  function portfolioBasis(p) {
    const scope = p.basis_pnl_scope || "unavailable";
    const hasEntry = (scope === "full" || scope === "partial") && p.entry_premium_pct != null;
    const visual = resolveBasisVisual(p.premium_pct, {
      direction: p.direction,
      action: "holding",
      basisFloatingPnlUsd: hasEntry ? p.basis_floating_pnl_usd : null,
    });
    return { scope, hasEntry, cls: visual.cls };
  }

  function renderPortfolioBasisCell(p) {
    const { scope, hasEntry, cls } = portfolioBasis(p);
    const tip = [
      p.entry_spot_vwap != null || p.entry_perp_vwap != null
        ? `开仓现均 ${p.entry_spot_vwap ?? "--"} / 约均 ${p.entry_perp_vwap ?? "--"}` : "",
      p.spot_price != null || p.perp_price != null
        ? `当前现价 ${p.spot_price ?? "--"} / 约价 ${p.perp_price ?? "--"}（买卖中间价）` : "",
      hasEntry ? "左边是开仓实际成交价差，右边按当前中间价计算；刚开仓时两者的差额主要是盘口买卖价差，不是行情变动" : "",
      p.basis_pnl_note,
    ].filter(Boolean).join("\n");
    const current = `<strong class="${cls}">${escapeHtml(formatSignedPct(p.premium_pct, 2))}</strong>`;
    const chartBtn = p.spot_symbol && p.perp_symbol
      ? `<button type="button" class="btn btn-ghost btn-open-premium" title="查看历史溢价曲线" data-spot="${escapeHtml(p.spot_symbol)}" data-perp="${escapeHtml(p.perp_symbol)}" data-dir="${escapeHtml(p.direction || "")}">曲线</button>`
      : "";
    const partial = scope === "partial"
      ? `<span class="pf-partial" title="${escapeHtml(p.basis_pnl_note || "部分开仓成本未核实")}" aria-label="部分开仓成本未核实">⚠</span>` : "";
    const entry = hasEntry ? escapeHtml(formatSignedPct(p.entry_premium_pct, 2)) : "未核实";
    const pnl = hasEntry
      ? `浮盈亏 <span class="${signedRateColorClass(p.basis_floating_pnl_usd)}">${escapeHtml(formatSignedUsdAmount(p.basis_floating_pnl_usd))}</span>`
      : scope === "unpaired" ? "无配对仓位" : "开仓成本未核实";
    return `<div class="pf-main" title="${escapeHtml(tip)}">${partial}<span class="pf-entry">${entry}</span><span class="pf-arrow">→</span>${current}</div>
      <div class="pf-sub">${pnl}${chartBtn}</div>`;
  }

  // Secondary figures live in a second row, so the trading row stays two lines tall.
  function renderPortfolioDetail(p) {
    const item = (label, html, title = "") =>
      `<div title="${escapeHtml(title)}"><dt>${label}</dt><dd>${html}</dd></div>`;
    const text = (value, unit = "") => value == null || value === "" ? "--" : escapeHtml(value) + unit;
    const group = (name, ...items) =>
      `<section><h3>${name}</h3><dl>${items.filter(Boolean).join("")}</dl></section>`;
    const leg = (label, usd, base) =>
      item(label, text(usd, " U"), `${base} ${p.base_ccy} · 参考价 ${p.mark_price} USDT`);

    const { scope, hasEntry, cls } = portfolioBasis(p);
    const percentile = p.premium_7d_percentile != null
      ? ` <span class="percentile-badge" title="7日历史分位">P${escapeHtml(p.premium_7d_percentile)}</span>` : "";
    const range = p.premium_7d_min_pct != null && p.premium_7d_max_pct != null
      ? `7d 区间: ${formatSignedPct(p.premium_7d_min_pct)} ~ ${formatSignedPct(p.premium_7d_max_pct)}` : "";
    const recovering = Number(p.entry_basis_pnl_usdt) > 0 && !p.is_rate_inverted &&
      p.net_apr_pct != null && Number(p.net_apr_pct) > 0 && Number(p.basis_floating_pnl_usd) < 0;
    const gain = p.close_mm_gain_pp;
    const okx = state.venue === "okx";
    const missing = "待核实";
    const pct = value => value == null ? missing : escapeHtml(value) + "%";
    const tier = tierSummary(p);
    const tierNo = (no) => no == null ? "" : `<small>第 ${escapeHtml(no)} 档</small> `;

    return `<div class="pf-detail-grid">
      ${group("仓位",
        leg("现货", p.spot_notional_usdt, p.spot_base),
        leg("合约", p.perp_notional_usdt, p.perp_base),
        leg("负债", p.spot_liability_usdt, p.spot_liability_base),
        item("净偏差", `${text(p.net_delta_base)} ${escapeHtml(p.base_ccy)}`))}
      ${group("费率与借币",
        item("资金费 / 预测", `${text(p.funding_rate_pct, "%")} / ${text(p.predicted_rate_pct, "%")}`),
        item("借币年化", text(p.borrow_apr_pct, "%")),
        item("距离结算", `<span data-next-funding-ts="${escapeHtml(p.next_funding_ts_ms || "")}">${formatCountdown(p.next_funding_ts_ms)}</span>`),
        item("可借库存", renderPortfolioBorrowInventory(p)))}
      ${group("基差",
        item("开仓 → 当前", `${hasEntry ? escapeHtml(formatBpsCompact(p.entry_premium_bps)) : "未核实"} → <span class="${cls}">${escapeHtml(formatBpsCompact(p.premium_bps))}</span>`),
        hasEntry && item("平水 (0%) 可赚", `<span class="${signedRateColorClass(p.entry_basis_pnl_usdt)}">${escapeHtml(formatSignedUsdAmount(p.entry_basis_pnl_usdt))}</span>`),
        item("24h / 7d 均值", `${escapeHtml(formatSignedPct(p.premium_24h_avg_pct, 2))} / ${escapeHtml(formatSignedPct(p.premium_7d_avg_pct, 2))}${percentile}`, range),
        scope === "partial" && p.basis_coverage_pct != null && item("成本已核实", `<span class="text-warn">${escapeHtml(p.basis_coverage_pct)}%</span>`, p.basis_pnl_note || ""),
        recovering && `<div class="pf-detail-note">${p.direction === "negative" ? "贴水" : "升水"}扩大浮亏 · 待费率收敛可回血</div>`)}
      ${okx ? group("维持保证金",
        item("借币 / 永续档位", `${tierNo(p.loan_tier)}${pct(p.loan_mm_pct)} / ${tierNo(p.swap_tier)}${pct(p.swap_mm_pct)}`, tier?.legs || "按当前实际持仓所在档位计算"),
        tier && item("本档还能加", `${tier.room} U`, "单边金额。超过后整仓按下一档计算保证金"),
        tier && !tier.last && item("再加会升到", `${pct(p.tier_next_pct)} · 多占 ${wholeUnits(p.tier_jump_usd)} USD`, "仅升档本身多占的维持保证金，不含新加的仓位"),
        p.tier_cut_usdt != null && item("减仓可降到", `${pct(p.tier_cut_pct)} · 减 ${wholeUnits(p.tier_cut_usdt)} U 释放 ${wholeUnits(p.tier_cut_freed_usd)} USD`, "减掉这么多后整仓降一档"),
        item("占账户总额", pct(p.maintenance_share_pct), "占账户全部维持保证金的比例"),
        item("全平后 MM 变化", gain == null ? (p.close_mm_unbounded ? "无剩余占用" : missing)
          : `<span class="${aoSignedClass(gain)}">${Number(gain) > 0 ? "+" : ""}${escapeHtml(gain)} 个百分点</span>`, p.margin_note || "")) : ""}
    </div>`;
  }

  function renderPremiumCell(item, opts = {}) {
    if (item.premium_pct == null) {
      return '<span class="kpi-label">--</span>';
    }
    const vis = resolveBasisVisual(item.premium_pct, {
      direction: opts.direction ?? item.direction,
      action: opts.action ?? "open",
      basisFloatingPnlUsd: opts.basisFloatingPnlUsd ?? null,
    });
    const tip = `现货参考价: ${item.spot_price ?? "--"} / 合约参考价: ${item.perp_price ?? "--"}`;
    return `
      <div class="${vis.cls}" title="${escapeHtml(tip)}">
        <strong>${escapeHtml(formatSignedPct(item.premium_pct))}</strong>
      </div>
      <div class="premium-sub">${escapeHtml(formatSignedBps(item.premium_bps))}</div>
      ${vis.tag ? `<div class="basis-polarity-sub ${vis.cls}">${escapeHtml(vis.tag)}</div>` : ""}
    `;
  }

  let taskEntryBasisConfirmed = false;
  let marketSnipeBasisConfirmed = false;

  function renderEntryBasisBanner(containerEl, submitBtnEl, data, {
    action = "open",
    checkboxId = "entry-basis-confirm-check",
    confirmed = false,
    onToggle = null,
  } = {}) {
    if (!containerEl) return;
    const isClose = action === "close";
    if (!data || data.est_effective_basis_bps == null || data.est_net_open_start_usdt == null) {
      containerEl.className = "entry-basis-banner hidden";
      containerEl.innerHTML = "";
      if (submitBtnEl) submitBtnEl.disabled = false;
      return;
    }

    const effBps = Number(data.est_effective_basis_bps);
    const premBps = Number(data.est_market_premium_bps ?? 0);
    const spreadU = Number(data.est_entry_spread_pnl_usdt ?? 0);
    const feeU = Number(data.est_open_fee_usdt ?? 0);
    const netStartU = Number(data.est_net_open_start_usdt);
    const hours = data.est_open_breakeven_hours != null ? Number(data.est_open_breakeven_hours) : null;
    const netApr = data.est_net_apr_pct != null ? Number(data.est_net_apr_pct) : null;
    const inverted = (netApr != null && netApr <= 0) || data.est_open_breakeven_note === "息差倒挂无法回本";

    const premWord = premBps < 0 ? "贴水" : premBps > 0 ? "升水" : "平水";
    const premBpsText = `${premBps > 0 ? "+" : ""}${premBps.toFixed(2)} bps`;
    const absSpreadText = Math.abs(spreadU).toFixed(2);
    const signedSpreadText = `${spreadU >= 0 ? "+" : "-"}${absSpreadText}`;
    const feeText = feeU.toFixed(2);
    const absNetText = Math.abs(netStartU).toFixed(2);
    const signedNetText = `${netStartU >= 0 ? "+" : "-"}${absNetText}`;

    const isDanger = !isClose && (effBps < -10 || (hours != null && hours > 36) || inverted);
    const isGood = effBps > 0 && netStartU >= 0;

    let cls = "banner-warn";
    let html = "";
    if (isGood) {
      cls = "banner-good";
      html = `<strong>🟢 ${isClose ? "平仓基差有利" : "开仓基差有利"}：</strong>永续${premWord} ${escapeHtml(premBpsText)}（高卖低买锁盈 +${escapeHtml(absSpreadText)} U，已覆盖手续费 ${escapeHtml(feeText)} U，净赚 +${escapeHtml(absNetText)} U 起步）`;
    } else if (isDanger) {
      cls = "banner-danger";
      const backText = inverted
        ? "息差倒挂无法回本"
        : hours != null
          ? `需白打工 ${(hours / 24).toFixed(1)} 天回本`
          : "回本周期暂不可用";
      html = `<strong>🔴 逆向基差警告：</strong>当前永续${premWord} ${escapeHtml(premBpsText)}！此时建仓入场即先亏 ${escapeHtml(absSpreadText)} U 基差 + ${escapeHtml(feeText)} U 手续费（合计净起步 ${escapeHtml(signedNetText)} U，${escapeHtml(backText)}）！`;
      html += `<div><label class="basis-confirm-check"><input type="checkbox" id="${escapeHtml(checkboxId)}" ${confirmed ? "checked" : ""} />我已知晓当前逆向基差损耗，确认强行建仓</label></div>`;
    } else {
      cls = "banner-warn";
      const backText = inverted
        ? "息差倒挂无法回本"
        : hours != null
          ? `按当前净息差约 ${hours.toFixed(1)} 小时回本`
          : "净息差暂不可用";
      html = `<strong>🟡 ${isClose ? "平仓起步磨损" : "开仓起步磨损"}：</strong>预计永续${premWord} ${escapeHtml(premBpsText)}（入场价差 ${escapeHtml(signedSpreadText)} U − 手续费 ${escapeHtml(feeText)} U = 净成本 ${escapeHtml(absNetText)} U，${escapeHtml(backText)}）`;
    }

    containerEl.className = `entry-basis-banner ${cls}`;
    containerEl.innerHTML = html;

    if (isDanger) {
      const box = containerEl.querySelector(`#${checkboxId}`);
      if (box) {
        box.addEventListener("change", () => {
          if (typeof onToggle === "function") onToggle(box.checked);
          if (submitBtnEl) submitBtnEl.disabled = !box.checked;
        });
      }
      if (submitBtnEl) submitBtnEl.disabled = !confirmed;
    } else if (submitBtnEl) {
      submitBtnEl.disabled = false;
    }
  }

  function renderLockedEntryBasisBadge(item) {
    if (!item || item.locked_basis_status == null) return "";
    if (item.locked_basis_status !== "locked" || item.locked_entry_spread_pnl_usdt == null) {
      return `<div class="locked-basis-badge locked-pending">⏳ 开仓基差：${escapeHtml(item.locked_basis_note || "待双腿成交后确认")}</div>`;
    }
    const premBps = Number(item.locked_entry_premium_bps ?? 0);
    const premText = `${premBps > 0 ? "+" : ""}${premBps.toFixed(2)} bps`;
    const spotText = item.locked_spot_vwap ?? "--";
    const perpText = item.locked_perp_vwap ?? "--";
    const spreadU = Number(item.locked_entry_spread_pnl_usdt);
    const isGood = spreadU >= 0;
    const spreadText = `${isGood ? "+" : "-"}${Math.abs(spreadU).toFixed(2)} U`;
    let tail = "";
    if (item.locked_open_fee_usdt != null && item.locked_net_open_start_usdt != null) {
      const feeText = Number(item.locked_open_fee_usdt).toFixed(2);
      const netU = Number(item.locked_net_open_start_usdt);
      const netText = `${netU >= 0 ? "+" : "-"}${Math.abs(netU).toFixed(2)} U`;
      tail = isGood
        ? `（扣手续费 ${feeText} U 后净起步 ${netText}）`
        : `（含手续费 ${feeText} U 后净起步 ${netText}）`;
    } else {
      tail = `（${item.locked_basis_note || "手续费暂未折算"}）`;
    }
    const label = isGood ? `🎯 开仓基差已锁定：${premText}` : `⚠️ 开仓基差损耗：${premText}`;
    const pnlLabel = isGood ? `入场锁盈 ${spreadText}` : `入场损耗 ${spreadText}`;
    return `<div class="locked-basis-badge ${isGood ? "locked-good" : "locked-bad"}">${escapeHtml(`${label}（现均 ${spotText} / 约均 ${perpText}）｜${pnlLabel}${tail}`)}</div>`;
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
        openPremiumModal(btn.dataset.spot, btn.dataset.perp, "7d", btn.dataset.dir || null);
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

      const pmDir = state.premiumModal.direction || null;
      const curVis = resolveBasisVisual(data.current_premium_pct, { direction: pmDir, action: "open" });
      const curEl = document.getElementById("pm-kpi-current");
      curEl.className = `metric-val ${curVis.cls}`;
      curEl.textContent =
        data.current_premium_pct != null
          ? `${curVis.word} ${formatSignedPct(data.current_premium_pct)} (${formatSignedBps(data.current_premium_bps)})`
          : "--";

      document.getElementById("pm-kpi-prices").textContent =
        `${data.current_spot_price ?? "--"} / ${data.current_perp_price ?? "--"}`;

      const avgVis = resolveBasisVisual(data.avg_premium_pct, { direction: pmDir, action: "open" });
      const avgEl = document.getElementById("pm-kpi-avg");
      avgEl.className = `metric-val ${avgVis.cls}`;
      avgEl.textContent =
        data.avg_premium_pct != null
          ? `${formatSignedPct(data.avg_premium_pct)} (${formatSignedBps(data.avg_premium_bps)})`
          : "--";

      const medVis = resolveBasisVisual(data.median_premium_pct, { direction: pmDir, action: "open" });
      const medEl = document.getElementById("pm-kpi-median");
      medEl.className = `metric-val ${medVis.cls}`;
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
              <td class="num ${resolveBasisVisual(p.premium_pct, { direction: pmDir, action: "open" }).cls}">${escapeHtml(formatSignedPct(p.premium_pct))}</td>
              <td class="num ${resolveBasisVisual(p.premium_pct, { direction: pmDir, action: "open" }).cls}">${escapeHtml(formatSignedBps(p.premium_bps))}</td>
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

  function openPremiumModal(spotSymbol, perpSymbol, initialWindow = "7d", direction = null) {
    state.premiumModal.open = true;
    state.premiumModal.spotSymbol = spotSymbol;
    state.premiumModal.perpSymbol = perpSymbol;
    state.premiumModal.window = initialWindow;
    state.premiumModal.direction = direction || null;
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
          mode: btn.dataset.mode || "opportunity",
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
      dm.oppLoaded = true;

      if (dm.mode !== "position") {
        document.getElementById("dm-title").textContent = `${data.perp_symbol} 费率历史与开仓成本测算`;
      }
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
      rateEl.className = `metric-val ${signedRateColorClass(data.current_funding_rate_pct)}`;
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

      const winLabels = {
        "6h": "近 6 小时 (6h)",
        "1d": "近 1 天 (1d)",
        "3d": "近 3 天 (3d)",
        "7d": "近 7 天 (7d)",
      };
      const allWindows = data.window_6h ? [data.window_6h, ...(data.windows || [])] : (data.windows || []);
      document.getElementById("dm-windows-tbody").innerHTML = allWindows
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
          const pureDays = s.pure_funding_breakeven_days != null ? `${s.pure_funding_breakeven_days} 天` : "无法回本";
          const unchangedDays = s.basis_unchanged_breakeven_days != null ? `${s.basis_unchanged_breakeven_days} 天` : "无法回本";
          const convergeDays =
            s.basis_converge_projected_days != null
              ? `${s.basis_converge_projected_days} 天${s.basis_converge_note ? ` (${s.basis_converge_note})` : ""}`
              : ce.open_net_with_basis_bps == null
                ? "--"
                : "无法回本";
          const stressDays = s.basis_stress_breakeven_days != null ? `${s.basis_stress_breakeven_days} 天` : "无法回本";
          return `
            <tr>
              <td><strong>${escapeHtml(s.label)}</strong></td>
              <td class="num ${posCls}">${escapeHtml(s.net_apr_pct)}%</td>
              <td class="num ${posCls}">${escapeHtml(formatSignedBps(s.daily_net_bps))} / ${escapeHtml(s.daily_net_profit_usdt)} U</td>
              <td class="num">${escapeHtml(pureDays)}</td>
              <td class="num">${escapeHtml(unchangedDays)}</td>
              <td class="num">${escapeHtml(convergeDays)}</td>
              <td class="num">${escapeHtml(stressDays)}</td>
            </tr>
          `;
        })
        .join("");

      const instEl = document.getElementById("dm-v2-instant-apr");
      if (instEl) {
        instEl.textContent = data.instant_net_apr_pct != null ? `${data.instant_net_apr_pct}%` : "未知(缺利率)";
        document.getElementById("dm-v2-hist-apr").textContent =
          data.historical_net_apr_pct != null ? `${data.historical_net_apr_pct}%` : "--";
        document.getElementById("dm-v2-cons-apr").textContent =
          data.conservative_net_apr_pct != null ? `${data.conservative_net_apr_pct}%` : "未知";
        document.getElementById("dm-v2-roe").textContent =
          `${data.capital_roe_pct != null ? data.capital_roe_pct + "%" : "--"} · 覆盖 ${data.history_coverage_hours || "0"}h`;
      }

      const basisSumEl = document.getElementById("dm-basis-summary");
      const basisStressEl = document.getElementById("dm-basis-stress-tbody");
      if (basisSumEl && basisStressEl) {
        const ba = data.basis_analytics;
        if (!ba) {
          basisSumEl.textContent = "暂无现货/永续基差历史数据";
          basisStressEl.innerHTML = '<tr><td colspan="5" class="empty-cell">无现货交易对</td></tr>';
        } else {
          basisSumEl.textContent =
            `24h分位: ${ba.percentile_24h ?? "--"}% | 7d分位: ${ba.percentile_7d ?? "--"}% | ` +
            `历史最大折价: ${ba.max_discount_pct ?? "--"}% | 标准差: ${ba.std_dev_pct ?? "--"}% | ` +
            `变化速度: ${ba.velocity_bps_per_hour ?? "--"} bps/h | ` +
            `1m/5m/1h最大不利波动: ${ba.max_adverse_1m_pct ?? "--"}/${ba.max_adverse_5m_pct ?? "--"}/${ba.max_adverse_1h_pct ?? "--"}%`;
          basisStressEl.innerHTML = (ba.stress_scenarios || [])
            .map((sc) => `
              <tr>
                <td class="num">-${escapeHtml(sc.shock_pct)}%</td>
                <td class="num text-neg">-$${escapeHtml(sc.estimated_loss_usdt)}</td>
                <td class="num">${escapeHtml(sc.projected_margin_ratio ?? "--")}</td>
                <td class="num">${escapeHtml(sc.recovery_days != null ? sc.recovery_days + " 天" : "无法覆盖")}</td>
                <td>${escapeHtml(sc.status)}</td>
              </tr>
            `)
            .join("");
        }
      }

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
              <td class="num ${signedRateColorClass(pt.funding_rate_pct)}">${escapeHtml(formatSignedPct(pt.funding_rate_pct))}</td>
              <td class="num ${signedRateColorClass(pt.realized_rate_pct)}">${escapeHtml(formatSignedPct(pt.realized_rate_pct))}</td>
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

  function fmtUsdFixed(val, digits = 4, { signed = false } = {}) {
    if (val == null || val === "") return "--";
    const num = Number(val);
    if (!Number.isFinite(num)) return String(val);
    const body = num.toFixed(digits);
    if (signed && num > 0 && !body.startsWith("+")) return `+${body}`;
    return body;
  }

  async function loadPositionDetail(refresh = false) {
    const dm = state.detailModal;
    if (!dm.perpSymbol) return;

    const errEl = document.getElementById("dm-error");
    errEl.classList.add("hidden");
    document.getElementById("dm-pos-scope").textContent = "正在加载实盘借币利息、开仓手续费/入场价差与资金费结算明细...";

    const params = new URLSearchParams({
      perp_symbol: dm.perpSymbol,
      spot_symbol: dm.spotSymbol,
      direction: dm.direction,
      refresh: refresh ? "true" : "false",
    });

    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const d = await apiFetch(withVenue(`/api/portfolio/pair-detail?${params.toString()}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }

      document.getElementById("dm-title").textContent = `${d.perp_symbol} 已开仓持仓实盘详情`;
      const dirBadge =
        d.direction === "positive"
          ? '<span class="tag tag-pos">正套 (买现+空永续)</span>'
          : '<span class="tag tag-neg">反套 (借卖现+多永续)</span>';
      const spotBadge = `<span class="tag tag-info">${escapeHtml(venueLabel())} ${escapeHtml(d.spot_symbol)} / ${escapeHtml(d.perp_symbol)}</span>`;
      const scopeBadge = `<span class="tag tag-muted">${escapeHtml(d.bill_scope_label)}</span>`;
      document.getElementById("dm-badges").innerHTML = `${dirBadge}${spotBadge}${scopeBadge}`;

      if (d.warnings && d.warnings.length > 0) {
        errEl.textContent = d.warnings.join("；");
        errEl.classList.remove("hidden");
      }

      const openTimeText = d.opened_since_ts_ms
        ? `${portfolioTime(d.opened_since_ts_ms)} 北京时间 (已持 ${d.holding_hours || "--"}h)`
        : "未定位到开仓时间戳";
      document.getElementById("dm-pos-scope").textContent =
        `统计口径：${d.bill_scope_label} · 现/借币持仓 ${d.spot_position_base} ${d.base_ccy} · 永续 ${d.perp_position_base} ${d.base_ccy} · 参考价 ${d.ref_price}`;
      document.getElementById("dm-pos-size").textContent =
        `${d.arb_notional_usdt} U · ${openTimeText}`;

      const fundSumEl = document.getElementById("dm-pos-sum-funding");
      fundSumEl.className = `metric-val ${Number(d.realized_funding_usdt || 0) >= 0 ? "text-pos" : "text-neg"}`;
      fundSumEl.textContent =
        d.realized_funding_usdt != null
          ? `${fmtUsdFixed(d.realized_funding_usdt, 4, { signed: true })} U (${d.funding_bill_count} 笔)`
          : "--";

      const intSumEl = document.getElementById("dm-pos-sum-interest");
      intSumEl.className = `metric-val ${Number(d.paid_interest_usdt || 0) > 0 ? "text-neg" : ""}`;
      intSumEl.textContent =
        d.paid_interest_usdt != null
          ? `-${fmtUsdFixed(d.paid_interest_usdt, 4)} U (${d.paid_interest_base} ${d.base_ccy})`
          : "--";

      const openCostSumEl = document.getElementById("dm-pos-sum-open-cost");
      const openCost = d.open_total_cost_usdt;
      const openCostImpact = openCost == null ? null : (String(openCost).startsWith("-")
        ? String(openCost).slice(1) : `-${openCost}`);
      openCostSumEl.className = `metric-val ${openCost == null ? "" : Number(openCost) > 0 ? "text-neg" : "text-pos"}`;
      openCostSumEl.textContent =
        openCostImpact != null
          ? `${fmtUsdFixed(openCostImpact, 4, { signed: true })} U (净成本 ${d.open_total_cost_bps || "--"} bps)`
          : "--";

      const netSumEl = document.getElementById("dm-pos-sum-net");
      if (d.net_realized_carry_usdt != null) {
        netSumEl.className = `metric-val ${Number(d.net_realized_carry_usdt) >= 0 ? "text-pos" : "text-neg"}`;
        netSumEl.textContent = `${fmtUsdFixed(d.net_realized_carry_usdt, 4, { signed: true })} U`;
      } else {
        netSumEl.className = "metric-val";
        netSumEl.textContent = "--";
      }

      // Section 1: Borrow interest
      document.getElementById("dm-pos-debt").textContent =
        `${d.spot_liability_base} ${d.base_ccy}` +
        (Number(d.accrued_interest_base || 0) > 0
          ? ` (待扣计息 ${d.accrued_interest_base} ${d.base_ccy})`
          : "");
      document.getElementById("dm-pos-borrow-rate").textContent =
        `${d.borrow_hourly_rate_pct}% / 小时 · 年化 ${d.borrow_apr_pct}%`;
      document.getElementById("dm-pos-hourly-est").textContent =
        `${d.hourly_interest_est_base} ${d.base_ccy} / 小时 (≈ ${fmtUsdFixed(d.hourly_interest_est_usdt, 4)} U/h)`;
      document.getElementById("dm-pos-hourly-latest").textContent =
        d.latest_interest_bill_base != null
          ? `${d.latest_interest_bill_base} ${d.base_ccy} (≈ ${fmtUsdFixed(d.latest_interest_bill_usdt, 4)} U · ${new Date(d.latest_interest_bill_ts_ms).toLocaleTimeString()})`
          : "暂无实扣记录";
      document.getElementById("dm-pos-paid-interest").textContent =
        d.paid_interest_base != null
          ? `${d.paid_interest_base} ${d.base_ccy} (≈ ${fmtUsdFixed(d.paid_interest_usdt, 4)} U · ${d.interest_bill_count} 笔)`
          : "--";

      const intTbody = document.getElementById("dm-pos-interest-tbody");
      if (!d.interest_bills || d.interest_bills.length === 0) {
        intTbody.innerHTML = '<tr><td colspan="4" class="empty-cell">暂无扣息账单记录</td></tr>';
      } else {
        intTbody.innerHTML = d.interest_bills
          .map(
            (b) => `
            <tr>
              <td class="mono">${escapeHtml(new Date(b.ts_ms).toLocaleString())}</td>
              <td>${escapeHtml(b.ccy)}</td>
              <td class="num text-neg">-${escapeHtml(b.amount_base || "--")}</td>
              <td class="num text-neg">-${escapeHtml(fmtUsdFixed(b.amount_usdt, 4))} U</td>
            </tr>
          `
          )
          .join("");
      }

      // Section 2: Open fees & slippage
      document.getElementById("dm-pos-spot-fee").textContent =
        d.open_spot_fee_usdt != null
          ? `${fmtUsdFixed(d.open_spot_fee_usdt, 4)} U (${d.open_spot_order_count} 笔 · ${d.open_spot_notional_usdt} U)`
          : "--";
      document.getElementById("dm-pos-perp-fee").textContent =
        d.open_perp_fee_usdt != null
          ? `${fmtUsdFixed(d.open_perp_fee_usdt, 4)} U (${d.open_perp_order_count} 笔 · ${d.open_perp_notional_usdt} U)`
          : "--";
      document.getElementById("dm-pos-total-fee").textContent =
        d.open_total_fee_usdt != null ? `${fmtUsdFixed(d.open_total_fee_usdt, 4)} U` : "--";

      const slipSrcLabel =
        d.open_slippage_source === "hedge_metrics"
          ? "实时追踪"
          : d.open_slippage_source === "taker_fills_sweep"
            ? "扫盘成交明细"
            : d.open_slippage_source === "order_reference"
              ? "双腿成交与下单参考价"
              : d.open_slippage_source === "mixed"
                ? "多策略成交记录"
                : "未知";
      const slippageEl = document.getElementById("dm-pos-slippage");
      const slipDirection = Number(d.open_slippage_usdt) < 0 ? "有利滑点" : Number(d.open_slippage_usdt) > 0 ? "不利滑点" : "无滑点";
      slippageEl.className = `metric-val ${d.open_slippage_usdt == null ? "" : Number(d.open_slippage_usdt) < 0 ? "text-pos" : Number(d.open_slippage_usdt) > 0 ? "text-neg" : ""}`;
      slippageEl.textContent =
        d.open_slippage_usdt != null
          ? `${fmtUsdFixed(d.open_slippage_usdt, 4, { signed: true })} U (${d.open_slippage_bps || "0.00"} bps · ${slipDirection} · ${slipSrcLabel})`
          : `-- (${slipSrcLabel})`;
      const entrySpreadEl = document.getElementById("dm-pos-entry-spread");
      entrySpreadEl.className = `metric-val ${d.entry_basis_pnl_usdt == null ? "" : Number(d.entry_basis_pnl_usdt) >= 0 ? "text-pos" : "text-neg"}`;
      entrySpreadEl.textContent = d.entry_basis_pnl_usdt != null
        ? `${fmtUsdFixed(d.entry_basis_pnl_usdt, 4, { signed: true })} U (${Number(d.entry_basis_pnl_usdt) >= 0 ? "高卖低买收益" : "低卖高买损耗"})`
        : "--";
      const totalCostEl = document.getElementById("dm-pos-total-cost");
      totalCostEl.className = `metric-val ${openCost == null ? "" : Number(openCost) > 0 ? "text-neg" : "text-pos"}`;
      totalCostEl.textContent =
        d.open_total_cost_usdt != null
          ? `${fmtUsdFixed(d.open_total_cost_usdt, 4, { signed: true })} U (${d.open_total_cost_bps || "--"} bps)`
          : "--";
      document.getElementById("dm-pos-vwap-basis").textContent =
        d.spot_open_vwap && d.perp_open_vwap
          ? `现 ${d.spot_open_vwap} / 约 ${d.perp_open_vwap} (基差 ${formatSignedBps(d.entry_basis_bps)} · ${fmtUsdFixed(d.entry_basis_pnl_usdt, 2, { signed: true })} U)`
          : "--";

      // Section 3: Realized funding & next settlement
      const fundTotEl = document.getElementById("dm-pos-funding-total");
      fundTotEl.className = `metric-val ${Number(d.realized_funding_usdt || 0) >= 0 ? "text-pos" : "text-neg"}`;
      fundTotEl.textContent =
        d.realized_funding_usdt != null
          ? `${fmtUsdFixed(d.realized_funding_usdt, 4, { signed: true })} U (${d.funding_bill_count} 笔)`
          : "--";

      document.getElementById("dm-pos-next-funding-time").textContent =
        d.next_funding_ts_ms
          ? `${new Date(d.next_funding_ts_ms).toLocaleString()}${d.funding_interval_hours ? ` (每 ${d.funding_interval_hours}h)` : ""}`
          : "--";
      const cdEl = document.getElementById("dm-pos-next-funding-countdown");
      cdEl.setAttribute("data-next-funding-ts", d.next_funding_ts_ms || "");
      cdEl.textContent = formatCountdown(d.next_funding_ts_ms);

      const estFundEl = document.getElementById("dm-pos-next-funding-est");
      estFundEl.className = `metric-val ${Number(d.estimated_next_funding_usdt || 0) >= 0 ? "text-pos" : "text-neg"}`;
      estFundEl.textContent =
        `${d.current_funding_rate_pct != null ? formatSignedPct(d.current_funding_rate_pct) : "--"}` +
        (d.estimated_next_funding_usdt != null
          ? ` (预计 ${fmtUsdFixed(d.estimated_next_funding_usdt, 4, { signed: true })} U)`
          : "");

      const fundTbody = document.getElementById("dm-pos-funding-tbody");
      if (!d.funding_bills || d.funding_bills.length === 0) {
        fundTbody.innerHTML = '<tr><td colspan="3" class="empty-cell">暂无资金费实收记录</td></tr>';
      } else {
        fundTbody.innerHTML = d.funding_bills
          .map((b) => {
            const cls = Number(b.amount_usdt) >= 0 ? "text-pos" : "text-neg";
            return `
              <tr>
                <td class="mono">${escapeHtml(new Date(b.ts_ms).toLocaleString())}</td>
                <td class="num ${cls}">${escapeHtml(fmtUsdFixed(b.amount_usdt, 4, { signed: true }))} U</td>
                <td class="num">${escapeHtml(b.price || "--")}</td>
              </tr>
            `;
          })
          .join("");
      }
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    }
  }

  function openDetailModal({ spotSymbol, perpSymbol, direction = "positive", mode = "opportunity" }) {
    const dm = state.detailModal;
    dm.open = true;
    dm.mode = mode === "position" ? "position" : "opportunity";
    dm.oppLoaded = false;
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

    const isPosition = dm.mode === "position";
    document.getElementById("dm-position-section").classList.toggle("hidden", !isPosition);
    document.getElementById("dm-opp-kpis").classList.toggle("hidden", isPosition);
    document.getElementById("dm-opp-sections").classList.toggle("hidden", isPosition);
    document.getElementById("btn-dm-prefill").classList.toggle("hidden", isPosition);
    const toggleOppBtn = document.getElementById("btn-dm-toggle-opp");
    if (toggleOppBtn) {
      toggleOppBtn.classList.toggle("hidden", !isPosition);
      toggleOppBtn.textContent = "查看费率走势";
    }

    document.getElementById("dm-title").textContent = isPosition
      ? `${perpSymbol} 已开仓持仓实盘详情`
      : `${perpSymbol} 费率历史与开仓成本测算`;
    document.getElementById("detail-modal").classList.remove("hidden");
    if (isPosition) {
      loadPositionDetail(false);
    } else {
      loadOpportunityDetail(false);
    }
  }

  function closeDetailModal() {
    state.detailModal.open = false;
    document.getElementById("detail-modal").classList.add("hidden");
  }

  const portfolioRequests = new Set();
  function updateExposureBanner(message) {
    let banner = document.getElementById("global-exposure-alert");
    if (!banner) {
      banner = document.createElement("div");
      banner.id = "global-exposure-alert";
      banner.className = "inline-alert alert-danger";
      banner.style.cssText = "position:sticky;top:0;z-index:100;margin:0;padding:12px 20px";
      banner.setAttribute("role", "alert");
      document.body.prepend(banner);
    }
    if (banner.textContent !== message) banner.textContent = message;
    banner.classList.toggle("hidden", !message);
  }

  function formatInventoryBalance(value) {
    const match = /^(\d+)(?:\.(\d*))?$/.exec(String(value ?? "").trim());
    if (!match) return "--";
    const fraction = match[2] || "";
    const cents = BigInt(match[1]) * 100n + BigInt((fraction + "00").slice(0, 2))
      + (fraction.length > 2 && fraction[2] >= "5" ? 1n : 0n);
    return `${cents / 100n}.${String(cents % 100n).padStart(2, "0")}`;
  }

  function renderPortfolioBorrowInventory(pair) {
    const note = escapeHtml(pair.borrow_inventory_note || "当前账户可借额度尚未核实");
    if (pair.borrow_available_base == null) {
      return `<span class="kpi-label" title="${note}">${pair.borrow_inventory_status === "unavailable" ? "未接入" : "未核实"}</span>`;
    }
    const color = pair.borrow_inventory_status === "zero" ? "text-warn" : "text-pos";
    const usd = pair.borrow_available_usdt == null ? "折算价未获取" : `≈ ${formatInventoryBalance(pair.borrow_available_usdt)} USDT`;
    const quantityTitle = `${note}；原始数量：${escapeHtml(pair.borrow_available_base)} ${escapeHtml(pair.base_ccy)}`;
    return `<span class="${color}" title="${quantityTitle}">${formatInventoryBalance(pair.borrow_available_base)} ${escapeHtml(pair.base_ccy)}</span><div class="kpi-label" title="${note}">${usd}</div>`;
  }

  function oneClickCloseUrl(path, extraParams = {}) {
    const params = new URLSearchParams();
    if (state.venue === "okx") params.set("auto_cleanup", "true");
    for (const [k, v] of Object.entries(extraParams || {})) {
      if (v !== undefined && v !== null && v !== "" && v !== false) {
        params.set(k, String(v));
      }
    }
    const qs = params.toString();
    return withVenue(qs ? `${path}?${qs}` : path);
  }

  function closeCleanupNote() {
    return state.venue === "okx"
      ? "\n\n全平后将两段式自动复核清理：若仍有达到最小下单额的同向残余（如累积借币利息超额负债），先市价收口至低于最小下单额；再用 USDT 还币、只减仓平永续并将余币兑换为 USDT，不再弹窗。实际支出和费用以 OKX 成交为准。"
      : "\n\n结束后复核账户余仓。";
  }

  function portfolioClosePayload(p) {
    return {
      spot_symbol: p.spot_symbol, perp_symbol: p.perp_symbol, direction: p.direction,
      target_base_qty: p.recommended_close_qty_base,
      notional_usdt: Number(p.arb_notional_usdt) > 0 ? p.arb_notional_usdt : null,
    };
  }

  function activeCloseTask(p) {
    return state.tasks.find((t) => t.is_active && t.action === "close" &&
      t.spot_symbol === p.spot_symbol && t.perp_symbol === p.perp_symbol && t.direction === p.direction);
  }

  function premiumTask(p) {
    return state.tasks.find((t) => t.is_active && t.close_premium_pct != null &&
      t.spot_symbol === p.spot_symbol && t.perp_symbol === p.perp_symbol && t.direction === p.direction);
  }

  function premiumWatch(p) {
    return state.premiumWatches.find((w) => w.status === "watching" &&
      w.spot_symbol === p.spot_symbol && w.perp_symbol === p.perp_symbol && w.direction === p.direction);
  }

  function renderPremiumWatches(watches) {
    state.premiumWatches = Array.isArray(watches) ? watches : [];
    const activeCount = state.premiumWatches.filter((w) => w.status === "watching").length;
    const chip = document.getElementById("pf-watch-chip");
    const countEl = document.getElementById("pf-watch-count");
    if (chip && countEl) {
      countEl.textContent = String(activeCount);
      chip.classList.toggle("hidden", activeCount === 0);
    }
    renderPremiumCloses();
  }

  async function loadPremiumWatches() {
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    try {
      const watches = await apiFetch(withVenue("/api/portfolio/premium-watches", reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
      renderPremiumWatches(watches);
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        showToast(err.message, "error");
      }
    }
  }

  function premiumOperator(p) {
    return p.direction === "negative" ? "≥" : "≤";
  }

  // Estimate only the spread difference, in cents, using the server's decimal strings.
  function premiumEstimate(p, target) {
    if (p.premium_pct == null || !p.arb_notional_usdt || !target) return "预计价差变化　—";
    const scaled = (value, digits) => {
      const [whole, fraction = ""] = String(value).split(".");
      return BigInt(whole + fraction.padEnd(digits, "0").slice(0, digits));
    };
    const delta = (scaled(target, 6) - scaled(p.premium_pct, 6)) * (p.direction === "negative" ? 1n : -1n);
    const cents = (scaled(p.arb_notional_usdt, 2) * (delta < 0n ? -delta : delta) + 50000000n) / 100000000n;
    const amount = cents / 100n + "." + String(cents % 100n).padStart(2, "0");
    return "相比当前参考溢价，预计" + (delta < 0n ? "多付 " : "节省 ") + amount + " U";
  }

  function showPremiumClose(p, existing) {
    const venue = state.venue;
    const watch = existing?.watch_id ? existing : null;
    const task = !watch && existing?.task_id ? existing : null;
    const isEdit = Boolean(watch || task);
    const dialog = document.getElementById("premium-close");
    const el = (id) => dialog.querySelector("#pc-" + id);
    const input = el("target");
    const submit = el("submit");
    el("title").textContent = (isEdit ? "修改平仓溢价" : "溢价平仓") + " · " + p.base_ccy;
    el("env").textContent = venue.toUpperCase() + (state.simulated ? " 模拟盘" : " 实盘");
    el("env").className = state.simulated ? "tag tag-pos" : "tag tag-danger";
    el("position").textContent = (p.direction === "negative" ? "反套" : "正套") +
      " · " + p.arb_notional_usdt + " U · " +
      (task ? "剩余 " + task.remaining_base_qty : "触发时按实仓全平（当前 " + p.recommended_close_qty_base + "）") +
      " " + p.base_ccy;
    el("condition").textContent = "当合约相对现货溢价 " + premiumOperator(p);
    el("cleanup").textContent = isEdit ? "" : closeCleanupNote().trim();
    el("error").textContent = "";
    input.value = existing?.close_premium_pct ?? "";
    submit.textContent = isEdit ? "确认修改" : "开启溢价监测";
    input.oninput = () => {
      const value = input.value.trim();
      const valid = /^[+-]?\d{1,6}(?:\.\d{1,6})?$/.test(value) && Number(value) > -100;
      input.setCustomValidity(value && !valid ? "请输入大于 -100 的百分数，最多 6 位小数" : "");
      submit.disabled = !valid;
      el("estimate").textContent = premiumEstimate(p, valid ? value : "");
    };
    input.oninput();
    el("shortcuts").replaceChildren(...[
      ["当前参考", p.premium_pct], ["24h 均值", p.premium_24h_avg_pct], ["7d 均值", p.premium_7d_avg_pct],
    ].map(([label, value]) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "btn btn-secondary";
      button.disabled = value == null;
      button.innerHTML = label + "<strong>" + escapeHtml(formatSignedPct(value)) + "</strong>";
      button.onclick = () => { input.value = value; input.oninput(); input.focus(); };
      return button;
    }));
    el("dismiss").onclick = () => dialog.close();
    const form = el("form");
    dialog.oncancel = (event) => { if (form.inert) event.preventDefault(); };
    form.onsubmit = async (event) => {
      event.preventDefault();
      if (form.inert || submit.disabled || venue !== state.venue) return;
      const target = input.value.trim();
      const url = task
        ? withVenue("/api/tasks/" + encodeURIComponent(task.task_id) + "/close-premium")
        : watch
          ? withVenue("/api/portfolio/premium-watches/" + encodeURIComponent(watch.watch_id))
          : oneClickCloseUrl("/api/portfolio/premium-watches");
      const body = isEdit
        ? { close_premium_pct: target }
        : {
            spot_symbol: p.spot_symbol,
            perp_symbol: p.perp_symbol,
            direction: p.direction,
            notional_usdt: Number(p.arb_notional_usdt) > 0 ? p.arb_notional_usdt : null,
            close_premium_pct: target,
          };
      form.inert = true;
      try {
        const res = await apiFetch(url, {
          method: isEdit ? "PATCH" : "POST",
          body: JSON.stringify(body),
        });
        await Promise.all([loadPremiumWatches(), loadTasks()]);
        dialog.close();
        if (task) {
          showToast("已修改平仓溢价");
        } else if (res?.status === "triggered") {
          showToast("当前溢价已达标，已自动启动平仓任务 " + res.triggered_task_id);
        } else if (watch) {
          showToast("已修改监测目标溢价");
        } else {
          showToast("已开启预设溢价监测，到位后自动进入平仓");
        }
      } catch (err) {
        el("error").textContent = err.message;
      } finally {
        form.inert = false;
      }
    };
    dialog.showModal();
  }

  function renderPremiumCloses() {
    document.querySelectorAll("#portfolio-tbody .premium-close-slot").forEach((slot) => {
      const p = slot.pair;
      const task = premiumTask(p);
      const watch = task ? null : premiumWatch(p);
      const key = JSON.stringify([
        task?.task_id, task?.state, task?.close_premium_pct,
        watch?.watch_id, watch?.status, watch?.close_premium_pct,
        watch?.current_premium_pct, watch?.reason, watch?.last_error,
        Number(p.recommended_close_qty_base) > 0,
      ]);
      const status = slot.querySelector(".pc-state span");
      if (status) {
        status.title = task ? (task.quote_basis_reason || "") : (watch?.last_error || watch?.reason || "");
      }
      if (slot.dataset.key === key) return;
      slot.dataset.key = key;
      if (!task && !watch) {
        slot.innerHTML = '<button type="button" class="btn btn-secondary btn-sm">溢价平仓</button>';
        const button = slot.querySelector("button");
        button.disabled = !(Number(p.recommended_close_qty_base) > 0);
        button.onclick = () => showPremiumClose(slot.pair, null);
        return;
      }
      if (watch) {
        const subText = watch.last_error
          ? "待重试：" + watch.last_error
          : watch.current_premium_pct != null
            ? "可执行 " + formatSignedPct(watch.current_premium_pct, 3)
            : (watch.reason || "等待双腿有效盘口");
        slot.innerHTML = `<div class="pc-state">
          <span class="pc-watch" title="${escapeHtml(watch.last_error || watch.reason || "")}">
            监测 ${premiumOperator(p)} ${escapeHtml(watch.close_premium_pct)}%
            <small title="${escapeHtml(subText)}">${escapeHtml(subText)}</small>
          </span>
          <button type="button" class="btn btn-secondary pc-edit">修改</button>
          <button type="button" class="btn btn-ghost pc-cancel">取消</button>
        </div>`;
        slot.querySelector(".pc-edit").onclick = () => showPremiumClose(slot.pair, premiumWatch(slot.pair));
        slot.querySelector(".pc-cancel").onclick = async () => {
          if (!window.confirm("取消 " + p.base_ccy + " 预设溢价监测？当前尚未进入平仓，取消后不会下单。")) return;
          try {
            await apiFetch(withVenue("/api/portfolio/premium-watches/" + encodeURIComponent(watch.watch_id)), {
              method: "DELETE",
            });
            await Promise.all([loadPremiumWatches(), loadPortfolio(true)]);
            showToast("已取消预设溢价监测");
          } catch (err) { showToast(err.message, "error"); }
        };
        return;
      }
      const waiting = task.state === "PAUSED_BASIS";
      slot.innerHTML = `<div class="pc-state">
        <span class="${waiting ? "text-warn" : ""}" title="${escapeHtml(task.quote_basis_reason || "")}">
          ${closeStateLabel(task)} ${premiumOperator(p)} ${escapeHtml(task.close_premium_pct)}%
        </span>
        <button type="button" class="btn btn-secondary pc-edit">修改</button>
        <button type="button" class="btn btn-ghost pc-cancel">取消</button>
      </div>`;
      const edit = slot.querySelector(".pc-edit");
      edit.disabled = !waiting && task.state !== "RUNNING";
      edit.onclick = () => showPremiumClose(slot.pair, premiumTask(slot.pair));
      slot.querySelector(".pc-cancel").onclick = async () => {
        if (!window.confirm("取消 " + p.base_ccy + " 溢价平仓？将撤销剩余挂单并处理已成交的敞口。")) return;
        try {
          await apiFetch(withVenue("/api/tasks/" + encodeURIComponent(task.task_id) + "/stop"), {
            method: "POST", body: JSON.stringify({ reason: "manual_stop" }),
          });
          await Promise.all([loadTasks(), loadPortfolio(true)]);
          showToast("已停止溢价平仓，请核对剩余持仓");
        } catch (err) { showToast(err.message, "error"); }
      };
    });
  }

  function closeStateLabel(task) {
    if (!task.is_active) return "收尾核对中";
    if (task.state === "PAUSED_BASIS" && task.close_premium_pct == null) return "暂停挂单";
    return {
      RUNNING: task.force_market_mode ? "市价平仓中" : "平仓中", HEDGING: "对冲中",
      PAUSED_BASIS: "等待溢价", PAUSED_RISK: "风控暂停", TAIL_SWEEPING: "收尾中",
      EMERGENCY_UNWIND: "紧急平仓",
    }[task.state] || "准备中";
  }

  // How far the close of a pair has got, however it was started, up to the final account check.
  function closeProgressHtml(p) {
    const task = state.tasks.find((t) => t.action === "close" &&
      (t.is_active || (t.state === "COMPLETED" && t.close_verification?.status === "pending")) &&
      t.spot_symbol === p.spot_symbol && t.perp_symbol === p.perp_symbol && t.direction === p.direction);
    if (!task) return '<div class="pf-closing hidden"></div>';
    const lastFill = task.recent_fills?.at(-1);
    const [first, hedge] = task.maker_leg === "perp" ? ["合约", "现货"] : ["现货", "合约"];
    const tip = [
      `${first}成交 ${task.gross_maker_filled_base} / ${task.target_base_qty ?? "--"} ${p.base_ccy}`,
      `${hedge}成交 ${task.gross_taker_filled_base} ${p.base_ccy}，未对冲 ${task.unhedged_net_usdt ?? "--"} U`,
      task.active_maker_order_price != null && `当前挂单价 ${task.active_maker_order_price}`,
      lastFill && `最近成交 ${portfolioTime(lastFill.ts_ms).slice(11)}`,
      task.quote_basis_allowed === false && task.quote_basis_reason,
      task.last_error,
    ].filter(Boolean).join("\n");
    return `<div class="pf-closing" title="${escapeHtml(tip)}">
              <span class="${task.state.startsWith("PAUSED") ? "text-warn" : ""}">${closeStateLabel(task)}</span>
              <span>已平 <strong>${escapeHtml(task.progress_pct)}%</strong>（${fmtUsdFixed(task.maker_filled_notional_usdt, 0)} U）· 剩 ${fmtUsdFixed(task.remaining_notional_usdt, 0)} U</span>
              <div class="progress-track"><div class="progress-fill" style="width: ${Math.min(100, Number(task.progress_pct) || 0)}%"></div></div>
            </div>`;
  }

  function renderCloseProgress() {
    document.querySelectorAll("#portfolio-tbody .pf-closing").forEach((slot) => {
      const next = document.createElement("template");
      next.innerHTML = closeProgressHtml(slot.closest(".pf-row").pair);
      patchNode(slot, next.content.firstElementChild);
    });
  }

  const pendingCleanup = new Set();
  function cleanupButton(ccy) {
    return `<button type="button" class="btn btn-warn btn-sm btn-cleanup" data-ccy="${escapeHtml(ccy)}"
      ${pendingCleanup.has(ccy) ? "disabled" : ""}>清理零头</button>`;
  }

  async function cleanupAsset(ccy) {
    if (state.venue !== "okx" || pendingCleanup.has(ccy)) return;
    const seq = state.venueSwitchSeq;
    const request = (confirmation) => apiFetch("/api/portfolio/cleanup?venue=okx", {
      method: "POST", body: JSON.stringify({ ccy, confirmation }),
    });
    pendingCleanup.add(ccy);
    try {
      for (let step = 0; step < 2; step++) {
        const plan = await request();
        if (state.venue !== "okx" || seq !== state.venueSwitchSeq) return;
        if (!plan.confirmation) throw new Error("未取得清理预览，请刷新页面");
        if (step && !plan.convert) throw new Error("余额已变化，请重新预览");
        const lines = [`[${plan.simulated ? "模拟盘" : "实盘"}] 清理 ${ccy} 零头`];
        if (plan.debt !== "0") {
          lines.push(`仅用 USDT 偿还该币全部负债 ${plan.debt} ${ccy}。`,
            `最小买量 ${plan.min_buy} ${ccy}，预计花费约 ${plan.estimated_buy_usdt} USDT。实际可能更多，余币另行确认兑换。`);
        }
        if (plan.perp !== "0") {
          const short = plan.perp.startsWith("-");
          const close = short ? "买平 " + plan.perp.slice(1) : "卖平 " + plan.perp;
          lines.push(`${plan.debt === "0" ? "" : "确认负债归零后，"}市价只减仓${close} ${ccy} 永续${short ? "空" : "多"}仓。`);
        }
        if (plan.convert) lines.push(`将交易账户全部 ${plan.spot} ${ccy} 小额兑换为 USDT。`);
        lines.push("实际价格与费用以 OKX 成交为准。确认执行？");
        if (!window.confirm(lines.join("\n\n"))) return;
        const res = await request(plan.confirmation);
        if (res.cleared) {
          showToast(`${ccy} 已复核，现货、负债和永续均为零`, "success");
          return;
        }
        if (res.offer_convert && !step) {
          showToast(`${ccy} 已无负债和永续，剩余现货 ${res.spot}，可另行兑换`);
          continue;
        }
        showToast(`${ccy} 尚未清零，现货 ${res.spot}，负债 ${res.debt}，永续 ${res.perp}。请核对成交记录`, "error");
        return;
      }
    } catch (err) {
      showToast(`${ccy} 清理中止，${err.message}`, "error");
    } finally {
      pendingCleanup.delete(ccy);
      await Promise.allSettled([loadPortfolio(true), loadAccountCapital(true), loadV2ManagedPositions()]);
    }
  }

  function renderBasisReview(review) {
    const section = document.getElementById("basis-review");
    const title = document.getElementById("basis-review-summary");
    const target = document.getElementById("basis-review-body");
    const select = document.getElementById("basis-review-mode");
    section.classList.toggle("hidden", !review);
    if (!review) return;
    if (review.error) {
      title.textContent = review.error;
      target.textContent = "";
      select.disabled = true;
      return;
    }
    select.disabled = false;
    select.onchange = () => renderBasisReview(review);
    const next = review.next_ms ? " · 下次 " + formatShortTime(review.next_ms) : "";
    title.textContent = `近 30 天 · ${review.records} 次判断 · 已复盘 ${review.first.total} 轮 · 待复盘 ${review.pending} 轮${next}`;
    const money = v => escapeHtml(fmtUsdFixed(v, 2, { signed: true }));
    const clock = v => escapeHtml(formatShortTime(v));
    const source = v => v === "book" ? "盘口模拟" : "K 线估算";
    const mode = select.value;
    const table = (headers, rows) => `<div class="table-wrap"><table class="data-table">
      <thead><tr>${headers.map(h => "<th>" + h + "</th>").join("")}</tr></thead>
      <tbody>${rows.join("")}</tbody></table></div>`;
    if (mode === "latest") {
      const rows = (review.latest || []).map(r => `<tr>
        <td><strong>${escapeHtml(r.base_ccy)}</strong></td><td>${clock(r.quote_ms)}:${String(new Date(r.quote_ms).getSeconds()).padStart(2,"0")}</td>
        <td>${escapeHtml(r.decision)}<small>${escapeHtml(r.block || (r.signal ? "模拟达标" : "仅观察"))}</small></td>
        <td>${money(r.net_usdt)}</td><td>${money(r.hold_usdt)}</td>
        <td>${clock(r.horizon_ms)}</td><td>${r.edge_usdt == null ? "待复盘" : money(r.edge_usdt)}</td></tr>`);
      target.innerHTML = rows.length ? table(["币种","判断时间","当时判断","提前平仓 (U)","预计持有差额 (U)","复盘时间","复盘差额 (U)"],rows)
        : '<div class="basis-note">暂无有效判断。</div>';
      return;
    }
    if (mode === "pending") {
      const rows = review.pending_rows.map(r => `<tr><td><strong>${escapeHtml(r.base_ccy)}</strong></td>
        <td>${clock(r.first_ms)}</td><td>${escapeHtml(r.decision)}</td><td>${escapeHtml(r.n)}</td>
        <td>${r.signal_ms ? clock(r.signal_ms) : "—"}</td><td>${clock(r.due)}</td>
        <td>${escapeHtml(r.issue || "等待复盘")}</td></tr>`);
      target.innerHTML = rows.length ? table(["币种","首次判断","当时判断","已记录次数","首次止盈信号","复盘时间","状态"],rows)
        : '<div class="basis-note">暂无待复盘记录。</div>';
      return;
    }
    const group = review[mode];
    const summaries = group.stats.map(s => {
      const tie = s.n - s.hold - s.exit;
      return `<span class="review-stats">${source(s.source)} · ${s.n} 轮
        <strong class="text-pos">持有占优 ${s.hold}</strong>
        <strong class="review-early">提前平仓占优 ${s.exit}</strong>
        ${tie ? "持平 " + tie : ""}　平均持有差额 ${money(s.avg)} U</span>`;
    }).join("");
    const rows = group.rows.map(r => {
      const color = r.winner === "持有" ? "text-pos" : r.winner === "提前平仓" ? "review-early" : "";
      return `<tr>
        <td><strong>${escapeHtml(r.base_ccy)}</strong><small>${clock(r.quote_ms)}</small></td>
        <td>${escapeHtml(r.decision)}<small>${escapeHtml(r.block || (r.signal ? "模拟达标" : "仅观察"))}</small></td>
        <td>${money(r.early_usdt)}<small>数量 ${escapeHtml(r.qty_base)}</small></td>
        <td>${money(r.late_usdt)}<small>至 ${clock(r.end_ms)}</small></td>
        <td>${money(r.net_carry_usdt)}<small>资金费 ${money(r.settled_funding_usdt)} · 利息 ${escapeHtml(fmtUsdFixed(r.interest_usdt, 2))}</small></td>
        <td>${money(r.basis_change_usdt)}<small>${source(r.source)}${r.legacy ? " · 旧快照" : ""}</small></td>
        <td class="basis-value"><strong class="${color}">${money(r.edge_usdt)}</strong><small>原估 ${money(r.hold_usdt)}</small></td>
        <td><strong class="${color}">${escapeHtml(r.winner)}</strong></td>
      </tr>`;
    });
    target.innerHTML = rows.length ? `<div class="review-totals">${summaries}</div>` +
      table(["币种 / 判断时间","当时判断","提前平仓 (U)","持有至复盘 (U)","期间净套利 (U)","净基差变化 (U)","持有差额 (U)","占优路径"],rows)
      : '<div class="basis-note">暂无对应的已完成复盘，数据齐全后会自动更新。</div>';
  }

  function renderBasisMonitor(snapshot) {
    const panel = document.getElementById("basis-paper");
    const summary = document.getElementById("basis-paper-summary");
    const body = document.getElementById("basis-paper-body");
    const controls = document.getElementById("basis-options");
    const helpOpen = body.querySelector(".basis-help")?.open;
    panel.classList.toggle("hidden", snapshot?.mode !== "paper");
    summary.textContent = "";
    body.textContent = "";
    controls.classList.add("hidden");
    if (snapshot?.mode !== "paper") return;
    renderBasisReview(snapshot.review);
    if (snapshot.error || !snapshot.rows.length) {
      summary.textContent = snapshot.error || "暂无配对持仓";
      return;
    }
    const rows = snapshot.rows;
    const count = rows.filter(r => r.first_signal_ms).length;
    summary.textContent = `${rows.length} 个币种 · 本轮已模拟止盈 ${count} 个 · ${formatShortTime(snapshot.ts_ms)} 更新`;
    const money = (v, signed = true) => escapeHtml(fmtUsdFixed(v, 2, { signed }));
    const pct = v => escapeHtml(formatSignedPct(v, 4));
    const amount = v => `<span class="mono ${v > 0 ? "text-pos" : v < 0 ? "text-neg" : ""}">${money(v)}</span>`;
    const signals = snapshot.recent.map(r =>
      `${escapeHtml(r.base_ccy)}　${formatShortTime(r.quote_ms)}　${money(r.net_usdt)} U`).join("　·　");
    controls.classList.remove("hidden");
    controls.onchange = () => renderBasisMonitor(snapshot);
    const mode = document.getElementById("basis-mode").value;
    const quantile = document.getElementById("basis-quantile").value;
    const cost = document.getElementById("basis-cost").value;
    const preview = mode !== "smooth" || quantile !== "50" || cost !== "0";
    document.getElementById("basis-view").textContent = preview ? "情景预览 · 不影响后台" : "后台模拟参数";
    const renderRow = r => {
      const sample = r.scenarios?.[mode];
      const coin = `<td><strong>${escapeHtml(r.base_ccy)}</strong><small>核实 ${escapeHtml(r.qty_base ?? "--")} / ${escapeHtml(r.paired_qty ?? "--")}</small></td>`;
      if (!sample) return `<tr>${coin}<td colspan="5">${escapeHtml([r.block, r.status].filter(Boolean).join(" · "))}</td></tr>`;
      const estimate = sample.estimates[quantile];
      const outcome = estimate?.outcomes[cost];
      const decision = outcome?.decision || "样本不足";
      const tone = { "套利持有": "carry", "等待回归": "wait", "止盈候选": "take", "退出观察": "watch" }[decision] || "";
      const notes = [r.block, r.inventory, decision === "退出观察" ? "不止损" : "", preview ? "后台 " + r.decision : ""].filter(Boolean);
      if (r.first_signal_ms) notes.push("首次模拟 " + formatShortTime(r.first_signal_ms));
      const limit = (r.direction === "negative" ? "≥ " : "≤ ") + pct(sample.threshold_pct);
      return `<tr>${coin}
        <td>${amount(r.net_usdt)}<small title="开仓溢价 → 模拟平仓溢价">${pct(r.entry_pct)} → ${pct(r.current_pct)}</small></td>
        <td>${amount(r.carry_usdt)}<small title="预计资金费减借币利息，计息 ${escapeHtml(r.interest_hours)} 次">资金费 ${money(r.funding_usdt)}　利息 ${money(r.interest_usdt, false)}</small></td>
        <td>${amount(estimate?.change_usdt)}<small title="当前 7 天基差分位 · 近 60 天同组样本 · 有利平仓溢价 ${limit}">P${escapeHtml(fmtUsdFixed(sample.rank, 1))} · ${escapeHtml(sample.samples)} 个样本</small></td>
        <td class="basis-value"><strong>${amount(outcome?.hold_usdt)}</strong><small>至 ${formatShortTime(r.horizon_ms)} · 退出缓冲 ${money(r.buffer_usdt, false)}</small></td>
        <td><span class="basis-chip ${tone}">${escapeHtml(decision)}</span>
        <small>${escapeHtml(notes.join(" · ") || (r.signal ? "已记录模拟信号" : "仅模拟"))}</small></td>
      </tr>`;
    };
    body.innerHTML = `
      <div class="table-wrap"><table class="data-table">
        <thead><tr><th>币种 / 配对数量</th><th>现在平仓基差净利 (U)</th><th>下轮净套利 (U)</th>
        <th>预计基差变化 (U)</th><th class="basis-value">多等一轮 (U)</th><th>${preview ? "预览判断" : "策略判断"}</th></tr></thead>
        <tbody>${rows.map(renderRow).join("")}</tbody>
      </table></div>
      <div class="basis-note">多等一轮 = 下轮净套利 + 基差变化 − 额外退出成本。正值偏向持有，负值偏向现在平仓。按下次结算后 15 分钟比较。</div>
      <details class="basis-help" ${helpOpen ? "open" : ""}><summary>估算与止盈条件</summary>
        <p>净基差已扣开平仓费，假设现货挂单成交、永续按盘口深度成交。下轮净套利按当前费率估算，反套扣除期间整点借币利息。资金再利用收益按零计。</p>
        <p>按本币近 7 天基差分位分组，在过去 60 天里匹配相同结算周期和时间位置。样本少于 20 个时暂停判断。历史收盘价不能保证实际成交。</p>
        <p>多等一轮的优势超过单腿金额的 2 bp 时，按贡献较大的一项区分套利持有与等待回归。退出缓冲为 2 bp，可借额度不足时加上缺口的估计重开手续费。1 bp = 0.01%。仅当持有劣势超过缓冲、净基差盈利，且分位和盘口均进入有利区间（反套 ≥ P75，正套 ≤ P25）才列为止盈候选。手动任务与敞口预警优先，不会下单。</p>
      </details>
      ${signals ? '<p class="panel-desc">最近模拟止盈　' + signals + '</p>' : ""}`;
  }

  const capacityChip = document.getElementById("pf-capacity-chip");
  const capacityDetail = document.getElementById("pf-capacity-detail");
  capacityChip.addEventListener("click", () => {
    capacityDetail.hidden = !capacityDetail.hidden;
    capacityChip.setAttribute("aria-expanded", String(!capacityDetail.hidden));
  });

  let capacityExpiry;
  function renderPortfolioCapacity(data) {
    clearTimeout(capacityExpiry);
    if (data) capacityExpiry = setTimeout(() => renderPortfolioCapacity(null), 30000);
    const okx = state.venue === "okx";
    const mmChip = document.getElementById("pf-mm-chip");
    const ratio = data?.account_health?.margin_ratio;
    const cap = data?.reverse_capacity;
    const floor = cap?.floor_pct;
    const percent = new Intl.NumberFormat("zh-CN", {
      style: "percent", minimumFractionDigits: 2, maximumFractionDigits: 2, useGrouping: false
    });
    mmChip.classList.toggle("hidden", !okx);
    mmChip.classList.toggle("below-floor", ratio != null && floor != null && Number(ratio) <= Number(floor) / 100);
    document.getElementById("pf-mm").textContent = ratio != null ? percent.format(ratio) : "--";
    mmChip.title = "OKX 账户维持保证金率" + (floor ? ` · 开仓后底线 ${floor}%` : "");
    capacityChip.classList.toggle("hidden", !okx || Boolean(data?.simulated ?? state.simulated));
    if (!data || !okx || data.simulated) {
      capacityDetail.hidden = true;
      capacityChip.setAttribute("aria-expanded", "false");
    }
    // The capital monitor is an account budget, never a loan quote. Older
    // servers suppress the basket whenever any open target is outstanding.
    const capital = data?.capital_monitor;
    const budget = capital?.negative_capacity?.net_max_new_usdt;
    const legacyBusy = cap?.note === "存在在途任务或委托冻结，待成交对账后重算";
    const useBudget = cap?.estimated_usdt == null && (legacyBusy || cap?.budget_fallback)
      && ratio != null && !capital?.error && capital?.credentials_configured
      && capital?.execution_policy?.post_open != null && /^\d+(?:\.\d+)?$/.test(budget ?? "")
      && Math.abs(Date.now() - data.account_health.ts_ms) <= 30000;
    const amount = useBudget ? budget : cap?.estimated_usdt;
    document.getElementById("pf-capacity-label").textContent =
      useBudget ? "反套预算参考" : amount == null ? "反套额度" : "反套可加约";
    document.getElementById("pf-capacity").textContent = amount ?? "待核实";
    document.getElementById("pf-capacity-unit").hidden = amount == null;
    document.getElementById("pf-capacity-method").hidden = cap?.estimated_usdt == null;
    const parts = [];
    if (floor) parts.push(`开仓后 MM 底线 ${floor}%`);
    if (cap?.mm_room_usdt != null) parts.push(`仅按保证金与杠杆档位约 ${cap.mm_room_usdt} USDT（${cap.mm_constraint}）`);
    if (cap?.projected_mm_pct != null) parts.push(`按可借量重新分配后预计 MM ${cap.projected_mm_pct}%（受限于${cap.constraint}）`);
    if (useBudget) {
      parts.push(`账户预算已减去未成交开仓目标 ${capital.active_open_tasks_remaining_usdt} USDT`);
      parts.push("逐币测算暂不可用。预算未核对借币库存、逐币档位和额外风控预占，不能作为下单额度。");
    } else if (cap?.note) parts.push(cap.note);
    const info = parts.join(" · ") || "暂无可核实的反套额度";
    capacityChip.title = info + " · 点击查看测算明细";
    document.getElementById("pf-capacity-result").textContent = info;
    const split = Object.entries(cap?.allocations_usdt || {}).map(([ccy, value]) => `${ccy} ${value}`);
    document.getElementById("pf-capacity-split").textContent = split.length ? "分配估算（USDT）  " + split.join("  /  ") : "";
  }

  const portfolioSortKey = "funding_arb_portfolio_sort";
  let portfolioSort = "";
  let portfolioDescending = true;

  // API decimals are fixed-point strings. Keep the signs and all fractional digits.
  function comparePortfolioValues(a, b) {
    const valid = v => /^[-+]?\d+(\.\d+)?$/.test(v);
    if (!valid(a) || !valid(b)) return Number(valid(b)) - Number(valid(a));
    const [ai, af = ""] = String(a).split(".");
    const [bi, bf = ""] = String(b).split(".");
    const scale = Math.max(af.length, bf.length);
    const x = BigInt(ai + af.padEnd(scale, "0"));
    const y = BigInt(bi + bf.padEnd(scale, "0"));
    return (x < y ? -1 : x > y ? 1 : 0) * (portfolioDescending ? -1 : 1);
  }

  // Whether to keep a position: the grade, how long it has been C, and what the server makes
  // of it together with the basis.
  const ratingMaxHours = 60;  // the server follows a run of C no further back
  const ratingAdvice = {
    take: ["基差已赚 · 可平", "text-pos"],
    wait: ["基差亏 · 先等", ""],
    close: ["可平", "text-warn"],
  };

  function renderPositionRating(p) {
    if (state.venue !== "okx") return "";
    const notes = [...(p.rating_notes || [])];
    if (!p.rating) {
      const why = p.direction === "positive" ? "正套继续拿划不划算还没有回测过，不评级" : "数据不够，暂不评级。刚开仓的约 10 秒后显示";
      return `<td class="num pf-margin" data-label="评级" title="${why}"><div class="pf-main text-muted">--</div></td>`;
    }
    let lasted = "";
    if (p.rating === "C") {
      const since = p.rating_low_since_ts_ms;
      const hours = since == null ? 0 : Math.floor((Date.now() - since) / 3600000);
      lasted = hours < 1 ? "刚变 C" : hours >= ratingMaxHours ? `${ratingMaxHours} 小时+` : `已 ${hours} 小时`;
      notes.splice(1, 0, since == null ? "按已结算的费率，上一个整点还不是 C"
        : `按已结算的费率，${hours >= ratingMaxHours ? "至少" : ""}从 ${portfolioTime(since).slice(5, 16)} 起每个整点都是 C`);
    }
    const [label, tone] = ratingAdvice[p.rating_advice] || ["", ""];
    if (p.rating_advice_note) notes.unshift(p.rating_advice_note);
    // The basis explains itself. Only leaving because of the grade needs the hours next to it.
    const text = p.rating_advice === "close" ? `${lasted} · ${label}` : label || lasted;
    return `<td class="num pf-margin" data-label="评级" title="${escapeHtml(notes.join("\n"))}">
      <div class="pf-main"><span class="grade grade-${escapeHtml(p.rating.toLowerCase())}">${escapeHtml(p.rating)}</span></div>
      ${text ? `<div class="pf-sub ${tone}">${text}</div>` : ""}</td>`;
  }

  function renderPositionReturn(p) {
    if (state.venue !== "okx") return "";
    const annual = p.paired_annual_income_usdt;
    const income = annual == null ? "" : fmtUsdFixed(Number(annual) / 365, 2, { signed: true }) + " U/天";
    const title = p.combined_apr_pct == null ? p.margin_note || "账户或保证金档位未核实"
      : "当前已配对仓位对账户的年化收益贡献，未计交易手续费。下方为按当前费率折算的每天收益（年化 ÷ 365）";
    return `<td class="num pf-margin" data-label="综合年化" title="${escapeHtml(title)}">
      <div class="pf-main"><strong class="${p.combined_apr_pct == null ? "" : aoSignedClass(p.combined_apr_pct)}">${p.combined_apr_pct == null ? "待核实" : escapeHtml(p.combined_apr_pct) + "%"}</strong></div>
      <div class="pf-sub">${escapeHtml(income)}</div></td>`;
  }

  function renderPositionMargin(p) {
    if (state.venue !== "okx") return "";
    const pct = value => value == null ? "待核实" : escapeHtml(value) + "%";
    const after = p.close_mm_unbounded ? "∞" : pct(p.close_mm_pct);
    const tier = tierSummary(p);
    const step = !tier ? "" : `<div class="pf-sub">${tier.last ? "已到最高档" : `余 ${tier.room} U 升 ${pct(p.tier_next_pct)}`}</div>`;
    const title = [tier?.detail, p.margin_note || "账户或保证金档位未核实"].filter(Boolean).join("\n");
    return `<td class="num pf-margin" data-label="保证金" title="${escapeHtml(title)}">
      <div class="pf-main"><strong>${p.maintenance_usd == null ? "待核实" : escapeHtml(p.maintenance_usd)}</strong><span class="pf-aside">${pct(p.maintenance_pct)}</span></div>
      ${step}<div class="pf-sub">平后 MM ${after}</div></td>`;
  }

  // Rows follow the global choice unless the user toggled that pair individually.
  const portfolioOpenKey = "funding_arb_portfolio_open_all";
  let portfolioOpenAll = false;
  const portfolioToggled = new Set();
  const portfolioRowKey = p => [state.venue, p.spot_symbol, p.perp_symbol, p.direction].join("|");

  function syncPortfolioDetails() {
    document.querySelectorAll("#portfolio-tbody .pf-row").forEach((row) => {
      const open = portfolioOpenAll !== portfolioToggled.has(portfolioRowKey(row.pair));
      row.classList.toggle("is-open", open);
      row.nextElementSibling.hidden = !open;
      row.querySelector(".pf-toggle").setAttribute("aria-expanded", String(open));
    });
    const button = document.getElementById("btn-toggle-portfolio");
    button.textContent = portfolioOpenAll ? "收起全部明细" : "展开全部明细";
    button.setAttribute("aria-pressed", String(portfolioOpenAll));
  }

  function bindPortfolioDetails() {
    portfolioOpenAll = localStorage.getItem(portfolioOpenKey) === "1";
    document.getElementById("btn-toggle-portfolio").addEventListener("click", () => {
      portfolioOpenAll = !portfolioOpenAll;
      portfolioToggled.clear();
      syncPortfolioDetails();
      try {
        localStorage.setItem(portfolioOpenKey, portfolioOpenAll ? "1" : "0");
      } catch { /* The toggle remains available without persistent storage. */ }
    });
    document.getElementById("portfolio-tbody").addEventListener("click", (event) => {
      const row = event.target.closest(".pf-toggle")?.closest(".pf-row");
      if (!row) return;
      const key = portfolioRowKey(row.pair);
      if (!portfolioToggled.delete(key)) portfolioToggled.add(key);
      syncPortfolioDetails();
    });
    syncPortfolioDetails();
  }

  // Closed positions. Figures come from exchange bills, so they are final once shown.
  const closed = {
    data: null, sort: "last_closed_ts_ms", descending: true, busy: false,
    openCoins: new Set(), openRounds: new Set(), details: new Map(),
  };
  const closedUsd = value => formatSignedUsdAmount(value).replace(" U", "");
  const closedCell = value =>
    `<td class="num ${signedRateColorClass(value)}">${escapeHtml(closedUsd(value))}</td>`;
  const closedTime = (ts, from = 5) =>
    new Date(Number(ts) + 8 * 3600000).toISOString().slice(from, 16).replace("T", " ");
  const closedHold = hours => Number(hours) >= 48
    ? `${(Number(hours) / 24).toFixed(1)} 天` : `${Number(hours).toFixed(1)} 小时`;
  const closedKind = { negative: "反套", positive: "正套", other: "其他交易" };

  async function loadClosedPositions(refresh = false) {
    if (state.venue !== "okx" || activeWorkspace !== "maintenance" || closed.busy) return;
    closed.busy = true;
    try {
      closed.data = await apiFetch(`/api/portfolio/closed${refresh ? "?refresh=true" : ""}`);
      // A tidy-up bill can still land after closing: fetch again only what changed.
      for (const r of closed.data.coins.flatMap(c => c.rounds)) {
        const known = closed.details.get(r.round_id);
        if (known && known.net_usdt !== r.net_usdt) closed.details.delete(r.round_id);
      }
      renderClosedPositions();
    } catch (err) {
      document.getElementById("closed-tbody").innerHTML =
        `<tr><td colspan="8" class="empty-cell">${escapeHtml(err.message)}</td></tr>`;
    } finally {
      closed.busy = false;
    }
  }

  async function loadClosedDetail(roundId) {
    if (closed.details.has(roundId)) return;
    closed.details.set(roundId, null);
    try {
      closed.details.set(roundId, await apiFetch(`/api/portfolio/closed/${encodeURIComponent(roundId)}`));
    } catch (err) {
      closed.details.set(roundId, { error: err.message });
    }
    renderClosedPositions();
  }

  function renderClosedDetail(round) {
    const d = closed.details.get(round.round_id);
    if (!d) return '<div class="kpi-label">正在加载明细...</div>';
    if (d.error) return `<div class="text-warn">${escapeHtml(d.error)}</div>`;
    const avg = d.averages;
    const long = d.direction === "negative";
    const legs = [
      ["开仓", long ? avg.spot_sell_avg : avg.spot_buy_avg, long ? avg.perp_buy_avg : avg.perp_sell_avg],
      ["平仓", long ? avg.spot_buy_avg : avg.spot_sell_avg, long ? avg.perp_sell_avg : avg.perp_buy_avg],
    ];
    const prices = d.direction === "other" ? "" : `<div class="closed-prices">${legs.map(([name, spot, perp]) => {
      const gap = spot && perp ? formatSignedPct((Number(perp) / Number(spot) - 1) * 100, 3) : "--";
      return `<div><span class="kpi-label">${name}均价</span> 现货 ${escapeHtml(spot ?? "--")} · 永续 ${escapeHtml(perp ?? "--")} · 溢价 ${escapeHtml(gap)}</div>`;
    }).join("")}</div>`;
    const daily = d.daily.map(x => `<tr><td>${escapeHtml(x.date)}</td>${closedCell(x.funding_usdt)}${closedCell(x.interest_usdt)}${closedCell(Number(x.funding_usdt) + Number(x.interest_usdt))}</tr>`).join("");
    const kinds = { convert: "零头兑换", liquidation: "强平", adl: "自动减仓" };
    const orders = d.orders.map(o => {
      const leg = o.leg === "perp" ? "永续" : "现货";
      const side = o.side === "buy" ? "买入" : o.side === "sell" ? "卖出" : "";
      return `<tr>
        <td class="mono">${closedTime(o.ts_ms)}</td>
        <td>${side}${leg}${kinds[o.kind] ? ` <span class="tag">${kinds[o.kind]}</span>` : ""}</td>
        <td class="num">${escapeHtml(o.qty_base ?? "--")}</td>
        <td class="num">${escapeHtml(o.avg_price ?? "--")}</td>
        <td class="num">${escapeHtml(o.notional_usdt ?? "--")}</td>
        <td class="num">${escapeHtml(closedUsd(o.fee_usdt))}</td>
        ${o.realized_pnl_usdt == null ? '<td class="num">--</td>' : closedCell(o.realized_pnl_usdt)}
      </tr>`;
    }).join("");
    return `${prices}
      ${daily ? `<h4>每天的资金费和利息</h4>
      <div class="table-wrap table-scroll-sm"><table class="data-table"><thead><tr><th>日期</th><th class="num">资金费</th><th class="num">借币利息</th><th class="num">合计</th></tr></thead><tbody>${daily}</tbody></table></div>` : ""}
      <h4>成交明细（${d.orders.length} 笔订单）</h4>
      <div class="table-wrap table-scroll-sm"><table class="data-table"><thead><tr><th>时间</th><th>动作</th><th class="num">数量 (${escapeHtml(d.base_ccy)})</th><th class="num">均价</th><th class="num">金额 (U)</th><th class="num">手续费</th><th class="num" title="永续单腿的已实现盈亏，要和现货腿合起来看">永续腿盈亏</th></tr></thead><tbody>${orders}</tbody></table></div>`;
  }

  function renderClosedPositions() {
    const data = closed.data;
    if (!data) return;
    const stat = (label, value) =>
      `<div class="pf-stat"><span>${label}</span><strong class="${signedRateColorClass(value)}">${escapeHtml(closedUsd(value))}</strong></div>`;
    const wins = data.coins.filter(c => Number(c.net_usdt) > 0).length;
    const t = data.totals;
    document.getElementById("closed-stats").innerHTML =
      stat("净盈亏合计 (USDT)", t.net_usdt) + stat("资金费", t.funding_usdt) + stat("借币利息", t.interest_usdt) +
      stat("手续费", t.fees_usdt) + stat("开平仓价差", t.spread_usdt) +
      `<div class="pf-stat"><span>赚 / 亏的币</span><strong>${wins} / ${data.coins.length - wins}</strong></div>`;
    const warning = document.getElementById("closed-warning");
    warning.textContent = data.error ? `${data.error}，下面是上次同步的结果，系统会自动重试` : "";
    warning.classList.toggle("hidden", !data.error);
    document.getElementById("closed-meta").textContent = data.since_ts_ms
      ? `账单从 ${closedTime(data.since_ts_ms, 0)} 开始记录${data.synced_ts_ms ? `，最近同步 ${closedTime(data.synced_ts_ms)}` : ""}（北京时间）。自动赚币利息 ${closedUsd(data.auto_earn_usdt)} U 不属于任何币种，未计入`
      : "";
    document.querySelectorAll("#closed-table [data-closed-sort]").forEach((button) => {
      if (button.dataset.closedSort === closed.sort) button.dataset.order = closed.descending ? "descending" : "ascending";
      else delete button.dataset.order;
    });

    const query = document.getElementById("closed-search").value.trim().toUpperCase();
    const coins = data.coins.filter(c => c.base_ccy.includes(query))
      .sort((a, b) => (Number(a[closed.sort]) - Number(b[closed.sort])) * (closed.descending ? -1 : 1));
    const tbody = document.getElementById("closed-tbody");
    // Refreshing must not throw the reader back to the top of a long list.
    const scrolled = [...tbody.querySelectorAll(".table-scroll-sm")].map(el => el.scrollTop);
    tbody.innerHTML = coins.map((c) => {
      const open = closed.openCoins.has(c.base_ccy);
      const peak = Math.max(...c.rounds.map(r => Number(r.peak_notional_usdt)));
      const kind = closedKind[c.rounds[0].direction];
      const rounds = open ? c.rounds.map((r) => {
        const shown = c.rounds.length === 1 || closed.openRounds.has(r.round_id);
        if (shown) loadClosedDetail(r.round_id);
        return `<div class="closed-round">
          <div class="closed-round-head">
            <span>${closedTime(r.opened_ts_ms)} → ${closedTime(r.closed_ts_ms)}</span>
            <span class="kpi-label">${closedHold(r.holding_hours)} · ${closedKind[r.direction]} · 最大 ${escapeHtml(r.peak_notional_usdt)} U</span>
            <span class="kpi-label">资金费 ${escapeHtml(closedUsd(r.funding_usdt))} · 利息 ${escapeHtml(closedUsd(r.interest_usdt))} · 手续费 ${escapeHtml(closedUsd(r.fees_usdt))} · 价差 ${escapeHtml(closedUsd(r.spread_usdt))}</span>
            <strong class="${signedRateColorClass(r.net_usdt)}">${escapeHtml(formatSignedUsdAmount(r.net_usdt))}${r.return_pct == null ? "" : ` (${escapeHtml(formatSignedPct(r.return_pct, 2))})`}</strong>
            ${c.rounds.length > 1 ? `<button type="button" class="btn btn-secondary btn-xs" data-closed-round="${escapeHtml(r.round_id)}" aria-expanded="${shown}">${shown ? "收起" : "明细"}</button>` : ""}
          </div>
          ${r.complete ? "" : '<div class="text-warn">开仓早于账单记录，净盈亏不完整</div>'}
          ${shown ? renderClosedDetail(r) : ""}
        </div>`;
      }).join("") : "";
      return `<tr class="closed-row${open ? " is-open" : ""}">
          <td><button type="button" class="pf-toggle" data-closed-coin="${escapeHtml(c.base_ccy)}" aria-expanded="${open}">
            <span class="pf-chevron" aria-hidden="true"></span><strong>${escapeHtml(c.base_ccy)}</strong> <span class="tag">${kind}</span>${c.rounds.length > 1 ? ` <span class="kpi-label">${c.rounds.length} 次</span>` : ""}${c.still_open ? ' <span class="tag">又开仓了</span>' : ""}
          </button></td>
          <td>${closedTime(c.last_closed_ts_ms)}</td>
          <td class="num">${peak.toFixed(0)}</td>
          ${closedCell(c.funding_usdt)}${closedCell(c.interest_usdt)}${closedCell(c.fees_usdt)}${closedCell(c.spread_usdt)}
          <td class="num ${signedRateColorClass(c.net_usdt)}"><strong>${escapeHtml(closedUsd(c.net_usdt))}</strong></td>
        </tr>
        ${open ? `<tr class="closed-detail"><td colspan="8">${rounds}</td></tr>` : ""}`;
    }).join("") || `<tr><td colspan="8" class="empty-cell">${
      query ? "没有这个币种的平仓记录" : data.synced_ts_ms ? "还没有已平仓的仓位" : data.error || "首次导入近 3 个月账单，约需 2 分钟"
    }</td></tr>`;
    tbody.querySelectorAll(".table-scroll-sm").forEach((el, i) => { el.scrollTop = scrolled[i] || 0; });
  }

  // Profit per day, from the same bills as the closed positions.
  const calendar = {
    data: null, month: null, selected: null, seq: 0,  // month: null follows the current one
    mode: localStorage.getItem("funding_arb_calendar_mode") === "carry" ? "carry" : "net",
  };
  const calCents = value => Math.round(Number(value) * 100) / 100 || 0;
  const calUsd = value => closedUsd(calCents(value));
  const calClass = value => signedRateColorClass(calCents(value));
  const calValue = row => row[calendar.mode === "carry" ? "carry_usdt" : "net_usdt"];
  const calShiftMonth = (month, step) => {
    const [y, m] = month.split("-").map(Number);
    return new Date(Date.UTC(y, m - 1 + step, 1)).toISOString().slice(0, 7);
  };

  async function loadPnlCalendar(refresh = false) {
    if (state.venue !== "okx" || activeWorkspace !== "leverage") return;
    const seq = ++calendar.seq;
    const query = new URLSearchParams();
    if (calendar.month) query.set("month", calendar.month);
    if (refresh) query.set("refresh", "true");
    try {
      const data = await apiFetch(`/api/account/pnl-calendar?${query}`);
      if (seq !== calendar.seq) return;
      calendar.data = data;
      renderPnlCalendar();
    } catch (err) {
      if (seq !== calendar.seq) return;
      const warning = document.getElementById("cal-warning");
      warning.textContent = `盈亏日历更新失败：${err.message}`;
      warning.classList.remove("hidden");
      if (!calendar.data) document.getElementById("cal-grid").innerHTML = '<div class="cal-empty">暂无数据</div>';
    }
  }

  function renderPnlCalendar() {
    const data = calendar.data;
    if (!data) return;
    const { month, today } = data;
    const carry = calendar.mode === "carry";
    const byDate = new Map(data.days.map(d => [d.date, d]));
    const warning = document.getElementById("cal-warning");
    warning.textContent = data.error ? `${data.error}，下面是上次同步的结果，系统会自动重试` : "";
    warning.classList.toggle("hidden", !data.error);
    document.querySelectorAll("[data-cal-mode]").forEach((button) => {
      button.setAttribute("aria-pressed", String(button.dataset.calMode === calendar.mode));
    });
    document.getElementById("cal-month").textContent = `${month.slice(0, 4)} 年 ${Number(month.slice(5))} 月`;
    document.querySelector('[data-cal-step="-1"]').disabled = !data.first_day || month <= data.first_day.slice(0, 7);
    document.querySelector('[data-cal-step="1"]').disabled = month >= today.slice(0, 7);

    const stat = (label, value, title = "") =>
      `<div class="pf-stat"${title ? ` title="${title}"` : ""}><span>${label}</span><strong class="${calClass(value)}">${escapeHtml(calUsd(value))}</strong></div>`;
    const t = data.totals;
    // Today is still running, so it does not count towards the average.
    const full = data.days.filter(d => d.date !== today);
    const average = full.length ? full.reduce((sum, d) => sum + Number(calValue(d)), 0) / full.length : 0;
    const won = data.days.filter(d => calCents(calValue(d)) > 0).length;
    const lost = data.days.filter(d => calCents(calValue(d)) < 0).length;
    document.getElementById("cal-stats").innerHTML =
      stat(carry ? "本月资金费 − 利息 (USDT)" : "本月净盈亏 (USDT)", calValue(t)) +
      stat("资金费", t.funding_usdt) + stat("借币利息", t.interest_usdt) +
      (carry ? "" : stat("手续费", t.fees_usdt) + stat("平仓价差", t.spread_usdt)) +
      stat("日均", average, "有收支的天数平均，不含今天") +
      `<div class="pf-stat"><span>赚 / 亏的天数</span><strong>${won} / ${lost}</strong></div>`;

    if (!byDate.has(calendar.selected)) calendar.selected = data.days.at(-1)?.date ?? null;
    const largest = Math.max(...data.days.map(d => Math.abs(calCents(calValue(d)))), 0.01);
    const [y, m] = month.split("-").map(Number);
    const blanks = (new Date(Date.UTC(y, m - 1, 1)).getUTCDay() + 6) % 7;
    const count = new Date(Date.UTC(y, m, 0)).getUTCDate();
    const grid = document.getElementById("cal-grid");
    const focused = grid.contains(document.activeElement) ? document.activeElement.dataset.calDay : null;
    grid.innerHTML = '<span class="cal-blank"></span>'.repeat(blanks) + Array.from({ length: count }, (_, i) => {
      const date = `${month}-${String(i + 1).padStart(2, "0")}`;
      const row = byDate.get(date);
      const name = `<span class="cal-date">${i + 1}${date === today ? " <em>今天</em>" : ""}</span>`;
      if (!row) return `<span class="cal-cell is-idle">${name}</span>`;
      const value = calCents(calValue(row));
      const closings = row.coins.reduce((sum, c) => sum + c.closed_count, 0);
      const tone = value > 0 ? "is-pos" : value < 0 ? "is-neg" : "";
      // Square root keeps ordinary days readable next to one exceptional day.
      const tint = (4 + 26 * Math.sqrt(Math.abs(value) / largest)).toFixed(0);
      return `<button type="button" class="cal-cell ${tone}" style="--tint:${tint}%" data-cal-day="${date}"
        aria-pressed="${date === calendar.selected}" aria-label="${m} 月 ${i + 1} 日，${escapeHtml(calUsd(value))} USDT${closings ? `，平仓 ${closings} 次` : ""}">
        ${name}${closings ? `<span class="cal-closed">平仓 ${closings}</span>` : ""}
        <strong>${escapeHtml(Math.abs(value) >= 1000 ? calUsd(value).replace(/\.\d+$/, "") : calUsd(value))}</strong>
      </button>`;
    }).join("");
    if (focused) grid.querySelector(`[data-cal-day="${focused}"]`)?.focus({ preventScroll: true });
    renderCalendarDay(byDate.get(calendar.selected));

    document.getElementById("cal-meta").textContent = data.first_day
      ? `${carry ? "" : `平仓价差记在平仓当天${data.open_coins.length ? `，现在持仓的 ${data.open_coins.length} 个币平仓后才计入` : ""}。`}`
        + `利息按入账时的币价折算，上方「昨日」卡片按当前币价折算，两者会有小差别。自动赚币利息未计入。`
        + `从 ${data.first_day} 有账单起累计 ${calUsd(calValue(data.all_time))} U`
        + (data.synced_ts_ms ? `，最近同步 ${closedTime(data.synced_ts_ms)}` : "")
      : "";
  }

  function renderCalendarDay(day) {
    const box = document.getElementById("cal-day");
    if (!day) {
      box.innerHTML = '<div class="cal-empty">这个月没有收支记录</div>';
      return;
    }
    const names = ["funding_usdt", "interest_usdt",
      ...(calendar.mode === "carry" ? [] : ["fees_usdt", "spread_usdt"])];
    const heads = { funding_usdt: "资金费", interest_usdt: "借币利息", fees_usdt: "手续费", spread_usdt: "平仓价差" };
    const cells = row => names.map(n => `<td class="num ${calClass(row[n])}">${escapeHtml(calUsd(row[n]))}</td>`).join("")
      + `<td class="num ${calClass(calValue(row))}"><strong>${escapeHtml(calUsd(calValue(row)))}</strong></td>`;
    const weekday = "日一二三四五六"[new Date(`${day.date}T00:00:00Z`).getUTCDay()];
    // A coin's order follows the figure being shown, not the one the server sorted by.
    const coins = [...day.coins].sort((a, b) => Number(calValue(b)) - Number(calValue(a)));
    box.innerHTML = `
      <div class="cal-day-head">
        <h3>${Number(day.date.slice(5, 7))} 月 ${Number(day.date.slice(8))} 日 周${weekday}${day.date === calendar.data.today ? "（未结束）" : ""}</h3>
        <strong class="${calClass(calValue(day))}">${escapeHtml(calUsd(calValue(day)))} USDT</strong>
      </div>
      <div class="table-wrap"><table class="data-table">
        <thead><tr><th>币种</th>${names.map(n => `<th class="num">${heads[n]}</th>`).join("")}<th class="num">${calendar.mode === "carry" ? "合计" : "净盈亏"}</th></tr></thead>
        <tbody>${coins.map(c => `<tr>
          <td><strong>${escapeHtml(c.base_ccy)}</strong>${c.closed_count ? ' <span class="tag">平仓</span>' : ""}${
            c.complete ? "" : ' <span class="tag tag-warn" title="开仓早于账单记录，平仓价差不完整">不完整</span>'}</td>${cells(c)}
        </tr>`).join("")}</tbody>
        <tfoot><tr><td>合计</td>${cells(day)}</tr></tfoot>
      </table></div>`;
  }

  function bindPnlCalendar() {
    document.getElementById("pnl-calendar").addEventListener("click", (event) => {
      const button = event.target.closest("button");
      if (!button || !calendar.data) return;
      const { calDay, calMode, calStep } = button.dataset;
      if (calStep) {
        const month = calShiftMonth(calendar.month || calendar.data.month, Number(calStep));
        calendar.month = month >= calendar.data.today.slice(0, 7) ? null : month;
        calendar.selected = null;
        loadPnlCalendar();
        return;
      }
      if (calDay) calendar.selected = calDay;
      if (calMode) {
        calendar.mode = calMode;
        localStorage.setItem("funding_arb_calendar_mode", calMode);
      }
      renderPnlCalendar();
    });
  }

  function bindClosedPositions() {
    document.getElementById("closed-search").addEventListener("input", renderClosedPositions);
    document.getElementById("btn-refresh-closed").addEventListener("click", async (event) => {
      const button = event.currentTarget;
      button.disabled = true;
      await loadClosedPositions(true);
      button.disabled = false;
    });
    document.getElementById("closed-table").addEventListener("click", (event) => {
      const flip = (set, key) => { if (!set.delete(key)) set.add(key); };
      const button = event.target.closest("button");
      if (!button) return;
      const { closedCoin, closedRound, closedSort } = button.dataset;
      if (closedCoin) flip(closed.openCoins, closedCoin);
      else if (closedRound) flip(closed.openRounds, closedRound);
      else if (closedSort) {
        closed.descending = closed.sort === closedSort ? !closed.descending : true;
        closed.sort = closedSort;
      }
      renderClosedPositions();
    });
  }

  let portfolioOrderedAt = 0;

  function sortPortfolioRows(now = true) {
    const tbody = document.getElementById("portfolio-tbody");
    const rows = [...tbody.querySelectorAll(".pf-row")];
    // Figures move every second. Never slide another coin's buttons under the pointer.
    if (!now && (tbody.matches(":hover") || tbody.querySelector(":focus-visible") ||
        Date.now() - portfolioOrderedAt < 15000)) return;
    portfolioOrderedAt = Date.now();
    const wanted = [...rows];
    if (portfolioSort && (state.venue === "okx" || rows.some(r => r.pair[portfolioSort] != null))) {
      const unlimited = r => portfolioSort === "close_mm_pct" && r.pair.close_mm_unbounded ? 1 : 0;
      const missing = r => !unlimited(r) && r.pair[portfolioSort] == null ? 1 : 0;
      wanted.sort((a, b) => missing(a) - missing(b)
        || (unlimited(b) - unlimited(a)) * (portfolioDescending ? -1 : 1)
        || comparePortfolioValues(a.pair[portfolioSort], b.pair[portfolioSort])
        || a.pair.perp_symbol.localeCompare(b.pair.perp_symbol));
    } else {
      wanted.sort((a, b) => a.serverIndex - b.serverIndex);
    }
    if (wanted.every((row, i) => row === rows[i])) return;
    // Move the whole row so its details always follow its symbol.
    tbody.append(...wanted.flatMap(row => [row, row.nextElementSibling]));
  }

  function bindPortfolioSort() {
    const buttons = [...document.querySelectorAll("#portfolio-table .pf-sort")];
    function updateHeaders() {
      // One heading can hold several sort buttons.
      const order = portfolioDescending ? "descending" : "ascending";
      for (const button of buttons) {
        button.closest("th").removeAttribute("aria-sort");
        delete button.dataset.order;
      }
      const active = buttons.find(button => button.dataset.pfSort === portfolioSort);
      if (active) {
        active.dataset.order = order;
        active.closest("th").setAttribute("aria-sort", order);
      }
    }
    const [field, order] = (localStorage.getItem(portfolioSortKey) || "").split(":");
    if (buttons.some(btn => btn.dataset.pfSort === field)) {
      portfolioSort = field;
      portfolioDescending = order !== "asc";
    }
    updateHeaders();
    buttons.forEach(btn => btn.addEventListener("click", () => {
      portfolioDescending = portfolioSort !== btn.dataset.pfSort || !portfolioDescending;
      portfolioSort = btn.dataset.pfSort;
      updateHeaders();
      sortPortfolioRows();
      try {
        localStorage.setItem(portfolioSortKey, portfolioSort + (portfolioDescending ? ":desc" : ":asc"));
      } catch { /* Sorting remains available without persistent storage. */ }
    }));
  }

  function portfolioTime(ts) {
    if (!(ts > 0)) return "";
    const date = new Date(Number(ts) + 8 * 3600000);
    return Number.isFinite(date.getTime()) ? date.toISOString().slice(0, 19).replace("T", " ") : "";
  }

  function renderPositionTime(p) {
    const exchange = portfolioTime(p.position_created_ts_ms);
    const since = portfolioTime(p.carry?.since_ts_ms ?? positionEarnings.get(positionKey(p))?.detail?.opened_since_ts_ms);
    const [day, clock] = (exchange || since).split(" ");
    const title = day ? `${day} ${clock} 开仓 · ${exchange ? "交易所当前合约仓位" : "本地开仓记录"} · 北京时间` : "";
    return `<div class="pf-sub pf-col-time" title="${escapeHtml(title)}">${
      day ? `${day.slice(5)} ${clock.slice(0, 5)} 开仓` : "开仓时间待核实"}</div>`;
  }

  function profitCell(value, note, warn, title) {
    const main = value == null ? escapeHtml(note)
      : `<div class="pf-main"><strong class="${aoSignedClass(value)}">${escapeHtml(fmtUsdFixed(value, 2, { signed: true }))}</strong></div>
        <div class="pf-sub ${warn ? "text-warn" : ""}">${escapeHtml(note)}</div>`;
    return `<td class="pf-col-profit num" data-label="累计盈利" title="${escapeHtml(title.filter(Boolean).join("\n"))}">${main}</td>`;
  }

  // The server books every bill of a position as it arrives; nothing is requested per coin.
  function renderPositionProfit(p) {
    const usd = v => fmtUsdFixed(v, 4, { signed: true });
    const c = p.carry;
    if (c) {
      if (c.net_usdt == null) {
        return profitCell(null, "账单同步中", false, ["成交账单通常几秒内到账，到账后自动显示"]);
      }
      const late = c.synced_ts_ms && Date.now() - c.synced_ts_ms > 300000;
      const note = late ? "账单未更新" : !c.complete ? "早期账单缺失" : c.pending ? "新成交入账中" : "未计平仓";
      return profitCell(c.net_usdt, note, late || !c.complete, [
        `累计盈利 ${usd(c.net_usdt)} USDT`,
        `资金费 ${usd(c.funding_usdt)} · 利息 ${usd(c.interest_usdt)} · 手续费 ${usd(c.fees_usdt)} · 开仓价差 ${usd(c.spread_usdt)}`,
        `按交易所账单计算，自 ${portfolioTime(c.since_ts_ms)} 起（北京时间），未计剩余仓位的平仓成本`,
      ]);
    }
    const earnings = positionEarnings.get(positionKey(p)) || {};
    const d = earnings.detail;
    const since = portfolioTime(d?.opened_since_ts_ms);
    const value = d?.net_realized_carry_usdt;
    if (!since || value == null) {
      return profitCell(null, earnings.retryAt ? (earnings.failed ? "待重试" : "待核实") : "核算中…", false,
        [earnings.error || d?.warnings?.join(" · ") || "等待开仓记录及资金费、利息账单"]);
    }
    return profitCell(value, earnings.failed ? "上次数据" : "未计平仓", earnings.failed, [
      `累计盈利 ${usd(value)} USDT`,
      `账单自 ${since} 至 ${portfolioTime(d.ts_ms)}（北京时间）`,
      "本轮累计盈利 = 已结资金费 − 已付利息 − 开仓净成本，未计平仓",
      earnings.error,
    ]);
  }

  // Accounts without recorded bills: read the detail dialog's figure, one position at a time.
  let positionEarnings = new Map();
  let readingEarnings = false;

  function positionKey(p) {
    return JSON.stringify([state.venue, p.spot_symbol, p.perp_symbol, p.direction,
      p.position_created_ts_ms, p.perp_base, p.spot_base]);
  }

  function trackPositionEarnings(pairs) {
    positionEarnings = new Map(pairs.filter(p => !p.carry).map(p => {
      const entry = positionEarnings.get(positionKey(p)) || { retryAt: 0 };
      entry.pair = p;
      return [positionKey(p), entry];
    }));
  }

  async function refreshPositionEarnings() {
    if (readingEarnings || document.hidden || activeWorkspace !== "maintenance") return;
    const entry = [...positionEarnings.values()].find(e => e.retryAt <= Date.now());
    if (!entry) return;
    readingEarnings = true;
    const p = entry.pair;
    const params = new URLSearchParams({
      perp_symbol: p.perp_symbol, spot_symbol: p.spot_symbol, direction: p.direction, refresh: "false",
    });
    try {
      const d = await apiFetch(withVenue("/api/portfolio/pair-detail?" + params), {
        signal: AbortSignal.timeout(30000),
      });
      if (d.venue !== state.venue || d.perp_symbol !== p.perp_symbol || d.direction !== p.direction ||
          (p.position_created_ts_ms && d.opened_since_ts_ms !== p.position_created_ts_ms)) {
        entry.detail = null;
        throw new Error("持仓已变动，请等待重新核算");
      }
      if (d.net_realized_carry_usdt == null && d.warnings?.some(w => w.includes("查询失败"))) {
        throw new Error(d.warnings.join(" · "));
      }
      entry.detail = d;
      entry.failed = false;
      entry.error = "";
      entry.retryAt = Date.now() + 300000;
    } catch (err) {
      entry.failed = true;
      entry.error = "账单暂不可用，将自动重试 · " + err.message;
      entry.retryAt = Date.now() + 60000;
    } finally {
      setTimeout(() => {
        readingEarnings = false;
        refreshPositionEarnings();
      }, 2000);
      renderPortfolio();
    }
  }

  // The server pushes this table about once a second. `data` is the last good one.
  let portfolio = { venue: null, data: null, liveAt: 0, stale: false, basisShown: undefined };

  async function loadPortfolio(refresh = true) {
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    if (portfolioRequests.has(reqVenue)) return;
    portfolioRequests.add(reqVenue);
    const current = () => reqVenue === state.venue && reqSeq === state.venueSwitchSeq;
    try {
      const data = await apiFetch(
        withVenue(`/api/portfolio?refresh=${refresh ? "true" : "false"}`, reqVenue)
      );
      if (!current()) return;
      loadAccountCapital(false);
      receivePortfolio(data);
    } catch (err) {
      if (current()) portfolioFailed(err.message);
    } finally {
      portfolioRequests.delete(reqVenue);
    }
  }

  function receivePortfolio(data, live = false) {
    if (data.error) return portfolioFailed(data.error);
    const before = portfolio.venue === state.venue ? portfolio : { liveAt: 0 };
    portfolio = {
      ...before, venue: state.venue, stale: false,
      // A push leaves out the basis monitor while it is unchanged.
      data: { ...before.data, ...data },
      liveAt: live ? Date.now() : before.liveAt,
    };
    if (!document.hidden) renderPortfolio();
  }

  function portfolioFailed(message) {
    renderPortfolioCapacity(null);
    const kept = portfolio.venue === state.venue && portfolio.data;
    updateExposureBanner(`持仓读取失败，无法确认已清仓或已对冲：${message}` +
      (kept ? `。下方是 ${portfolioTime(portfolio.data.ts_ms).slice(11)} 的旧数据，恢复前不能操作` : ""));
    if (kept) {
      portfolio.stale = true;
      document.getElementById("portfolio-table").classList.add("is-stale");
      return;
    }
    renderBasisMonitor(null);
    document.getElementById("portfolio-tbody").innerHTML =
      `<tr><td colspan="${portfolioColumns()}" class="empty-cell text-neg">${escapeHtml(message)}</td></tr>`;
  }

  // Make `now` look like `next`, touching only what differs: hover, focus and clicks survive.
  function patchNode(now, next) {
    if (now.isEqualNode(next)) return;
    if (now.nodeType === Node.ELEMENT_NODE &&
        (now.dataset.busy || now.classList.contains("premium-close-slot"))) return;
    if (now.nodeName !== next.nodeName || now.childNodes.length !== next.childNodes.length) {
      now.replaceWith(next);
      return;
    }
    if (now.nodeType !== Node.ELEMENT_NODE) {
      now.data = next.data;
      return;
    }
    for (const { name } of [...now.attributes]) if (!next.hasAttribute(name)) now.removeAttribute(name);
    for (const { name, value } of next.attributes) {
      if (now.getAttribute(name) !== value) now.setAttribute(name, value);
    }
    const children = [...next.childNodes];
    [...now.childNodes].forEach((child, i) => patchNode(child, children[i]));
  }

  // The server judges by percentages of the position; amounts are easier to read.
  function autoCloseUsd(p, pct) {
    return pct == null ? "--" : fmtUsdFixed(Number(pct) * Number(p.arb_notional_usdt) / 100, 1);
  }

  function renderAutoClose(p) {
    const auto = p.auto_close;
    if (!auto) return "";
    const on = auto.status !== "off";
    const [lost, limit] = [autoCloseUsd(p, auto.lost_pct), autoCloseUsd(p, auto.limit_pct)];
    const over = Number(auto.lost_pct) >= Number(auto.limit_pct);
    let tone = over ? "text-warn" : on ? "" : "text-muted";
    let text = auto.lost_pct == null ? "亏损暂时算不出" : `已亏 ${lost} / ${limit} U`;
    let tip = auto.lost_pct == null ? "账单还没同步好，或早期账单缺失"
      : `资金费减利息比最高点少了 ${lost} U（仓位的 ${auto.lost_pct}%）。打开后亏满 ${auto.limit_pct}%（约 ${limit} U）就全部平掉，每次资金费结算后约 5 分钟查一次`;
    if (auto.status === "stuck") {
      [tone, text, tip] = ["text-neg", "没平完，请处理", auto.note];
    } else if (auto.borrowing) {
      if (over || auto.status === "closing") text = "已亏满，等抢币停了再看";
      tip = `正在抢这个币，自动平仓先不动它，等抢币停了再判断。${tip}`;
    } else if (auto.status === "closing" && auto.note) {
      [tone, text, tip] = ["text-neg", "平仓没做成，重试中", auto.note];
    } else if (auto.wait_until_ts_ms) {
      [tone, text, tip] = ["text-warn", `等溢价回升，最晚 ${portfolioTime(auto.wait_until_ts_ms).slice(11, 16)}`,
        "已亏满上限。溢价正处在 24 小时最低的四分之一，先按 24 小时中位溢价挂单，到点改成普通限价平仓"];
    } else if (auto.status === "closing") {
      [tone, text, tip] = ["text-warn", "已亏满，正在平仓", "平仓方式和「限价平仓」一样，不会转成市价"];
    }
    return `<div class="pf-auto">
              <button type="button" class="btn-auto-close" role="switch" aria-checked="${on}">自动平仓</button>
              <span class="${tone}" title="${escapeHtml(tip)}">${escapeHtml(text)}</span>
            </div>`;
  }

  function renderPortfolioRow(p, assets) {
    const open = portfolioOpenAll !== portfolioToggled.has(portfolioRowKey(p));
    const dirTag =
      p.direction === "positive"
        ? '<span class="tag tag-pos">正套</span>'
        : '<span class="tag tag-neg">反套</span>';
    const positionBadge = p.position_status && p.position_status !== "paired"
      ? ' <span class="tag tag-danger">单腿</span>' : "";
    const deltaCls = p.delta_warning ? "text-neg" : "";
    const aprCls = p.is_rate_inverted ? "text-neg" : "text-pos";
    const invertedBadge = p.is_rate_inverted
      ? ' <span class="tag tag-danger">倒挂</span>'
      : "";
    const frStr =
      p.funding_rate_pct != null
        ? `${p.funding_rate_pct}%`
        : "--";
    const netAprStr = p.net_apr_pct != null ? `${p.net_apr_pct}%` : "--";
    const canRebalance = Math.abs(Number(p.net_delta_usdt || 0)) >= 1;
    const rebalAccent = canRebalance && p.delta_warning ? " pf-rebal-needed" : "";
    const rebalTitle = canRebalance ? "按当前净敞口一键补齐/减仓拉平双腿" : "双腿已基本对齐，无需拉平";
    const reduceOrCleanup = assets.has(p.base_ccy)
      ? cleanupButton(p.base_ccy).replace("btn-sm", "btn-xs")
      : `<button
              type="button"
              class="btn btn-secondary btn-xs btn-portfolio-rebalance${rebalAccent}"
              data-mode="reduce"
              title="${rebalTitle}"
              ${canRebalance ? "" : "disabled"}
            >${p.position_status === "single_leg" ? "清余仓" : "减仓拉平"}</button>`;
    return `
      <tr class="pf-row${open ? " is-open" : ""}">
        <td class="pf-col-symbol">
          <button type="button" class="pf-toggle" aria-expanded="${open}" title="${escapeHtml(`${p.spot_symbol} / ${p.perp_symbol}`)} · 点击展开或收起明细">
            <span class="pf-chevron" aria-hidden="true"></span><strong class="pf-sym-name">${escapeHtml(p.base_ccy)}</strong>${dirTag}${positionBadge}
          </button>
          ${renderPositionTime(p)}
        </td>
        ${renderPositionRating(p)}
        <td class="num" data-label="仓位" title="${escapeHtml(`现货 ${p.spot_notional_usdt ?? "--"} U · 合约 ${p.perp_notional_usdt ?? "--"} U · 净偏差 ${p.net_delta_base} ${p.base_ccy}`)}">
          <div class="pf-main"><strong>${escapeHtml(p.arb_notional_usdt ?? "--")}</strong></div>
          <div class="pf-sub ${deltaCls}">偏差 ${escapeHtml(p.net_delta_usdt)} U</div>
        </td>
        ${renderPositionReturn(p)}
        <td class="num" data-label="净年化">
          <div class="pf-main">${invertedBadge}<strong class="${aprCls}">${escapeHtml(netAprStr)}</strong></div>
          <div class="pf-sub">费 ${escapeHtml(frStr)} · 借 ${escapeHtml(p.borrow_apr_pct)}%</div>
        </td>
        <td class="num" data-label="基差">${renderPortfolioBasisCell(p)}</td>
        ${renderPositionMargin(p)}
        ${renderPositionProfit(p)}
        <td class="pf-col-actions">
          <div class="portfolio-actions">
            <div class="pf-act-exit">
              <button
                type="button"
                class="btn btn-warn btn-sm btn-portfolio-close-now"
                ${Number(p.recommended_close_qty_base) > 0 ? "" : "disabled"}
                title="按账户总配对仓位挂 Post-Only 限价单平仓，结束后复核。OKX 全平时自动两段式收尾清零"
              >限价平仓</button>
              <button
                type="button"
                class="btn btn-danger btn-sm btn-portfolio-market-close"
                ${Number(p.recommended_close_qty_base) > 0 ? "" : "disabled"}
                title="直接双边市价全平（自动按单笔市价上限分批），可接替运行中的限价/溢价平仓，完成后自动两段式清零"
              >市价全平</button>
            </div>
            <div class="pf-act-tools">
              <button
                type="button"
                class="btn btn-secondary btn-xs btn-open-detail"
                data-mode="position"
              >详情</button>
              <button
                type="button"
                class="btn btn-secondary btn-xs btn-portfolio-rebalance${rebalAccent}"
                data-mode="add"
                title="${rebalTitle}"
                ${canRebalance ? "" : "disabled"}
              >加仓拉平</button>
              ${reduceOrCleanup}
            </div>
            <div class="premium-close-slot"></div>
            ${closeProgressHtml(p)}
            ${renderAutoClose(p)}
          </div>
        </td>
      </tr>
      <tr class="pf-detail"${open ? "" : " hidden"}><td colspan="${portfolioColumns()}">${renderPortfolioDetail(p)}</td></tr>
    `;
  }

  function renderPortfolio() {
    const { venue, data, stale } = portfolio;
    if (!data || stale || venue !== state.venue) return;
    const tbody = document.getElementById("portfolio-tbody");
    const warnEl = document.getElementById("portfolio-warning");
    document.getElementById("portfolio-table").classList.remove("is-stale");
    updateEnvUi(data.env, data.simulated);
    updateAccountHealthUi(data.account_health, data.capital_monitor?.safety_level || null);
    renderPortfolioCapacity(data);
    document.getElementById("pf-total-notional").textContent = data.total_arb_notional_usdt;
    document.getElementById("pf-total-delta").textContent = data.total_net_delta_usdt;
    document.getElementById("pf-weighted-apr").textContent =
      data.weighted_net_apr_pct != null ? `${data.weighted_net_apr_pct}%` : "--";

    const exposureWarnings = (data.pairs || []).filter((p) => p.delta_warning);
    const warnings = [data.warning, ...exposureWarnings.map((p) => p.position_warning)].filter(Boolean);
    if (exposureWarnings.length) {
      warnings.push("敞口巡检常开；持续异常会重复告警。" +
        (data.external_alerts_configured ? "已接入外部通知渠道。" : "外部通知未配置，请关注本页红色警报与服务日志。"));
    }
    warnEl.classList.toggle("alert-danger", exposureWarnings.length > 0);
    updateExposureBanner(exposureWarnings.length ? warnings.join(" · ") : "");
    if (warnings.length) {
      warnEl.textContent = warnings.join(" · ");
      warnEl.classList.remove("hidden");
    } else {
      warnEl.classList.add("hidden");
    }

    if (portfolio.basisShown !== data.basis_monitor) {
      portfolio.basisShown = data.basis_monitor;
      renderBasisMonitor(venue === "okx" ? data.basis_monitor : null);
    }
    const pairs = data.pairs || [];
    const assets = new Set(venue === "okx" ? data.cleanup_assets || [] : []);
    const extra = [...assets].filter((ccy) => !pairs.some((p) => p.base_ccy === ccy));
    const dust = document.getElementById("portfolio-dust");
    const dustHtml = extra.length ? "小额单腿余额 · " + extra.map((ccy) =>
      `<strong>${escapeHtml(ccy)}</strong> ${cleanupButton(ccy)}`).join("　") : "";
    dust.classList.toggle("hidden", !extra.length);
    if (dust.shown !== dustHtml) dust.innerHTML = dust.shown = dustHtml;

    trackPositionEarnings(pairs);
    if (!pairs.length) {
      tbody.innerHTML = `<tr><td colspan="${portfolioColumns()}" class="empty-cell">当前账户暂无配对套利持仓</td></tr>`;
      return;
    }
    const gone = new Map([...tbody.querySelectorAll(".pf-row")].map(row => [portfolioRowKey(row.pair), row]));
    const first = !gone.size;
    if (first) tbody.textContent = "";
    const fresh = document.createElement("template");
    fresh.innerHTML = pairs.map(p => renderPortfolioRow(p, assets)).join("");
    const rows = [...fresh.content.children];
    pairs.forEach((p, i) => {
      const key = portfolioRowKey(p);
      const [next, nextDetail] = [rows[2 * i], rows[2 * i + 1]];
      let row = gone.get(key);
      if (row) {
        gone.delete(key);
        patchNode(row, next);
        patchNode(row.nextElementSibling, nextDetail);
      } else {
        row = next;
        tbody.append(next, nextDetail);
      }
      row.pair = p;
      row.serverIndex = i;
      row.querySelector(".premium-close-slot").pair = p;
    });
    gone.forEach((row) => { row.nextElementSibling.remove(); row.remove(); });
    renderPremiumCloses();
    syncPortfolioDetails();
    sortPortfolioRows(first);
    refreshPositionEarnings();
  }

  async function closePairAtLimit(pair) {
    const priorTask = premiumTask(pair);
    const priorWatch = priorTask ? null : premiumWatch(pair);
    const spotSymbol = pair.spot_symbol;
    const perpSymbol = pair.perp_symbol;
    const direction = pair.direction;
    const qty = pair.recommended_close_qty_base;
    const dirLabel = direction === "positive" ? "正套" : "反套";
    if (!state.simulated || priorTask || priorWatch) {
      const prefix = priorTask
        ? "将先停止溢价平仓并重新核对剩余仓位。\n"
        : priorWatch
          ? "将先取消预设溢价监测并立即按当前配对仓位平仓。\n"
          : "";
      const ok = window.confirm(
        prefix +
        `[${state.simulated ? "模拟盘" : "实盘"}限价平仓] 以 Post-Only 限价挂单平仓 ${spotSymbol} / ${perpSymbol} (${dirLabel} · 数量 ${qty})？\n\n确认后按账户总配对数量挂单平仓，覆盖多笔开仓任务。${closeCleanupNote()}`
      );
      if (!ok) return;
    }
    return async () => {
      const body = { ...portfolioClosePayload(pair), force_market_mode: false };
      if (priorTask) body.replace_premium_task_id = priorTask.task_id;
      else if (priorWatch) body.replace_premium_watch_id = priorWatch.watch_id;
      const snap = await apiFetch(oneClickCloseUrl("/api/portfolio/close-now"), {
        method: "POST",
        body: JSON.stringify(body),
      });
      showToast(`已启动限价平仓 (${perpSymbol}) · 任务 ${snap.task_id}`);
      await Promise.all([loadTasks(), loadPremiumWatches(), loadAccountCapital(true), loadPortfolio(true)]);
    };
  }

  async function closePairAtMarket(pair) {
    const priorClose = activeCloseTask(pair);
    const priorWatch = priorClose ? null : premiumWatch(pair);
    const spotSymbol = pair.spot_symbol;
    const perpSymbol = pair.perp_symbol;
    const direction = pair.direction;
    const qty = pair.recommended_close_qty_base;
    const dirLabel = direction === "positive" ? "正套" : "反套";
    const prefix = priorClose
      ? (priorClose.close_premium_pct != null
        ? "将先停止溢价平仓并重新核对剩余仓位，然后双边市价全平。\n"
        : "将先停止当前限价平仓并重新核对剩余仓位，然后双边市价全平。\n")
      : priorWatch
        ? "将先取消预设溢价监测，然后立即双边市价全平。\n"
        : "";
    const ok = window.confirm(
      prefix +
      `[${state.simulated ? "模拟盘" : "实盘"}市价全平] 立即以双边市价全平 ${spotSymbol} / ${perpSymbol} (${dirLabel} · 数量 ${qty})？\n\n将按单笔市价上限自动分批吃单并即时对冲，结束后自动两段式收尾。${closeCleanupNote()}`
    );
    if (!ok) return;
    return async () => {
      const body = { ...portfolioClosePayload(pair), force_market_mode: true };
      if (priorClose) {
        if (priorClose.close_premium_pct != null) body.replace_premium_task_id = priorClose.task_id;
        else body.replace_close_task_id = priorClose.task_id;
      } else if (priorWatch) {
        body.replace_premium_watch_id = priorWatch.watch_id;
      }
      const snap = await apiFetch(oneClickCloseUrl("/api/portfolio/close-now"), {
        method: "POST",
        body: JSON.stringify(body),
      });
      showToast(`已启动市价全平 (${perpSymbol}) · 任务 ${snap.task_id}`);
      await Promise.all([loadTasks(), loadPremiumWatches(), loadAccountCapital(true), loadPortfolio(true)]);
    };
  }

  function toggleAutoClose(pair) {
    const { base_ccy: ccy, auto_close: auto } = pair;
    const enabled = auto.status === "off";
    if (enabled) {
      const over = Number(auto.lost_pct) >= Number(auto.limit_pct);
      const next = portfolioTime(pair.next_funding_ts_ms).slice(11, 16);
      const now = auto.lost_pct == null ? "" : `\n现在已亏 ${autoCloseUsd(pair, auto.lost_pct)} U` + (over
        ? `，已经超过上限。下次结算${next ? `（${next}）` : ""}后约 5 分钟再查，如果还是超过，就会开始平仓。` : "。");
      const ok = window.confirm(
        `打开 ${ccy} 的自动平仓？\n\n` +
        `资金费减利息，从最高点算起累计亏满仓位的 ${auto.limit_pct}%（现在约 ${autoCloseUsd(pair, auto.limit_pct)} U），就把整个仓位平掉。每次资金费结算后约 5 分钟查一次，正在抢这个币时先不查。${now}\n\n` +
        "平仓方式和「限价平仓」一样，不会转成市价。溢价处在 24 小时最低的四分之一时，先按 24 小时中位溢价挂单，最多等 4 小时。" +
        (premiumTask(pair) || premiumWatch(pair) ? "\n触发时会取代现在的溢价平仓。" : "")
      );
      if (!ok) return;
    } else if (auto.status === "closing" && !window.confirm(
      `${ccy} 正在自动平仓。关闭后会停止平仓并撤掉挂单，已经平掉的部分不会恢复。确定关闭？`)) return;
    return async () => {
      await apiFetch("/api/portfolio/auto-close", {
        method: "PUT", body: JSON.stringify({ ccy, enabled }),
      });
      showToast(`${ccy} 自动平仓已${enabled ? "打开" : "关闭"}`);
      await Promise.all([loadTasks(), loadPortfolio(true)]);
    };
  }

  async function rebalancePair(pair, mode) {
    const { spot_symbol: spotSymbol, perp_symbol: perpSymbol, direction } = pair;
    const modeLabel = mode === "add" ? "加仓拉平" : "减仓拉平";
    const preview = await apiFetch(withVenue("/api/portfolio/rebalance"), {
      method: "POST",
      body: JSON.stringify({
        spot_symbol: spotSymbol,
        perp_symbol: perpSymbol,
        direction,
        mode,
        dry_run: true,
      }),
    });
    const sideTxt = preview.side === "buy" ? "买入" : "卖出";
    const envTag = state.simulated ? "模拟盘" : "实盘";
    const ok = window.confirm(
      `[${envTag} ${modeLabel}] ${preview.action_label}\n` +
        `交易标的: ${preview.symbol} (${sideTxt} ${preview.qty_base}, 约 ${preview.estimated_notional_usdt} U)\n` +
        `当前净敞口: ${preview.current_net_delta_base} (${preview.current_net_delta_usdt} U)\n` +
        `预计拉平后: ${preview.projected_net_delta_base} (${preview.projected_net_delta_usdt} U)\n\n` +
        `确认以市价单立即执行？共 ${preview.planned_order_count ?? 1} 笔，逐笔确认成交。`
    );
    if (!ok) return;
    const res = await apiFetch(withVenue("/api/portfolio/rebalance"), {
      method: "POST",
      body: JSON.stringify({
        spot_symbol: spotSymbol,
        perp_symbol: perpSymbol,
        direction,
        mode,
        dry_run: false,
      }),
    });
    if (res.warning || res.order_status !== "filled") {
      showToast(
        `${modeLabel}已成交 ${res.filled_qty_base ?? "0"}，${res.warning ?? "订单等待成交确认"}`,
        "error"
      );
    } else {
      showToast(
        `${modeLabel}已执行 ${res.order_count ?? 1} 笔 (${res.action_label} ${res.filled_qty_base ?? res.qty_base})，拉平后净敞口 ${res.post_net_delta_base ?? res.projected_net_delta_base}`,
        "success"
      );
    }
    await Promise.all([
      loadPortfolio(true),
      loadAccountCapital(true),
      loadTasks(),
      loadV2ManagedPositions(),
      loadV2RiskConfig(),
    ]);
  }

  function bindPortfolioActions() {
    const tbody = document.getElementById("portfolio-tbody");
    tbody.addEventListener("click", (event) => {
      const btn = event.target.closest("button");
      if (!portfolio.stale || !btn?.closest(".pf-col-actions") || btn.matches(".btn-open-detail")) return;
      event.stopPropagation();
      showToast("持仓数据已过期，恢复后才能操作", "error");
    }, true);
    tbody.addEventListener("click", async (event) => {
      const btn = event.target.closest("button");
      const pair = btn?.closest(".pf-row")?.pair;
      if (!pair) return;
      // `pair` stays what was on screen at the click, also while a dialog is open.
      const run = async (label, work) => {
        btn.disabled = true;
        btn.dataset.busy = "1";
        try {
          await work();
        } catch (err) {
          showToast(`${label}失败: ${err.message}`, "error");
        } finally {
          delete btn.dataset.busy;
          btn.disabled = false;
          renderPortfolio();
        }
      };
      if (btn.matches(".btn-open-premium")) {
        openPremiumModal(pair.spot_symbol, pair.perp_symbol, "7d", pair.direction || null);
      } else if (btn.matches(".btn-open-detail")) {
        openDetailModal({
          spotSymbol: pair.spot_symbol, perpSymbol: pair.perp_symbol,
          direction: pair.direction || "positive", mode: btn.dataset.mode,
        });
      } else if (btn.matches(".btn-cleanup")) {
        await run("清理零头", () => cleanupAsset(btn.dataset.ccy));
      } else if (btn.matches(".btn-portfolio-close-now")) {
        const send = await closePairAtLimit(pair);
        if (send) await run("限价平仓", send);
      } else if (btn.matches(".btn-portfolio-market-close")) {
        const send = await closePairAtMarket(pair);
        if (send) await run("市价全平", send);
      } else if (btn.matches(".btn-auto-close")) {
        const send = toggleAutoClose(pair);
        if (send) await run("自动平仓设置", send);
      } else if (btn.matches(".btn-portfolio-rebalance")) {
        const mode = btn.dataset.mode;
        await run(mode === "add" ? "加仓拉平" : "减仓拉平", () => rebalancePair(pair, mode));
      }
    });
    document.getElementById("portfolio-dust").addEventListener("click", async (event) => {
      const btn = event.target.closest(".btn-cleanup");
      if (!btn) return;
      btn.disabled = true;
      try { await cleanupAsset(btn.dataset.ccy); } finally { btn.disabled = false; }
    });
  }

  function renderBorrowAvailabilityCell(r) {
    if (r.borrow_status_reason) {
      const tip = escapeHtml(r.borrow_status_reason);
      if (r.borrow_supported === false) return `<span class="text-muted" title="${tip}">--</span>`;
      if (r.borrow_available_usdt == null) return `<span class="text-muted" title="${tip}">未核实</span>`;
      const amount = Number(r.borrow_available_usdt);
      const display = amount > 0 && amount < 0.01 ? "<0.01" : r.borrow_available_usdt;
      return `<span class="${amount > 0 ? "text-pos" : "text-warn"}" title="${tip}">${escapeHtml(display)} U</span>`;
    }
    const src = r.borrow_quota_source || "";
    if (r.direction === "positive" || src === "not_needed") {
      return '<span class="text-muted" title="正向套利无需借币">--</span>';
    }
    if (src === "unsupported") {
      return '<span class="text-neg" title="无全仓杠杆交易对或当前不支持借币">不可借</span>';
    }
    if (src === "margin_supported_no_key") {
      return '<span class="text-muted" title="支持杠杆借币；配置实盘 API 密钥后可查实时借币池余量">支持杠杆</span>';
    }
    if (r.borrow_available_usdt != null) {
      const usdtVal = Number(r.borrow_available_usdt);
      const cls = usdtVal >= 100 ? "text-pos" : usdtVal > 0 ? "text-warn" : "text-neg";
      const srcLabel =
        src === "account_max_loan"
          ? "账户实时最大可借 (max-loan)"
          : src === "platform_inventory"
            ? "平台可借库存 (available-inventory)"
            : "公开借币额度上限";
      const baseText =
        r.borrow_available_base != null ? `${r.borrow_available_base} ${r.base_ccy}` : "--";
      const tip = `${srcLabel}: ${baseText} (约 ${r.borrow_available_usdt} U)`;
      const displayVal = usdtVal >= 1000 ? usdtVal.toFixed(0) : r.borrow_available_usdt;
      return `<span class="${cls}" title="${escapeHtml(tip)}">${escapeHtml(displayVal)} U</span>`;
    }
    return '<span class="text-muted">--</span>';
  }

  function renderBorrowSupportCell(row) {
    const tip = escapeHtml(row.borrow_status_reason || "借币资格与额度尚未核实");
    if (row.borrow_supported === false || row.borrow_quota_source === "unsupported") {
      return `<span class="text-neg" title="${tip}">不支持借币</span>`;
    }
    if (row.borrow_supported === true) {
      if (row.borrow_availability_status === "zero") {
        return `<span class="text-warn" title="${tip}">支持 · 可借为0</span>`;
      }
      if (row.borrow_availability_status === "unknown") {
        return `<span class="text-muted" title="${tip}">支持 · 额度未核实</span>`;
      }
      return `<span class="text-pos" title="${tip}">支持借币</span>`;
    }
    return `<span class="text-muted" title="${tip}">未核实</span>`;
  }

  function syncBorrowFilter() {
    const filter = document.getElementById("scan-borrow-filter");
    const min = document.getElementById("scan-min-borrow-usdt");
    if (filter) filter.disabled = state.venue !== "okx";
    if (min) min.disabled = !filter || filter.disabled || filter.value !== "available";
  }

  function syncCollateralFilter() {
    syncBorrowFilter();
    const select = document.getElementById("scan-positive-collateral");
    if (select) {
      select.disabled = state.venue !== "okx" || document.getElementById("scan-direction").value === "negative";
    }
  }

  function renderSpotCollateralCell(row) {
    if (row.direction !== "positive" || state.venue !== "okx") return '<span class="text-muted">--</span>';
    const title = escapeHtml(row.spot_collateral_reason || "未核实抵押信息");
    if (row.spot_collateral_eligible === true) {
      const rate = row.spot_collateral_discount_rate;
      const suffix = rate != null ? ` · ${(Number(rate) * 100).toFixed(2)}%` : "";
      return `<span class="text-pos" title="${title}">计入${escapeHtml(suffix)}</span>`;
    }
    if (row.spot_collateral_eligible === false) {
      return `<span class="text-warn" title="${title}">不计入</span>`;
    }
    return `<span class="text-muted" title="${title}">未核实</span>`;
  }

  function bindScanLayout() {
    const panel = document.getElementById("scan-public");
    const results = panel?.querySelector(".scan-results");
    if (!results) return;
    const fitResults = () => {
      if (!panel.getClientRects().length) return;
      const top = results.getBoundingClientRect().top;
      results.style.setProperty("--scan-results-height", `${Math.max(160, window.innerHeight - top - 24)}px`);
    };
    const observer = new ResizeObserver(fitResults);
    [panel, document.querySelector(".topbar"), document.getElementById("live-warning-banner"),
      document.querySelector("#page-opportunities .workpage-header")].filter(Boolean)
      .forEach((element) => observer.observe(element));
    window.addEventListener("resize", fitResults);
    fitResults();
  }

  function renderScanHistory(item) {
    const rangeTip = item.premium_7d_min_pct != null && item.premium_7d_max_pct != null
      ? `7d 区间: ${formatSignedPct(item.premium_7d_min_pct)} ~ ${formatSignedPct(item.premium_7d_max_pct)}`
      : "点击查看历史溢价曲线";
    const chart = item.spot_symbol && item.perp_symbol
      ? `<button type="button" class="btn btn-ghost btn-xs btn-open-premium" data-spot="${escapeHtml(item.spot_symbol)}" data-perp="${escapeHtml(item.perp_symbol)}">曲线</button>`
      : "";
    return `<div class="scan-line" title="${escapeHtml(rangeTip)}"><span class="scan-label">24h</span> ${escapeHtml(formatSignedPct(item.premium_24h_avg_pct, 2))} <span class="scan-label">7d</span> ${escapeHtml(formatSignedPct(item.premium_7d_avg_pct, 2))}</div>
      <div class="scan-line scan-secondary"><span class="scan-label">分位</span> ${item.premium_7d_percentile != null ? `P${escapeHtml(item.premium_7d_percentile)}` : "--"} ${chart}</div>`;
  }

  function renderScanState(row) {
    const [cls, text, tip] = {
      open: ["tag-pos", "可开", "当前额度和保证金都够开一笔"],
      snipe: ["tag-warn", "需抢", "当前可借不足 100 U，需要等额度放出后抢"],
      busy: ["tag-info", "任务中", "该币已有任务占用"],
      unknown: ["tag-info", "未核实", "可借额度或账户状态未核实"],
      blocked: ["tag-danger", "暂不可开", row.margin_note || "当前不能加仓"],
    }[row.rank_state] || [];
    const [note, noteTip] = {
      spike: ["刚跳升", "只有最近一期费率划算，过去 24 小时实际资金费不够，等它站稳再看"],
      latest_only: ["仅一期", "过去 24 小时资金费没有取到，只按最近一期估算"],
      default: ["默认费率", "没有高于 OKX 默认费率（年化 10.95%）。历史上拿 7 天几乎都赚不回进出手续费"],
    }[row.rate_note] || [];
    return (row.held ? ' <span class="tag tag-info" title="当前有持仓，不受成交额门槛和显示行数限制">持仓</span>' : "")
      + (row.pinned_from ? ` <span class="tag tag-warn" title="10 分钟内评到过 ${escapeHtml(row.pinned_from)}，现在已经掉下来，先留在顶部方便观察。现在的级别看「评级」列">刚掉出 ${escapeHtml(row.pinned_from)}</span>` : "")
      + (cls ? ` <span class="tag ${cls}" title="${escapeHtml(tip)}">${text}</span>` : "")
      + (note ? ` <span class="tag ${row.rate_note === "default" ? "tag-info" : "tag-danger"}" title="${escapeHtml(noteTip)}">${note}</span>` : "");
  }

  const wholeUnits = (value) => Math.round(Number(value)).toLocaleString("en-US");

  // Tier in use on each leg, what still fits, and what the next step costs the whole pair.
  function tierSummary(row) {
    if (row.tier_pct == null) return null;
    const leg = (name, no, count) => no == null ? "" : `${name}第 ${no}/${count} 档`;
    const legs = [leg("借币", row.loan_tier, row.loan_tiers), leg("永续", row.swap_tier, row.swap_tiers)]
      .filter(Boolean).join("，");
    const last = row.tier_next_pct == null;
    const next = last ? "已是最高一档，不能再加"
      : `再加就整仓升到 ${row.tier_next_pct}%，仅升档就多占 ${wholeUnits(row.tier_jump_usd)} USD 保证金`;
    const cut = row.tier_cut_usdt == null ? ""
      : `减 ${wholeUnits(row.tier_cut_usdt)} U 可降到 ${row.tier_cut_pct}%，释放 ${wholeUnits(row.tier_cut_freed_usd)} USD 保证金`;
    return { legs, last, room: wholeUnits(row.tier_room_usdt),
      detail: `${legs}，合计 ${row.tier_pct}%。本档还能加 ${wholeUnits(row.tier_room_usdt)} U，${next}。${cut ? cut + "。" : ""}` };
  }

  function renderScanMargin(row) {
    const tier = tierSummary(row);
    const snipe = row.rank_state === "snipe";
    const most = snipe ? row.room_usdt : row.estimated_add_usdt;
    const planned = row.plan_add_usdt != null;
    const detail = [
      planned ? `规划第 ${row.plan_step} 步：加 ${wholeUnits(row.plan_add_usdt)} U，档位变为 ${row.plan_rate_pct}%，多占 ${wholeUnits(row.plan_margin_usd)} USD 保证金。`
        : row.plan_note ? `规划不加：${row.plan_note}。` : "",
      row.trade_profit_bps == null ? "" : `历史平均每 1 万 U 做一笔：资金费 ${row.trade_carry_bps} U，基差 ${row.trade_basis_bps} U，扣成本后 ${row.trade_profit_bps} U。`,
      tier?.detail,
      most == null ? row.margin_note || "账户或保证金档位未核实"
        : `只加这一个币时，${snipe ? "额度放出后" : ""}最多可加 ${wholeUnits(most)} U（${row.margin_note}），档位会到 ${row.maintenance_pct}%。`,
      "按公布档位估算单边金额，未计盘口、滑点和实际杠杆限制。",
    ].filter(Boolean).join("\n");
    if (!tier && !planned && !row.plan_note) {
      // No tier data, e.g. the server has not been restarted onto this version yet.
      return `<div title="${escapeHtml(detail)}">
        <div class="scan-line">${row.maintenance_pct == null ? "待核实" : escapeHtml(row.maintenance_pct) + "%"}</div>
        <div class="scan-line scan-secondary">${most == null ? "暂不可估" : `${snipe ? "放出后可加" : "可加"} ${escapeHtml(most)} U`}</div>
      </div>`;
    }
    const action = planned ? `<strong class="text-pos">加 ${wholeUnits(row.plan_add_usdt)} U</strong>`
      : row.plan_note ? '<span class="text-muted">不加</span>' : '<span class="text-muted">待核实</span>';
    const next = !tier ? "" : tier.last ? "已到最高档"
      : `再加升到 ${escapeHtml(row.tier_next_pct)}%`;
    return `<div title="${escapeHtml(detail)}">
      <div class="scan-line">${action}</div>
      <div class="scan-line scan-secondary">${tier ? `${escapeHtml(row.tier_pct)}% <span class="scan-label">本档余</span> ${tier.room} U` : "档位待核实"}</div>
      <div class="scan-line scan-label">${next}</div>
    </div>`;
  }

  function renderScanPlan(rows) {
    const box = document.getElementById("scan-plan");
    const known = state.venue === "okx" && rows?.some(r => r.plan_add_usdt != null || r.plan_note);
    box.classList.toggle("hidden", !known);
    if (!known) return;
    const steps = rows.filter(r => r.plan_step != null).sort((a, b) => a.plan_step - b.plan_step);
    if (!steps.length) {
      box.innerHTML = "<strong>建议加仓</strong> 现在没有值得加的币。悬停「梯度与建议」列可看每个币的原因。";
      return;
    }
    const total = (key) => steps.reduce((sum, r) => sum + Number(r[key]), 0);
    const daily = steps.reduce((sum, r) => sum + Number(r.plan_add_usdt) * Number(r.daily_net_bps) / 1e4, 0);
    box.innerHTML = "<strong>建议加仓</strong> " + steps.map(r =>
      `<span class="scan-plan-step">${escapeHtml(r.base_ccy)} <strong class="text-pos">${wholeUnits(r.plan_add_usdt)} U</strong>`
      + ` <span class="scan-label">加后 MM ${wholeUnits(r.plan_mm_pct)}%</span></span>`).join(" → ")
      + `<span class="scan-plan-total" title="每天净赚按当前费率计算，费率通常几天内回落。历史平均一笔约赚到 1.3 天的当前费率（难借的币 2.9 天），加上贴水回归，再扣进出手续费和滑点">`
      + `按当前费率每天约 +${daily.toFixed(1)} U，历史平均扣成本后整笔约 +${total("plan_profit_usdt").toFixed(0)} U</span>`;
  }

  function renderScanYield(row, netCls) {
    if (state.venue !== "okx") {
      return `<td data-label="净 APR" class="num scan-net ${netCls}"><strong>${escapeHtml(row.net_apr_pct)}%</strong></td>`;
    }
    const net = row.daily_net_bps;
    const cls = Number(net) > 0 ? "text-pos" : "text-neg";
    const signed = (v) => `${Number(v) > 0 ? "+" : ""}${v}`;
    // One basis point of 10,000 USDT is exactly 1 USDT.
    const title = net == null
      ? "借币利率未核实，无法估算每天净收益"
      : [
        `按当前费率，每 1 万 U 每天约 ${signed(net)} U：资金费 ${signed(row.daily_funding_bps)}，借币 -${row.daily_borrow_bps}`,
        row.day_funding_apr_pct == null ? "资金费按最近一期估算"
          : `资金费年化：最近一期 ${row.gross_funding_apr_pct}%，过去 24 小时实际 ${row.day_funding_apr_pct}%，取低的一个`,
        `进出一次手续费和滑点约 ${row.round_trip_cost_bps} U，只付一次，不计入排名`,
        "未计费率回落和基差变化，不是收益承诺",
      ].join("。");
    return `<td data-label="每 1 万 U 每天净赚 / 净 APR" class="num scan-net" title="${escapeHtml(title)}">
      <div class="scan-line">${net == null ? "待核实" : `<strong class="${cls}">${escapeHtml(signed(net))} U</strong>`}</div>
      <div class="scan-line scan-secondary">净 <span class="${netCls}">${escapeHtml(row.net_apr_pct)}%</span></div>
    </td>`;
  }

  // A coin whose funding has only just spiked is graded A for its gap alone. Just below the
  // line it is often a C, so say how far away the line is.
  function renderRatingTurn(row) {
    if (row.rating_turns_to == null || row.premium_bps == null) return "";
    // The gap is minus the premium.
    const bps = Math.max(1, Math.ceil(Math.abs(Number(row.rating_turns_at_bps) + Number(row.premium_bps))));
    const [cls, move] = row.rating_turns_to === "A" ? ["scan-label", "差价再扩"]
      : ["scan-secondary text-warn", "靠差价，再缩"];
    return `<div class="scan-line scan-turn ${cls}">${move} ${bps} bp 变 ${escapeHtml(row.rating_turns_to)}</div>`;
  }

  // How good an entry looks now, from what comparable coins went on to earn.
  function renderScanRating(row) {
    const notes = (row.rating_notes || []).join("\n");
    if (!row.rating) {
      return `<td data-label="评级" class="num scan-rating" title="${escapeHtml(notes || "数据不够，暂不评级")}"><span class="text-muted">--</span></td>`;
    }
    const expected = Math.round(Number(row.rating_profit_bps));
    return `<td data-label="评级" class="num scan-rating" title="${escapeHtml(notes)}">
      <div class="scan-line"><span class="grade grade-${escapeHtml(row.rating.toLowerCase())}">${escapeHtml(row.rating)}</span></div>
      <div class="scan-line scan-secondary ${expected > 0 ? "text-pos" : "text-neg"}">${expected > 0 ? "+" : ""}${expected} U</div>
      ${renderRatingTurn(row)}
    </td>`;
  }

  // The automatic loop's line above keeps moving while the table stands still, so say how old
  // the rows are.
  function renderScanDataTime() {
    const el = document.getElementById("scan-data-time");
    const at = state.scanner.dataAtByVenue[state.venue];
    if (!el || !at || el.classList.contains("hidden")) return;
    const age = Date.now() - at;
    const old = age >= SCAN_OLD_MS;
    const minutes = Math.floor(age / 60000);
    const ago = minutes < 60 ? `${minutes} 分钟` : `${Math.floor(minutes / 60)} 小时 ${minutes % 60} 分钟`;
    const text = `表格数据时间 ${new Date(at).toLocaleTimeString("zh-CN", { hour12: false })}`
      + (old ? `，已过去 ${ago}${state.scanner.inFlight ? "，正在刷新" : ""}` : "");
    if (el.textContent !== text) el.textContent = text;
    el.classList.toggle("text-warn", old);
  }

  function showScanDataTime(shown) {
    document.getElementById("scan-data-time")?.classList.toggle("hidden", !shown);
    renderScanDataTime();
  }

  function renderScanRows(rows) {
    const tbody = document.getElementById("scan-tbody");
    renderScanPlan(rows);
    showScanDataTime(true);
    if (state.venue === "okx") {
      const ranked = !rows?.length || rows.some(row => row.daily_net_bps != null);
      document.getElementById("scan-yield-heading").textContent = ranked ? SCAN_YIELD_HEADING_OKX : "净 APR ↓";
      document.getElementById("scan-method").textContent = ranked
        ? SCAN_METHOD_OKX
        : "借币利率未核实，暂按净 APR 排序。";
    }
    if (!rows || rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="empty-cell">未找到符合筛选条件的套利机会；可切换“全部”查看未核实状态</td></tr>';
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
            <tr${r.pinned ? ' class="scan-pinned"' : ""}
              data-spot="${escapeHtml(r.spot_symbol)}"
              data-perp="${escapeHtml(r.perp_symbol)}"
              data-dir="${escapeHtml(r.direction)}"
              data-ccy="${escapeHtml(r.base_ccy)}"
            >
              <td data-label="标的" class="scan-instrument">
                <div class="scan-line"><span class="scan-rank">${escapeHtml(r.rank)}</span> <strong class="mono">${escapeHtml(r.perp_symbol)}</strong></div>
                <div class="scan-line scan-secondary">${dirTag}${renderScanState(r)}${r.direction === "positive" && state.venue === "okx" ? ` <span class="scan-label">抵押</span> ${renderSpotCollateralCell(r)}` : ""}</div>
              </td>
              ${renderScanRating(r)}
              ${renderScanYield(r, netCls)}
              <td data-label="借币" class="num">
                <div class="scan-line">${renderBorrowSupportCell(r)}</div>
                <div class="scan-line scan-secondary"><span class="scan-label">可借</span> ${renderBorrowAvailabilityCell(r)}</div>
              </td>
              <td data-label="当期费率" class="num">
                <div class="scan-line">${escapeHtml(r.funding_rate_pct)}%</div>
                <div class="scan-line scan-secondary"><span class="scan-label">周期</span> ${escapeHtml(r.interval_hours)}h</div>
              </td>
              <td data-label="当前溢价" class="num">
                ${(() => {
                  const vis = resolveBasisVisual(r.premium_pct, { direction: r.direction, action: "open" });
                  return `
                    <div class="scan-line ${vis.cls}" title="${escapeHtml(`现货参考价: ${r.spot_price ?? "--"} / 合约参考价: ${r.perp_price ?? "--"}`)}">${escapeHtml(formatSignedPct(r.premium_pct))}</div>
                    <div class="scan-line scan-secondary">${escapeHtml(formatSignedBps(r.premium_bps))}</div>
                    ${vis.tag ? `<div class="scan-line basis-polarity-sub ${vis.cls}">${escapeHtml(vis.tag)}</div>` : ""}
                  `;
                })()}
              </td>
              ${state.venue === "okx"
                ? `<td data-label="梯度与建议" class="num">${renderScanMargin(r)}</td>`
                : `<td data-label="历史溢价" class="num">${renderScanHistory(r)}</td>`}
              <td data-label="年化明细" class="num">
                <div class="scan-line"><span class="scan-label">毛</span> ${escapeHtml(r.gross_funding_apr_pct)}%</div>
                <div class="scan-line scan-secondary"><span class="scan-label">借币</span> ${escapeHtml(r.borrow_cost_apr_pct)}%</div>
              </td>
              <td data-label="市场与成本" class="num">
                <div class="scan-line"><span class="scan-label">24h</span> ${escapeHtml(volM)} M USDT</div>
                <div class="scan-line scan-secondary"><span class="scan-label">回本</span> ${escapeHtml(r.breakeven_days ?? "--")} 天</div>
              </td>
              <td data-label="操作" class="scan-actions">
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
        const loopCcy = document.querySelector('#market-snipe-form [name="ccy"]');
        if (state.venue === "okx" && loopCcy && tr.dataset.ccy) {
          if (loopCcy.value !== tr.dataset.ccy) marketSnipeDraftId = null;
          loopCcy.value = tr.dataset.ccy;
          loopCcy.dispatchEvent(new Event("input"));
        }
        showToast(`已填充 ${tr.dataset.perp} (${tr.dataset.dir === "positive" ? "正套" : "反套"})`);
      });
    });
    updateTaskBorrowWarning();
  }

  function scheduleScannerRefresh() {
    clearTimeout(state.scanner.refreshTimer);
    state.scanner.refreshTimer = null;
    const enabled = document.getElementById("scan-auto-refresh")?.checked;
    const status = document.getElementById("scan-refresh-status");
    const setStatus = (text) => { if (status) status.textContent = text; };
    if (state.scanner.inFlight) {
      setStatus("正在扫描…");
      return;
    }
    if (!enabled) {
      setStatus("自动刷新已关闭");
      return;
    }
    if (!state.scanner.queriesByVenue[state.venue]) {
      setStatus("筛选后生效");
      return;
    }
    if (document.hidden || activeWorkspace !== "opportunities") {
      setStatus("返回机会筛选后恢复");
      return;
    }
    // Count from the last scan, not from now: whoever comes back to old rows gets new ones at once.
    const since = Date.now() - (state.scanner.endedAtByVenue[state.venue] || 0);
    const wait = Math.min(SCAN_REFRESH_MS, Math.max(0, SCAN_REFRESH_MS - since));
    const when = `${Math.ceil(wait / 1000)} 秒后`;
    setStatus(state.scanner.errorByVenue[state.venue] ? `刷新失败，${when}重试` : `${when}刷新`);
    state.scanner.refreshTimer = setTimeout(() => {
      state.scanner.refreshTimer = null;
      runScanner({ automatic: true });
    }, wait);
  }

  async function runScanner({ automatic = false } = {}) {
    if (state.scanner.inFlight) return;
    if (automatic && (document.hidden || activeWorkspace !== "opportunities")) {
      scheduleScannerRefresh();
      return;
    }
    const tbody = document.getElementById("scan-tbody");
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    let query = state.scanner.queriesByVenue[reqVenue];
    if (!automatic) {
      const direction = document.getElementById("scan-direction").value;
      const minVol = document.getElementById("scan-min-vol").value.trim();
      const holdingDays = document.getElementById("scan-holding-days").value.trim();
      const top = document.getElementById("scan-top").value;
      const borrowSelect = document.getElementById("scan-borrow-filter");
      const borrowFilter = borrowSelect && !borrowSelect.disabled ? borrowSelect.value : "all";
      const collateralSelect = document.getElementById("scan-positive-collateral");
      const positiveCollateral = collateralSelect && !collateralSelect.disabled ? collateralSelect.value : "all";
      const minBorrowUsdt = (document.getElementById("scan-min-borrow-usdt")?.value || "").trim();
      const params = new URLSearchParams({
        top: String(top),
        min_volume: minVol,
        direction,
        holding_days: holdingDays,
        check_borrow: "true",
        borrow_filter: borrowFilter,
        positive_collateral: positiveCollateral,
      });
      if (reqVenue === "okx") {
        params.set("margin_rank", "true");
        const planMm = document.getElementById("scan-plan-mm").value.trim();
        const coinCap = document.getElementById("scan-plan-cap").value.trim();
        if (planMm) params.set("plan_mm_pct", planMm);
        params.set("plan_coin_cap", coinCap || "0");
      }
      if (borrowFilter === "available" && minBorrowUsdt !== "") {
        params.set("min_borrow_usdt", minBorrowUsdt);
      }
      query = params.toString();
      state.scanner.queriesByVenue[reqVenue] = query;
    }
    if (!query) return;
    state.scanner.inFlight = true;
    const startedAt = Date.now();
    const button = document.getElementById("btn-scan");
    if (button) button.disabled = true;
    scheduleScannerRefresh();
    if (!automatic) {
      tbody.innerHTML = `<tr><td colspan="10" class="empty-cell">正在扫描 ${escapeHtml(venueLabel())} 全市场资金费率与借币额度，首次加载保证金档位需要更多时间…</td></tr>`;
    }
    showScanDataTime(automatic);
    try {
      const rows = await apiFetch(withVenue(`/api/scan?${query}`, reqVenue));
      if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) {
        return;
      }
      state.scanCacheByVenue[reqVenue] = rows || [];
      state.scanner.dataAtByVenue[reqVenue] = startedAt;
      state.scanner.errorByVenue[reqVenue] = false;
      renderScanRows(rows);
    } catch (err) {
      if (reqVenue === state.venue && reqSeq === state.venueSwitchSeq) {
        state.scanner.errorByVenue[reqVenue] = true;
        if (!automatic) {
          tbody.innerHTML = `<tr><td colspan="10" class="empty-cell text-neg">${escapeHtml(err.message)}</td></tr>`;
        }
      }
    } finally {
      state.scanner.inFlight = false;
      state.scanner.endedAtByVenue[reqVenue] = Date.now();
      if (button) button.disabled = false;
      scheduleScannerRefresh();
    }
  }

  function roundCleanUsdt(val) {
    if (!Number.isFinite(val) || val <= 0) return "10";
    if (val >= 500) return String(Math.round(val / 50) * 50);
    if (val >= 200) return String(Math.round(val / 25) * 25);
    if (val >= 100) return String(Math.round(val / 10) * 10);
    if (val >= 20) return String(Math.round(val / 5) * 5);
    if (val >= 2) return String(Math.round(val));
    return (Math.round(val * 100) / 100).toFixed(2);
  }

  function resetAdvancedManualFlags() {
    Object.keys(state.advancedManual).forEach((k) => {
      state.advancedManual[k] = false;
    });
  }

  function getTaskRecommendKey() {
    const perp = (document.getElementById("f-perp-symbol")?.value || "").trim().toUpperCase();
    const dir = document.getElementById("f-direction")?.value || "positive";
    const action = document.getElementById("f-action")?.value || "open";
    const makerLeg = document.getElementById("f-maker-leg")?.value || "spot";
    return `${state.venue}|${perp}|${dir}|${action}|${makerLeg}`;
  }

  function renderTaskRecommendMeta(data, { loading = false, errorText = "" } = {}) {
    const el = document.getElementById("task-recommend-meta");
    const bannerEl = document.getElementById("task-entry-basis-banner");
    const submitBtnEl = document.getElementById("btn-start-task");
    const curAction = document.getElementById("f-action")?.value || "open";
    if (!el) return;
    if (loading && !data) {
      el.classList.remove("hidden");
      el.innerHTML = `<div class="recommend-meta-row"><span class="recommend-meta-notes">正在结合实时盘口与历史成交计算推荐参数…</span></div>`;
      return;
    }
    if (errorText && !data) {
      el.classList.remove("hidden");
      el.innerHTML = `<div class="recommend-meta-row"><span class="recommend-meta-notes">已按规模公式即时填值（实时盘口暂不可用：${escapeHtml(errorText)}）</span></div>`;
      renderEntryBasisBanner(bannerEl, submitBtnEl, null, { action: curAction });
      return;
    }
    if (!data) {
      el.classList.add("hidden");
      el.innerHTML = "";
      renderEntryBasisBanner(bannerEl, submitBtnEl, null, { action: curAction });
      return;
    }
    const tierMap = { deep: "深盘口", medium: "中盘口", thin: "薄盘口" };
    const tierClass = data.liquidity_tier === "deep" || data.liquidity_tier === "thin" ? data.liquidity_tier : "medium";
    const tierLabel = tierMap[tierClass] || "中盘口";
    const notesText = Array.isArray(data.summary_notes) ? data.summary_notes.join(" · ") : "";
    const warnHtml = data.basis_warning
      ? `<div class="recommend-meta-warn">${escapeHtml(data.basis_warning)}</div>`
      : "";
    el.classList.remove("hidden");
    el.innerHTML = `
      <div class="recommend-meta-row">
        <span class="recommend-tier-pill ${tierClass}">${escapeHtml(tierLabel)}</span>
        <span class="recommend-meta-notes mono">${escapeHtml(notesText)}${loading ? "（更新中…）" : ""}</span>
      </div>
      ${warnHtml}
    `;
    renderEntryBasisBanner(bannerEl, submitBtnEl, data, {
      action: curAction,
      checkboxId: "task-basis-confirm-check",
      confirmed: taskEntryBasisConfirmed,
      onToggle: (checked) => { taskEntryBasisConfirmed = checked; },
    });
  }

  function applyTaskRecommendationToForm(data, { force = false } = {}) {
    if (!data) return;
    const hardMaxEl = document.getElementById("f-hard-max");
    const sliceEl = document.getElementById("f-single-slice");
    const threshEl = document.getElementById("f-hedge-threshold");
    const maxSecEl = document.getElementById("f-max-unhedged-sec");
    const advEl = document.getElementById("f-adverse-bps");
    const minBasisEl = document.getElementById("f-min-basis-bps");
    const takerModeEl = document.getElementById("f-taker-mode");
    const maxSlipEl = document.getElementById("f-max-slippage");
    const levEl = document.getElementById("f-leverage");
    const marginLevEl = document.getElementById("f-margin-leverage");
    if (!hardMaxEl || !sliceEl || !threshEl) return;

    if (force || !state.advancedManual.hardMax) {
      hardMaxEl.value = data.hard_max_unhedged_usdt;
    }
    const activeHardMax = Number(hardMaxEl.value);
    if (force || !state.advancedManual.singleSlice) {
      const recSlice = Number(data.single_slice_usdt);
      if (Number.isFinite(activeHardMax) && activeHardMax > 0 && recSlice > activeHardMax) {
        sliceEl.value = roundCleanUsdt(activeHardMax);
      } else {
        sliceEl.value = data.single_slice_usdt;
      }
    }
    const activeSlice = Number(sliceEl.value);
    if (force || !state.advancedManual.hedgeThreshold) {
      let recThresh = Number(data.hedge_threshold_usdt);
      if (Number.isFinite(activeHardMax) && activeHardMax > 0 && recThresh >= activeHardMax) {
        recThresh = Math.max(0.01, Number((activeHardMax * 0.45).toFixed(2)));
        threshEl.value = recThresh >= 1 ? roundCleanUsdt(recThresh) : recThresh.toFixed(2);
      } else if (Number.isFinite(activeSlice) && activeSlice > 0 && recThresh > activeSlice) {
        threshEl.value = roundCleanUsdt(activeSlice * 0.6);
      } else {
        threshEl.value = data.hedge_threshold_usdt;
      }
    }
    if (maxSecEl && (force || !state.advancedManual.maxUnhedgedSec)) {
      maxSecEl.value = String(data.max_unhedged_sec);
    }
    if (advEl && (force || !state.advancedManual.adverseBps)) {
      advEl.value = String(data.adverse_move_bps);
    }
    if (minBasisEl && (force || !state.advancedManual.minBasisBps)) {
      minBasisEl.value = String(data.min_acceptable_basis_bps);
    }
    if (takerModeEl && (force || !state.advancedManual.takerMode)) {
      takerModeEl.value = data.taker_order_type || "market";
    }
    if (maxSlipEl && (force || !state.advancedManual.maxSlippage)) {
      maxSlipEl.value = String(data.max_slippage_bps);
    }
    if (levEl && (force || !state.advancedManual.leverage)) {
      levEl.value = String(data.leverage);
    }
    if (marginLevEl && (force || !state.advancedManual.marginLeverage)) {
      marginLevEl.value = String(data.margin_leverage);
    }
    updateAdvancedSummaryText();
    updateTaskBorrowWarning();
  }

  function updateAdvancedSummaryText() {
    const el = document.getElementById("advanced-summary-text");
    if (!el) return;
    const hardMax = document.getElementById("f-hard-max")?.value.trim() || "--";
    const slice = document.getElementById("f-single-slice")?.value.trim() || "--";
    const thresh = document.getElementById("f-hedge-threshold")?.value.trim() || "--";
    const maxSec = document.getElementById("f-max-unhedged-sec")?.value.trim() || "--";
    const advBps = document.getElementById("f-adverse-bps")?.value.trim() || "--";
    const minBasis = document.getElementById("f-min-basis-bps")?.value.trim() || "--";
    const makerLeg = document.getElementById("f-maker-leg")?.value || "spot";
    const lev = document.getElementById("f-leverage")?.value.trim() || "--";
    const marginLev = document.getElementById("f-margin-leverage")?.value.trim() || lev;
    const dir = document.getElementById("f-direction")?.value || "positive";
    const levText = dir === "negative" ? `${lev}x/${marginLev}x` : `${lev}x`;
    let text = `硬顶 ${hardMax}U · 切片 ${slice}U · 满 ${thresh}U 对冲 · ${maxSec}s/${advBps}bps · 基差 ${minBasis} · ${makerLeg} · ${levText}`;
    if (state.venue === "binance") {
      const modeVal = document.getElementById("f-account-mode")?.value || "portfolio_margin";
      text += modeVal === "classic_split" ? " · Classic" : " · PAPI";
    }
    el.textContent = text;
  }

  function syncSmartAdvancedDefaults({ force = false, hardMaxEdited = false } = {}) {
    const hardMaxEl = document.getElementById("f-hard-max");
    const sliceEl = document.getElementById("f-single-slice");
    const threshEl = document.getElementById("f-hedge-threshold");
    const minBasisEl = document.getElementById("f-min-basis-bps");
    if (!hardMaxEl || !sliceEl || !threshEl) return;

    const action = document.getElementById("f-action")?.value || "open";
    const cached = state.taskRecommend.byKey[getTaskRecommendKey()] || null;
    let targetUsdt =
      state.targetMode === "notional"
        ? Number(document.getElementById("f-target-notional")?.value)
        : 0;
    if (
      state.targetMode === "base" &&
      cached &&
      Number(cached.ref_price) > 0
    ) {
      const baseQty = Number(document.getElementById("f-target-base")?.value);
      if (Number.isFinite(baseQty) && baseQty > 0) {
        targetUsdt = baseQty * Number(cached.ref_price);
      }
    }

    if (hardMaxEdited) {
      // User manually changed hard_max: keep it and only clamp slice/threshold for safety invariants.
      const hm = Number(hardMaxEl.value);
      if (Number.isFinite(hm) && hm > 0) {
        const curSlice = Number(sliceEl.value);
        if (!state.advancedManual.singleSlice || !Number.isFinite(curSlice) || curSlice <= 0 || curSlice > hm) {
          sliceEl.value = roundCleanUsdt(Math.min(hm, Math.max(1, hm / 2.5)));
        }
        const activeSlice = Number(sliceEl.value);
        const curThresh = Number(threshEl.value);
        const safeCap = Math.max(0.01, Number((hm * 0.45).toFixed(2)));
        if (!state.advancedManual.hedgeThreshold || !Number.isFinite(curThresh) || curThresh <= 0 || curThresh >= hm) {
          const desired = Math.min(activeSlice * 0.35, safeCap);
          threshEl.value = desired >= 1 ? roundCleanUsdt(desired) : desired.toFixed(2);
        }
      }
      updateAdvancedSummaryText();
      updateTaskBorrowWarning();
      return;
    }

    if (Number.isFinite(targetUsdt) && targetUsdt > 0) {
      // Causal order: target -> single_slice -> hedge_threshold -> hard_max
      const sizeFloor = Math.min(targetUsdt, 50);
      const sizeCeil = Math.min(targetUsdt, 1000);
      let rawSlice = Math.max(sizeFloor, Math.min(sizeCeil, 4.5 * Math.sqrt(targetUsdt)));
      if (cached && Number(cached.single_slice_usdt) > 0 && cached.liquidity_tier === "thin") {
        rawSlice = Math.min(rawSlice, Number(cached.single_slice_usdt));
      }
      let effSlice = Math.min(targetUsdt, Number(roundCleanUsdt(rawSlice)));
      if (!Number.isFinite(effSlice) || effSlice <= 0) {
        effSlice = Math.max(0.01, Math.min(targetUsdt, 50));
      }
      const effSliceStr = effSlice >= 1 ? String(effSlice) : effSlice.toFixed(2);

      const tierRatio = cached?.liquidity_tier === "deep" ? 0.45 : cached?.liquidity_tier === "thin" ? 0.30 : 0.35;
      let rawThresh = Math.max(Math.min(effSlice, 20), effSlice * tierRatio);
      if (effSlice > 20) rawThresh = Math.min(rawThresh, effSlice * 0.6);
      let effThresh = Math.min(effSlice, Number(roundCleanUsdt(rawThresh)));
      if (!Number.isFinite(effThresh) || effThresh <= 0) {
        effThresh = Math.max(0.01, Math.min(effSlice, 1));
      }
      const effThreshStr = effThresh >= 1 ? String(effThresh) : effThresh.toFixed(2);

      const rawHm = Math.max(effSlice * 2.5, (effSlice + effThresh) * 1.6, 150);
      const effHm = Math.min(2500, Number(roundCleanUsdt(rawHm)));
      const effHmStr = String(effHm);

      if (force || !state.advancedManual.hardMax) {
        hardMaxEl.value = effHmStr;
      }
      const activeHm = Number(hardMaxEl.value);
      if (force || !state.advancedManual.singleSlice) {
        sliceEl.value = Number.isFinite(activeHm) && activeHm > 0 && effSlice > activeHm
          ? roundCleanUsdt(activeHm)
          : effSliceStr;
      }
      const activeSlice = Number(sliceEl.value);
      if (force || !state.advancedManual.hedgeThreshold) {
        let safeThresh = effThresh;
        if (Number.isFinite(activeHm) && activeHm > 0 && safeThresh >= activeHm) {
          safeThresh = Math.max(0.01, Number((activeHm * 0.45).toFixed(2)));
        }
        if (Number.isFinite(activeSlice) && activeSlice > 0 && safeThresh > activeSlice) {
          safeThresh = activeSlice * 0.6;
        }
        threshEl.value = safeThresh >= 1 ? roundCleanUsdt(safeThresh) : safeThresh.toFixed(2);
      }
    }

    if (minBasisEl && (force || !state.advancedManual.minBasisBps) && !cached) {
      minBasisEl.value = action === "close" ? "-50.0" : "-5.0";
    }
    updateAdvancedSummaryText();
    updateTaskBorrowWarning();
  }

  function scheduleTaskParamRecommend({ force = false, immediate = false } = {}) {
    clearTimeout(state.taskRecommend.timer);
    state.taskRecommend.timer = null;

    const perp = (document.getElementById("f-perp-symbol")?.value || "").trim().toUpperCase();
    if (!perp || perp.length < 3) {
      renderTaskRecommendMeta(null);
      return;
    }

    const spot = (document.getElementById("f-spot-symbol")?.value || "").trim().toUpperCase();
    const dir = document.getElementById("f-direction")?.value || "positive";
    const action = document.getElementById("f-action")?.value || "open";
    const makerLeg = document.getElementById("f-maker-leg")?.value || "spot";
    const notionalRaw = state.targetMode === "notional"
      ? (document.getElementById("f-target-notional")?.value || "").trim()
      : "";
    const baseRaw = state.targetMode === "base"
      ? (document.getElementById("f-target-base")?.value || "").trim()
      : "";
    if (notionalRaw && (!Number.isFinite(Number(notionalRaw)) || Number(notionalRaw) <= 0)) {
      return;
    }
    if (baseRaw && (!Number.isFinite(Number(baseRaw)) || Number(baseRaw) <= 0)) {
      return;
    }
    if (!notionalRaw && !baseRaw) {
      return;
    }

    const reqKey = getTaskRecommendKey();
    const cached = state.taskRecommend.byKey[reqKey] || null;
    renderTaskRecommendMeta(cached, { loading: true });

    const run = async () => {
      const reqSeq = ++state.taskRecommend.seq;
      const reqVenueSeq = state.venueSwitchSeq;
      const params = new URLSearchParams({
        perp_symbol: perp,
        direction: dir,
        action,
        maker_leg: makerLeg,
      });
      if (spot) params.set("spot_symbol", spot);
      if (notionalRaw) params.set("target_notional_usdt", notionalRaw);
      else if (baseRaw) params.set("target_base_qty", baseRaw);

      try {
        const data = await apiFetch(withVenue(`/api/tasks/recommend-params?${params.toString()}`));
        if (reqSeq !== state.taskRecommend.seq || reqVenueSeq !== state.venueSwitchSeq) {
          return;
        }
        state.taskRecommend.byKey[reqKey] = data;
        state.taskRecommend.lastData = data;
        applyTaskRecommendationToForm(data, { force });
        renderTaskRecommendMeta(data, { loading: false });
      } catch (err) {
        if (reqSeq !== state.taskRecommend.seq || reqVenueSeq !== state.venueSwitchSeq) {
          return;
        }
        renderTaskRecommendMeta(cached, { loading: false, errorText: err.message });
      }
    };

    if (immediate) {
      run();
    } else {
      state.taskRecommend.timer = setTimeout(run, 350);
    }
  }

  function deriveSpotFromPerp(perpRaw) {
    const p = String(perpRaw || "").trim().toUpperCase();
    if (!p) return "";
    if (state.venue === "binance") {
      return p;
    }
    return p.endsWith("-SWAP") ? p.slice(0, -5) : p;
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
    syncSmartAdvancedDefaults();
  }

  function getFormBorrowWarningText() {
    const dir = document.getElementById("f-direction")?.value;
    const action = document.getElementById("f-action")?.value;
    if (dir !== "negative" || action !== "open") {
      return "";
    }
    const perp = (document.getElementById("f-perp-symbol")?.value || "").trim().toUpperCase();
    const rows = state.scanCacheByVenue?.[state.venue] || [];
    const matched = perp ? rows.find((r) => String(r.perp_symbol || "").toUpperCase() === perp) : null;
    if (matched && matched.borrow_cost_apr_pct != null) {
      const apr = Number(matched.borrow_cost_apr_pct);
      if (Number.isFinite(apr) && apr >= 15) {
        return `高借币年化警告：${perp} 当前借币年化 ${apr.toFixed(2)}%（已取消 15% 硬上限，仍会按小时持续扣息，请确认净APR足够覆盖成本）。`;
      }
      if (Number.isFinite(apr)) {
        return "";
      }
    }
    return "反套借币提示：已取消最大借币年化硬上限，下单前请留意左侧扫描表的「借币APR%」与「净APR%」。";
  }

  function updateTaskBorrowWarning() {
    const el = document.getElementById("task-borrow-warning");
    if (!el) return;
    const msg = getFormBorrowWarningText();
    if (!msg) {
      el.textContent = "";
      el.classList.add("hidden");
      return;
    }
    el.textContent = msg;
    el.classList.remove("hidden");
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
    if (spotSymbol) {
      document.getElementById("f-spot-symbol").value = spotSymbol;
      state.spotManual = false;
    }
    if (perpSymbol) {
      document.getElementById("f-perp-symbol").value = perpSymbol;
      if (!spotSymbol) {
        document.getElementById("f-spot-symbol").value = deriveSpotFromPerp(perpSymbol);
        state.spotManual = false;
      }
    }
    if (direction) document.getElementById("f-direction").value = direction;
    if (action) document.getElementById("f-action").value = action;
    if (makerLeg) document.getElementById("f-maker-leg").value = makerLeg;

    resetAdvancedManualFlags();
    if (hardMaxUsdt != null) {
      document.getElementById("f-hard-max").value = hardMaxUsdt;
      state.advancedManual.hardMax = true;
    }
    if (singleSliceUsdt != null) {
      document.getElementById("f-single-slice").value = singleSliceUsdt;
      state.advancedManual.singleSlice = true;
    }
    if (hedgeThresholdUsdt != null) {
      document.getElementById("f-hedge-threshold").value = hedgeThresholdUsdt;
      state.advancedManual.hedgeThreshold = true;
    }
    if (maxUnhedgedSec != null) {
      document.getElementById("f-max-unhedged-sec").value = maxUnhedgedSec;
      state.advancedManual.maxUnhedgedSec = true;
    }
    if (adverseMoveBps != null) {
      document.getElementById("f-adverse-bps").value = adverseMoveBps;
      state.advancedManual.adverseBps = true;
    }
    if (minBasisBps != null) {
      document.getElementById("f-min-basis-bps").value = minBasisBps;
      state.advancedManual.minBasisBps = true;
    }
    if (takerMode) {
      document.getElementById("f-taker-mode").value = takerMode;
      state.advancedManual.takerMode = true;
    }
    if (maxSlippageBps != null) {
      document.getElementById("f-max-slippage").value = maxSlippageBps;
      state.advancedManual.maxSlippage = true;
    }
    if (leverage != null) {
      document.getElementById("f-leverage").value = leverage;
      state.advancedManual.leverage = true;
    }

    if (targetBaseQty) {
      setTargetMode("base");
      document.getElementById("f-target-base").value = targetBaseQty;
    } else if (targetNotionalUsdt) {
      setTargetMode("notional");
      document.getElementById("f-target-notional").value = targetNotionalUsdt;
    }
    document.getElementById("f-task-id").value = taskId || "";
    document.getElementById("task-form").dataset.sourceOpenTaskId = sourceOpenTaskId || "";
    syncSmartAdvancedDefaults();
    scheduleTaskParamRecommend({ immediate: true });
    if (!sourceOpenTaskId) {
      document.getElementById("preview-box")?.classList.add("hidden");
    }
    updateTaskBorrowWarning();
    revealWorkspaceTarget("task-form");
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
        margin_leverage: Number(document.getElementById("f-margin-leverage")?.value || 10),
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

  function samePriceStr(a, b) {
    if (a == null || b == null) return false;
    const sa = String(a).trim();
    const sb = String(b).trim();
    if (!sa || !sb) return false;
    if (sa === sb) return true;
    const norm = (s) => (s.includes(".") ? s.replace(/\.?0+$/, "") : s);
    return norm(sa) === norm(sb);
  }

  function renderLegOrderBook(book, task) {
    if (!book) {
      return `
        <div class="leg-book-card">
          <div class="leg-book-head">
            <span class="leg-book-title text-muted">等待盘口推送...</span>
          </div>
        </div>
      `;
    }
    const isMakerLeg = book.leg_role === "maker";
    const roleBadge = isMakerLeg
      ? '<span class="tag tag-pos">MAKER</span>'
      : '<span class="tag tag-info">TAKER</span>';
    const sideBadge = `<span class="tag ${book.side === "buy" ? "tag-pos" : "tag-neg"}">${escapeHtml(book.side.toUpperCase())}</span>`;

    const asks = Array.isArray(book.asks) ? [...book.asks].slice(0, 5).reverse() : [];
    const bids = Array.isArray(book.bids) ? [...book.bids].slice(0, 5) : [];

    const allNotionals = [...asks, ...bids]
      .map((lv) => Number(lv.notional_usdt))
      .filter((n) => Number.isFinite(n) && n > 0);
    const maxNotional = allNotionals.length > 0 ? Math.max(...allNotionals) : 1;

    const activePx = isMakerLeg ? task.active_maker_order_price : null;
    const targetPx = isMakerLeg && !task.force_market_mode ? task.target_quote_price : null;
    const expectedSideCls = book.side === "buy" ? "book-row-bid" : "book-row-ask";
    let matchedActiveInLevels = false;
    let matchedTargetInLevels = false;

    const renderSideRows = (levels, sideCls) => {
      if (levels.length === 0) {
        return `<div class="empty-cell" style="padding:4px 0">暂无档位</div>`;
      }
      const matchSide = sideCls === expectedSideCls;
      return levels
        .map((lv) => {
          const isMine = matchSide && activePx != null && samePriceStr(lv.price, activePx);
          const isTarget = matchSide && !isMine && targetPx != null && samePriceStr(lv.price, targetPx);
          if (isMine) matchedActiveInLevels = true;
          if (isTarget) matchedTargetInLevels = true;
          const pct = Math.min(100, Math.max(4, (Number(lv.notional_usdt) / maxNotional) * 100 || 0));
          const extraCls = isMine ? "book-row-mine" : isTarget ? "book-row-target" : "";
          const badge = isMine
            ? '<span class="book-badge book-badge-mine">挂单</span>'
            : isTarget
              ? '<span class="book-badge book-badge-target">目标</span>'
              : "";
          return `
            <div class="book-row ${sideCls} ${extraCls}">
              <div class="book-depth-bar" style="width:${pct.toFixed(1)}%"></div>
              <span class="book-px-wrap"><span class="book-px">${escapeHtml(lv.price)}</span>${badge}</span>
              <span>${escapeHtml(lv.qty_base)}</span>
              <span class="text-muted">${escapeHtml(lv.notional_usdt)}</span>
            </div>
          `;
        })
        .join("");
    };

    const asksHtml = renderSideRows(asks, "book-row-ask");
    const bidsHtml = renderSideRows(bids, "book-row-bid");

    const nowTs = Date.now();
    const ageSec = book.ts_ms ? Math.max(0, (nowTs - Number(book.ts_ms)) / 1000) : null;
    const stale = ageSec != null && ageSec > 5.0;
    const tsLabel = book.ts_ms
      ? `${new Date(book.ts_ms).toLocaleTimeString()}${ageSec != null ? ` · ${ageSec.toFixed(1)}s前` : ""}`
      : "--";

    const insideChips = [];
    if (isMakerLeg && activePx != null && !matchedActiveInLevels) {
      insideChips.push(`<span class="book-inside-chip mine">★ 挂单 @ ${escapeHtml(activePx)}</span>`);
    }
    if (
      isMakerLeg &&
      targetPx != null &&
      !matchedTargetInLevels &&
      !samePriceStr(targetPx, activePx)
    ) {
      insideChips.push(`<span class="book-inside-chip target">目标 @ ${escapeHtml(targetPx)}</span>`);
    }

    return `
      <div class="leg-book-card">
        <div class="leg-book-head">
          <div class="leg-book-title">
            <span class="mono">${escapeHtml(book.symbol)}</span>
            ${roleBadge}
            ${sideBadge}
          </div>
          <div class="leg-book-meta">
            <span>点差 <strong class="mono">${book.spread_bps != null ? `${escapeHtml(book.spread_bps)} bps` : "--"}</strong></span>
            <span class="book-live-dot ${stale ? "stale" : ""}"></span>
            <span class="mono ${stale ? "text-warn" : ""}">${escapeHtml(tsLabel)}</span>
          </div>
        </div>
        <div class="book-cols-head">
          <span>价格 (${escapeHtml(task.symbol_quote || "USDT")})</span>
          <span>数量 (${escapeHtml(task.symbol_base || "")})</span>
          <span>金额 (U)</span>
        </div>
        <div class="book-side-list">${asksHtml}</div>
        <div class="book-mid-bar mono">
          <span>Mid: <strong>${escapeHtml(book.mid_price ?? "--")}</strong></span>
          <span>买一/卖一: ${escapeHtml(book.best_bid ?? "--")} / ${escapeHtml(book.best_ask ?? "--")}</span>
          ${insideChips.join("")}
        </div>
        <div class="book-side-list">${bidsHtml}</div>
      </div>
    `;
  }

  function renderTaskLiveOrderBooks(t) {
    const basisGateHtml =
      t.quote_basis_allowed === true
        ? '<span class="tag tag-pos">基差通过</span>'
        : t.quote_basis_allowed === false
          ? `<span class="tag tag-warn" title="${escapeHtml(t.quote_basis_reason || "")}">基差拦截</span>`
          : '<span class="text-muted">--</span>';

    const activeOrderDesc =
      t.active_maker_order_price != null
        ? `${escapeHtml(t.active_maker_order_price)}${t.active_maker_order_qty_base != null ? ` × ${escapeHtml(t.active_maker_order_qty_base)}` : ""}${t.active_maker_order_status ? ` (${escapeHtml(t.active_maker_order_status)})` : ""}`
        : "无挂单";

    const events = Array.isArray(t.recent_events) ? [...t.recent_events].slice(-12).reverse() : [];
    const eventsHtml =
      events.length === 0
        ? '<div class="empty-cell" style="padding:4px 0">等待执行动态...</div>'
        : events
            .map((ev) => {
              const lvl = ev.level === "error" ? "ev-error" : ev.level === "warning" ? "ev-warning" : "ev-info";
              const countHtml = ev.count && Number(ev.count) > 1 ? `<span class="ev-count">×${escapeHtml(ev.count)}</span>` : "";
              return `
                <div class="task-event-item ${lvl}">
                  <span class="ev-time">${new Date(ev.ts_ms).toLocaleTimeString()}</span>
                  <span class="ev-pill">${escapeHtml(ev.event_type)}</span>
                  <span class="ev-msg">${escapeHtml(ev.message)}</span>
                  ${countHtml}
                </div>
              `;
            })
            .join("");

    return `
      <div class="task-book-panel">
        <div class="task-quote-bar">
          <span class="quote-kv">Maker 腿: <strong>${escapeHtml(String(t.maker_leg || "spot").toUpperCase())}</strong></span>
          <span class="quote-kv">当前挂单: <strong>${activeOrderDesc}</strong></span>
          <span class="quote-kv">策略目标价: <strong>${t.force_market_mode ? "市价吃单" : escapeHtml(t.target_quote_price ?? "--")}</strong></span>
          <span class="quote-kv">基差门控: ${basisGateHtml}</span>
          ${t.state_reason ? `<span class="quote-kv">状态原因: <strong class="text-warn">${escapeHtml(t.state_reason)}</strong></span>` : ""}
        </div>
        <div class="task-books-grid">
          ${renderLegOrderBook(t.spot_orderbook, t)}
          ${renderLegOrderBook(t.perp_orderbook, t)}
        </div>
        <div class="task-events-box">
          <div class="task-events-head">
            <span>最近运行动态与诊断日志</span>
            <span class="mono">${events.length} 条</span>
          </div>
          <div class="task-events-list">${eventsHtml}</div>
        </div>
      </div>
    `;
  }

  function groupTasksForDisplay(tasks) {
    const entriesById = new Map();
    const standalone = [];

    for (const t of tasks || []) {
      if (t.action === "open") {
        entriesById.set(t.task_id, {
          cardId: t.task_id,
          primary: t,
          linkedCloses: [],
        });
      }
    }

    for (const t of tasks || []) {
      if (t.action === "open") continue;
      if (t.source_open_task_id && entriesById.has(t.source_open_task_id)) {
        entriesById.get(t.source_open_task_id).linkedCloses.push(t);
      } else {
        standalone.push({
          cardId: t.task_id,
          primary: t,
          linkedCloses: [],
        });
      }
    }

    const allEntries = [...entriesById.values(), ...standalone];
    for (const entry of allEntries) {
      entry.linkedCloses.sort((a, b) => {
        if (Boolean(a.is_active) !== Boolean(b.is_active)) {
          return a.is_active ? -1 : 1;
        }
        return Number(b.updated_ts_ms || 0) - Number(a.updated_ts_ms || 0);
      });
      entry.activeClose = entry.linkedCloses.find((c) => c.is_active) || null;
      entry.latestClose = entry.linkedCloses[0] || null;
      entry.cardIsActive = Boolean(entry.primary.is_active || entry.activeClose);
      entry.latestUpdatedTsMs = Math.max(
        Number(entry.primary.updated_ts_ms || 0),
        ...entry.linkedCloses.map((c) => Number(c.updated_ts_ms || 0))
      );
      entry.combinedFillCount =
        Number(entry.primary.fill_count || 0) +
        entry.linkedCloses.reduce((acc, c) => acc + Number(c.fill_count || 0), 0);

      if (entry.activeClose) {
        entry.mode = "closing";
        entry.displayTask = entry.activeClose;
      } else if (entry.linkedCloses.length > 0 && !entry.primary.can_create_close) {
        entry.mode = "closed";
        entry.displayTask = entry.latestClose;
      } else if (entry.linkedCloses.length > 0 && entry.primary.can_create_close) {
        entry.mode = "close_interrupted";
        entry.displayTask = entry.primary;
      } else {
        entry.mode = "normal";
        entry.displayTask = entry.primary;
      }
    }

    // Live prices and risk events change updated_ts_ms continuously. Keep
    // existing active cards in place; append newly active cards after them.
    const previousActiveOrder = state.activeTaskCardOrderByVenue[state.venue] || [];
    const activeRanks = new Map(previousActiveOrder.map((id, rank) => [id, rank]));
    allEntries.sort((a, b) => {
      if (a.cardIsActive !== b.cardIsActive) {
        return a.cardIsActive ? -1 : 1;
      }
      if (a.cardIsActive) {
        const rankA = activeRanks.get(a.cardId) ?? Infinity;
        const rankB = activeRanks.get(b.cardId) ?? Infinity;
        if (rankA !== rankB) return rankA < rankB ? -1 : 1;
      }
      return b.latestUpdatedTsMs - a.latestUpdatedTsMs || a.cardId.localeCompare(b.cardId);
    });
    state.activeTaskCardOrderByVenue[state.venue] = allEntries
      .filter((entry) => entry.cardIsActive)
      .map((entry) => entry.cardId);
    return allEntries;
  }

  function taskCardHeaderSignature(entry, isExpanded, bookCollapsed) {
    const t = entry.primary;
    const lc = entry.latestClose;
    return [
      entry.mode,
      t.state,
      t.state_reason || "",
      t.last_error || "",
      t.state_label || "",
      t.stop_reason || "",
      t.remaining_notional_usdt || "",
      t.remaining_base_qty || "",
      t.resume_block_reason || "",
      JSON.stringify(t.close_verification || null),
      t.is_active ? "1" : "0",
      t.force_market_mode ? "1" : "0",
      t.close_premium_pct ?? "",
      state.marketHedgeSubmitting.has(t.task_id) ? "1" : "0",
      (state.marketHedgeArmedUntil.get(t.task_id) || 0) > Date.now() ? "1" : "0",
      t.can_resume ? "1" : "0",
      t.can_create_close ? "1" : "0",
      t.remaining_close_qty_base || "",
      lc ? `${lc.task_id}:${lc.state}:${lc.last_error || ""}:${lc.is_active ? "1" : "0"}:${lc.force_market_mode ? "1" : "0"}:${lc.close_premium_pct ?? ""}` : "",
      entry.activeClose ? `${state.marketHedgeSubmitting.has(entry.activeClose.task_id) ? "1" : "0"}:${(state.marketHedgeArmedUntil.get(entry.activeClose.task_id) || 0) > Date.now() ? "1" : "0"}` : "",
      JSON.stringify(lc?.close_verification || null),
      String(entry.combinedFillCount ?? 0),
      isExpanded ? "1" : "0",
      bookCollapsed ? "1" : "0",
    ].join("|");
  }

  function renderTaskCardTopHtml(entry, isExpanded, bookCollapsed) {
    const p = entry.primary;
    const ac = entry.activeClose;
    const lc = entry.latestClose;
    const cardId = entry.cardId;

    if (entry.mode === "closing" && ac) {
      const canSwitchAc = ["RUNNING", "PAUSED_BASIS", "HEDGING"].includes(ac.state);
      const acMarketBtn = canSwitchAc
        ? ac.force_market_mode
          ? '<button type="button" class="btn btn-warn btn-sm" disabled>市价全平中...</button>'
          : state.marketHedgeSubmitting.has(ac.task_id)
            ? '<button type="button" class="btn btn-warn btn-sm" disabled>切换市价中...</button>'
            : (state.marketHedgeArmedUntil.get(ac.task_id) || 0) > Date.now()
              ? `<button type="button" class="btn btn-danger btn-sm btn-market-hedge-task" data-id="${escapeHtml(ac.task_id)}">确认双边市价</button>`
              : `<button type="button" class="btn btn-warn btn-sm btn-market-hedge-task" data-id="${escapeHtml(ac.task_id)}">市价全平</button>`
        : "";
      return `
        <div class="task-title-group">
          <span class="task-id-label">${escapeHtml(p.task_id)}</span>
          <span class="tag tag-info">平仓中 · ${escapeHtml(ac.state)}</span>
          ${ac.force_market_mode ? '<span class="tag tag-info">双边市价平仓</span>' : ""}
          <span class="tag ${p.direction === "positive" ? "tag-pos" : "tag-neg"}">
            ${escapeHtml(p.direction.toUpperCase())} · 平仓中
          </span>
          <span class="mono">${escapeHtml(p.spot_symbol)} ↔ ${escapeHtml(p.perp_symbol)}</span>
          <span class="kpi-label">平仓目标: <strong class="mono">${escapeHtml(ac.target_display)}</strong></span>
          <span class="task-phase-chip mono">原建仓已成 ${escapeHtml(p.gross_maker_filled_base)} @ ${escapeHtml(p.maker_avg_price ?? "--")}</span>
        </div>
        <div class="task-actions-group">
          <button type="button" class="btn btn-secondary btn-sm btn-toggle-book" data-id="${escapeHtml(cardId)}">${bookCollapsed ? "展开盘口" : "收起盘口"}</button>
          <button type="button" class="btn btn-ghost btn-sm btn-toggle-fills" data-id="${escapeHtml(cardId)}">
            ${isExpanded ? "收起明细" : `成交明细 (${escapeHtml(entry.combinedFillCount)})`}
          </button>
          ${acMarketBtn}
          <button type="button" class="btn btn-danger btn-sm btn-stop-task" data-id="${escapeHtml(ac.task_id)}">停止平仓</button>
        </div>
      `;
    }

    if (entry.mode === "closed" && lc) {
      const check = lc.close_verification;
      const closeLabel = check?.status === "flat" ? "账户已核验清空"
        : check?.status === "ignored_tail" ? "本任务已平 · 小额尾差已忽略"
        : check?.status === "residual" ? "任务已平 · 账户有余仓"
        : "本任务已平 · 账户待核验";
      return `
        <div class="task-title-group">
          <span class="task-id-label">${escapeHtml(p.task_id)}</span>
          <span class="tag ${["flat", "ignored_tail"].includes(check?.status) ? "tag-pos" : "tag-danger"}">${closeLabel}</span>
          <span class="tag ${p.direction === "positive" ? "tag-pos" : "tag-neg"}">
            ${escapeHtml(p.direction.toUpperCase())} · 本任务已平
          </span>
          <span class="mono">${escapeHtml(p.spot_symbol)} ↔ ${escapeHtml(p.perp_symbol)}</span>
          <span class="task-phase-chip mono">建仓均价 ${escapeHtml(p.maker_avg_price ?? "--")} · 平仓均价 ${escapeHtml(lc.maker_avg_price ?? "--")}</span>
        </div>
        <div class="task-actions-group">
          <button type="button" class="btn btn-ghost btn-sm btn-toggle-fills" data-id="${escapeHtml(cardId)}">
            ${isExpanded ? "收起明细" : `成交明细 (${escapeHtml(entry.combinedFillCount)})`}
          </button>
        </div>
      `;
    }

    if (entry.mode === "close_interrupted" && lc) {
      return `
        <div class="task-title-group">
          <span class="task-id-label">${escapeHtml(p.task_id)}</span>
          <span class="tag ${stateBadgeClass(lc.state)}">平仓中断 · ${escapeHtml(lc.state)}</span>
          <span class="tag ${p.direction === "positive" ? "tag-pos" : "tag-neg"}">
            ${escapeHtml(p.direction.toUpperCase())} · 待继续平仓
          </span>
          <span class="mono">${escapeHtml(p.spot_symbol)} ↔ ${escapeHtml(p.perp_symbol)}</span>
          <span class="task-phase-chip mono">待平 ${escapeHtml(p.remaining_close_qty_base ?? "--")} ${escapeHtml(p.symbol_base)}</span>
        </div>
        <div class="task-actions-group">
          <button type="button" class="btn btn-ghost btn-sm btn-toggle-fills" data-id="${escapeHtml(cardId)}">
            ${isExpanded ? "收起明细" : `成交明细 (${escapeHtml(entry.combinedFillCount)})`}
          </button>
          <button type="button" class="btn btn-warn btn-sm btn-close-now" data-id="${escapeHtml(cardId)}" data-market="0">继续限价平仓</button>
          <button type="button" class="btn btn-danger btn-sm btn-close-now" data-id="${escapeHtml(cardId)}" data-market="1">市价全平</button>
        </div>
      `;
    }

    const t = p;
    const closeStatus = t.close_verification;
    const autoFlat = closeStatus?.auto_cleanup && closeStatus.status === "flat";
    const accountNeedsAttention = !t.is_active && closeStatus && !["flat", "pending", "ignored_tail"].includes(closeStatus.status);
    const showHeaderReason = !autoFlat && Boolean(t.state_reason && t.state_reason !== t.last_error);
    const shortReason =
      showHeaderReason && t.state_reason.length > 48
        ? `${t.state_reason.slice(0, 48)}...`
        : t.state_reason || "";
    return `
      <div class="task-title-group">
        <span class="task-id-label">${escapeHtml(t.task_id)}</span>
        <span class="tag ${autoFlat ? "tag-pos" : accountNeedsAttention ? "tag-danger" : stateBadgeClass(t.state)}">${autoFlat ? "已核验清零" : escapeHtml(t.state_label || t.state)}</span>
        ${t.force_market_mode ? '<span class="tag tag-info">双边市价对冲</span>' : ""}
        ${accountNeedsAttention ? '<span class="tag tag-danger">账户余仓 / 待复核</span>' : ""}
        ${
          showHeaderReason
            ? `<span class="kpi-label mono" title="${escapeHtml(t.state_reason)}">${escapeHtml(shortReason)}</span>`
            : ""
        }
        <span class="tag ${t.direction === "positive" ? "tag-pos" : "tag-neg"}">
          ${escapeHtml(t.direction.toUpperCase())} · ${escapeHtml(t.action.toUpperCase())}
        </span>
        <span class="mono">${escapeHtml(t.spot_symbol)} ↔ ${escapeHtml(t.perp_symbol)}</span>
        <span class="kpi-label">目标: <strong class="mono">${escapeHtml(t.target_display)}</strong></span>
      </div>
      <div class="task-actions-group">
        ${
          t.is_active
            ? `<button type="button" class="btn btn-secondary btn-sm btn-toggle-book" data-id="${escapeHtml(t.task_id)}">${bookCollapsed ? "展开盘口" : "收起盘口"}</button>`
            : ""
        }
        <button type="button" class="btn btn-ghost btn-sm btn-toggle-fills" data-id="${escapeHtml(t.task_id)}">
          ${isExpanded ? "收起明细" : `成交明细 (${escapeHtml(t.fill_count)})`}
        </button>
        ${
          t.is_active && ["RUNNING", "PAUSED_BASIS", "HEDGING"].includes(t.state)
            ? t.force_market_mode
              ? '<button type="button" class="btn btn-warn btn-sm" disabled>市价对冲中...</button>'
              : state.marketHedgeSubmitting.has(t.task_id)
                ? '<button type="button" class="btn btn-warn btn-sm" disabled>切换市价中...</button>'
                : (state.marketHedgeArmedUntil.get(t.task_id) || 0) > Date.now()
                  ? `<button type="button" class="btn btn-danger btn-sm btn-market-hedge-task" data-id="${escapeHtml(t.task_id)}">确认双边市价</button>`
                  : `<button type="button" class="btn btn-warn btn-sm btn-market-hedge-task" data-id="${escapeHtml(t.task_id)}">${t.action === "close" ? "市价全平" : "市价对冲"}</button>`
            : ""
        }
        ${
          t.is_active
            ? `<button type="button" class="btn btn-danger btn-sm btn-stop-task" data-id="${escapeHtml(t.task_id)}">优雅停止</button>`
            : ""
        }
        ${
          t.can_resume
            ? `<button type="button" class="btn btn-primary btn-sm btn-resume-task" data-id="${escapeHtml(t.task_id)}">${t.target_reached ? "继续收尾" : "继续执行剩余目标"}</button>`
            : ""
        }
        ${
          t.can_create_close
            ? `<button type="button" class="btn btn-warn btn-sm btn-close-now" data-id="${escapeHtml(t.task_id)}" data-market="0">限价平仓</button>
               <button type="button" class="btn btn-danger btn-sm btn-close-now" data-id="${escapeHtml(t.task_id)}" data-market="1">市价全平</button>`
            : ""
        }
      </div>
    `;
  }

  function renderTaskLiveBodyHtml(entry, isExpanded, bookCollapsed) {
    const t = entry.displayTask;
    const p = entry.primary;
    const lc = entry.latestClose;
    const cardId = entry.cardId;

    const feesText = Object.entries(t.total_fees_by_ccy || {})
      .map(([ccy, amt]) => `${amt} ${ccy}`)
      .join(", ") || "0";

    let cachedFills = state.taskFillsCache.get(cardId);
    if (!cachedFills) {
      const merged = [...(p.recent_fills || [])];
      for (const c of entry.linkedCloses) {
        if (c.recent_fills) merged.push(...c.recent_fills);
      }
      merged.sort((a, b) => Number(a.ts_ms || 0) - Number(b.ts_ms || 0));
      cachedFills = merged;
    }

    const drawerHtml = isExpanded
      ? `
        <div class="task-fills-drawer">
          <div class="table-wrap">
            <table class="data-table">
              <thead>
                <tr>
                  <th>Fill ID</th><th>阶段</th><th>角色</th><th>合约</th><th>方向</th>
                  <th class="num">成交价</th><th class="num">数量</th><th class="num">手续费</th><th>时间</th>
                </tr>
              </thead>
              <tbody>
                ${
                  cachedFills.length === 0
                    ? '<tr><td colspan="9" class="empty-cell">暂无成交流水</td></tr>'
                    : cachedFills
                        .map((f) => {
                          const phaseTag =
                            entry.linkedCloses.length > 0 && f.task_id !== cardId
                              ? '<span class="tag tag-info">平仓</span>'
                              : '<span class="tag tag-pos">建仓</span>';
                          return `
                        <tr>
                          <td class="mono">${escapeHtml(f.fill_id)}</td>
                          <td>${phaseTag}</td>
                          <td>${escapeHtml(f.leg_role.toUpperCase())}</td>
                          <td class="mono">${escapeHtml(f.symbol)}</td>
                          <td>${escapeHtml(f.side.toUpperCase())}</td>
                          <td class="num">${escapeHtml(f.fill_price)}</td>
                          <td class="num">${escapeHtml(f.fill_qty_base)}</td>
                          <td class="num">${escapeHtml(f.fee)} ${escapeHtml(f.fee_ccy)}</td>
                          <td class="mono">${new Date(f.ts_ms).toLocaleTimeString()}</td>
                        </tr>`;
                        })
                        .join("")
                }
              </tbody>
            </table>
          </div>
        </div>
      `
      : "";

    const showLiveBooks = t.is_active && !bookCollapsed;
    const liveBooksHtml = showLiveBooks ? renderTaskLiveOrderBooks(t) : "";

    const closeCheck = entry.latestClose?.close_verification || t.close_verification;
    const autoPending = closeCheck?.auto_cleanup && closeCheck.status === "pending";
    const autoFlat = t.close_verification?.auto_cleanup && t.close_verification.status === "flat";
    const showCloseCheck = closeCheck && (!t.is_active || closeCheck.status === "pending");
    const closeCheckHtml = showCloseCheck
      ? `<div class="inline-alert ${["flat", "ignored_tail", "pending"].includes(closeCheck.status) ? "alert-info" : "alert-danger"}" style="margin-top:8px">
          <strong>${autoPending ? "全平后自动检查并清理零头" : closeCheck.status === "pending" ? "平仓后待复核" : "平仓结束时账户复核"}</strong>
          ${closeCheck.checked_ts_ms ? escapeHtml(new Date(closeCheck.checked_ts_ms).toLocaleString()) : ""}
          ${escapeHtml(closeCheck.message || "任务成交进度不代表账户已全部清空，请等待交易所余额复核。")}
        </div>` : "";
    const stoppedTask = entry.mode === "close_interrupted" && lc ? lc : t;
    const alertText = stoppedTask.stop_reason || (
      entry.mode === "close_interrupted" && lc && lc.last_error
        ? lc.last_error
        : t.last_error);
    const alertPrefix =
      stoppedTask.stop_reason ? "停止原因：" : entry.mode === "close_interrupted"
        ? "平仓中断原因："
        : t.state === "HALTED"
          ? "任务已熔断/停止："
          : "风控/接口异常：";
    const interruptedSummary =
      entry.mode === "close_interrupted" && lc
        ? `<div class="task-phase-chip mono" style="margin-top:8px">上次平仓进度：${escapeHtml(lc.gross_maker_filled_base)} / ${escapeHtml(lc.target_display)} · 剩余待平 ${escapeHtml(p.remaining_close_qty_base ?? "--")} ${escapeHtml(p.symbol_base)}</div>`
        : "";

    const lockedBasisHtml = p.action === "open" ? renderLockedEntryBasisBadge(p) : "";
    return `
      ${lockedBasisHtml}
      <div class="progress-row">
        <div class="progress-track">
          <div class="progress-fill" style="width: ${Math.min(100, Number(t.progress_pct || 0))}%"></div>
        </div>
        <span class="mono">${escapeHtml(t.progress_pct)}%</span>
      </div>

      <div class="task-metrics-grid">
        <div class="metric-cell">
          <div class="metric-label">${autoFlat ? "原挂单未成交量（余仓已清）" : "剩余待执行"}${t.target_base_qty != null ? "（币 / U）" : "金额"}</div>
          <div class="metric-val">${t.remaining_base_qty != null ? `${escapeHtml(t.remaining_base_qty)} ${escapeHtml(t.symbol_base)} / ` : ""}${escapeHtml(fmtUsdFixed(t.remaining_notional_usdt, 2))} U</div>
        </div>
        <div class="metric-cell exposure-highlight">
          <div class="metric-label">未对冲净敞口 (币 / U)</div>
          <div class="metric-val">${escapeHtml(t.unhedged_net_base)} (${escapeHtml(t.unhedged_net_usdt ?? "--")} U)</div>
        </div>
        <div class="metric-cell">
          ${t.close_premium_pct != null ? `<div class="metric-label">平仓溢价 ${premiumOperator(t)} ${escapeHtml(t.close_premium_pct)}%</div>` : ""}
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
      ${interruptedSummary}
      ${closeCheckHtml}
      ${t.resume_block_reason && !autoFlat ? `<div class="inline-alert alert-warning" style="margin-top:8px"><strong>暂不能继续：</strong>${escapeHtml(t.resume_block_reason)}</div>` : ""}
      ${
        alertText && !autoFlat
          ? `<div class="inline-alert alert-danger" style="margin-top:8px;margin-bottom:0"><strong>${alertPrefix}</strong>${escapeHtml(alertText)}</div>`
          : ""
      }
      ${liveBooksHtml}
      ${drawerHtml}
    `;
  }

  // Compare scaled Decimal strings exactly, including the 99% history threshold.
  function compareTaskAmounts(left, right, leftFactor = 1n, rightFactor = 1n) {
    const parts = (value) => {
      const raw = String(value ?? "").trim();
      if (!/^\+?(?:\d+(?:\.\d*)?|\.\d+)$/.test(raw)) return null;
      const [whole, fraction = ""] = raw.replace(/^\+/, "").split(".");
      return [(whole || "0").replace(/^0+(?=\d)/, ""), fraction.replace(/0+$/, "")];
    };
    const a = parts(left);
    const b = parts(right);
    if (!a || !b) return null;
    const scale = Math.max(a[1].length, b[1].length);
    const af = BigInt(a[0] + a[1].padEnd(scale, "0")) * leftFactor;
    const bf = BigInt(b[0] + b[1].padEnd(scale, "0")) * rightFactor;
    return af === bf ? 0 : af > bf ? 1 : -1;
  }

  function taskHistoryCategory(entry) {
    if (entry.cardIsActive) return "active";
    const audit = entry.latestClose?.close_verification || entry.primary.close_verification;
    if (audit?.auto_cleanup && audit.status === "flat") return "completed";
    const hasFills = [entry.primary, ...entry.linkedCloses].some((t) =>
      Number(t.fill_count || 0) > 0 ||
      (t.recent_fills || []).length > 0 ||
      [t.gross_maker_filled_base, t.gross_taker_filled_base,
        t.maker_filled_notional_usdt, t.taker_filled_notional_usdt]
        .some((value) => compareTaskAmounts(value, "0") === 1)
    );
    if (!hasFills) return "unfilled";
    // Use the closing task's progress when closing, rather than its opening target.
    const t = entry.mode === "close_interrupted"
      ? entry.latestClose : entry.displayTask || entry.primary;
    if (!t) return "partial";
    if (t.target_reached === true) return "completed";
    const byBase = compareTaskAmounts(t.target_base_qty, "0") === 1;
    const target = byBase ? t.target_base_qty : t.target_notional_usdt;
    const filled = byBase ? t.gross_maker_filled_base : t.maker_filled_notional_usdt;
    const reached = compareTaskAmounts(filled, target, 100n, 99n);
    if (compareTaskAmounts(target, "0") === 1 && reached !== null) {
      return reached >= 0 ? "completed" : "partial";
    }
    const progress = compareTaskAmounts(t.progress_pct, "99");
    return progress !== null && progress >= 0 ? "completed" : "partial";
  }

  const TASK_HISTORY_GROUPS = [
    { key: "completed", label: "已完成成交", hint: "达到目标的 99% 及以上，或一键平仓后已核验清零", open: false },
    { key: "partial", label: "部分成交", hint: "已有成交且低于目标的 99%，或平仓未达该比例", open: true },
    { key: "unfilled", label: "完全未成交", hint: "没有任何成交记录", open: false },
  ];

  function ensureTaskGroups(container) {
    if (container.dataset.taskGroupsVenue === state.venue &&
        container.querySelector(".task-active-group")) return;
    container.dataset.taskGroupsVenue = state.venue;
    container.innerHTML = `
      <section class="task-active-group">
        <div class="task-group-heading">运行中 <span class="tag tag-info" data-task-count="active">0</span></div>
        <div class="task-group-cards" data-task-group="active"></div>
      </section>
      ${TASK_HISTORY_GROUPS.map((group) => `
        <details class="task-history-group" data-history-group="${group.key}">
          <summary>
            <span class="task-group-heading">${group.label} <span class="tag" data-task-count="${group.key}">0</span></span>
            <span class="task-group-hint">${group.hint}</span>
          </summary>
          <div class="task-group-cards" data-task-group="${group.key}"></div>
        </details>
      `).join("")}
    `;
    for (const group of TASK_HISTORY_GROUPS) {
      const details = container.querySelector(`[data-history-group="${group.key}"]`);
      const storageKey = `funding_arb_task_history_${state.venue}_${group.key}`;
      let open = group.open;
      try {
        const saved = localStorage.getItem(storageKey);
        if (saved !== null) open = saved === "open";
      } catch { /* Keep defaults if browser storage is unavailable. */ }
      details.open = open;
      details.addEventListener("toggle", () => {
        if (!details.isConnected) return;
        try {
          localStorage.setItem(storageKey, details.open ? "open" : "closed");
        } catch { /* Folding still works without browser storage. */ }
      });
    }
  }

  function renderTasks(tasks) {
    state.tasks = tasks || [];
    renderPremiumCloses();
    renderCloseProgress();
    const activeCount = state.tasks.filter((t) => t.is_active).length;
    document.getElementById("kpi-active-tasks").textContent = String(activeCount);

    const container = document.getElementById("tasks-list");
    const entries = groupTasksForDisplay(state.tasks);
    if (entries.length === 0) {
      container.innerHTML = '<div class="empty-cell">暂无运行中或历史任务</div>';
      renderLiveFillsTape([]);
      return;
    }
    ensureTaskGroups(container);
    const groups = { active: [], completed: [], partial: [], unfilled: [] };
    for (const entry of entries) groups[taskHistoryCategory(entry)].push(entry);
    container.querySelector(".task-active-group").hidden = groups.active.length === 0;
    for (const [key, items] of Object.entries(groups)) {
      container.querySelector(`[data-task-count="${key}"]`).textContent = String(items.length);
      renderTaskGroupCards(container.querySelector(`[data-task-group="${key}"]`), items);
    }

    const allRecentFills = [];
    for (const t of state.tasks) {
      if (t.recent_fills) {
        allRecentFills.push(...t.recent_fills);
      }
    }

    renderLiveFillsTape(allRecentFills);
  }

  function renderTaskGroupCards(container, entries) {
    if (entries.length === 0) {
      container.innerHTML = '<div class="empty-cell">暂无此类记录</div>';
      return;
    }
    const existingCards = Array.from(container.children).filter(
      (el) => el.classList && el.classList.contains("task-card") && el.dataset.taskId
    );
    const sameOrder =
      existingCards.length === entries.length &&
      entries.every((e, idx) => existingCards[idx].dataset.taskId === e.cardId);

    if (sameOrder) {
      entries.forEach((entry, idx) => {
        const card = existingCards[idx];
        const isExpanded = state.expandedTaskFills.has(entry.cardId);
        const bookCollapsed = state.collapsedTaskBooks.has(entry.cardId);
        card.className = `task-card ${entry.cardIsActive ? "task-active" : ""}`;

        const sig = taskCardHeaderSignature(entry, isExpanded, bookCollapsed);
        const topEl = card.querySelector(".task-card-top");
        if (topEl && card.dataset.headerSig !== sig) {
          card.dataset.headerSig = sig;
          topEl.innerHTML = renderTaskCardTopHtml(entry, isExpanded, bookCollapsed);
        }

        const bodyEl = card.querySelector(".task-live-body");
        if (bodyEl) {
          const prevEventsEl = bodyEl.querySelector(".task-events-list");
          const prevScrollTop = prevEventsEl ? prevEventsEl.scrollTop : 0;
          bodyEl.innerHTML = renderTaskLiveBodyHtml(entry, isExpanded, bookCollapsed);
          const nextEventsEl = bodyEl.querySelector(".task-events-list");
          if (nextEventsEl && prevScrollTop > 0) {
            nextEventsEl.scrollTop = prevScrollTop;
          }
        }
      });
    } else {
      container.innerHTML = entries
        .map((entry) => {
          const isExpanded = state.expandedTaskFills.has(entry.cardId);
          const bookCollapsed = state.collapsedTaskBooks.has(entry.cardId);
          const sig = taskCardHeaderSignature(entry, isExpanded, bookCollapsed);
          return `
            <div class="task-card ${entry.cardIsActive ? "task-active" : ""}" data-task-id="${escapeHtml(entry.cardId)}" data-header-sig="${escapeHtml(sig)}">
              <div class="task-card-top">
                ${renderTaskCardTopHtml(entry, isExpanded, bookCollapsed)}
              </div>
              <div class="task-live-body">
                ${renderTaskLiveBodyHtml(entry, isExpanded, bookCollapsed)}
              </div>
            </div>
          `;
        })
        .join("");
    }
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

  function mergeTasks(known, { tasks, task_ids: ids }) {
    if (!tasks.length && ids.length === known.length && ids.every((id, i) => id === known[i].task_id)) return known;
    const byId = new Map([...known, ...tasks].map(t => [t.task_id, t]));
    return ids.map(id => byId.get(id)).filter(Boolean);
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
    wsParams.set("delta", "1");
    if (state.authToken) {
      wsParams.set("token", state.authToken);
    }
    const wsUrl = `${proto}//${window.location.host}/ws/dashboard?${wsParams.toString()}`;
    setWsUi("ws-connecting", "连接中...");
    const reqVenue = state.venue;
    const reqSeq = state.venueSwitchSeq;
    const ws = new WebSocket(wsUrl);
    state.ws = ws;
    let pushed = [];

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
          if (Array.isArray(msg.premium_watches)) {
            renderPremiumWatches(msg.premium_watches);
          }
          // After the first frame only tasks that changed are sent. Build on pushed tasks
          // alone: a slower request could otherwise put an older version back for good.
          const next = msg.partial ? mergeTasks(pushed, msg) : msg.tasks || [];
          if (next === state.tasks) return;
          pushed = next;
          renderTasks(next);
        } else if (msg.type === "portfolio") {
          if (msg.venue !== state.venue) return;
          receivePortfolio(msg.data, true);
        } else if (msg.type === "account_overview") {
          if (msg.venue && msg.venue !== state.venue) return;
          renderAccountOverview(msg.data);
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
    scheduleScannerRefresh();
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
    renderPortfolioCapacity(null);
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
    state.collapsedTaskBooks.clear();
    state.taskFillsCache.clear();
    renderPremiumWatches([]);
    renderTasks([]);
    document.getElementById("f-task-id").value = "";
    document.getElementById("task-form").dataset.sourceOpenTaskId = "";

    applyVenueUi(v, true);

    document.getElementById("portfolio-tbody").innerHTML =
      `<tr><td id="portfolio-empty-cell" colspan="${portfolioColumns()}" class="empty-cell">正在加载 ${escapeHtml(venueLabel())} 账户持仓...</td></tr>`;

    const cachedScan = state.scanCacheByVenue[v];
    if (Array.isArray(cachedScan) && cachedScan.length > 0) {
      renderScanRows(cachedScan);
    } else {
      showScanDataTime(false);
      document.getElementById("scan-tbody").innerHTML =
        `<tr><td id="scan-empty-cell" colspan="10" class="empty-cell">点击「扫描机会」获取 ${escapeHtml(venueLabel())} 全市场排行</td></tr>`;
    }

    state.capital.lastData = null;
    state.accountOverview.lastData = null;
    state.accountOverview.lastFetchedMs = 0;
    resetCapitalMonitorUi("切换检测中");

    connectDashboardWs();
    await loadStatus(v);
    await Promise.all([loadAccountCapital(true), loadAccountOverview(true), loadPnlCalendar(), loadPortfolio(true), loadTasks(), loadPremiumWatches()]);
    showToast(`已切换至 ${venueLabel()} 单所套利控制台`);
  }

  function bindEvents() {
    document.getElementById("tasks-list").addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-id]");
      if (!btn) return;
      const id = btn.dataset.id;
      if (!id) return;

      if (btn.classList.contains("btn-toggle-book")) {
        if (state.collapsedTaskBooks.has(id)) {
          state.collapsedTaskBooks.delete(id);
        } else {
          state.collapsedTaskBooks.add(id);
        }
        renderTasks(state.tasks);
        return;
      }

      if (btn.classList.contains("btn-toggle-fills")) {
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
            withVenue(`/api/tasks/${encodeURIComponent(id)}/fills?include_linked=true`, reqVenue)
          );
          if (reqVenue !== state.venue || reqSeq !== state.venueSwitchSeq) return;
          state.taskFillsCache.set(id, fills);
        } catch (err) {
          showToast(err.message, "error");
        }
        renderTasks(state.tasks);
        return;
      }

      if (btn.classList.contains("btn-market-hedge-task")) {
        const nowTs = Date.now();
        const armedUntil = state.marketHedgeArmedUntil.get(id) || 0;
        if (armedUntil <= nowTs) {
          state.marketHedgeArmedUntil.set(id, nowTs + 8000);
          renderTasks(state.tasks);
          showToast("请 8 秒内再次点击「确认双边市价」：将撤销当前 Maker 挂单，双边改用市价立即成交剩余金额");
          setTimeout(() => {
            if ((state.marketHedgeArmedUntil.get(id) || 0) <= Date.now()) {
              state.marketHedgeArmedUntil.delete(id);
              renderTasks(state.tasks);
            }
          }, 8050);
          return;
        }
        state.marketHedgeArmedUntil.delete(id);
        state.marketHedgeSubmitting.add(id);
        renderTasks(state.tasks);
        try {
          await apiFetch(withVenue(`/api/tasks/${encodeURIComponent(id)}/market-hedge`), {
            method: "POST",
          });
          showToast(`已切换为双边市价对冲，正在立即成交: ${id}`);
          await loadTasks();
        } catch (err) {
          showToast(`切换市价对冲失败: ${err.message}`, "error");
        } finally {
          state.marketHedgeSubmitting.delete(id);
          renderTasks(state.tasks);
        }
        return;
      }

      if (btn.classList.contains("btn-stop-task")) {
        try {
          await apiFetch(withVenue(`/api/tasks/${encodeURIComponent(id)}/stop`), {
            method: "POST",
            body: JSON.stringify({ reason: "manual_stop" }),
          });
          showToast(`已触发优雅停止: ${id}`);
          await loadTasks();
        } catch (err) {
          showToast(err.message, "error");
        }
        return;
      }

      if (btn.classList.contains("btn-resume-task")) {
        btn.disabled = true;
        try {
          await apiFetch(withVenue(`/api/tasks/${encodeURIComponent(id)}/resume`), {
            method: "POST",
          });
          showToast(`已继续执行剩余目标: ${id}`);
          await loadTasks();
        } catch (err) {
          showToast(err.message, "error");
        } finally {
          btn.disabled = false;
        }
        return;
      }

      if (btn.classList.contains("btn-close-now")) {
        const t = state.tasks.find((item) => item.task_id === id);
        if (!t) return;
        const isMarket = btn.dataset.market === "1";
        const modeLabel = isMarket ? "市价全平" : "限价平仓";
        if (!state.simulated || isMarket) {
          const dirLabel = t.direction === "positive" ? "正套" : "反套";
          const qty = t.remaining_close_qty_base || t.gross_maker_filled_base;
          const stopNote = t.is_active ? "\n注意：当前建仓任务仍在运行，将先优雅停止再执行平仓。" : "";
          const modeNote = isMarket
            ? "确认后将直接以双边市价吃单平掉此任务的仓位（按单笔市价上限自动分批）。"
            : "确认后将在盘口挂 Post-Only 限价单平掉此任务的仓位。";
          const ok = window.confirm(
            `[${state.simulated ? "模拟盘" : "实盘"}${modeLabel}] ${modeLabel} ${t.spot_symbol} / ${t.perp_symbol} (${dirLabel} · 待平 ${qty} ${t.symbol_base})？${stopNote}\n\n${modeNote}同币种其他开仓请在持仓看板按账户总量平仓。${closeCleanupNote()}`
          );
          if (!ok) return;
        }
        btn.disabled = true;
        try {
          const closeUrl = oneClickCloseUrl(
            `/api/tasks/${encodeURIComponent(id)}/close-now`,
            isMarket ? { force_market_mode: "true" } : {}
          );
          await apiFetch(closeUrl, {
            method: "POST",
          });
          state.taskFillsCache.delete(id);
          showToast(`已启动${modeLabel} (${t ? t.perp_symbol : id})`);
          await Promise.all([loadTasks(), loadAccountCapital(true), loadPortfolio(true)]);
        } catch (err) {
          showToast(`${modeLabel}失败: ${err.message}`, "error");
        } finally {
          btn.disabled = false;
        }
      }
    });

    document.querySelectorAll("#venue-switcher .venue-tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        switchVenue(btn.dataset.venue);
      });
    });
    document.getElementById("tab-target-notional").addEventListener("click", () => {
      setTargetMode("notional");
      scheduleTaskParamRecommend({ immediate: true });
    });
    document.getElementById("tab-target-base").addEventListener("click", () => {
      setTargetMode("base");
      scheduleTaskParamRecommend({ immediate: true });
    });
    document.getElementById("f-target-notional").addEventListener("input", () => {
      taskEntryBasisConfirmed = false;
      syncSmartAdvancedDefaults();
      scheduleTaskParamRecommend();
    });
    document.getElementById("f-target-base").addEventListener("input", () => {
      taskEntryBasisConfirmed = false;
      syncSmartAdvancedDefaults();
      scheduleTaskParamRecommend();
    });
    document.getElementById("f-hard-max").addEventListener("input", () => {
      state.advancedManual.hardMax = true;
      syncSmartAdvancedDefaults({ hardMaxEdited: true });
    });
    document.getElementById("f-perp-symbol").addEventListener("input", (e) => {
      taskEntryBasisConfirmed = false;
      if (!state.spotManual) {
        document.getElementById("f-spot-symbol").value = deriveSpotFromPerp(e.target.value);
      }
      updateTaskBorrowWarning();
      scheduleTaskParamRecommend();
    });
    ["f-direction", "f-action", "f-maker-leg"].forEach((id) => {
      document.getElementById(id)?.addEventListener("change", () => {
        taskEntryBasisConfirmed = false;
        syncSmartAdvancedDefaults();
        updateTaskBorrowWarning();
        scheduleTaskParamRecommend({ immediate: true });
      });
    });
    document.getElementById("f-spot-symbol").addEventListener("input", () => {
      taskEntryBasisConfirmed = false;
      state.spotManual = true;
      scheduleTaskParamRecommend();
    });
    const manualFlagByInput = [
      ["f-single-slice", "singleSlice"],
      ["f-hedge-threshold", "hedgeThreshold"],
      ["f-max-unhedged-sec", "maxUnhedgedSec"],
      ["f-adverse-bps", "adverseBps"],
      ["f-min-basis-bps", "minBasisBps"],
      ["f-taker-mode", "takerMode"],
      ["f-max-slippage", "maxSlippage"],
      ["f-leverage", "leverage"],
      ["f-margin-leverage", "marginLeverage"],
    ];
    manualFlagByInput.forEach(([id, flag]) => {
      const el = document.getElementById(id);
      if (el) {
        const handler = () => {
          state.advancedManual[flag] = true;
          updateAdvancedSummaryText();
        };
        el.addEventListener("input", handler);
        el.addEventListener("change", handler);
      }
    });
    const accountModeEl = document.getElementById("f-account-mode");
    if (accountModeEl) {
      accountModeEl.addEventListener("change", updateAdvancedSummaryText);
      accountModeEl.addEventListener("input", updateAdvancedSummaryText);
    }
    document.getElementById("btn-reset-advanced").addEventListener("click", () => {
      resetAdvancedManualFlags();
      syncSmartAdvancedDefaults({ force: true });
      scheduleTaskParamRecommend({ force: true, immediate: true });
      showToast("已按当前盘口与历史成交重算全部推荐参数");
    });
    bindPortfolioSort();
    bindPortfolioDetails();
    bindPortfolioActions();
    bindClosedPositions();
    bindPnlCalendar();
    document.getElementById("btn-refresh-portfolio").addEventListener("click", () => {
      positionEarnings.forEach((entry) => { entry.retryAt = 0; });
      loadPortfolio(true);
    });
    document.getElementById("btn-refresh-capital").addEventListener("click", () => {
      loadAccountCapital(true);
    });
    document.getElementById("btn-refresh-account-overview")?.addEventListener("click", () => {
      loadAccountOverview(true);
      loadPnlCalendar(true);
    });
    document.addEventListener("visibilitychange", () => {
      scheduleScannerRefresh();
      if (!document.hidden) {
        renderPortfolio();
        refreshPositionEarnings();
        loadAccountCapital(true);
      }
    });
    document.getElementById("btn-refresh-tasks").addEventListener("click", loadTasks);
    document.getElementById("scan-form").addEventListener("submit", (e) => {
      e.preventDefault();
      runScanner();
    });
    document.getElementById("scan-auto-refresh").addEventListener("change", scheduleScannerRefresh);
    document.getElementById("scan-auto-snipe").addEventListener("change", (e) => toggleAutoSnipe(e.target));
    document.getElementById("scan-direction").addEventListener("change", syncCollateralFilter);
    syncCollateralFilter();
    document.getElementById("scan-borrow-filter").addEventListener("change", syncBorrowFilter);
    syncBorrowFilter();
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
      if (state.detailModal.mode === "position") {
        loadPositionDetail(true);
      } else {
        loadOpportunityDetail(true);
      }
    });
    const toggleOppBtn = document.getElementById("btn-dm-toggle-opp");
    if (toggleOppBtn) {
      toggleOppBtn.addEventListener("click", () => {
        const oppKpis = document.getElementById("dm-opp-kpis");
        const oppSections = document.getElementById("dm-opp-sections");
        const currentlyHidden = oppSections.classList.contains("hidden");
        oppKpis.classList.toggle("hidden", !currentlyHidden);
        oppSections.classList.toggle("hidden", !currentlyHidden);
        toggleOppBtn.textContent = currentlyHidden ? "隐藏费率走势" : "查看费率走势";
        if (currentlyHidden && !state.detailModal.oppLoaded) {
          loadOpportunityDetail(false);
        }
      });
    }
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
        const borrowWarn = getFormBorrowWarningText();
        const confirmMsg = borrowWarn
          ? `[实盘确认] 即将在 ${venueLabel()} LIVE 环境启动 ${payload.spot_symbol} / ${payload.perp_symbol} (${payload.direction} / ${payload.action}) 任务。\n\n⚠ ${borrowWarn}\n\n确认执行？`
          : `[实盘确认] 即将在 ${venueLabel()} LIVE 环境启动 ${payload.spot_symbol} / ${payload.perp_symbol} (${payload.direction} / ${payload.action}) 任务，确认执行？`;
        const ok = window.confirm(confirmMsg);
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

  function riskTable(headers, rows) {
    const wrap = document.createElement("div");
    wrap.className = "table-wrap";
    const table = document.createElement("table"); table.className = "data-table";
    for (const [index, row] of [headers, ...rows].entries()) {
      const tr = table.insertRow();
      for (const value of row) {
        const cell = document.createElement(index ? "td" : "th");
        cell.textContent = value ?? "—"; tr.append(cell);
      }
    }
    wrap.append(table);
    return wrap;
  }
  const fmtRisk = (val, scale = 1) => val == null ? "—" : (Number(val)*scale).toLocaleString("zh-CN", {maximumFractionDigits: 4});
  async function bootstrap() {
    let initial = null;
    try {
      initial = await apiFetch("/api/status");
    } catch (err) {
      showToast(err.message, "error");
      return;
    }

    const planPanel = document.getElementById("market-plan");
    if (initial.market_snipe_plan_enabled && planPanel?.hidden) {
      planPanel.hidden = false;
      bindMarketPlan(document.getElementById("market-snipe-form"));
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

    await Promise.all([
      loadAccountCapital(true),
      loadAccountOverview(false),
      loadPnlCalendar(),
      loadPortfolio(true),
      loadTasks(),
      loadPremiumWatches(),
      loadV2RiskPolicy(),
      loadV2RiskConfig(),
      loadV2LeveragePlan(),
      loadV2ManagedPositions(),
      loadV2HedgeMetrics(),
    ]);
    connectDashboardWs();
    scheduleCapitalPoll();
  }

  // Global risk, position patrol and emergency controls.

  let currentV2Policy = null;
  let v2LeverageLoading = false;
  let optimizeConfirmArmed = false;
  let optimizeConfirmTimer = null;

  function formatLocalClock() {
    const d = new Date();
    const pad = (n) => String(n).padStart(2, "0");
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  }

  function disarmOptimizeConfirm(btn = document.getElementById("btn-optimize-leverage")) {
    optimizeConfirmArmed = false;
    if (optimizeConfirmTimer) {
      clearTimeout(optimizeConfirmTimer);
      optimizeConfirmTimer = null;
    }
    if (btn && !v2LeverageLoading) {
      btn.textContent = "一键优化全仓杠杆";
      btn.classList.remove("btn-warn");
      btn.classList.add("btn-primary");
    }
  }

  function renderV2LeveragePlanReport(rep, statusNote = "") {
    const sumEl = document.getElementById("v2-leverage-summary");
    const tbody = document.getElementById("v2-leverage-tbody");
    if (!sumEl || !tbody) return;
    if (!rep?.valid) {
      sumEl.textContent = rep?.reason || "暂无法读取账户梯度数据";
      return;
    }
    state.lastLeveragePlan = rep;
    const s = rep.summary || {};
    const lp = rep.leverage_plan || {};
    const mmPct = s.official_mm != null ? `${(Number(s.official_mm) * 100).toFixed(2)}%` : "无持仓";
    sumEl.textContent =
      `当前 IMR: $${fmtRisk(s.imr_usd)} (${fmtRisk(s.imr_pct)}%) | ` +
      `可用保证金 availEq: $${fmtRisk(s.avail_eq_usd)} | ` +
      `实时 MM: ${mmPct} (开仓底线 ${fmtRisk(s.post_open_mm_floor_pct)}%) | ` +
      `可释放闲置 IMR: $${fmtRisk(lp.total_releasable_imr_usd ?? s.total_releasable_imr_usd)} | ` +
      `优化后预计 availEq: $${fmtRisk(s.projected_avail_eq_after_optimize_usd)} | ` +
      `更新于 ${formatLocalClock()}` +
      (statusNote ? ` | ${statusNote}` : "");

    const legs = lp.legs || [];
    if (!legs.length) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-cell">当前账户无持仓或借币负债</td></tr>';
      return;
    }
    tbody.innerHTML = legs.map((item) => {
      const legName = item.leg === "borrow" ? "借币负债" : "永续合约";
      const actLabel = item.action === "raise"
        ? `<span class="tag tag-info">↑ 升档释放 (${item.current_leverage}x → ${item.optimal_leverage}x)</span>`
        : item.action === "lower"
          ? `<span class="tag tag-danger">↓ 降档扩梯 (${item.current_leverage}x → ${item.optimal_leverage}x)</span>`
          : `<span class="tag">${item.current_leverage}x 最优</span>`;
      const tags = [];
      if (item.interest_buffer_applied) tags.push("3%滚息缓冲");
      if (item.protected_by_pending_task) tags.push(`含待执行任务保护(${fmtRisk(item.pending_target_base)})`);
      if (item.blocked_by_pending_orders) tags.push("有未终结挂单已跳过");
      if (item.exceeds_published_tiers) tags.push("超最高公开梯度");
      const relImr = Number(item.imr_delta_usd || 0) < 0 ? String(-Number(item.imr_delta_usd)) : "0";
      return `
        <tr>
          <td><strong>${escapeHtml(item.symbol)}</strong> <span class="kpi-label">${legName}</span></td>
          <td class="num mono">${fmtRisk(item.current_qty_base)} / ${fmtRisk(item.buffered_qty_base)}</td>
          <td>第 ${escapeHtml(item.projected_tier_index)} 档 (上限 ${fmtRisk(item.tier_end_base)} 币 / $${fmtRisk(item.tier_end_usd)})</td>
          <td class="num mono">${fmtRisk(item.current_lever_headroom_base)} 币 ($${fmtRisk(item.current_lever_headroom_usd)})</td>
          <td class="num mono">${escapeHtml(item.current_leverage)}x → ${escapeHtml(item.optimal_leverage)}x / 梯限 ${escapeHtml(item.tier_max_leverage)}x<div class="kpi-label">${actLabel}</div></td>
          <td class="num mono">$${fmtRisk(relImr)}</td>
          <td>${tags.length ? `<span class="tag tag-info">${escapeHtml(tags.join(" · "))}</span> ` : ""}<span class="kpi-label">${escapeHtml(item.reason || "")}</span></td>
        </tr>
      `;
    }).join("");
  }

  async function loadV2RiskPolicy() {
    if (state.venue !== "okx" || state.simulated) return;
    try {
      const [polRes, stRes] = await Promise.all([
        apiFetch("/api/risk/v2/policy?venue=okx"),
        apiFetch("/api/risk/v2/status?venue=okx").catch(() => null),
      ]);
      currentV2Policy = polRes?.policy || null;
      const postOpen = currentV2Policy?.post_open != null ? Number(currentV2Policy.post_open) : 5;
      const pctInput = document.getElementById("v2-policy-post-open-pct");
      if (pctInput && Number.isFinite(postOpen)) {
        pctInput.value = String(Math.round(postOpen * 100));
      }
      const badge = document.getElementById("v2-policy-live-status");
      if (badge) {
        const floorPct = `${(postOpen * 100).toFixed(0)}%`;
        if (stRes?.valid && stRes.mm != null) {
          const curPct = `${(Number(stRes.mm) * 100).toFixed(2)}%`;
          const ok = Number(stRes.mm) >= postOpen;
          badge.textContent = `当前实时 MM ${curPct} / 底线 ${floorPct} (${ok ? "可开仓" : "低于开仓底线，仅允许平仓"})`;
          badge.className = `tag ${ok ? "tag-info" : "tag-danger"}`;
        } else {
          badge.textContent = `唯一开仓底线：MM ≥ ${floorPct}`;
          badge.className = "tag tag-info";
        }
      }
    } catch {
      // ignore on demo/unconfigured
    }
  }

  async function loadV2LeveragePlan(options = {}) {
    const interactive = Boolean(options?.interactive || (typeof Event !== "undefined" && options instanceof Event));
    const sumEl = document.getElementById("v2-leverage-summary");
    const tbody = document.getElementById("v2-leverage-tbody");
    const btn = document.getElementById("btn-refresh-leverage-plan");
    if (!sumEl || !tbody) return;
    if (state.venue !== "okx" || state.simulated) {
      if (interactive) {
        const msg = "全仓梯度杠杆管理仅支持 OKX 实盘模式";
        sumEl.textContent = msg;
        showToast(msg, "error");
      }
      return;
    }
    if (v2LeverageLoading) {
      if (interactive) showToast("正在刷新 OKX 实时梯度诊断，请稍候...");
      return;
    }
    v2LeverageLoading = true;
    const prevBtnText = btn ? btn.textContent : "";
    if (btn) {
      btn.disabled = true;
      btn.textContent = "刷新中...";
    }
    if (interactive) {
      sumEl.textContent = "正在向 OKX 拉取全仓实时梯度与杠杆诊断（约 5~12 秒），请稍候...";
      showToast("正在刷新 OKX 梯度与杠杆诊断，请稍候...");
    }
    try {
      const rep = await apiFetch("/api/risk/v2/leverage/preview?venue=okx");
      renderV2LeveragePlanReport(rep);
      if (interactive) {
        if (rep?.valid) {
          showToast("已刷新全仓梯度与杠杆诊断");
        } else {
          showToast(rep?.reason || "暂无法读取账户梯度数据", "error");
        }
      }
    } catch (err) {
      sumEl.textContent = err.message || "读取全仓梯度诊断失败";
      if (interactive) {
        showToast(`刷新全仓梯度诊断失败: ${err.message || "请求异常"}`, "error");
      }
    } finally {
      v2LeverageLoading = false;
      if (btn) {
        btn.disabled = false;
        btn.textContent = prevBtnText || "刷新梯度与杠杆诊断";
      }
    }
  }

  async function runV2CapacityDiagnostic(event) {
    event?.preventDefault();
    const sym = (document.getElementById("v2-cap-symbol")?.value || "BTC").trim().toUpperCase();
    const dir = document.getElementById("v2-cap-direction")?.value || "negative";
    const amt = (document.getElementById("v2-cap-amount")?.value || "1000").trim();
    const detailEl = document.getElementById("v2-capacity-detail");
    const btn = document.getElementById("btn-diagnose-capacity");
    const prevBtnText = btn ? btn.textContent : "";
    if (btn) {
      btn.disabled = true;
      btn.textContent = "诊断中...";
    }
    if (detailEl) detailEl.textContent = `正在向 OKX 拉取 ${sym} 实时容量与梯度诊断，请稍候...`;
    try {
      const r = await apiFetch("/api/risk/v2/simulate?venue=okx", {
        method: "POST",
        body: JSON.stringify({ symbol: sym, direction: dir, amount_usdt: amt }),
      });
      if (!r?.valid) {
        const msg = (r?.reasons || []).join("；") || r?.reason || "诊断失败";
        if (detailEl) detailEl.textContent = msg;
        showToast(`逐币容量诊断失败: ${msg}`, "error");
        return;
      }
      const c = r.constraints || {};
      const lp = r.leverage_plan || {};
      const usdPerUsdt = Number(r.usd_per_usdt || 1) || 1;
      const toUsdt = (v) => v == null ? "--" : `${fmtRisk(Number(v) / usdPerUsdt)} U`;
      document.getElementById("v2-cap-mm-floor").textContent = toUsdt(c.MM);
      document.getElementById("v2-cap-avail-margin").textContent =
        lp.avail_margin_max_open_after_plan_usd != null
          ? `${fmtRisk(lp.avail_margin_max_open_after_plan_usd)} U (现 ${toUsdt(c.available)})`
          : toUsdt(c.available);
      document.getElementById("v2-cap-published-tier").textContent =
        `${toUsdt(c.published_tier)} (现档 ${toUsdt(c.current_tier)})`;
      document.getElementById("v2-cap-immediate-batch").textContent =
        `${toUsdt(r.immediate_batch_cap_usd)} (单笔限额 ${toUsdt(c.order_size_cap)})`;
      const targetLegs = (lp.legs || []).filter((x) => x.is_target);
      const tierText = targetLegs.map((x) =>
        `${x.leg === "borrow" ? "借币" : "永续"}: 现${x.current_leverage}x→优${x.optimal_leverage}x(第${x.projected_tier_index}档, 距跨档余${fmtRisk(x.current_lever_headroom_base)}币/$${fmtRisk(x.current_lever_headroom_usd)})`
      ).join(" | ");
      if (detailEl) {
        detailEl.textContent =
          `${sym} 总可开容量: ${fmtRisk(r.max_open_usdt)} U | 瓶颈: ${r.limit_origin_label || r.bottleneck} | ` +
          `当前 MM: ${r.current_mm != null ? `${(Number(r.current_mm) * 100).toFixed(2)}%` : "--"} | ` +
          `模拟后 MM: ${r.projected_mm != null ? `${(Number(r.projected_mm) * 100).toFixed(2)}%` : "--"} | ` +
          `${tierText || "无目标梯度信息"}` +
          (r.reasons?.length ? ` | 提示: ${r.reasons.join("；")}` : "");
      }
      showToast(`已完成 ${sym} 实时容量与梯度诊断`);
    } catch (err) {
      if (detailEl) detailEl.textContent = err.message || "逐币容量诊断失败";
      showToast(`逐币容量诊断失败: ${err.message || "请求异常"}`, "error");
    } finally {
      if (btn) {
        btn.disabled = false;
        btn.textContent = prevBtnText || "诊断逐币容量";
      }
    }
  }

  async function loadV2RiskConfig() {
    try {
      const cfg = await apiFetch("/api/v2/risk/config");
      const setVal = (id, v) => { const el = document.getElementById(id); if (el && v != null) el.value = String(v); };
      const setChk = (id, v) => { const el = document.getElementById(id); if (el) el.checked = Boolean(v); };
      setChk("gr-single-coin-cap-enabled", Boolean(cfg.single_coin_cap_enabled));
      setVal("gr-single-coin-pct", cfg.single_coin_max_equity_pct);
      setVal("gr-total-pct", cfg.total_strategy_max_equity_pct);
      setVal("gr-single-exec", cfg.single_exec_max_usdt);
      setVal("gr-max-active", cfg.max_active_open_tasks);
      setChk("gr-margin-gate-enabled", Boolean(cfg.margin_ratio_gate_enabled));
      setVal("gr-min-margin-pct", cfg.min_margin_ratio_pct ?? (cfg.min_margin_ratio != null ? String((Number(cfg.min_margin_ratio) * 100).toFixed(0)) : "150"));
      setVal("gr-min-apr", cfg.min_conservative_net_apr_pct);
      setVal("gr-exit-apr", cfg.exit_conservative_net_apr_pct);
      setVal("gr-discount", cfg.persistence_discount);
      setVal("gr-min-hist-hours", cfg.min_history_coverage_hours);
      setVal("gr-min-consistency-pct", cfg.min_24h_consistency_pct);
      setVal("gr-depth-cov", cfg.min_depth_coverage_ratio);
      setVal("gr-poll-normal", cfg.normal_candidate_poll_sec);
      setVal("gr-poll-high", cfg.high_priority_poll_sec);
      setVal("gr-poll-active", cfg.active_snipe_poll_sec);
      setVal("gr-max-borrow-apr", cfg.max_borrow_apr_pct);
      setChk("gr-max-borrow-enabled", cfg.max_borrow_apr_enabled);
      setChk("gr-auto-enqueue", cfg.auto_enqueue_candidates);
      setChk("gr-auto-live", cfg.auto_live_execution_enabled);
      setChk("gr-auto-emergency-reduce", cfg.auto_emergency_reduce_enabled);
      setChk("gr-auto-exit-signal", cfg.auto_exit_on_signal_enabled);
      const liveBanner = document.getElementById("v2-live-auto-banner");
      if (liveBanner) liveBanner.classList.toggle("hidden", !cfg.auto_live_execution_enabled);

      const emBar = document.getElementById("v2-emergency-status-bar");
      if (emBar) {
        const resSnap = cfg.reservations || {};
        const marginGateStatus = cfg.margin_ratio_gate_enabled
          ? `非V2路径已启用(底线 ${cfg.min_margin_ratio_pct || "500"}%)`
          : `V2唯一红线以策略MM底线为准(非V2默认 ${cfg.min_margin_ratio_pct || "500"}%)`;
        emBar.textContent =
          `暂停全部新开仓(pause_new_tasks): ${cfg.pause_new_tasks ? "是" : "否"} | ` +
          `仅降敞口模式(reduce_only): ${cfg.reduce_only_mode ? "是" : "否"} | ` +
          `对账阻断: ${cfg.reconcile_blocked ? `是 (${cfg.reconcile_reason || "待核验"})` : "否"} | ` +
          `保证金率限制: ${marginGateStatus} | ` +
          `在途资金预留: ${resSnap.total_reserved_usdt || "0"} U`;
      }
    } catch {
      // ignore
    }
  }

  async function loadV2ManagedPositions() {
    const tbody = document.getElementById("v2-managed-positions-tbody");
    const patrolBar = document.getElementById("v2-patrol-status-bar");
    if (!tbody && !patrolBar) return;
    try {
      const [patrol, rows] = await Promise.all([
        apiFetch("/api/v2/positions/patrol").catch(() => null),
        apiFetch("/api/v2/positions/managed").catch(() => []),
      ]);
      if (patrolBar && patrol) {
        const blocks = Object.keys(patrol.unresolved_blocks || {});
        patrolBar.textContent =
          `巡检守护: ${patrol.running ? "后台常驻运行中" : "未启动(无凭据/待机)"} | ` +
          `周期: ${patrol.poll_interval_sec ?? 10}s | 累计巡检: ${patrol.patrol_count ?? 0} 次 | ` +
          `未解决敞口阻断: ${blocks.length ? blocks.join(",") : "无"}`;
      }
      if (!tbody) return;
      if (!rows || !rows.length) {
        tbody.innerHTML = '<tr><td colspan="9" class="empty-cell">暂无托管套利持仓</td></tr>';
        return;
      }
      const fmtOpt = (val) => (val == null ? '<span class="kpi-label">未获取</span>' : escapeHtml(val));
      const fmtBasis = (r) => {
        const val = r.basis_floating_pnl_usd;
        const note = r.basis_pnl_note || "";
        if (val == null) return `<span class="kpi-label">未获取</span><div class="kpi-label">${escapeHtml(note)}</div>`;
        const nonzero = /[1-9]/.test(String(val));
        const negative = nonzero && String(val).startsWith("-");
        const sign = nonzero && !negative ? "+" : "";
        const color = nonzero ? (negative ? "text-neg" : "text-pos") : "";
        const detail = r.basis_spot_open_price != null
          ? `开仓现货 ${r.basis_spot_open_price} / 永续 ${r.basis_perp_open_price}；当前现货 ${r.basis_spot_price} / 永续 ${r.basis_perp_price}；计价 ${r.basis_verified_qty_base} ${r.base_ccy}。${note}`
          : note;
        const scope = r.basis_pnl_scope === "partial"
          ? `仅核实 ${r.basis_coverage_pct}% 仓位` : (r.basis_pnl_scope === "unpaired" ? "无配对仓位" : "");
        return `<span class="${color}" title="${escapeHtml(detail)}">${sign}${escapeHtml(val)}</span>${scope ? `<div class="kpi-label" title="${escapeHtml(note)}">${escapeHtml(scope)}</div>` : ""}`;
      };
      tbody.innerHTML = rows.map((r) => `
        <tr>
          <td><strong>${escapeHtml(r.base_ccy)}</strong><div class="kpi-label">${escapeHtml(r.direction)}</div></td>
          <td class="num mono">${escapeHtml(r.spot_net_base)} <div class="kpi-label">债:${escapeHtml(r.spot_liability_base)} / 息:${escapeHtml(r.spot_accrued_interest_base)}</div></td>
          <td class="num mono">${escapeHtml(r.perp_base)}</td>
          <td class="num mono">${escapeHtml(r.net_delta_base)} <div class="kpi-label">${escapeHtml(r.net_delta_usdt)} U</div></td>
          <td class="num mono">${fmtOpt(r.realized_funding_usd)}</td>
          <td class="num mono">${fmtOpt(r.realized_borrow_interest_usd)}</td>
          <td class="num mono">${fmtOpt(r.realized_trading_fee_usd)}</td>
          <td class="num mono">${fmtBasis(r)}</td>
          <td>
            <div>${r.exit_signal ? `<span class="tag tag-danger">${escapeHtml(r.exit_signal)}</span>` : '<span class="tag tag-info">正常</span>'}</div>
            <div class="kpi-label">${escapeHtml(r.action_taken || r.exit_reason || r.data_completeness_note || "--")}</div>
          </td>
        </tr>
      `).join("");
    } catch {
      // ignore
    }
  }

  async function loadV2ExtremeStress() {
    const tbody = document.getElementById("v2-extreme-stress-tbody");
    if (!tbody) return;
    try {
      const rows = await apiFetch("/api/v2/risk/extreme-stress");
      if (!rows.length) {
        tbody.innerHTML = '<tr><td colspan="5" class="empty-cell">未配置交易凭据，暂无持仓极端压测</td></tr>';
        return;
      }
      tbody.innerHTML = rows.map((r) => `
        <tr>
          <td><strong>${escapeHtml(r.label)}</strong></td>
          <td class="num mono">$${escapeHtml(r.projected_adjusted_equity_usd)}</td>
          <td class="num mono">${escapeHtml(r.projected_margin_ratio ?? "--")}</td>
          <td>${escapeHtml(r.status)}</td>
          <td>${escapeHtml(r.impact_detail)}</td>
        </tr>
      `).join("");
    } catch (err) {
      showToast(`极端压测失败: ${err.message}`, "error");
    }
  }

  async function loadV2DeltaNeutral() {
    const sumEl = document.getElementById("v2-dn-summary");
    const tbody = document.getElementById("v2-dn-tbody");
    if (!sumEl || !tbody) return;
    try {
      const rep = await apiFetch("/api/v2/delta-neutral/research");
      sumEl.textContent =
        `当前 stgyType=${rep.current_stgy_type} | acctLv=${rep.current_acct_lv} | VIP=${rep.current_vip_level} | ` +
        `Precheck=${rep.precheck_eligible} (${rep.precheck_reason}) | ${rep.pool_caveat_note}`;
      tbody.innerHTML = (rep.comparisons || []).slice(0, 30).map((c) => `
        <tr>
          <td><strong>${escapeHtml(c.ccy)}</strong></td>
          <td>${escapeHtml(c.vip_level)}</td>
          <td class="num mono">${escapeHtml(c.general_quota ?? "--")}</td>
          <td class="num mono">${escapeHtml(c.delta_neutral_quota ?? "--")}</td>
          <td>${c.has_independent_quota ? '<span class="tag tag-info">独立限额</span>' : '共享'}</td>
        </tr>
      `).join("") || '<tr><td colspan="5" class="empty-cell">暂无差异币种记录</td></tr>';
    } catch (err) {
      showToast(`Delta 中性只读检测失败: ${err.message}`, "error");
    }
  }

  async function loadV2HedgeMetrics() {
    const bar = document.getElementById("v2-hedge-metrics-bar");
    if (!bar) return;
    try {
      const data = await apiFetch("/api/v2/hedge-metrics");
      const s = data.summary || {};
      const sn = data.snipe_latency || {};
      const rl = data.rate_limiter || {};
      bar.textContent =
        `对冲样本: ${s.sample_count || 0} | 下单延迟 P50/P95/P99: ${s.p50_submit_ms ?? "--"}/${s.p95_submit_ms ?? "--"}/${s.p99_submit_ms ?? "--"} ms | ` +
        `完成P95: ${s.p95_total_ms ?? "--"} ms | 滑点: ${s.avg_slippage_bps ?? "--"} bps | ` +
        `最大未对冲: ${s.max_unhedged_usdt || "0.00"} U | 单腿失败: ${s.single_leg_failure_count || 0} | 超时(>3s): ${s.timeout_breach_count || 0} || ` +
        `抢币轮询样本: ${sn.sample_count || 0} | 借币API P50/P95/P99: ${sn.p50_api_latency_ms ?? "--"}/${sn.p95_api_latency_ms ?? "--"}/${sn.p99_api_latency_ms ?? "--"} ms | ` +
        `发现->提交P95: ${sn.p95_discovery_to_submit_ms ?? "--"} ms | 限频请求/退避: ${rl.total_requests || 0}/${rl.total_rate_limit_hits || 0}`;
    } catch {
      // ignore
    }
  }

  let loadingMarketSnipe = false;
  let marketSnipeDraftId = null;
  let marketSnipeTasks = new Map();
  let savingMarketSnipeEdit = false;
  const MARKET_SNIPE_GROUPS = [
    { key: "active", label: "运行中", open: true },
    { key: "attention", label: "已暂停 / 需处理", open: false },
    { key: "draft", label: "待启动", open: false },
    { key: "completed", label: "已完成", open: false },
    { key: "stopped", label: "已停止", open: false },
  ];

  function marketSnipeTaskCategory(task) {
    if (["completed", "stopped", "draft"].includes(task.status)) return task.status;
    if (task.auto_resume) return "active";
    if (["preparing", "running", "waiting_inventory", "waiting_depth", "waiting_basis", "waiting_yield", "waiting_grade", "waiting_margin", "waiting_sale", "waiting_hedge", "waiting_reconcile", "waiting_funding",
      "waiting_account", "waiting_exchange", "pausing", "stopping"].includes(task.status)) return "active";
    return "attention";
  }

  function renderMarketSnipeGroups(root, tasks, cards) {
    if (!tasks.length) {
      root.innerHTML = '<p class="empty-cell">暂无循环市价抢币任务</p>';
      return;
    }
    if (!root.querySelector("[data-market-group]")) {
      root.innerHTML = MARKET_SNIPE_GROUPS.map((group) => `
        <details class="task-history-group" data-market-group="${group.key}">
          <summary>
            <span class="task-group-heading">${group.label} <span class="tag tag-info" data-market-count>0</span></span>
            <span class="task-group-hint" data-market-coins></span>
          </summary>
          <div class="task-group-cards"></div>
        </details>
      `).join("");
      for (const group of MARKET_SNIPE_GROUPS) {
        const details = root.querySelector(`[data-market-group="${group.key}"]`);
        const storageKey = `funding_arb_market_snipe_${state.venue}_${group.key}`;
        let open = group.open;
        try {
          const saved = localStorage.getItem(storageKey);
          if (saved !== null) open = saved === "open";
        } catch { /* Folding works even when browser storage is unavailable. */ }
        details.open = open;
        details.addEventListener("toggle", () => {
          if (!details.isConnected) return;
          try {
            localStorage.setItem(storageKey, details.open ? "open" : "closed");
          } catch { /* Keep the current state for this page session. */ }
        });
      }
    }
    for (const group of MARKET_SNIPE_GROUPS) {
      const indices = tasks.flatMap((task, index) =>
        marketSnipeTaskCategory(task) === group.key ? [index] : []);
      const details = root.querySelector(`[data-market-group="${group.key}"]`);
      details.hidden = indices.length === 0;
      details.querySelector("[data-market-count]").textContent = String(indices.length);
      details.querySelector("[data-market-coins]").textContent =
        [...new Set(indices.map((index) => tasks[index].ccy))].join("、");
      const container = details.querySelector(".task-group-cards");
      const html = indices.map((index) => cards[index]).join("");
      if (container.innerHTML !== html) container.innerHTML = html;
    }
  }

  const MARKET_SNIPE_STATUS = {draft:"待启动", preparing:"准备与对账", running:"正在抢币", waiting_inventory:"库存不足，循环重试", waiting_depth:"盘口不足或快速变化，自动继续",
    waiting_account:"等待账户资料，重新核验后自动继续", waiting_exchange:"交易所接口繁忙，稍后自动继续",
    waiting_sale:"额度已锁定，限价单慢慢卖出", waiting_basis:"等待有利基差", waiting_yield:"净收益低于门槛，暂不借币，恢复后自动继续", waiting_grade:"评级不到 A，暂不借币，恢复后自动继续", waiting_margin:"离 MM 底线太近，放不下 1000 U，回升后自动继续", waiting_funding:"等待资金费率更新，核验后自动继续", waiting_reconcile:"等待其他任务平仓或核对，完成后自动继续", waiting_hedge:"等待永续对冲释放敞口", paused:"已暂停", pausing:"暂停中，完成当前对冲", stopping:"停止中，完成当前对冲",
    stopped:"已停止，保留仓位", completed:"目标已完成", error:"异常暂停", reconciling:"需核对订单或仓位"};

  async function loadMarketSnipeTasks() {
    const panel = document.getElementById("market-snipe-panel");
    const root = document.getElementById("market-snipe-rows");
    panel?.classList.toggle("hidden", state.venue !== "okx");
    if (!root || state.venue !== "okx" || loadingMarketSnipe) return;
    loadingMarketSnipe = true;
    const value = (x) => escapeHtml(x == null ? "—" : String(x));
    try {
      const tasks = await apiFetch("/api/v2/market-snipe/tasks");
      marketSnipeTasks = new Map(tasks.map((task) => [task.task_id, task]));
      const cards = tasks.map((t) => {
        const done = ["completed", "stopped"].includes(t.status);
        const idle = !t.auto_resume && ["draft", "paused", "error", "reconciling"].includes(t.status);
        const metric = (label, text) => `<div class="market-snipe-metric"><span>${label}</span><strong class="mono">${value(text)}</strong></div>`;
        const reason = [t.stop_reason, t.failure_reason].filter((x, i, all) => x && !(i === 0 && (all[1] || "").includes(x))).join("；");
        const rates = t.rates || {};
        const fees = Object.entries(t.fees_by_ccy || {}).map(([ccy, amount]) => `${amount} ${ccy}`).join(", ") || "0";
        return `<article class="market-snipe-card">
          <div class="panel-header"><div><strong>${value(t.ccy)}</strong> <span class="tag tag-info">${value(t.auto_resume ? "临时中断，核实后自动继续" : t.status === "completed" && t.completed_with_dust ? "已完成（微小尾差）" : MARKET_SNIPE_STATUS[t.status] || t.status)}</span><span class="text-muted mono"> ${value(t.task_id)}</span></div>
            <div class="row-actions"><button class="btn btn-secondary btn-sm" data-market-risk="${value(t.task_id)}">实际风控</button>${!done && t.can_edit_parameters ? `<button class="btn btn-secondary btn-sm" data-market-edit="${value(t.task_id)}">修改参数</button>` : ""}${!done && idle ? `<button class="btn btn-primary btn-sm" data-market-id="${value(t.task_id)}" data-market-action="${t.status === "draft" ? "start" : "resume"}">${t.status === "draft" ? "启动实盘" : "核对并继续"}</button>` : ""}
              ${!done && !idle ? `<button class="btn btn-secondary btn-sm" data-market-id="${value(t.task_id)}" data-market-action="pause">暂停</button>` : ""}
              ${t.status === "reconciling" && idle ? `<button class="btn btn-secondary btn-sm" data-market-id="${value(t.task_id)}" data-market-action="reconcile">只核对原订单</button>` : ""}
              ${!done ? `<button class="btn btn-secondary btn-sm" data-market-id="${value(t.task_id)}" data-market-action="stop">停止</button>` : ""}</div></div>
          ${renderLockedEntryBasisBadge(t)}
          <div class="market-snipe-grid">
            ${metric("当前 / 下批计划（拆批前，USDT）", `${t.current_batch_usdt} / ${done ? "已结束" : t.next_batch_usdt}`)}
            ${metric("实际配对 / 目标 (USDT)", `${t.completed_notional_usdt} / ${t.target_notional_usdt}`)}
            ${metric("剩余配对目标 (USDT)", t.remaining_notional_usdt)}
            ${metric("现货已成交 / 永续已对冲 (币)", `${t.spot_filled_base} / ${t.perp_filled_base}`)}
            ${metric(t.unhedged_limit_enabled === false ? "未对冲敞口 (币 / USDT，独立上限已禁用)" : "未对冲敞口 (币 / USDT)", `${t.unhedged_base} / ${t.unhedged_usdt}`)}
            ${metric("在途永续 (币)", t.in_flight_hedge_base)}
            ${t.levelled_base && t.levelled_base !== "0" ? metric("手动拉平，已计入对冲 (币)", t.levelled_base) : ""}
            ${t.reconciled_interest_base && t.reconciled_interest_base !== "0" ? metric("收尾已核实的入账借币利息 (币)", t.reconciled_interest_base) : ""}
            ${rates.account_check_mode === "inflight_batch" ? metric("本批在途预占 (USDT，双腿终结即释放)", rates.inflight_reserved_usdt) : (rates.account_check_mode === "startup_only" ? metric("启动预占额度 (USDT)", rates.startup_reserved_usdt) : "")}
            ${metric("抢币次数 / 成功数 / 成功率", `${t.attempts} / ${t.successes} / ${t.success_rate_pct}%`)}
            ${t.depth_wait_count ? metric("盘口等待次数", t.depth_wait_count) : ""}
            ${metric("最近抢币 / 对冲耗时 (ms)", `${t.last_capture_ms ?? "—"} / ${t.last_hedge_ms ?? "—"}`)}
            ${metric("现货 / 永续成交均价", `${t.spot_avg_price ?? "—"} / ${t.perp_avg_price ?? "—"}`)}
            ${t.resting_orders ? metric("限价挂单：已锁定 (币) / 最低挂价 / 约 USDT", `${t.resting_base} / ${t.resting_price ?? "—"} / ${t.resting_usdt}`) : ""}
            ${t.limit_follow ? "" : metric("下单方式", "全部市价")}
            ${metric("最小准入基差 (bps)", t.min_acceptable_basis_bps ?? "-5")}
            ${t.basis_wait_count ? metric("基差等待次数", t.basis_wait_count) : ""}
            ${metric("累计交易手续费", fees)}
            ${rates.leverage_adjustment ? metric("智能梯度匹配杠杆", (rates.leverage_adjustment.changes || []).map((c) => `${c.symbol || t.ccy} ${c.leg === "borrow" ? "借币" : "永续"} ${c.direction === "up" ? "↑" : "↓"} ${c.previous}x → ${c.confirmed}x`).join("；")) : ""}
            ${metric(`启动资金费率 % / ${rates.funding_interval_hours ?? "—"} 小时`, rates.funding_rate_pct)}
            ${metric("启动借币小时利率 % / APR %", `${rates.borrow_hourly_pct ?? "—"} / ${rates.borrow_apr_pct ?? "—"}`)}
            ${metric("预估净 APR %（未扣手续费）/ 最低要求", `${rates.net_apr_pct == null ? "—" : Number(rates.net_apr_pct).toFixed(1)} / ${t.min_net_apr_pct ?? "0"}`)}
            ${rates.entry_grade ? metric("抢币评级 / 估算每 1 万 U 盈亏", `${rates.entry_grade} / ${rates.entry_grade_profit_bps}`) : ""}
            ${metric("已配对仓位预计日净收益 (USDT)", rates.estimated_daily_net_usdt)}
          </div>
          ${t.completed_with_dust ? `<p class="text-muted">${value(t.completion_note)}</p>` : ""}
          ${t.loan_note ? `<p class="text-muted">${value(t.loan_note)}</p>` : ""}
          ${t.limit_note ? `<p class="text-muted">${value(t.limit_note)}</p>` : ""}
          <p class="market-snipe-reason" role="status">${value(reason || (t.status === "preparing" ? `${t.preparation_stage || "正在准备账户与风控"}；本阶段耗时 ${t.stage_elapsed_ms ?? 0} ms，尚未下单` : "正常；仅双腿真实成交计入已完成金额"))}</p>
        </article>`;
      });
      renderMarketSnipeGroups(root, tasks, cards);
    } catch (err) {
      root.innerHTML = `<p class="empty-cell">${value(err.message)}</p>`;
    } finally { loadingMarketSnipe = false; }
  }

  // The switch and its state live on the server: it goes on with this page closed.
  let autoSnipe = null;
  let autoSnipeBusy = false;
  let autoSnipeSeq = 0; // drops an answer that was asked for before the switch was moved

  function renderAutoSnipe(data) {
    autoSnipe = data;
    const input = document.getElementById("scan-auto-snipe");
    input.checked = data.enabled;
    input.disabled = false;
    const box = document.getElementById("auto-snipe");
    const units = (v) => Number(v).toLocaleString("en-US");
    const lines = [];
    if (data.enabled) {
      const mm = data.mm_pct == null ? "读不到账户 MM" : `账户 MM ${data.mm_pct}%`;
      lines.push(`<strong>自动循环抢币</strong> 开着。${mm}，到 ${data.stop_mm_pct}% 停掉所有抢币任务；每个币最多 ${units(data.coin_cap_usdt)} U。`);
      if (data.error) lines.push(`<span class="text-neg">${escapeHtml(data.error)}</span>`);
      const passed = data.coins.length > 0;
      lines.push(data.scanned_ts_ms == null ? "正在做第一次筛选…"
        : `${new Date(data.scanned_ts_ms).toLocaleTimeString("zh-CN", { hour12: false })} 筛选了 ${data.scanned} 个反套币${passed ? "：" : "，没有评级到 A 的，先不抢。"}`);
      for (const coin of data.coins) {
        const name = `<strong>${escapeHtml(coin.ccy)}</strong>`;
        lines.push(coin.task_status
          ? `${name} <span class="text-pos">${escapeHtml(MARKET_SNIPE_STATUS[coin.task_status] || coin.task_status)}</span>，已抢 ${units(coin.caught_usdt)} / ${units(coin.target_usdt)} U${coin.note ? ` <span class="scan-label">${escapeHtml(coin.note)}</span>` : ""}`
          : `${name} ${escapeHtml(coin.grade)} 级，没抢 <span class="scan-label">${escapeHtml(coin.note)}</span>`);
      }
    } else if (data.note) {
      lines.push(`<strong>自动循环抢币</strong> ${escapeHtml(data.note)}。`);
    }
    if (data.stopping.length) {
      lines.push(`正在停止：${escapeHtml(data.stopping.join("、"))}，先补完对冲。`);
    }
    box.classList.toggle("hidden", !lines.length);
    box.innerHTML = lines.map((line) => `<div>${line}</div>`).join("");
  }

  async function loadAutoSnipe() {
    if (state.venue !== "okx" || autoSnipeBusy || document.hidden || activeWorkspace !== "opportunities") return;
    autoSnipeBusy = true;
    const seq = autoSnipeSeq;
    try {
      const data = await apiFetch("/api/v2/market-snipe/auto");
      if (seq === autoSnipeSeq) renderAutoSnipe(data);
    } catch {
      document.getElementById("scan-auto-snipe").disabled = true;
    } finally {
      autoSnipeBusy = false;
    }
  }

  async function toggleAutoSnipe(input) {
    const enabled = input.checked;
    input.checked = !enabled; // until the server has confirmed it
    const own = (autoSnipe?.coins || []).filter((c) => c.task_status).map((c) => c.ccy);
    if (enabled && !window.confirm(
      "打开自动循环抢币？\n\n" +
      "每分钟筛选一次反套，评级到 A 以上的币自动开循环抢币任务，几个币通过就同时抢。这会用真实资金下单。\n\n" +
      `· 每个币连同已有持仓最多 ${autoSnipe?.coin_cap_usdt ?? 5000} U，差价低于 20 bps 不下单\n` +
      `· 账户 MM 到 ${autoSnipe?.stop_mm_pct ?? 500}% 就停掉所有抢币任务，包括你手动开的，同时关掉这个开关\n` +
      "· 24 小时内平过仓的币、任务被你手动停过的币，都不抢\n" +
      "· 关掉网页也会继续，服务重启后接着跑")) return;
    if (!enabled && own.length && !window.confirm(
      `关掉自动循环抢币？\n\n它开的抢币任务（${own.join("、")}）会一起停止。已经抢到的仓位保留，你手动开的任务不受影响。`)) return;
    input.disabled = true;
    autoSnipeSeq += 1;
    try {
      renderAutoSnipe(await apiFetch("/api/v2/market-snipe/auto", {
        method: "PUT", body: JSON.stringify({ enabled }),
      }));
      showToast(`自动循环抢币已${enabled ? "打开" : "关闭"}`);
      loadMarketSnipeTasks();
    } catch (err) {
      showToast(err.message, "error");
    } finally {
      autoSnipeSeq += 1;
      input.disabled = false;
    }
  }

  function renderMarketPlan(out, plan) {
    // Keep quote amounts as strings. Shorten only for display, retaining exact values on hover.
    const display = (amount) => String(amount)
      .replace(/(\.\d*?)0+$/, "$1").replace(/\.$/, "").replace(/(\.\d{6})\d+$/, "$1…");
    const summary = document.createElement("strong");
    const cap = plan.order_cap_usdt;
    summary.textContent = [plan.ccy, plan.target_usdt && `目标 ${display(plan.target_usdt)} U`, `单笔上限 ${display(cap)} U`, `共 ${plan.batch_count} 笔`,
      plan.tail_balanced && "尾批已均衡", plan.ts_ms && new Date(plan.ts_ms).toLocaleTimeString("zh-CN", {hour12: false})].filter(Boolean).join(" · ");
    summary.title = `双腿限额按共同下单步长向下取整后为 ${cap} USDT`;
    const steps = document.createElement("div");
    steps.className = "snipe-plan-steps";
    for (const {amount_usdt: amount, count} of plan.segments) {
      const item = document.createElement("span");
      item.textContent = display(amount) + " U" + (count > 1 ? ` × ${count}` : "");
      item.title = `${amount} USDT × ${count}`;
      steps.append(item);
    }
    const note = document.createElement("div");
    note.textContent = "第一笔市价，其余同时挂限价单，平台剩多少就锁多少。按当前限额估算，启动时重新核验。";
    if (plan.tail_balanced) note.textContent += " 尾批低于 500 U 且不足前一批的四分之一，已按步长平衡最后两批。";
    out.replaceChildren(summary, steps, note);
    if (!/^0(?:\.0+)?(?:E[+-]?\d+)?$/i.test(plan.residual_usdt)) {
      const warning = document.createElement("div");
      warning.className = "snipe-plan-warning";
      warning.textContent = `约 ${display(plan.residual_usdt)} U 低于双腿最小可执行量，未计入预计批次。`;
      out.append(warning);
    }
    if (plan.loan_limit_note) {
      const limit = document.createElement("div");
      limit.className = "snipe-plan-warning";
      limit.textContent = plan.loan_limit_note;
      out.append(limit);
    }
  }

  function bindMarketPlan(form) {
    const out = document.getElementById("market-plan-result");
    const refresh = document.getElementById("market-plan-refresh");
    const bannerEl = document.getElementById("market-snipe-basis-banner");
    const submitBtnEl = document.getElementById("market-snipe-submit") || form?.querySelector('button[type="submit"]');
    if (!form || !out || !refresh) return;
    const symbol = form.elements.namedItem("ccy");
    const target = form.elements.namedItem("target_notional_usdt");
    let timer, controller;
    function schedule(force = false) {
      clearTimeout(timer);
      controller?.abort();
      const ccy = symbol.value.trim().toUpperCase();
      const amount = target.value.trim();
      refresh.disabled = true;
      if (!ccy || !amount) {
        out.textContent = "输入币种和目标金额后自动预览，无需创建任务。";
        renderEntryBasisBanner(bannerEl, submitBtnEl, null, { action: "open" });
        return;
      }
      if (!/^[A-Z0-9]{1,24}$/.test(ccy) || !/^\d+(?:\.\d{1,12})?$/.test(amount) || !/[1-9]/.test(amount)) {
        out.textContent = "请填写有效币种和正数金额，最多 12 位小数。";
        renderEntryBasisBanner(bannerEl, submitBtnEl, null, { action: "open" });
        return;
      }
      out.textContent = "正在读取 OKX 公开限额…";
      timer = setTimeout(async () => {
        controller = new AbortController();
        const {signal} = controller;
        const params = new URLSearchParams({ccy, target_notional_usdt: amount, refresh: String(force)});
        try {
          const plan = await apiFetch(`/api/v2/market-snipe/plan?${params}`, {signal});
          if (!signal.aborted) {
            renderMarketPlan(out, plan);
            renderEntryBasisBanner(bannerEl, submitBtnEl, plan, {
              action: "open",
              checkboxId: "market-snipe-basis-confirm-check",
              confirmed: marketSnipeBasisConfirmed,
              onToggle: (checked) => { marketSnipeBasisConfirmed = checked; },
            });
          }
        } catch (err) {
          if (!signal.aborted) {
            out.textContent = `暂时无法预览，${err.message === "Not Found" ? "主服务尚未加载预览接口" : err.message}`;
            renderEntryBasisBanner(bannerEl, submitBtnEl, null, { action: "open" });
          }
        } finally {
          if (!signal.aborted) refresh.disabled = false;
        }
      }, force ? 0 : 350);
    }
    for (const field of [symbol, target]) field.addEventListener("input", () => {
      marketSnipeBasisConfirmed = false;
      schedule();
    });
    refresh.addEventListener("click", () => schedule(true));
    schedule();
  }

  function renderMarketSnipeRisk(r, out) {
    out.replaceChildren();
    const title = document.createElement("h3");
    title.textContent = `${r.symbol || "任务"} 实际执行风控评估`;
    out.append(title);
    const status = document.createElement("p");
    if (!r.valid) {
      status.textContent = (r.reasons || []).join("；") || "评估失败，请刷新";
      out.append(status);
      return;
    }
    status.textContent = `${r.allowed ? "通过资金与仓位准入" : "尚未通过准入"} · 本次剩余目标 ${fmtRisk(r.requested_usdt)} USDT / 账户允许新增 ${fmtRisk(r.max_open_usdt)} USDT · ${(r.reasons || []).join("；")} · 评估时间 ${new Date(r.ts_ms).toLocaleString()}`;
    out.append(status);
    if (r.batch_plan?.order_cap_usdt && !["completed", "stopped"].includes(marketSnipeTasks.get(r.task_id)?.status)) {
      const plan = document.createElement("div");
      plan.className = "snipe-plan";
      renderMarketPlan(plan, r.batch_plan);
      out.append(plan);
    }
    const p = r.policy || {};
    const b = r.opening_margin_budget || {};
    const c = r.constraints || {};
    const lp = r.leverage_plan || {};
    const usdPerUsdt = Number(r.usd_per_usdt || 1) || 1;
    const toUsdt = (v) => v == null ? "—" : `${fmtRisk(Number(v) / usdPerUsdt)} USDT`;
    out.append(riskTable(["核心风控口径与容量分解", "实际值"], [
      ["原始累计目标 / 剩余待抢 (USDT)", `${fmtRisk(r.target_usdt)} / ${fmtRisk(r.requested_usdt)}`],
      ["单笔上限 / 预计下批 (USDT)", r.order_cap_usdt != null
        ? `${r.order_cap_usdt} / ${["completed","stopped"].includes(marketSnipeTasks.get(r.task_id)?.status) ? "已结束" : r.next_batch_usdt}（按最新限额自动拆批，每批独立风控）`
        : "等待最新交易规则"],
      ["唯一开仓硬底线 (开仓后最低 MM)", `${fmtRisk(p.post_open, 100)}%（当前 MM ${r.current_mm != null ? `${fmtRisk(r.current_mm, 100)}%` : "—"} → 预计 ${r.projected_mm != null ? `${fmtRisk(r.projected_mm, 100)}%` : "—"}）`],
      ["1. MM 底线允许最大新增规模", toUsdt(c.MM)],
      ["2. 梯度对齐后物理可用保证金允许规模", lp.avail_margin_max_open_after_plan_usd != null ? `${fmtRisk(lp.avail_margin_max_open_after_plan_usd)} USDT（现杠杆 ${toUsdt(c.available)}）` : toUsdt(c.available)],
      ["3. 交易所最高公开梯度总上限", `${toUsdt(c.published_tier)}（现杠杆档位上限 ${toUsdt(c.current_tier)}）`],
      ["4. 当前单批盘口/借币池即时可吃规模", `${toUsdt(r.immediate_batch_cap_usd)}（借币池 ${toUsdt(c.borrow)} · 盘口 ${toUsdt(c.depth)} · 单笔限额 ${toUsdt(c.order_size_cap)}）`],
      ["实际永续 / 借币杠杆", `${fmtRisk(r.perp_leverage)}x / ${fmtRisk(r.borrow_leverage)}x`],
      ["预计新增保证金 / 双腿手续费 (USD)", `${fmtRisk(b.paired_initial_usd)} / ${fmtRisk(b.fees_usd)}`],
      ["本目标总保证金需求 / 可用保证金 (99.5% 容差)", `${fmtRisk(b.required_usd)} / ${fmtRisk(b.effective_available_usd ?? b.available_usd)}`],
      ["其他任务在途预占 (USD / IMR / MMR)", `${fmtRisk(r.other_reserved_usd)} / ${fmtRisk(r.other_inflight_imr_usd)} / ${fmtRisk(r.other_inflight_mmr_usd)}`],
    ]));
    if (lp.legs?.length) {
      out.append(riskTable(["币种/腿", "当前/缓冲总量", "梯度档位", "距跨档剩余", "当前→最优杠杆", "说明"], lp.legs.map((x) => [
        `${x.symbol} ${x.leg === "borrow" ? "借币" : "永续"}`,
        `${fmtRisk(x.current_qty_base)} / ${fmtRisk(x.buffered_qty_base)}`,
        `第 ${x.projected_tier_index} 档`,
        `${fmtRisk(x.current_lever_headroom_base)} 币 ($${fmtRisk(x.current_lever_headroom_usd)})`,
        `${x.current_leverage}x → ${x.optimal_leverage}x (${x.action})`,
        x.reason || "",
      ])));
    }
    if (r.reservations?.length) {
      out.append(riskTable(["在途预占所有者", "币种", "名义 USD", "边际 IMR / MMR (USD)"], r.reservations.map((x) => [
        x.owner === r.task_id ? `${x.owner}（本任务，评估时排除）` : x.owner,
        x.symbol,
        fmtRisk(x.reserved_usd),
        `${fmtRisk(x.reserved_imr_usd || 0)} / ${fmtRisk(x.reserved_mmr_usd || 0)}`,
      ])));
    }
    const note = document.createElement("p");
    note.textContent = "等待借币库存任务不冻结全局额度；每批实际发单前仅对在途未结算批次动态预占边际 IMR/MMR，双腿终结后滚动释放。";
    out.append(note);
  }

  function bindMarketSnipeEvents() {
    const editDialog = document.getElementById("market-snipe-edit-dialog");
    const editForm = document.getElementById("market-snipe-edit-form");
    const editStatus = document.getElementById("market-snipe-edit-status");
    const editError = document.getElementById("market-snipe-edit-error");
    document.getElementById("market-snipe-edit-cancel")?.addEventListener("click", () => editDialog.close());
    editDialog?.addEventListener("cancel", (event) => {
      if (savingMarketSnipeEdit) event.preventDefault();
    });
    editForm?.addEventListener("submit", async (event) => {
      event.preventDefault();
      if (savingMarketSnipeEdit || !editForm.reportValidity()) return;
      const fields = new FormData(editForm);
      const parameters = {
        target_notional_usdt: String(fields.get("target_notional_usdt")).trim(),
        min_acceptable_basis_bps: String(fields.get("min_acceptable_basis_bps") ?? "20").trim(),
        min_net_apr_pct: String(fields.get("min_net_apr_pct") ?? "0").trim(),
      };
      editError.hidden = true;
      const positive = compareTaskAmounts(parameters.target_notional_usdt, "0");
      if (positive !== 1 || compareTaskAmounts(parameters.target_notional_usdt, "100000000") === 1) {
        editError.textContent = "累计目标须为大于 0 且不超过 100000000 的十进制金额";
        editError.hidden = false;
        return;
      }
      savingMarketSnipeEdit = true;
      editForm.setAttribute("aria-busy", "true");
      [...editForm.elements].forEach((element) => { element.disabled = true; });
      const id = editDialog.dataset.taskId;
      const path = `/api/v2/market-snipe/tasks/${encodeURIComponent(id)}`;
      try {
        editStatus.textContent = "正在保存参数…";
        const task = await apiFetch(path, { method: "PATCH", body: JSON.stringify(parameters) });
        editDialog.close();
        showToast(task.control === "run" || task.auto_resume
          ? "参数已保存，直接生效" : "参数已保存；任务未在运行，启动后按新参数执行");
      } catch (err) {
        editError.textContent = err.message;
        editError.hidden = false;
      } finally {
        savingMarketSnipeEdit = false;
        editForm.removeAttribute("aria-busy");
        [...editForm.elements].forEach((element) => { element.disabled = false; });
        editStatus.textContent = "";
        await loadMarketSnipeTasks();
      }
    });
    document.getElementById("market-snipe-form")?.addEventListener("submit", async (event) => {
      event.preventDefault();
      const button = document.getElementById("market-snipe-submit") || event.currentTarget.querySelector('button[type="submit"]');
      const fields = new FormData(event.currentTarget);
      marketSnipeDraftId ||= "ms" + crypto.randomUUID().replaceAll("-", "").slice(0, 24);
      button.disabled = true;
      try {
        await apiFetch("/api/v2/market-snipe/tasks", {method:"POST", body:JSON.stringify({
          task_id:marketSnipeDraftId, ccy:String(fields.get("ccy")).trim().toUpperCase(),
          target_notional_usdt:String(fields.get("target_notional_usdt")).trim(),
          min_acceptable_basis_bps:String(fields.get("min_acceptable_basis_bps") ?? "20").trim(),
          min_net_apr_pct:String(fields.get("min_net_apr_pct") ?? "0").trim(),
        })});
        marketSnipeDraftId = null;
        marketSnipeBasisConfirmed = false;
        showToast("任务已创建，点击启动后执行实盘双腿套利");
        await loadMarketSnipeTasks();
      } catch (err) { showToast(err.message, "error"); }
      finally { button.disabled = false; }
    });
    document.getElementById("market-snipe-rows")?.addEventListener("click", async (event) => {
      const editButton = event.target.closest("button[data-market-edit]");
      if (editButton) {
        const task = marketSnipeTasks.get(editButton.dataset.marketEdit);
        if (!task || savingMarketSnipeEdit) return;
        editDialog.dataset.taskId = task.task_id;
        document.getElementById("market-snipe-edit-title").textContent = `修改 ${task.ccy} 循环任务参数`;
        editForm.elements.namedItem("target_notional_usdt").value = task.target_notional_usdt;
        const minBasisField = editForm.elements.namedItem("min_acceptable_basis_bps");
        if (minBasisField) {
          minBasisField.value = task.min_acceptable_basis_bps ?? "-5";
        }
        editForm.elements.namedItem("min_net_apr_pct").value = task.min_net_apr_pct ?? "0";
        editStatus.textContent = `已成交 ${task.spot_notional_usdt || "0"} USDT${
          task.resting_orders ? `，挂单锁定约 ${task.resting_usdt} USDT` : ""}；任务 ${task.task_id}`;
        editError.hidden = true;
        editDialog.showModal();
        return;
      }
      const riskButton = event.target.closest("button[data-market-risk]");
      if (riskButton) {
        const out = document.getElementById("market-snipe-risk-result");
        out.hidden = false;
        out.textContent = "正在按该任务的完整剩余目标、实际杠杆及 V2 阈值只读评估…";
        riskButton.disabled = true;
        try {
          const r = await apiFetch(`/api/v2/market-snipe/tasks/${encodeURIComponent(riskButton.dataset.marketRisk)}/risk`);
          renderMarketSnipeRisk(r, out);
        } catch (err) { out.textContent = err.message; }
        finally { riskButton.disabled = false; }
        return;
      }
      const button = event.target.closest("button[data-market-id]");
      if (!button) return;
      button.disabled = true;
      try {
        await apiFetch(`/api/v2/market-snipe/tasks/${encodeURIComponent(button.dataset.marketId)}/${button.dataset.marketAction}`, {method:"POST"});
        await loadMarketSnipeTasks();
      } catch (err) { showToast(err.message, "error"); }
      finally { button.disabled = false; }
    });
    document.getElementById("market-snipe-refresh")?.addEventListener("click", loadMarketSnipeTasks);
    loadMarketSnipeTasks();
    setInterval(() => { if (!document.hidden) loadMarketSnipeTasks(); }, 1000);
    setInterval(loadAutoSnipe, 3000);
  }

  function bindV2Events() {
    document.getElementById("btn-dn-research")?.addEventListener("click", loadV2DeltaNeutral);
    document.getElementById("btn-refresh-managed-pos")?.addEventListener("click", loadV2ManagedPositions);
    document.getElementById("btn-refresh-leverage-plan")?.addEventListener("click", () => {
      loadV2LeveragePlan({ interactive: true });
    });
    document.getElementById("v2-capacity-form")?.addEventListener("submit", runV2CapacityDiagnostic);
    document.getElementById("v2-mm-floor-form")?.addEventListener("submit", async (e) => {
      e.preventDefault();
      const saveBtn = document.getElementById("btn-save-v2-policy");
      const prevBtnText = saveBtn ? saveBtn.textContent : "";
      const pctRaw = document.getElementById("v2-policy-post-open-pct")?.value.trim();
      const pctNum = Number(pctRaw);
      if (!Number.isFinite(pctNum) || pctNum < 120) {
        showToast("MM 底线必须不低于 120%", "error");
        return;
      }
      if (saveBtn) {
        saveBtn.disabled = true;
        saveBtn.textContent = "保存中...";
      }
      const fmtRatio = (num) => Number(num).toFixed(4).replace(/\.?0+$/, "");
      const postOpen = Number((pctNum / 100).toFixed(4));
      const ratioStr = fmtRatio(postOpen);
      try {
        const curRes = await apiFetch("/api/risk/v2/policy?venue=okx");
        const cur = curRes.policy || {};
        const curReduce = Number(cur.reduce);
        const curEmergency = Number(cur.emergency);
        let reduceNum;
        let emergencyNum;
        if (postOpen >= 3.1) {
          reduceNum = (Number.isFinite(curReduce) && curReduce >= 3.0 && curReduce < postOpen) ? curReduce : 3.0;
          emergencyNum = (Number.isFinite(curEmergency) && curEmergency > 1 && curEmergency < reduceNum) ? curEmergency : 2.0;
        } else if (!Number.isFinite(curReduce) || postOpen <= curReduce) {
          reduceNum = Math.max(1.1, Math.min(Number((postOpen - 0.1).toFixed(2)), Number((postOpen * 0.8).toFixed(2))));
          emergencyNum = Math.min(Number((reduceNum - 0.05).toFixed(2)), Number((reduceNum * 0.75).toFixed(2)));
          if (!Number.isFinite(emergencyNum) || emergencyNum <= 1.0) {
            emergencyNum = Number(((1 + reduceNum) / 2).toFixed(2));
          }
        } else {
          reduceNum = curReduce;
          emergencyNum = (Number.isFinite(curEmergency) && curEmergency > 1 && curEmergency < reduceNum)
            ? curEmergency
            : Number(((1 + reduceNum) / 2).toFixed(2));
        }
        const normalNum = Math.max(Number(cur.normal) || 0, postOpen);
        const recoveryNum = Math.max(Number(cur.recovery) || 0, normalNum);
        const payload = {
          ...cur,
          post_open: ratioStr,
          reduce: fmtRatio(reduceNum),
          emergency: fmtRatio(emergencyNum),
          normal: fmtRatio(normalNum),
          recovery: fmtRatio(recoveryNum),
          max_imr_pct: "100",
          reserve_pct: "0",
          stress_hard_gate: false,
          concentration_pct: "100",
          cautious_pct: "100",
          single_coin_equity_mult: null,
          single_coin_mm_budget_pct: null,
        };
        await apiFetch("/api/risk/v2/policy?venue=okx", {
          method: "PUT",
          body: JSON.stringify(payload),
        });
        showToast(`开仓最低 MM 底线已保存为 ${pctNum}%`);
        await Promise.all([loadV2RiskPolicy(), loadAccountCapital(true)]);
      } catch (err) {
        showToast(`保存 MM 底线失败: ${err.message}`, "error");
      } finally {
        if (saveBtn) {
          saveBtn.disabled = false;
          saveBtn.textContent = prevBtnText || "保存 MM 底线";
        }
      }
    });
    document.getElementById("btn-optimize-leverage")?.addEventListener("click", async () => {
      const btn = document.getElementById("btn-optimize-leverage");
      const refreshBtn = document.getElementById("btn-refresh-leverage-plan");
      const sumEl = document.getElementById("v2-leverage-summary");
      if (state.venue !== "okx" || state.simulated) {
        const msg = "全仓梯度杠杆优化仅支持 OKX 实盘模式";
        if (sumEl) sumEl.textContent = msg;
        showToast(msg, "error");
        return;
      }
      if (v2LeverageLoading) {
        showToast("正在读取或优化全仓杠杆，请稍候...");
        return;
      }
      if (!optimizeConfirmArmed) {
        optimizeConfirmArmed = true;
        if (btn) {
          btn.textContent = "再次点击确认优化";
          btn.classList.remove("btn-primary");
          btn.classList.add("btn-warn");
        }
        if (sumEl && !sumEl.textContent.includes("请 8 秒内再次点击")) {
          sumEl.textContent = `${sumEl.textContent} | 请 8 秒内再次点击「再次点击确认优化」提交 OKX 调优`;
        }
        showToast("请 8 秒内再次点击「再次点击确认优化」（挂单与待加仓币种自动受保护）");
        optimizeConfirmTimer = setTimeout(() => {
          disarmOptimizeConfirm(btn);
        }, 8000);
        return;
      }
      disarmOptimizeConfirm(btn);
      v2LeverageLoading = true;
      if (btn) {
        btn.disabled = true;
        btn.textContent = "正在优化全仓杠杆...";
        btn.classList.remove("btn-warn");
        btn.classList.add("btn-primary");
      }
      if (refreshBtn) refreshBtn.disabled = true;
      if (sumEl) {
        sumEl.textContent = "正在向 OKX 核验并执行全仓梯度杠杆优化（写后读回确认中，约 5~15 秒），请稍候...";
      }
      showToast("已开始执行全仓杠杆梯度优化，请稍候...");
      try {
        const res = await apiFetch("/api/risk/v2/leverage/optimize?venue=okx", {
          method: "POST",
          body: JSON.stringify({}),
        });
        if (!res?.valid) {
          const msg = res?.reason || "全仓杠杆优化失败";
          if (sumEl) sumEl.textContent = msg;
          showToast(msg, "error");
        } else {
          const cnt = (res.applied || []).length;
          const failCnt = (res.failed || []).length;
          let statusNote = "";
          if (cnt === 0 && failCnt === 0) {
            statusNote = "实盘核验完成：当前均已处梯度最优杠杆，无需调整";
            showToast(
              `实盘核验完成：当前所有持仓币种均已处于梯度最优杠杆，无需调整（可用保证金 $${fmtRisk(res.after?.avail_eq_usd)}）`
            );
          } else {
            statusNote = `优化完成：成功 ${cnt} 项${failCnt ? `，失败 ${failCnt} 项` : ""}，可用保证金 $${fmtRisk(res.before?.avail_eq_usd)} → $${fmtRisk(res.after?.avail_eq_usd)}`;
            showToast(
              `已完成全仓杠杆优化：成功 ${cnt} 项${failCnt ? `，失败 ${failCnt} 项` : ""}；可用保证金 $${fmtRisk(res.before?.avail_eq_usd)} → $${fmtRisk(res.after?.avail_eq_usd)}`,
              failCnt && !cnt ? "error" : "ok"
            );
          }
          if (res?.report?.valid) {
            renderV2LeveragePlanReport(res.report, statusNote);
          } else {
            v2LeverageLoading = false;
            await loadV2LeveragePlan();
          }
          await Promise.all([loadV2RiskPolicy(), loadAccountCapital(true)]);
        }
      } catch (err) {
        const msg = `全仓杠杆优化失败: ${err.message}`;
        if (sumEl) sumEl.textContent = msg;
        showToast(msg, "error");
      } finally {
        v2LeverageLoading = false;
        if (btn) {
          btn.disabled = false;
          btn.textContent = "一键优化全仓杠杆";
          btn.classList.remove("btn-warn");
          btn.classList.add("btn-primary");
        }
        if (refreshBtn) {
          refreshBtn.disabled = false;
          refreshBtn.textContent = "刷新梯度与杠杆诊断";
        }
      }
    });
    document.getElementById("btn-refresh-v2-risk")?.addEventListener("click", async () => {
      const btn = document.getElementById("btn-refresh-v2-risk");
      const prevBtnText = btn ? btn.textContent : "";
      if (btn) {
        btn.disabled = true;
        btn.textContent = "刷新中...";
      }
      try {
        await Promise.all([
          loadV2RiskPolicy(),
          loadV2RiskConfig(),
          loadV2LeveragePlan({ interactive: true }),
          loadV2ManagedPositions(),
          loadV2ExtremeStress(),
          loadV2HedgeMetrics(),
        ]);
      } finally {
        if (btn) {
          btn.disabled = false;
          btn.textContent = prevBtnText || "刷新风控状态";
        }
      }
    });

    document.getElementById("btn-send-daily-report")?.addEventListener("click", async () => {
      try {
        const res = await apiFetch("/api/v2/reports/daily/send", { method: "POST" });
        showToast(res.sent ? "已推送每日套利报告" : "日报推送失败，请检查推送配置");
      } catch (err) {
        showToast(err.message, "error");
      }
    });

    document.getElementById("v2-risk-form")?.addEventListener("submit", async (e) => {
      e.preventDefault();
      const autoLive = document.getElementById("gr-auto-live").checked;
      if (autoLive && !window.confirm("确认开启「自动实盘执行」？仅对已单独勾选实盘授权的任务生效。")) {
        document.getElementById("gr-auto-live").checked = false;
        return;
      }
      try {
        await apiFetch("/api/v2/risk/config", {
          method: "PUT",
          body: JSON.stringify({
            single_coin_cap_enabled: document.getElementById("gr-single-coin-cap-enabled").checked,
            single_coin_max_equity_pct: document.getElementById("gr-single-coin-pct").value.trim(),
            total_strategy_max_equity_pct: document.getElementById("gr-total-pct").value.trim(),
            single_exec_max_usdt: document.getElementById("gr-single-exec").value.trim(),
            max_active_open_tasks: Number(document.getElementById("gr-max-active").value),
            margin_ratio_gate_enabled: document.getElementById("gr-margin-gate-enabled").checked,
            min_margin_ratio_pct: document.getElementById("gr-min-margin-pct").value.trim(),
            min_conservative_net_apr_pct: document.getElementById("gr-min-apr").value.trim(),
            exit_conservative_net_apr_pct: document.getElementById("gr-exit-apr").value.trim(),
            persistence_discount: document.getElementById("gr-discount").value.trim(),
            min_history_coverage_hours: document.getElementById("gr-min-hist-hours").value.trim(),
            min_24h_consistency_pct: document.getElementById("gr-min-consistency-pct").value.trim(),
            min_depth_coverage_ratio: document.getElementById("gr-depth-cov").value.trim(),
            normal_candidate_poll_sec: Number(document.getElementById("gr-poll-normal").value),
            high_priority_poll_sec: Number(document.getElementById("gr-poll-high").value),
            active_snipe_poll_sec: Number(document.getElementById("gr-poll-active").value),
            max_borrow_apr_enabled: document.getElementById("gr-max-borrow-enabled").checked,
            max_borrow_apr_pct: document.getElementById("gr-max-borrow-apr").value.trim(),
            auto_enqueue_candidates: document.getElementById("gr-auto-enqueue").checked,
            auto_live_execution_enabled: autoLive,
            auto_emergency_reduce_enabled: document.getElementById("gr-auto-emergency-reduce").checked,
            auto_exit_on_signal_enabled: document.getElementById("gr-auto-exit-signal").checked,
          }),
        });
        showToast("全局风控配置已保存");
        await Promise.all([loadV2RiskConfig(), loadV2ManagedPositions()]);
      } catch (err) {
        showToast(`保存失败: ${err.message}`, "error");
      }
    });

    document.getElementById("btn-em-pause-new")?.addEventListener("click", async () => {
      const res = await apiFetch("/api/v2/emergency/pause-new", { method: "POST", body: JSON.stringify({ enabled: true }) });
      showToast(`已暂停所有新任务 (${res.pause_new_tasks})`);
      await loadV2RiskConfig();
    });
    document.getElementById("btn-em-stop-snipers")?.addEventListener("click", async () => {
      const res = await apiFetch("/api/v2/emergency/stop-snipers", { method: "POST" });
      showToast(`已停止 ${res.stopped_snipe_tasks} 个抢币任务`);
      await loadV2RiskConfig();
    });
    document.getElementById("btn-em-cancel-open")?.addEventListener("click", async () => {
      const res = await apiFetch("/api/v2/emergency/cancel-open-orders", { method: "POST" });
      showToast(`已撤销 ${(res.canceled_managed_open_tasks || []).length} 个策略开仓任务`);
    });
    document.getElementById("btn-em-reduce-only")?.addEventListener("click", async () => {
      const res = await apiFetch("/api/v2/emergency/reduce-only", { method: "POST", body: JSON.stringify({ enabled: true }) });
      showToast(`已开启仅降敞口模式 (${res.reduce_only_mode})`);
      await loadV2RiskConfig();
    });
    document.getElementById("btn-em-close-all")?.addEventListener("click", async () => {
      const phrase = window.prompt(
        "高危紧急操作：将对策略管理的全部对冲仓位发起平仓并准备偿还负债（不会操作非本系统持仓）。\n请输入 CLOSE_ALL_MANAGED 确认："
      );
      if (phrase !== "CLOSE_ALL_MANAGED") {
        showToast("已取消紧急全平操作", "warning");
        return;
      }
      try {
        const res = await apiFetch("/api/v2/emergency/close-all-and-repay", {
          method: "POST",
          body: JSON.stringify({ confirm_phrase: phrase, auto_repay_authorized: true }),
        });
        showToast(`已发起 ${(res.launched_close_tasks || []).length} 个策略紧急平仓任务`);
      } catch (err) {
        showToast(err.message, "error");
      }
    });
  }

  document.addEventListener("DOMContentLoaded", () => {
    bindWorkspaceNavigation();
    bindScanLayout();
    loadSavedCapitalParams();
    bindEvents();
    bindV2Events();
    bindMarketSnipeEvents();
    syncSmartAdvancedDefaults({ force: true });
    updateTaskBorrowWarning();
    bootstrap();
    setTimeout(() => scheduleTaskParamRecommend({ immediate: true }), 400);
    setInterval(refreshCountdowns, 1000);
    setInterval(renderScanDataTime, 1000);
    setInterval(loadStatus, 15000);
    setInterval(() => {
      if (document.hidden) return;
      // Pushes keep the table current; ask for it only when they stop.
      if (portfolio.venue === state.venue && Date.now() - portfolio.liveAt < 15000) loadAccountCapital(false);
      else loadPortfolio(false);
    }, 15000);
    setInterval(() => {
      if (document.hidden) return;
      loadClosedPositions();
      loadPnlCalendar();
    }, 60000);
  });
})();
