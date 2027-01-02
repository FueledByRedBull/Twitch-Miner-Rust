(() => {
  "use strict";

  const numFmt = new Intl.NumberFormat();
  const compactFmt = new Intl.NumberFormat(undefined, { notation: "compact", maximumFractionDigits: 1 });
  const pluralRules = new Intl.PluralRules("en");
  const plural = (n, one, other) => `${numFmt.format(n)} ${pluralRules.select(n) === "one" ? one : other}`;

  const TAB_TITLES = {
    overview: "Overview",
    channels: "Channels",
    drops: "Drops & Quests",
    config: "Configuration",
    activity: "Activity & Tasks"
  };

  const ALL_PRIORITIES = [
    "DROPS", "EXPIRING_STREAK", "STREAK", "LONGEST_STREAK",
    "SUBSCRIBED", "POINTS_ASCENDING", "POINTS_DESCENDING", "ORDER"
  ];
  const PRIORITY_LABELS = {
    DROPS: "Active Drops",
    EXPIRING_STREAK: "Expiring Watch Streak",
    STREAK: "Watch Streak",
    LONGEST_STREAK: "Longest Streak",
    SUBSCRIBED: "Subscribed Channels",
    POINTS_ASCENDING: "Lowest Points First",
    POINTS_DESCENDING: "Highest Points First",
    ORDER: "List Order"
  };
  const BET_STRATEGIES = [
    "SMART", "MOST_VOTED", "HIGH_ODDS", "PERCENTAGE", "SMART_MONEY",
    "NUMBER_1", "NUMBER_2", "NUMBER_3", "NUMBER_4"
  ];
  const FILTER_BY = [
    "", "TOTAL_USERS", "TOTAL_POINTS", "DECISION_USERS", "DECISION_POINTS",
    "PERCENTAGE_USERS", "ODDS", "ODDS_PERCENTAGE", "TOP_POINTS"
  ];

  // Mirrors crates/tm-config/src/reload.rs SETTING_RULES for NeedsRestart keys
  const RESTART_TOP_KEYS = new Set([
    "config_schema_version", "username", "debug", "debug_deep", "show_seconds",
    "claim_drops_startup", "save_logs", "show_username_in_console", "disable_at_in_nickname",
    "followers_order", "drop_account_link", "drop_discovery_games", "track_rewards",
    "steer_rewards", "integrity_helper", "accounts", "web_ui", "log_format",
    "notify_device_login", "proxy", "timezone", "privacy"
  ]);
  const SSE_BACKOFF_MS = [2000, 4000, 8000, 15000, 30000];

  const $ = (id) => document.getElementById(id);
  const reducedMotion = () => window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const nowUnix = () => Math.floor(Date.now() / 1000);

  const SELECTED_ACCOUNT_STORAGE_KEY = "tm-selected-account";
  const CH_SORT_STORAGE_KEY = "tm-channels-sort";
  const CH_SORT_DEFAULTS = {
    login: "asc",
    state: "asc",
    game: "asc",
    drop: "desc",
    pts24h: "desc",
    balance: "desc"
  };

  function loadChannelSort() {
    try {
      const raw = window.localStorage.getItem(CH_SORT_STORAGE_KEY);
      if (!raw) return { key: null, dir: null };
      const parsed = JSON.parse(raw);
      if (
        parsed &&
        typeof parsed === "object" &&
        typeof parsed.key === "string" &&
        Object.prototype.hasOwnProperty.call(CH_SORT_DEFAULTS, parsed.key) &&
        (parsed.dir === "asc" || parsed.dir === "desc")
      ) {
        return { key: parsed.key, dir: parsed.dir };
      }
    } catch (_) {}
    return { key: null, dir: null };
  }

  function saveChannelSort(sort) {
    try {
      if (sort && sort.key && sort.dir) {
        window.localStorage.setItem(CH_SORT_STORAGE_KEY, JSON.stringify({ key: sort.key, dir: sort.dir }));
      } else {
        window.localStorage.removeItem(CH_SORT_STORAGE_KEY);
      }
    } catch (_) {}
  }

  function loadStoredAccount() {
    try {
      const val = window.sessionStorage.getItem(SELECTED_ACCOUNT_STORAGE_KEY);
      if (val && /^[a-z0-9_]{1,25}$/.test(val)) return val;
    } catch (_) {}
    return null;
  }

  function saveStoredAccount(accountId) {
    try {
      if (accountId && /^[a-z0-9_]{1,25}$/.test(accountId)) {
        window.sessionStorage.setItem(SELECTED_ACCOUNT_STORAGE_KEY, accountId);
      } else {
        window.sessionStorage.removeItem(SELECTED_ACCOUNT_STORAGE_KEY);
      }
    } catch (_) {}
  }

  const state = {
    csrf: "",
    authenticated: false,
    dashboard: null,
    dashboardLoading: true,
    mode: "single",
    setupRequired: false,
    selectedAccount: loadStoredAccount(),
    selectedUsername: null,
    accountState: "ready",
    accountAuthError: null,
    accounts: [],
    maxAccounts: 8,
    pendingNewAuth: null,
    earnings: null,
    earningsLoading: true,
    config: null,
    configOriginal: null,
    configUnavailable: false,
    secretsSet: {},
    secretEdits: {
      proxy: { value: "", clear: false },
      "discord.webhook_api": { value: "", clear: false },
      "webhook.url": { value: "", clear: false }
    },
    events: [],
    sseConnected: false,
    sseReconnectAttempt: 0,
    sseReconnectTimer: 0,
    stream: null,
    tab: "overview",
    range: "24h",
    chartStyle: "area",
    activeIdx: -1,
    chFilter: "all",
    chSearch: "",
    chSort: loadChannelSort(),
    dropsGameFilter: "",
    expandedChannel: null,
    cfgSub: "drops",
    showConfigKeys: false,
    feedFilter: "all",
    dirty: false,
    rawJsonDirty: false,
    pendingRender: false,
    receivedDashboardEvent: false,
    dirtyTabs: new Set(),
    pendingRemovedLogins: new Set(),
    sig: {
      header: "",
      accounts: "",
      slots: "",
      metrics: "",
      vitals: "",
      overviewChannels: "",
      channels: "",
      drops: "",
      dropsFilter: "",
      activity: "",
      chart: ""
    },
    dirtyRestartKeys: new Set(),
    modal: {
      open: null,
      lastFocus: null
    },
    authModal: {
      mode: "onboarding",
      targetAccount: null,
      method: "device",
      flow: null,
      pollTimer: 0,
      tickTimer: 0,
      autoCloseTimer: 0,
      starting: false,
      importing: false
    },
    accountsModal: {
      loading: false,
      confirmRemoveId: null,
      deleteDataById: {}
    }
  };

  function el(tag, cls, text) {
    const n = document.createElement(tag);
    if (cls) n.className = cls;
    if (text !== undefined && text !== null) n.textContent = String(text);
    return n;
  }

  function svgEl(tag, attrs) {
    const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
    if (attrs) {
      for (const [k, v] of Object.entries(attrs)) {
        n.setAttribute(k, String(v));
      }
    }
    return n;
  }

  function svgIcon(kind) {
    const s = svgEl("svg", {
      width: 12,
      height: 12,
      viewBox: "0 0 24 24",
      fill: "none",
      stroke: "currentColor",
      "stroke-width": "2.3",
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      "aria-hidden": "true"
    });
    if (kind === "check") {
      s.appendChild(svgEl("polyline", { points: "20 6 9 17 4 12" }));
    } else if (kind === "warn") {
      s.appendChild(svgEl("path", { d: "M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z" }));
      s.appendChild(svgEl("line", { x1: 12, y1: 9, x2: 12, y2: 13 }));
      s.appendChild(svgEl("line", { x1: 12, y1: 17, x2: "12.01", y2: 17 }));
    } else if (kind === "error") {
      s.appendChild(svgEl("circle", { cx: 12, cy: 12, r: 10 }));
      s.appendChild(svgEl("line", { x1: 15, y1: 9, x2: 9, y2: 15 }));
      s.appendChild(svgEl("line", { x1: 9, y1: 9, x2: 15, y2: 15 }));
    } else if (kind === "drop") {
      s.appendChild(svgEl("path", { d: "M12 2.69l5.66 5.66a8 8 0 1 1-11.31 0z" }));
    } else if (kind === "pin") {
      s.appendChild(svgEl("line", { x1: 12, y1: 17, x2: 12, y2: 22 }));
      s.appendChild(svgEl("path", { d: "M5 17h14v-1.76a2 2 0 0 0-1.11-1.79l-1.78-.9A2 2 0 0 1 15 10.76V6h1a2 2 0 0 0 0-4H8a2 2 0 0 0 0 4h1v4.76a2 2 0 0 1-1.11 1.79l-1.78.9A2 2 0 0 0 5 15.24Z" }));
    } else if (kind === "minus") {
      s.appendChild(svgEl("line", { x1: 5, y1: 12, x2: 19, y2: 12 }));
    } else if (kind === "chevron") {
      s.appendChild(svgEl("polyline", { points: "6 9 12 15 18 9" }));
    } else if (kind === "points") {
      s.appendChild(svgEl("polygon", { points: "13 2 3 14 12 14 11 22 21 10 12 10 13 2" }));
    } else if (kind === "claims") {
      s.appendChild(svgEl("circle", { cx: 12, cy: 8, r: 5 }));
      s.appendChild(svgEl("path", { d: "M8.21 13.89 7 23l5-3 5 3-1.21-9.12" }));
    } else if (kind === "gift") {
      s.appendChild(svgEl("polyline", { points: "20 12 20 22 4 22 4 12" }));
      s.appendChild(svgEl("rect", { x: 2, y: 7, width: 20, height: 5, rx: 1 }));
      s.appendChild(svgEl("line", { x1: 12, y1: 22, x2: 12, y2: 7 }));
    } else if (kind === "signal") {
      s.appendChild(svgEl("path", { d: "M4.9 19.1C1 15.2 1 8.8 4.9 4.9" }));
      s.appendChild(svgEl("circle", { cx: 12, cy: 12, r: 2 }));
      s.appendChild(svgEl("path", { d: "M19.1 4.9C23 8.8 23 15.1 19.1 19" }));
    }
    return s;
  }

  function statusPill(cls, iconKind, label, withLiveDot, withOfflineDot) {
    const p = el("span", cls ? `pill ${cls}` : "pill");
    if (withLiveDot) p.appendChild(el("span", "live-dot"));
    if (withOfflineDot) p.appendChild(el("span", "offline-dot"));
    if (iconKind) p.appendChild(svgIcon(iconKind));
    p.appendChild(el("span", "", label));
    return p;
  }

  function statusInline(dotClass, label, textClass) {
    const sp = el("span", textClass ? `status-inline ${textClass}` : "status-inline");
    if (dotClass) sp.appendChild(el("span", dotClass));
    sp.appendChild(el("span", "", label));
    return sp;
  }

  function syncThemeIcons(isLight) {
    ["theme-btn", "auth-theme-btn"].forEach((id) => {
      const btn = $(id);
      if (!btn) return;
      const s = svgEl("svg", {
        width: 14,
        height: 14,
        viewBox: "0 0 24 24",
        fill: "none",
        stroke: "currentColor",
        "stroke-width": "1.9",
        "stroke-linecap": "round",
        "stroke-linejoin": "round",
        "aria-hidden": "true"
      });
      if (isLight) {
        s.appendChild(svgEl("path", { d: "M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z" }));
      } else {
        s.appendChild(svgEl("circle", { cx: 12, cy: 12, r: 4 }));
        s.appendChild(svgEl("path", { d: "M12 2v2" }));
        s.appendChild(svgEl("path", { d: "M12 20v2" }));
        s.appendChild(svgEl("path", { d: "m4.93 4.93 1.41 1.41" }));
        s.appendChild(svgEl("path", { d: "m17.66 17.66 1.41 1.41" }));
        s.appendChild(svgEl("path", { d: "M2 12h2" }));
        s.appendChild(svgEl("path", { d: "M20 12h2" }));
        s.appendChild(svgEl("path", { d: "m6.34 17.66-1.41 1.41" }));
        s.appendChild(svgEl("path", { d: "m19.07 4.93-1.41 1.41" }));
      }
      btn.replaceChildren(s);
    });
  }

  function applyTheme(theme) {
    const root = document.documentElement;
    if (theme === "dark" || theme === "light") {
      root.setAttribute("data-theme", theme);
      document.querySelectorAll('meta[name="theme-color"]').forEach((m) => {
        m.setAttribute("content", theme === "light" ? "#f2f4f8" : "#06070a");
      });
      syncThemeIcons(theme === "light");
    }
  }

  function initTheme() {
    try {
      const saved = window.localStorage.getItem("tm-theme");
      if (saved === "dark" || saved === "light") {
        applyTheme(saved);
        return;
      }
    } catch (_) {}
    syncThemeIcons(window.matchMedia("(prefers-color-scheme: light)").matches);
  }

  function toggleTheme() {
    const root = document.documentElement;
    const explicit = root.getAttribute("data-theme");
    const sysLight = window.matchMedia("(prefers-color-scheme: light)").matches;
    const isLight = explicit ? explicit === "light" : sysLight;
    const next = isLight ? "dark" : "light";
    applyTheme(next);
    try {
      window.localStorage.setItem("tm-theme", next);
    } catch (_) {}
  }

  function fmtAge(unix) {
    if (typeof unix !== "number" || unix <= 0) return "n/a";
    const d = Math.max(0, nowUnix() - unix);
    if (d < 10) return "just now";
    if (d < 60) return `${d}s ago`;
    if (d < 3600) return `${Math.floor(d / 60)}m ago`;
    if (d < 86400) return `${Math.floor(d / 3600)}h ago`;
    return `${Math.floor(d / 86400)}d ago`;
  }

  function fmtDuration(seconds) {
    if (typeof seconds !== "number" || !Number.isFinite(seconds) || seconds < 0) return "n/a";
    const d = Math.floor(seconds / 86400);
    const h = Math.floor((seconds % 86400) / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    return `${m}m`;
  }

  function fmtClock(unix) {
    const date = typeof unix === "number" && unix > 0 ? new Date(unix * 1000) : new Date();
    return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
  }

  function parseTwitchLogin(raw) {
    const trimmed = String(raw || "").trim();
    if (!trimmed) return { ok: false, empty: true };
    let candidate = trimmed;
    if (/^(https?:\/\/)?(www\.|m\.)?twitch\.tv\//i.test(candidate)) {
      const normalized = /^https?:\/\//i.test(candidate) ? candidate : `https://${candidate}`;
      try {
        const u = new URL(normalized);
        const segs = u.pathname.split("/").filter(Boolean);
        if (segs.length === 0) return { ok: false, error: "Link has no channel path after twitch.tv/" };
        const first = segs[0].toLowerCase();
        if (["directory", "downloads", "settings", "subscriptions", "inventory", "drops", "videos"].includes(first)) {
          return { ok: false, error: `"${first}" is a Twitch section, not a channel` };
        }
        candidate = first;
      } catch (_) {
        return { ok: false, error: "Could not parse Twitch URL" };
      }
    } else {
      candidate = candidate.replace(/^@+/, "").toLowerCase();
    }
    if (!/^[a-z0-9_]{1,25}$/.test(candidate)) {
      return { ok: false, error: "Use a Twitch link or 1-25 lowercase letters, digits, or underscores" };
    }
    if (/^(con|prn|aux|nul|com[1-9]|lpt[1-9])$/i.test(candidate)) {
      return { ok: false, error: `"${candidate}" is reserved on Windows and rejected by tm-config` };
    }
    return { ok: true, login: candidate, fromUrl: trimmed.toLowerCase().includes("twitch.tv") };
  }

  // Sonner-style interruptible toast with pause-on-hover and pause-when-tab-hidden
  function showToast(msg, undoFn) {
    const reg = $("toast-region");
    while (reg.childElementCount >= 2 && reg.firstElementChild) {
      const oldest = reg.firstElementChild;
      if (typeof oldest._dismissNow === "function") oldest._dismissNow();
      else oldest.remove();
    }
    const t = el("div", "toast");
    t.appendChild(el("span", "", msg));
    let gone = false;
    let remaining = undoFn ? 4500 : 2800;
    let startedAt = Date.now();
    let timerId = null;
    const cleanup = () => {
      window.clearTimeout(timerId);
      document.removeEventListener("visibilitychange", onVis);
    };
    const dismiss = () => {
      if (gone) return;
      gone = true;
      cleanup();
      t.classList.add("is-leaving");
      window.setTimeout(() => t.remove(), 220);
    };
    t._dismissNow = () => {
      if (gone) return;
      gone = true;
      cleanup();
      t.remove();
    };
    if (undoFn) {
      const b = el("button", "toast-undo", "Undo");
      b.type = "button";
      b.addEventListener("click", () => { undoFn(); dismiss(); });
      t.appendChild(b);
    }
    reg.appendChild(t);

    const startTimer = () => {
      if (gone || document.hidden) return;
      startedAt = Date.now();
      timerId = window.setTimeout(dismiss, remaining);
    };
    const pauseTimer = () => {
      if (timerId !== null) {
        window.clearTimeout(timerId);
        timerId = null;
        remaining = Math.max(400, remaining - (Date.now() - startedAt));
      }
    };
    const onVis = () => (document.hidden ? pauseTimer() : startTimer());
    t.addEventListener("pointerenter", pauseTimer);
    t.addEventListener("pointerleave", startTimer);
    document.addEventListener("visibilitychange", onVis);

    // Pointer-capture horizontal swipe-to-dismiss with hysteresis, release velocity & rubber-band
    let dragging = false;
    let committed = false;
    let dragPointerId = -1;
    let startX = 0;
    let startY = 0;
    let currentDx = 0;
    let samples = [];
    const rubberband = (overshoot, dim = 140) =>
      (overshoot * dim * 0.45) / (dim + 0.45 * Math.abs(overshoot));

    t.addEventListener("pointerdown", (e) => {
      if (gone || dragging || e.button > 0 || e.target.closest("button")) return;
      dragging = true;
      committed = false;
      dragPointerId = e.pointerId;
      startX = e.clientX;
      startY = e.clientY;
      currentDx = 0;
      samples = [{ x: e.clientX, t: performance.now() }];
      pauseTimer();
      if (typeof t.setPointerCapture === "function") {
        try { t.setPointerCapture(e.pointerId); } catch (_) {}
      }
    });
    let dragRaf = 0;
    let pendingDx = 0;
    let pendingRawDx = 0;
    const cancelDragRaf = () => {
      if (dragRaf) {
        window.cancelAnimationFrame(dragRaf);
        dragRaf = 0;
      }
    };
    t.addEventListener("pointermove", (e) => {
      if (!dragging || e.pointerId !== dragPointerId || gone) return;
      const rawDx = e.clientX - startX;
      const rawDy = e.clientY - startY;
      if (!committed) {
        if (Math.abs(rawDx) < 10) return;
        if (Math.abs(rawDy) > Math.abs(rawDx)) {
          dragging = false;
          startTimer();
          return;
        }
        committed = true;
        t.classList.add("is-dragging");
      }
      const now = performance.now();
      samples.push({ x: e.clientX, t: now });
      while (samples.length > 2 && now - samples[0].t > 80) samples.shift();
      currentDx = rawDx < 0 ? rubberband(rawDx) : rawDx;
      pendingDx = currentDx;
      pendingRawDx = rawDx;
      if (!dragRaf) {
        dragRaf = window.requestAnimationFrame(() => {
          dragRaf = 0;
          if (!dragging || gone) return;
          t.style.transform = `translate3d(${pendingDx.toFixed(1)}px, 0, 0)`;
          if (pendingRawDx > 0) {
            t.style.opacity = String(Math.max(0.25, 1 - pendingRawDx / 220));
          } else {
            t.style.opacity = "";
          }
        });
      }
    });
    const finishSwipe = (e) => {
      if (!dragging || e.pointerId !== dragPointerId) return;
      dragging = false;
      cancelDragRaf();
      t.classList.remove("is-dragging");
      if (!committed) {
        startTimer();
        return;
      }
      const first = samples[0];
      const last = samples[samples.length - 1];
      const dt = Math.max(4, last.t - first.t);
      const rawDx = last.x - startX;
      const velocityPxPerMs = samples.length >= 2 ? (last.x - first.x) / dt : 0;
      const projected = rawDx + (velocityPxPerMs * 0.992) / (1 - 0.992);
      if (rawDx >= 68 || velocityPxPerMs > 0.14 || projected >= 130) {
        t.style.transform = "";
        t.style.opacity = "";
        dismiss();
      } else {
        t.style.transform = "";
        t.style.opacity = "";
        startTimer();
      }
    };
    t.addEventListener("pointerup", finishSwipe);
    t.addEventListener("pointercancel", finishSwipe);
    startTimer();
  }

  // Functional telemetry cards stay grounded without decorative mouse-tilt
  function attachSpringTilt(_card) {}

  // Custom Monochrome Tactile Dropdown (Portal popover, zero native <select>)
  let activeMenu = null;
  let menuSeq = 0;

  function closeActiveMenu(restoreFocus = false, instant = false) {
    if (!activeMenu) return;
    const curM = activeMenu;
    activeMenu = null;
    curM.trigger.setAttribute("aria-expanded", "false");
    curM.trigger.removeAttribute("aria-activedescendant");
    curM.trigger.removeAttribute("aria-controls");
    const menuEl = curM.menu;
    if (instant || reducedMotion()) {
      menuEl.remove();
    } else {
      menuEl.classList.add("is-closing");
      window.setTimeout(() => menuEl.remove(), 120);
    }
    if (restoreFocus && curM.trigger.isConnected) curM.trigger.focus();
  }

  document.addEventListener("pointerdown", (e) => {
    if (!activeMenu) return;
    if (activeMenu.menu.contains(e.target) || activeMenu.trigger.contains(e.target)) return;
    closeActiveMenu(false, false);
  });

  window.addEventListener("resize", () => closeActiveMenu(false, true));
  window.addEventListener("scroll", (e) => {
    if (!activeMenu) return;
    if (e.target && activeMenu.menu.contains(e.target)) return;
    closeActiveMenu(false, true);
  }, { capture: true, passive: true });

  function handleMenuKeydown(e, triggerBtn, onTypeChar) {
    if (!activeMenu || activeMenu.trigger !== triggerBtn) return false;
    if (e.key === "Escape") {
      e.preventDefault();
      closeActiveMenu(true, false);
    } else if (e.key === "Tab") {
      closeActiveMenu(false, true);
    } else if (e.key === "ArrowDown") {
      e.preventDefault();
      activeMenu.setActive((activeMenu.getActive() + 1) % activeMenu.count, true);
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      activeMenu.setActive((activeMenu.getActive() - 1 + activeMenu.count) % activeMenu.count, true);
    } else if (e.key === "Home") {
      e.preventDefault();
      activeMenu.setActive(0, true);
    } else if (e.key === "End") {
      e.preventDefault();
      activeMenu.setActive(activeMenu.count - 1, true);
    } else if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      activeMenu.commit(activeMenu.getActive());
    } else if (onTypeChar && e.key.length === 1 && !e.ctrlKey && !e.metaKey && !e.altKey) {
      onTypeChar(e.key.toLowerCase());
    }
    return true;
  }

  function positionPortalMenu(btn, menu, minWidth) {
    const rect = btn.getBoundingClientRect();
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    const menuW = Math.min(vw - 16, Math.max(rect.width, minWidth));
    const left = Math.max(8, Math.min(rect.left, vw - menuW - 8));
    const below = vh - rect.bottom - 12;
    const above = rect.top - 12;
    const triggerCenterX = rect.left + rect.width / 2;
    const originX = Math.max(16, Math.min(menuW - 16, Math.round(triggerCenterX - left)));

    menu.style.width = `${Math.round(menuW)}px`;
    menu.style.left = `${Math.round(left)}px`;
    if (below < 176 && above > below) {
      menu.dataset.side = "top";
      menu.style.transformOrigin = `${originX}px 100%`;
      menu.style.maxHeight = `${Math.max(110, Math.min(320, Math.floor(above)))}px`;
      menu.style.bottom = `${Math.round(vh - rect.top + 6)}px`;
    } else {
      menu.dataset.side = "bottom";
      menu.style.transformOrigin = `${originX}px 0%`;
      menu.style.maxHeight = `${Math.max(110, Math.min(320, Math.floor(below)))}px`;
      menu.style.top = `${Math.round(rect.bottom + 6)}px`;
    }
  }

  function createSelect({ id, variant = "field", ariaLabel, items, value, minWidth = 176, disabled = false, onChange }) {
    let currentValue = value ?? "";
    const btn = el("button", `k-select k-select-${variant}`);
    btn.type = "button";
    btn.disabled = Boolean(disabled);
    if (id) btn.id = id;
    btn.setAttribute("role", "combobox");
    btn.setAttribute("aria-haspopup", "listbox");
    btn.setAttribute("aria-expanded", "false");
    if (ariaLabel) btn.setAttribute("aria-label", ariaLabel);

    const lblWrap = el("span", "k-select-label");
    const txtSpan = el("span", "k-select-text");
    lblWrap.appendChild(txtSpan);
    const chevWrap = el("span", "k-select-chev");
    chevWrap.appendChild(svgIcon("chevron"));
    btn.appendChild(lblWrap);
    btn.appendChild(chevWrap);

    const syncTrigger = () => {
      const found = items.find((it) => it.value === currentValue) || items[0];
      txtSpan.textContent = found ? (found.triggerText || found.label) : "";
      btn.dataset.value = currentValue;
    };
    syncTrigger();

    Object.defineProperty(btn, "value", {
      get: () => currentValue,
      set: (v) => { currentValue = v ?? ""; syncTrigger(); }
    });

    let typeBuf = "";
    let typeTimer = 0;

    const openMenu = (initialDelta = 0) => {
      if (btn.disabled) return;
      if (activeMenu && activeMenu.trigger === btn) {
        closeActiveMenu(true, false);
        return;
      }
      closeActiveMenu(false, true);

      const portal = $("dropdown-portal");
      const menuId = `k-listbox-${++menuSeq}`;
      const menu = el("div", "k-menu");
      menu.id = menuId;
      menu.setAttribute("role", "listbox");
      if (ariaLabel) menu.setAttribute("aria-label", ariaLabel);

      let activeIdx = Math.max(0, items.findIndex((it) => it.value === currentValue));
      if (initialDelta !== 0 && items.length > 0) {
        activeIdx = (activeIdx + initialDelta + items.length) % items.length;
      }

      const optEls = [];
      const setActive = (nextIdx, scrollInto = true) => {
        if (!optEls.length) return;
        activeIdx = Math.max(0, Math.min(optEls.length - 1, nextIdx));
        optEls.forEach((node, idx) => {
          node.classList.toggle("is-active", idx === activeIdx);
        });
        const act = optEls[activeIdx];
        btn.setAttribute("aria-activedescendant", act.id);
        if (scrollInto) act.scrollIntoView({ block: "nearest" });
      };

      const commit = (idx) => {
        const chosen = items[idx];
        if (!chosen) return;
        const changed = chosen.value !== currentValue;
        currentValue = chosen.value;
        syncTrigger();
        closeActiveMenu(true, false);
        if (changed && onChange) onChange(currentValue);
      };

      items.forEach((it, idx) => {
        const opt = el("div", "k-option");
        opt.id = `${menuId}-opt-${idx}`;
        opt.setAttribute("role", "option");
        const isSel = it.value === currentValue;
        opt.setAttribute("aria-selected", String(isSel));
        if (idx === activeIdx) opt.classList.add("is-active");

        const main = el("span", "k-opt-main");
        if (it.live === true) main.appendChild(el("span", "live-dot"));
        else if (it.live === false) main.appendChild(el("span", "offline-dot"));
        main.appendChild(el("span", "k-opt-text", it.label));
        opt.appendChild(main);

        const right = el("span", "k-opt-right");
        if (it.live === true) right.appendChild(el("span", "k-opt-tag k-opt-tag-live", "Live"));
        if (it.drops) right.appendChild(el("span", "k-opt-tag", "Drops"));
        if (it.meta) right.appendChild(el("span", "k-opt-muted", it.meta));
        const chk = el("span", "k-opt-check");
        if (isSel) chk.appendChild(svgIcon("check"));
        right.appendChild(chk);
        opt.appendChild(right);

        opt.addEventListener("pointermove", () => {
          if (activeIdx !== idx) setActive(idx, false);
        });
        opt.addEventListener("pointerdown", (e) => e.preventDefault());
        opt.addEventListener("click", () => commit(idx));

        menu.appendChild(opt);
        optEls.push(opt);
        if (it.dividerAfter && idx < items.length - 1) {
          menu.appendChild(el("div", "k-menu-sep"));
        }
      });

      positionPortalMenu(btn, menu, minWidth);

      const hostCard = btn.closest(".slot-card");
      if (hostCard) hostCard.style.transform = "";

      portal.replaceChildren(menu);
      btn.setAttribute("aria-expanded", "true");
      btn.setAttribute("aria-controls", menuId);
      activeMenu = { trigger: btn, menu, setActive, commit, getActive: () => activeIdx, count: items.length };
      setActive(activeIdx, true);
    };

    btn.addEventListener("click", () => openMenu(0));
    btn.addEventListener("keydown", (e) => {
      const isOpen = activeMenu && activeMenu.trigger === btn;
      if (!isOpen) {
        if (e.key === "ArrowDown" || e.key === "ArrowUp" || e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          openMenu(0);
        }
        return;
      }
      handleMenuKeydown(e, btn, (ch) => {
        typeBuf += ch;
        window.clearTimeout(typeTimer);
        typeTimer = window.setTimeout(() => { typeBuf = ""; }, 550);
        const matchIdx = items.findIndex((it) => it.label.toLowerCase().startsWith(typeBuf));
        if (matchIdx >= 0) activeMenu.setActive(matchIdx, true);
      });
    });

    return btn;
  }

  function openAccountSwitcherMenu(triggerBtn) {
    if (!triggerBtn) return;
    if (activeMenu && activeMenu.trigger === triggerBtn) {
      closeActiveMenu(true, false);
      return;
    }
    closeActiveMenu(false, true);

    const accounts = getManagedAccounts();
    const portal = $("dropdown-portal");
    const menuId = `k-listbox-${++menuSeq}`;
    const menu = el("div", "k-menu");
    menu.id = menuId;
    menu.setAttribute("role", "listbox");
    menu.setAttribute("aria-label", "Switch Twitch account");

    const entries = [];
    accounts.forEach((acc, idx) => {
      const id = String(acc.id || "");
      const uname = acc.username || id;
      const meta = getAccountStateMeta(acc.state || (acc.paused ? "paused" : "ready"));
      const isSel = id && id === state.selectedAccount;
      const pts = typeof acc.session_points === "number" ? `${compactFmt.format(acc.session_points)} pts` : "";
      entries.push({
        kind: "account",
        acc,
        id,
        label: `@${uname}`,
        subId: acc.username && acc.id && acc.username !== acc.id ? acc.id : "",
        meta,
        isSel,
        pts,
        dividerAfter: idx === accounts.length - 1
      });
    });

    const atLimit = accounts.length >= state.maxAccounts;
    entries.push({
      kind: "manage",
      label: "Manage Accounts...",
      meta: accounts.length > 0 ? `${accounts.length}/${state.maxAccounts}` : ""
    });
    entries.push({
      kind: "add",
      label: "+ Add Twitch Account",
      disabled: atLimit,
      meta: atLimit ? `Max ${state.maxAccounts}` : ""
    });

    let activeIdx = Math.max(0, entries.findIndex((en) => en.isSel));
    const optEls = [];

    const setActive = (nextIdx, scrollInto = true) => {
      if (!optEls.length) return;
      activeIdx = Math.max(0, Math.min(optEls.length - 1, nextIdx));
      optEls.forEach((node, idx) => node.classList.toggle("is-active", idx === activeIdx));
      const act = optEls[activeIdx];
      triggerBtn.setAttribute("aria-activedescendant", act.id);
      if (scrollInto) act.scrollIntoView({ block: "nearest" });
    };

    const commit = (idx) => {
      const entry = entries[idx];
      if (!entry || entry.disabled) return;
      closeActiveMenu(false, false);
      if (entry.kind === "account") {
        selectAccount(entry.id);
      } else if (entry.kind === "manage") {
        openAccountsModal(triggerBtn);
      } else if (entry.kind === "add") {
        openAuthModal({
          mode: state.setupRequired ? "onboarding" : "add",
          method: "device",
          returnFocus: triggerBtn
        });
      }
    };

    entries.forEach((entry, idx) => {
      const opt = el("div", `k-option${entry.disabled ? " is-disabled" : ""}${entry.kind !== "account" ? " is-action" : ""}`);
      opt.id = `${menuId}-opt-${idx}`;
      opt.setAttribute("role", "option");
      opt.setAttribute("aria-selected", String(Boolean(entry.isSel)));
      if (entry.disabled) opt.setAttribute("aria-disabled", "true");
      if (idx === activeIdx) opt.classList.add("is-active");

      const main = el("span", "k-opt-main");
      if (entry.kind === "account") {
        main.appendChild(el("span", entry.meta.dotClass));
        main.appendChild(el("span", "k-opt-text", entry.label));
        if (entry.subId) main.appendChild(el("span", "k-opt-muted", entry.subId));
      } else {
        main.appendChild(el("span", "k-opt-text", entry.label));
      }
      opt.appendChild(main);

      const right = el("span", "k-opt-right");
      if (entry.kind === "account") {
        const tagText = entry.acc.state === "ready" && entry.pts ? entry.pts : entry.meta.label;
        right.appendChild(el("span", `k-opt-tag${entry.acc.state === "ready" ? " k-opt-tag-live" : ""}`, tagText));
        const chk = el("span", "k-opt-check");
        if (entry.isSel) chk.appendChild(svgIcon("check"));
        right.appendChild(chk);
      } else if (entry.meta) {
        right.appendChild(el("span", "k-opt-muted", entry.meta));
      }
      opt.appendChild(right);

      opt.addEventListener("pointermove", () => {
        if (activeIdx !== idx) setActive(idx, false);
      });
      opt.addEventListener("pointerdown", (e) => e.preventDefault());
      opt.addEventListener("click", () => commit(idx));

      menu.appendChild(opt);
      optEls.push(opt);
      if (entry.dividerAfter) {
        menu.appendChild(el("div", "k-menu-sep"));
      }
    });

    positionPortalMenu(triggerBtn, menu, 240);
    portal.replaceChildren(menu);
    triggerBtn.setAttribute("aria-expanded", "true");
    triggerBtn.setAttribute("aria-controls", menuId);
    activeMenu = { trigger: triggerBtn, menu, setActive, commit, getActive: () => activeIdx, count: entries.length };
    setActive(activeIdx, true);
  }

  function withAccountQuery(path) {
    if (!state.selectedAccount) return path;
    const sep = path.includes("?") ? "&" : "?";
    return `${path}${sep}account=${encodeURIComponent(state.selectedAccount)}`;
  }

  function getAccountStateMeta(accState) {
    const s = String(accState || "").toLowerCase();
    if (s === "ready" || s === "running") {
      return { label: "Ready", dotClass: "status-dot is-ready", pillClass: null, inlineClass: "is-live", icon: null };
    }
    if (s === "needs_auth") {
      return { label: "Needs Login", dotClass: "status-dot is-warn", pillClass: "pill-warn", inlineClass: null, icon: "warn" };
    }
    if (s === "starting") {
      return { label: "Starting", dotClass: "status-dot is-warn", pillClass: null, inlineClass: "", icon: null };
    }
    if (s === "setup") {
      return { label: "Setup", dotClass: "status-dot is-warn", pillClass: null, inlineClass: "", icon: null };
    }
    if (s === "restarting") {
      return { label: "Restarting", dotClass: "status-dot is-err", pillClass: "pill-err", inlineClass: null, icon: "error" };
    }
    if (s === "paused") {
      return { label: "Paused", dotClass: "status-dot is-muted", pillClass: null, inlineClass: "is-muted", icon: null };
    }
    if (s === "stopped") {
      return { label: "Stopped", dotClass: "status-dot is-muted", pillClass: null, inlineClass: "is-muted", icon: null };
    }
    return { label: accState || "Unknown", dotClass: "status-dot is-muted", pillClass: null, inlineClass: "is-muted", icon: null };
  }

  function renderAccountStateIndicator(meta) {
    if (meta.pillClass) {
      return statusPill(meta.pillClass, meta.icon, meta.label, false);
    }
    return statusInline(meta.dotClass, meta.label, meta.inlineClass || "");
  }

  function formatAccountHandle(accOrId, username) {
    if (accOrId && typeof accOrId === "object") {
      const u = accOrId.username || accOrId.id || "";
      return u ? `@${u}` : "Account";
    }
    const u = username || accOrId || "";
    return u ? `@${u}` : "Account";
  }

  function clearAuthTimers() {
    if (state.authModal.pollTimer) {
      window.clearInterval(state.authModal.pollTimer);
      state.authModal.pollTimer = 0;
    }
    if (state.authModal.tickTimer) {
      window.clearInterval(state.authModal.tickTimer);
      state.authModal.tickTimer = 0;
    }
    if (state.authModal.autoCloseTimer) {
      window.clearTimeout(state.authModal.autoCloseTimer);
      state.authModal.autoCloseTimer = 0;
    }
  }

  function stopModalsForAuthGate() {
    clearAuthTimers();
    state.modal.open = null;
    state.modal.lastFocus = null;
    document.documentElement.classList.remove("has-modal");
    const am = $("auth-modal");
    const acm = $("accounts-modal");
    if (am) am.hidden = true;
    if (acm) acm.hidden = true;
    const tok = $("auth-token-input");
    if (tok) tok.value = "";
  }

  // HTTP / API helpers
  async function apiFetch(url, options = {}) {
    const method = (options.method || "GET").toUpperCase();
    const headers = Object.assign({}, options.headers || {});
    if (options.body !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    if (method !== "GET" && method !== "HEAD" && options.withCsrf !== false && state.csrf) {
      headers["X-TM-CSRF"] = state.csrf;
    }
    return fetch(url, {
      method,
      credentials: "same-origin",
      headers,
      body: options.body !== undefined ? JSON.stringify(options.body) : undefined
    });
  }

  async function readErrorMsg(resp, fallback) {
    try {
      const data = await resp.json();
      if (data && typeof data.error === "string" && data.error) return data.error;
    } catch (_) {}
    return fallback;
  }

  function closeStream() {
    if (state.sseReconnectTimer) {
      window.clearTimeout(state.sseReconnectTimer);
      state.sseReconnectTimer = 0;
    }
    if (state.stream) {
      state.stream.close();
      state.stream = null;
    }
    state.sseConnected = false;
  }

  function showAuth(message) {
    closeStream();
    stopModalsForAuthGate();
    state.authenticated = false;
    state.csrf = "";
    state.dashboard = null;
    state.mode = "single";
    state.setupRequired = false;
    state.selectedAccount = null;
    state.selectedUsername = null;
    state.accountState = "ready";
    state.accountAuthError = null;
    state.accounts = [];
    state.pendingNewAuth = null;
    saveStoredAccount(null);
    state.earnings = null;
    state.config = null;
    state.configOriginal = null;
    state.events = [];
    state.dirty = false;
    state.rawJsonDirty = false;
    state.pendingRender = false;
    state.receivedDashboardEvent = false;
    state.sseReconnectAttempt = 0;
    state.dirtyTabs.clear();
    state.pendingRemovedLogins.clear();
    for (const k of Object.keys(state.sig)) state.sig[k] = "";
    state.dirtyRestartKeys.clear();
    $("save-banner").hidden = true;
    $("auth-alert-banner").hidden = true;
    $("paused-alert-banner").hidden = true;
    $("console").hidden = true;
    $("auth-gate").hidden = false;
    const err = $("auth-error");
    if (message) {
      err.textContent = message;
      err.hidden = false;
    } else {
      err.hidden = true;
    }
    $("password-input").focus();
  }

  function showConsole() {
    state.authenticated = true;
    $("auth-gate").hidden = true;
    $("console").hidden = false;
  }

  // Data normalization helpers
  function getStatus() {
    const d = state.dashboard;
    if (!d || typeof d !== "object") return {};
    return d.status && typeof d.status === "object" ? d.status : d;
  }

  function getHost() {
    const d = state.dashboard;
    if (d && d.host && typeof d.host === "object") return d.host;
    return {};
  }

  function isMultiAccount() {
    return state.mode === "multi" || Boolean(state.dashboard && state.dashboard.multi_account === true);
  }

  function isAccountWatchBlocked() {
    return Boolean(
      state.setupRequired
      || state.accountState === "needs_auth"
      || state.accountState === "paused"
      || state.accountState === "stopped"
    );
  }

  function getManagedAccounts() {
    return Array.isArray(state.accounts) ? state.accounts : [];
  }

  function getSlotPins() {
    const d = state.dashboard;
    if (d && Array.isArray(d.slot_pins)) {
      return [d.slot_pins[0] || null, d.slot_pins[1] || null];
    }
    const st = getStatus();
    if (Array.isArray(st.watch_slots)) {
      const pins = [null, null];
      for (let i = 0; i < 2; i++) {
        const ws = st.watch_slots.find((s) => s && s.slot === i) || st.watch_slots[i];
        if (ws && (ws.pinned || ws.manual_pin || ws.selection_reason === "manual-pin" || ws.selection_reason === "manual_pin")) {
          pins[i] = ws.pinned_channel || ws.channel_key || null;
        }
      }
      return pins;
    }
    return [null, null];
  }

  function getChannels() {
    const d = state.dashboard;
    if (d && Array.isArray(d.channels)) {
      const list = d.channels.map((c) => {
        const dropPctRaw = c.dropPct ?? c.drop_percent ?? null;
        const dropPct = typeof dropPctRaw === "number" ? dropPctRaw : null;
        const live = Boolean(c.live ?? c.is_live);
        const dropActive = Boolean(c.dropActive ?? c.has_active_drop ?? (dropPct !== null));
        return {
          login: String(c.login || c.channel || ""),
          live,
          game: String(c.game || c.game_name || ""),
          pts24h: Number(c.pts24h ?? c.points_24h ?? 0),
          rateHr: Number(c.rateHr ?? c.rate_per_hour ?? 0),
          balance: Number(c.balance ?? c.points ?? 0),
          dropPct,
          dropActive,
          streak: Boolean(c.streak ?? c.streak_active),
          age: Number(c.age ?? c.last_activity_unix ?? 0),
          reason: String(c.reason || c.selection_reason || (live ? "order" : "offline")),
          status: String(c.status || (live ? "earning" : "offline"))
        };
      }).filter((c) => c.login && !state.pendingRemovedLogins.has(c.login.toLowerCase()));
      if (state.configOriginal && Array.isArray(state.configOriginal.streamers)) {
        const seen = new Set(list.map((c) => c.login.toLowerCase()));
        for (const raw of state.configOriginal.streamers) {
          const login = String(raw || "").trim().toLowerCase();
          if (!login || seen.has(login) || state.pendingRemovedLogins.has(login)) continue;
          seen.add(login);
          list.push({
            login,
            live: false,
            game: "",
            pts24h: 0,
            rateHr: 0,
            balance: 0,
            dropPct: null,
            dropActive: false,
            streak: false,
            age: 0,
            reason: "syncing",
            status: "offline"
          });
        }
      }
      return list;
    }
    const st = getStatus();
    const map = new Map();
    if (state.config && Array.isArray(state.config.streamers)) {
      for (const login of state.config.streamers) {
        map.set(login, {
          login, live: false, game: "", pts24h: 0, rateHr: 0, balance: 0,
          dropPct: null, dropActive: false, streak: false, age: 0, reason: "configured", status: "offline"
        });
      }
    }
    if (Array.isArray(st.watch_slots)) {
      for (const ws of st.watch_slots) {
        if (ws && ws.selected && ws.channel_key) {
          const prev = map.get(ws.channel_key) || {
            login: ws.channel_key, live: true, game: "", pts24h: 0, rateHr: 0, balance: 0,
            dropPct: null, dropActive: false, streak: false, age: 0, reason: "", status: "earning"
          };
          prev.live = true;
          prev.age = ws.last_accepted_watch_unix || ws.last_activity_unix || 0;
          prev.reason = ws.selection_reason || "active";
          prev.status = ws.progress === "stalled" || ws.progress === "first_credit_overdue" ? "stalled" : "earning";
          map.set(ws.channel_key, prev);
        }
      }
    }
    return Array.from(map.values());
  }

  function resolveWatchSlots() {
    const st = getStatus();
    const channels = getChannels();
    const pins = getSlotPins();
    const dashSlots = state.dashboard && Array.isArray(state.dashboard.watch_slots)
      ? state.dashboard.watch_slots
      : null;
    const rawSlots = dashSlots || (Array.isArray(st.watch_slots) ? st.watch_slots : []);
    const hasExplicitSlot = rawSlots.some((s) => s && typeof s.slot === "number");
    const out = [];
    for (let i = 0; i < 2; i++) {
      const ws = hasExplicitSlot
        ? (rawSlots.find((s) => s && s.slot === i) || null)
        : (rawSlots[i] || null);
      const pin = pins[i] || null;
      const wsLogin = ws && ws.selected ? (ws.login || ws.channel_key || null) : null;
      const active = Boolean(wsLogin);
      const pinnedActive = Boolean(wsLogin && pin && wsLogin === pin);
      const pinOffline = Boolean(pin && wsLogin !== pin);
      const ch = wsLogin ? channels.find((c) => c.login === wsLogin) : null;
      const progress = ws && ws.progress ? String(ws.progress) : (wsLogin ? "earning" : "idle");
      const stalled = active && (progress === "stalled" || progress === "first_credit_overdue" || (ch && ch.status === "stalled"));
      out.push({
        slot: i,
        login: wsLogin,
        pinnedChannel: pin,
        pinned: Boolean(pin),
        pinnedActive,
        pinOffline,
        active,
        stalled,
        progress,
        game: active ? ((ws && ws.game) || (ch && ch.game) || "") : "",
        rateHr: active ? ((ws && typeof ws.rate_per_hour === "number") ? ws.rate_per_hour : (ch ? ch.rateHr : null)) : null,
        dropActive: active && ch ? ch.dropActive : false,
        dropPct: active && ch ? ch.dropPct : null,
        reason: active ? ((ws && ws.selection_reason) || (ch && ch.reason) || "") : "",
        age: active ? ((ws && (ws.last_accepted_watch_unix || ws.last_activity_unix)) || (ch ? ch.age : 0)) : 0,
        failures: active && ws ? (ws.consecutive_failures || 0) : 0
      });
    }
    return out;
  }

  function getDrops() {
    const st = getStatus();
    const raw = (st.counters && Array.isArray(st.counters.drop_progress))
      ? st.counters.drop_progress
      : (Array.isArray(state.dashboard?.drops) ? state.dashboard.drops : []);
    return raw.map((dr) => {
      const curMin = Number(dr.current_minutes_watched ?? dr.cur ?? 0);
      const reqMin = Math.max(1, Number(dr.required_minutes_watched ?? dr.req ?? 1));
      const claimed = Boolean(dr.is_claimed ?? dr.claimed);
      const status = dr.status || (claimed ? "claimed" : "active");
      const expires = dr.expires || (claimed ? `Observed ${fmtAge(dr.observed_at_unix)}` : (dr.last_progress_increase_unix ? `Progress ${fmtAge(dr.last_progress_increase_unix)}` : `Observed ${fmtAge(dr.observed_at_unix)}`));
      const prereq = dr.prereq || (dr.drop_key ? `Key ${dr.drop_key}` : "Active campaign");
      const game = String(dr.game_name || dr.game || "").trim();
      return {
        name: dr.reward_name || dr.name || dr.drop_key || "Drop",
        campaign: dr.campaign_name || dr.campaign || "",
        game,
        cur: curMin,
        req: reqMin,
        claimed,
        status,
        expires,
        prereq
      };
    });
  }

  function dropGameBucket(dr) {
    return dr.game || dr.campaign || "Other";
  }

  function classifyEvent(name) {
    const lower = String(name || "").toLowerCase();
    if (lower.includes("stall") || lower.includes("refusal") || lower.includes("error") || lower.includes("fail") || lower.includes("warn") || lower.includes("benched")) {
      return "warn";
    }
    if (lower.includes("drop") || lower.includes("reward") || lower.includes("badge")) {
      return "drops";
    }
    return "system";
  }

  function mergeRecentEvents(incoming) {
    if (!Array.isArray(incoming)) return;
    const seen = new Set(state.events.map((e) => `${e.timestamp_unix}|${e.event}|${e.message}`));
    const merged = [...state.events];
    for (const ev of incoming) {
      if (!ev || typeof ev !== "object") continue;
      const key = `${ev.timestamp_unix || 0}|${ev.event || ""}|${ev.message || ""}`;
      if (!seen.has(key)) {
        seen.add(key);
        merged.push(ev);
      }
    }
    merged.sort((a, b) => (b.timestamp_unix || 0) - (a.timestamp_unix || 0));
    if (merged.length > 100) merged.length = 100;
    state.events = merged;
  }

  function pushEvent(ev) {
    if (!ev || typeof ev !== "object") return;
    const key = `${ev.timestamp_unix || 0}|${ev.event || ""}|${ev.message || ""}`;
    if (state.events.some((e) => `${e.timestamp_unix || 0}|${e.event || ""}|${e.message || ""}` === key)) return;
    state.events.unshift(ev);
    if (state.events.length > 100) state.events.length = 100;
    if (document.hidden) {
      state.pendingRender = true;
      return;
    }
    $("nav-count-activity").textContent = String(state.events.length);
    if (state.tab === "activity") {
      renderActivityTab();
    } else {
      state.dirtyTabs.add("activity");
    }
  }

  function applyAccountsPayload(data) {
    if (!data || typeof data !== "object") return;
    if (typeof data.mode === "string") state.mode = data.mode;
    if (typeof data.setup_required === "boolean") state.setupRequired = data.setup_required;
    if (typeof data.max_accounts === "number" && data.max_accounts > 0) {
      state.maxAccounts = data.max_accounts;
    }
    if (Array.isArray(data.accounts)) {
      state.accounts = data.accounts;
    }
    if ("pending_new_auth" in data) {
      state.pendingNewAuth = data.pending_new_auth || null;
    }
    if (state.selectedAccount && Array.isArray(state.accounts) && state.accounts.length > 0) {
      const found = state.accounts.find((a) => a && a.id === state.selectedAccount);
      if (found) {
        state.selectedUsername = found.username || state.selectedUsername;
        if (typeof found.state === "string") state.accountState = found.state;
        if ("auth_error" in found) state.accountAuthError = found.auth_error || null;
      }
    }
  }

  function applyDashboard(dash) {
    state.dashboard = dash && typeof dash === "object" ? dash : {};
    const d = state.dashboard;
    if (typeof d.mode === "string") {
      state.mode = d.mode;
    } else {
      state.mode = d.multi_account ? "multi" : "single";
    }
    state.setupRequired = typeof d.setup_required === "boolean"
      ? d.setup_required
      : (state.mode === "setup");

    if ("selected_account" in d) {
      state.selectedAccount = d.selected_account || null;
      saveStoredAccount(state.selectedAccount);
    }
    if ("selected_username" in d) {
      state.selectedUsername = d.selected_username || null;
    }

    const st = getStatus();
    if (typeof d.account_state === "string") {
      state.accountState = d.account_state;
    } else if (state.setupRequired) {
      state.accountState = "setup";
    } else {
      state.accountState = st.state ? String(st.state) : "ready";
    }
    state.accountAuthError = d.account_auth_error || null;

    if (Array.isArray(d.accounts)) {
      state.accounts = d.accounts;
    } else if (Array.isArray(st.accounts)) {
      state.accounts = st.accounts.map((acc) => ({
        id: acc.id || "account",
        username: acc.username || acc.id || "account",
        state: String(acc.state || "unknown"),
        paused: acc.state === "paused",
        restarts: acc.restarts ?? 0,
        last_exit_class: acc.last_exit_class || null,
        heartbeat_at_unix: acc.heartbeat_at_unix || 0
      }));
    } else {
      state.accounts = [];
    }

    if ("pending_new_auth" in d) {
      state.pendingNewAuth = d.pending_new_auth || null;
    }
    if (state.setupRequired) {
      state.earningsLoading = false;
    }

    if (Array.isArray(d.channels) && state.pendingRemovedLogins.size > 0) {
      const liveSet = new Set(
        d.channels.map((c) => String(c.login || c.channel || "").toLowerCase())
      );
      for (const removed of Array.from(state.pendingRemovedLogins)) {
        if (!liveSet.has(removed)) state.pendingRemovedLogins.delete(removed);
      }
    }
    if (Array.isArray(d.recent_events)) {
      mergeRecentEvents(d.recent_events);
    }
    state.dashboardLoading = false;
  }

  function renderAccountSwitcher() {
    const accounts = getManagedAccounts();
    const curAcc = state.selectedAccount
      ? accounts.find((a) => a && a.id === state.selectedAccount)
      : accounts[0] || null;
    const activeState = state.setupRequired
      ? "setup"
      : (curAcc && curAcc.state ? curAcc.state : state.accountState);
    const meta = getAccountStateMeta(activeState);
    const label = state.dashboardLoading
      ? "Connecting"
      : state.setupRequired
        ? "No account linked"
        : (state.selectedUsername || (curAcc && (curAcc.username || curAcc.id)) || state.selectedAccount)
          ? `@${state.selectedUsername || (curAcc && (curAcc.username || curAcc.id)) || state.selectedAccount}`
          : "Primary";

    const showCount = accounts.length > 1;
    $("side-acct-dot").className = meta.dotClass;
    $("side-acct-label").textContent = label;
    $("side-acct-count").textContent = String(accounts.length);
    $("side-acct-count").hidden = !showCount;

    $("mob-acct-dot").className = meta.dotClass;
    $("mob-acct-label").textContent = label;
    $("mob-acct-count").textContent = String(accounts.length);
    $("mob-acct-count").hidden = !showCount;
  }

  function renderWorkspaceBanners() {
    const authBanner = $("auth-alert-banner");
    const pausedBanner = $("paused-alert-banner");
    if (state.dashboardLoading || state.setupRequired) {
      authBanner.hidden = true;
      pausedBanner.hidden = true;
      return;
    }

    const accounts = getManagedAccounts();
    const needingAuth = accounts.filter((a) => a && a.state === "needs_auth");
    const selectedNeedsAuth = state.accountState === "needs_auth";

    if (selectedNeedsAuth || needingAuth.length > 0) {
      let targetAcc = null;
      let msg = "";
      let detail = "";
      if (selectedNeedsAuth) {
        targetAcc = state.selectedAccount || (needingAuth[0] && needingAuth[0].id) || null;
        const handle = formatAccountHandle(state.selectedAccount, state.selectedUsername);
        msg = `Twitch authorization required for ${handle}`;
        detail = state.accountAuthError || (needingAuth[0] && needingAuth[0].auth_error) || "";
      } else if (needingAuth.length === 1) {
        targetAcc = needingAuth[0].id;
        msg = `Twitch authorization required for ${formatAccountHandle(needingAuth[0])}`;
        detail = needingAuth[0].auth_error || "";
      } else {
        targetAcc = needingAuth[0].id;
        msg = `${needingAuth.length} accounts need Twitch sign-in`;
        detail = needingAuth.map((a) => formatAccountHandle(a)).join(", ");
      }
      $("auth-alert-msg").textContent = msg;
      const detEl = $("auth-alert-detail");
      if (detail) {
        detEl.textContent = detail;
        detEl.hidden = false;
      } else {
        detEl.hidden = true;
      }
      $("auth-alert-btn").dataset.targetAccount = targetAcc || "";
      authBanner.hidden = false;
    } else {
      authBanner.hidden = true;
    }

    if (state.accountState === "paused" && state.selectedAccount) {
      const handle = formatAccountHandle(state.selectedAccount, state.selectedUsername);
      $("paused-alert-msg").textContent = `Mining is paused for ${handle}`;
      pausedBanner.hidden = false;
    } else {
      pausedBanner.hidden = true;
    }
  }

  function renderOverviewMode() {
    const isSetup = !state.dashboardLoading && state.setupRequired;
    $("onboarding-card").hidden = !isSetup;
    $("overview-normal-content").hidden = isSetup;
  }

  // Rendering
  function renderHeader() {
    const st = getStatus();
    const host = getHost();
    const ver = st.version ? `v${st.version}` : "v__TM_VERSION__";
    const stState = state.setupRequired
      ? "setup"
      : String(st.state || (state.dashboardLoading ? "syncing" : "unknown"));
    const hostName = host.hostname || host.host || host.name || st.target || "local";
    const uptimeSec = typeof host.uptime_seconds === "number"
      ? host.uptime_seconds
      : (typeof st.started_at_unix === "number" ? Math.max(0, nowUnix() - st.started_at_unix) : null);
    const uptimeText = fmtDuration(uptimeSec);
    const storeLabel = host.session_store
      ? String(host.session_store)
      : (host.session_store_encrypted === true ? "AES-256-GCM" : host.session_store_encrypted === false ? "Plaintext" : null);
    const hbText = typeof st.heartbeat_at_unix === "number" ? fmtAge(st.heartbeat_at_unix) : "";
    const chCount = getChannels().length;
    const dropsCount = getDrops().length;
    const evCount = state.events.length;
    const accounts = getManagedAccounts();

    renderAccountSwitcher();
    renderWorkspaceBanners();
    renderOverviewMode();

    const sig = JSON.stringify([
      state.dashboardLoading,
      state.setupRequired,
      state.selectedAccount,
      state.selectedUsername,
      state.accountState,
      ver,
      stState,
      state.sseConnected,
      hostName,
      uptimeText,
      storeLabel,
      hbText,
      chCount,
      dropsCount,
      evCount,
      accounts.length
    ]);
    if (state.sig.header === sig) return;
    state.sig.header = sig;

    $("side-version").textContent = ver;
    if ($("auth-version")) $("auth-version").textContent = ver;

    const pill = $("status-pill");
    pill.replaceChildren();
    if (state.dashboardLoading) {
      pill.className = "status-inline is-muted";
      pill.appendChild(el("span", "status-dot is-muted"));
      pill.appendChild(el("span", "", "Syncing"));
    } else if (state.setupRequired) {
      pill.className = "pill pill-warn";
      pill.appendChild(svgIcon("warn"));
      pill.appendChild(el("span", "", "Setup Required"));
    } else if (state.accountState === "needs_auth") {
      pill.className = "pill pill-warn";
      pill.appendChild(svgIcon("warn"));
      pill.appendChild(el("span", "", "Needs Login"));
    } else if (state.accountState === "paused") {
      pill.className = "status-inline is-muted";
      pill.appendChild(el("span", "status-dot is-muted"));
      pill.appendChild(el("span", "", "Paused"));
    } else if (stState === "ready") {
      pill.className = "pill pill-live header-live-pill";
      pill.appendChild(el("span", "status-dot is-ready"));
      const sseTag = state.sseConnected ? "Online" : "Ready";
      pill.appendChild(el("span", "", sseTag));
    } else if (stState === "degraded") {
      pill.className = "pill pill-warn";
      pill.appendChild(svgIcon("warn"));
      pill.appendChild(el("span", "", "Degraded"));
    } else {
      pill.className = "pill pill-err";
      pill.appendChild(svgIcon("error"));
      pill.appendChild(el("span", "", stState));
    }

    $("claim-btn").disabled = isAccountWatchBlocked();
    $("sync-btn").disabled = state.setupRequired || state.dashboardLoading;

    const hm = $("side-host-meta");
    hm.replaceChildren();
    $("vitals-host-label").textContent = String(hostName);

    const metaRows = [["Host", String(hostName)], ["Uptime", uptimeText]];
    if (storeLabel) metaRows.push(["Store", storeLabel]);
    if (hbText) metaRows.push(["Heartbeat", hbText]);

    metaRows.forEach(([k, v]) => {
      const row = el("div", "host-row");
      row.appendChild(el("span", "", k));
      row.appendChild(el("span", "host-val", v));
      hm.appendChild(row);
    });
    $("mobile-host-meta").textContent = `${hostName}, up ${uptimeText}`;

    $("nav-count-channels").textContent = String(chCount);
    $("nav-count-drops").textContent = String(dropsCount);
    $("nav-count-activity").textContent = String(evCount);
  }

  function renderAccounts() {
    const accounts = getManagedAccounts();
    const section = $("accounts-section");
    const list = $("accounts-list");
    const showStrip = !state.setupRequired && (accounts.length > 1 || isMultiAccount());
    const accountRows = showStrip ? accounts.map((acc) => {
      const meta = getAccountStateMeta(acc.state || (acc.paused ? "paused" : "unknown"));
      const bits = [];
      if (typeof acc.session_points === "number") {
        bits.push(`${numFmt.format(acc.session_points)} pts`);
      }
      if (typeof acc.live_channels === "number" && typeof acc.total_channels === "number") {
        bits.push(`${acc.live_channels}/${acc.total_channels} live`);
      } else if (typeof acc.channels_count === "number") {
        bits.push(plural(acc.channels_count, "channel", "channels"));
      }
      if (typeof acc.watch_slots_active === "number") {
        bits.push(`${acc.watch_slots_active}/2 slots`);
      }
      if (acc.restarts > 0) bits.push(plural(acc.restarts, "restart", "restarts"));
      if (acc.last_exit_class) bits.push(acc.last_exit_class);
      if (acc.heartbeat_at_unix) bits.push(fmtAge(acc.heartbeat_at_unix));
      return {
        id: acc.id || "account",
        username: acc.username || acc.id || "account",
        state: String(acc.state || "unknown"),
        metaInfo: meta,
        selected: Boolean(state.selectedAccount && acc.id === state.selectedAccount),
        bits
      };
    }) : [];
    const sig = JSON.stringify([showStrip, state.maxAccounts, accountRows.map((r) => [r.id, r.username, r.state, r.selected, r.bits])]);
    if (state.sig.accounts === sig) return;
    state.sig.accounts = sig;

    list.replaceChildren();
    if (!showStrip || accountRows.length === 0) {
      section.hidden = true;
      return;
    }
    section.hidden = false;
    $("accounts-count").textContent = `${accountRows.length} of ${state.maxAccounts} configured`;
    $("overview-add-account-btn").disabled = accountRows.length >= state.maxAccounts;
    for (const acc of accountRows) {
      const chip = el("button", `account-chip${acc.selected ? " is-selected" : ""}`);
      chip.type = "button";
      chip.setAttribute("aria-pressed", String(acc.selected));
      const top = el("div", "slot-top");
      const idWrap = el("div", "acct-chip-id");
      const initial = String(acc.username || acc.id || "?").replace(/^@/, "").charAt(0).toUpperCase() || "?";
      const av = el("span", `acct-avatar${acc.selected ? " is-selected" : ""}`, initial);
      av.setAttribute("aria-hidden", "true");
      idWrap.appendChild(av);
      idWrap.appendChild(el("span", "account-id", `@${acc.username}`));
      top.appendChild(idWrap);
      top.appendChild(renderAccountStateIndicator(acc.metaInfo));
      chip.appendChild(top);
      const foot = el("div", "acct-chip-meta");
      const metaRow = el("div", "acct-meta-items");
      acc.bits.forEach((b) => metaRow.appendChild(el("span", "acct-meta-item", b)));
      foot.appendChild(metaRow);
      if (acc.selected) foot.appendChild(el("span", "acct-selected-label", "Selected"));
      chip.appendChild(foot);
      chip.addEventListener("click", () => selectAccount(acc.id));
      list.appendChild(chip);
    }
  }

  function renderWatchSlots() {
    const grid = $("slots-grid");
    const slotsLocked = isAccountWatchBlocked();
    $("swap-slots-btn").disabled = slotsLocked;
    $("auto-slots-btn").disabled = slotsLocked;

    if (state.dashboardLoading) {
      if (state.sig.slots === "loading") return;
      state.sig.slots = "loading";
      grid.replaceChildren();
      $("slots-summary").textContent = "Syncing";
      for (let i = 0; i < 2; i++) {
        const card = el("div", "slot-card");
        card.setAttribute("aria-busy", "true");
        const top = el("div", "slot-top");
        const s1 = el("div", "skel skel-line"); s1.style.width = "132px";
        const s2 = el("div", "skel skel-line"); s2.style.width = "68px";
        top.appendChild(s1); top.appendChild(s2);
        const w = el("div", "slot-well");
        const l1 = el("div", "skel skel-line"); l1.style.width = "62%";
        const l2 = el("div", "skel skel-line"); l2.style.width = "100%"; l2.style.height = "6px";
        w.appendChild(l1); w.appendChild(l2);
        const c = el("div", "skel skel-lg"); c.style.width = "100%"; c.style.height = "29px";
        card.appendChild(top); card.appendChild(w); card.appendChild(c);
        grid.appendChild(card);
      }
      return;
    }

    const slots = resolveWatchSlots();
    const pins = getSlotPins();
    const channels = getChannels();
    const activeCount = slots.filter((s) => s.active).length;
    const cfg = state.config || {};
    const prioTag = (Array.isArray(cfg.watch_priority) && cfg.watch_priority[0]) ? cfg.watch_priority[0] : "PRIORITY";
    const singleStreamDrops = Boolean(cfg.watch_one_stream_when_drops_active);

    const sig = JSON.stringify([
      slotsLocked,
      prioTag,
      singleStreamDrops,
      pins,
      channels.map((c) => [c.login, c.live, c.dropActive]),
      slots.map((sl) => [
        sl.login,
        sl.pinnedChannel,
        sl.pinnedActive,
        sl.pinOffline,
        sl.active,
        sl.stalled,
        sl.progress,
        sl.game,
        sl.rateHr,
        sl.dropActive,
        sl.dropPct,
        sl.reason,
        sl.age > 0 ? fmtAge(sl.age) : "",
        sl.failures
      ])
    ]);
    if (state.sig.slots === sig) return;
    state.sig.slots = sig;

    grid.replaceChildren();
    $("slots-summary").textContent = `${activeCount}/2 active (${pins.some(Boolean) ? "manual pin" : "auto priority"})`;

    for (let i = 0; i < 2; i++) {
      const sl = slots[i];
      const isIdle = !sl.active && !sl.pinnedChannel;
      const isLiveActive = Boolean(sl.active && !sl.stalled);
      const card = el("div", `slot-card${isIdle ? " is-idle" : ""}${isLiveActive ? " is-active" : ""}${sl.stalled ? " is-stalled" : ""}`);
      attachSpringTilt(card);

      const top = el("div", "slot-top");
      const idGroup = el("div", "slot-id-group");
      idGroup.appendChild(el("span", "slot-code", `Slot ${i + 1}`));
      if (!isIdle) {
        const slotTitle = sl.login || sl.pinnedChannel;
        const nm = el("span", "slot-name", slotTitle);
        nm.title = slotTitle;
        idGroup.appendChild(nm);
      }
      top.appendChild(idGroup);

      if (isIdle) {
        top.appendChild(statusInline("status-dot is-muted", "Idle", "is-muted"));
      } else if (!sl.active && sl.pinnedChannel) {
        top.appendChild(statusPill("pill-warn", "pin", "Pin Offline", false));
      } else if (sl.stalled) {
        top.appendChild(statusPill("pill-warn", "warn", "Stalled", false));
      } else if (sl.active && sl.pinnedActive) {
        top.appendChild(statusPill("pill-live", "pin", "Pinned", false));
      } else if (sl.active && sl.pinnedChannel && !sl.pinnedActive) {
        top.appendChild(statusPill("pill-live", null, "Auto Fallback", true));
      } else if (sl.progress === "awaiting_first_credit") {
        top.appendChild(statusPill("pill-live-soft", null, "Awaiting", true));
      } else if (sl.progress === "earning") {
        top.appendChild(statusPill("pill-live", null, "Earning", true));
      } else {
        top.appendChild(statusPill("pill-live-soft", null, sl.progress.replace(/_/g, " "), true));
      }
      card.appendChild(top);

      if (isIdle) {
        const fallbackText = i === 1 && singleStreamDrops && slots[0] && slots[0].dropActive
          ? "Paused for single-stream Drops mode"
          : "Waiting for live channel";
        card.appendChild(el("div", "slot-idle-msg", fallbackText));
      } else {
        const well = el("div", `slot-well${sl.stalled ? " is-hatch" : ""}`);
        const r1 = el("div", "slot-row");
        if (sl.active) {
          r1.appendChild(el("span", "slot-game", sl.game || sl.reason || "Watching"));
          const right = el("div", "slot-rate-group");
          if (!sl.stalled) {
            const wave = svgEl("svg", { viewBox: "0 0 48 14", class: "pulse-svg", "aria-hidden": "true" });
            const pathD = "M1 8 H12 L16 2.5 L20 12 L24 8 H35 L38 4 L41 11 L44 8 H47";
            wave.appendChild(svgEl("path", { class: "pulse-base", d: pathD }));
            wave.appendChild(svgEl("path", { class: "pulse-lead", d: pathD }));
            right.appendChild(wave);
          }
          if (typeof sl.rateHr === "number" && sl.rateHr > 0) {
            right.appendChild(el("span", "slot-rate", `+${numFmt.format(sl.rateHr)}/hr`));
          }
          r1.appendChild(right);
        } else {
          r1.appendChild(el("span", "slot-game", `Pinned channel ${sl.pinnedChannel} is offline`));
        }
        well.appendChild(r1);

        const r2 = el("div", "slot-row");
        if (sl.active && sl.dropActive && typeof sl.dropPct === "number") {
          const pct = Math.max(0, Math.min(100, sl.dropPct));
          const mw = el("div", "meter-wrap meter-flex");
          const tk = el("div", "meter-track");
          const fl = el("div", `meter-fill${sl.stalled ? " is-warn" : pct >= 100 ? " is-live" : ""}`);
          fl.style.transform = `scaleX(${pct / 100})`;
          tk.appendChild(fl);
          mw.appendChild(tk);
          mw.appendChild(el("span", "meta-text", `Drop ${pct}%`));
          r2.appendChild(mw);
          well.appendChild(r2);
          if (sl.pinnedChannel && !sl.pinnedActive) {
            const r3 = el("div", "slot-row");
            r3.appendChild(el("span", "meta-text", `Pinned ${sl.pinnedChannel} offline, ${sl.reason || "auto"}`));
            well.appendChild(r3);
          }
        } else {
          const subBits = [];
          if (sl.active) {
            if (sl.pinnedActive) {
              subBits.push("Manual pin");
            } else if (sl.pinnedChannel && !sl.pinnedActive) {
              subBits.push(`Pinned ${sl.pinnedChannel} offline`);
              subBits.push(sl.reason || "auto");
            } else {
              subBits.push(sl.reason || "auto");
            }
            if (sl.age > 0) subBits.push(`watch ${fmtAge(sl.age)}`);
            if (sl.failures > 0) subBits.push(`${sl.failures} failures`);
          } else {
            subBits.push("Waiting for live stream");
          }
          r2.appendChild(el("span", "meta-text", subBits.join(", ")));
          well.appendChild(r2);
        }
        card.appendChild(well);
      }

      const ctrls = el("div", "slot-controls");
      const lbl = el("label", "sr-only", `Assign channel to Watch Slot ${i + 1}`);
      lbl.htmlFor = `slot-select-${i}`;
      const slotItems = [
        {
          value: "",
          label: "Auto",
          meta: prioTag,
          triggerText: `Auto (${prioTag})`,
          dividerAfter: channels.length > 0
        },
        ...channels.map((optCh) => ({
          value: optCh.login,
          label: optCh.login,
          live: optCh.live,
          drops: optCh.dropActive,
          meta: optCh.live ? "" : "Offline",
          triggerText: `${optCh.login} (${optCh.live ? "Live" : "Offline"}${optCh.dropActive ? ", Drops" : ""})`
        }))
      ];
      if (pins[i] && !channels.some((c) => c.login === pins[i])) {
        slotItems.push({ value: pins[i], label: pins[i], meta: "Pinned" });
      }
      const sel = createSelect({
        id: `slot-select-${i}`,
        variant: "slot",
        ariaLabel: `Assign channel to Watch Slot ${i + 1}`,
        items: slotItems,
        value: pins[i] || "",
        minWidth: 230,
        disabled: slotsLocked,
        onChange: async (nextVal) => {
          const val = nextVal || null;
          const nextPins = [...pins];
          if (val && nextPins[1 - i] === val) nextPins[1 - i] = null;
          nextPins[i] = val;
          await updateSlots({ slots: nextPins }, val ? `Slot ${i + 1} pinned to ${val}` : `Slot ${i + 1} returned to Auto`);
        }
      });
      ctrls.appendChild(lbl);
      ctrls.appendChild(sel);
      if (pins[i]) {
        const clr = el("button", "key3d key3d-sm", "Unpin");
        clr.type = "button";
        clr.disabled = slotsLocked;
        clr.addEventListener("click", async () => {
          const nextPins = [...pins];
          nextPins[i] = null;
          await updateSlots({ slots: nextPins }, `Slot ${i + 1} returned to Auto`);
        });
        ctrls.appendChild(clr);
      }
      card.appendChild(ctrls);
      grid.appendChild(card);
    }
  }

  function renderMetrics() {
    const strip = $("kpi-strip");
    if (state.dashboardLoading) {
      if (state.sig.metrics === "loading") return;
      state.sig.metrics = "loading";
      strip.replaceChildren();
      for (let i = 0; i < 4; i++) {
        const c = el("div", "kpi-cell");
        const l1 = el("div", "skel skel-line"); l1.style.width = "58%";
        const l2 = el("div", "skel skel-lg skel-kpi-mid"); l2.style.width = "72%";
        const l3 = el("div", "skel skel-line"); l3.style.width = "80%";
        c.appendChild(l1); c.appendChild(l2); c.appendChild(l3);
        strip.appendChild(c);
      }
      return;
    }

    const st = getStatus();
    const counters = st.counters || {};
    const earn = st.earnings || {};
    const drops = getDrops();
    const claimedDrops = drops.filter((d) => d.claimed).length;
    const benched = Array.isArray(st.drops_benched) ? st.drops_benched.length : 0;

    const es = st.eventsub;
    const esA = es ? (es.active_subscriptions || 0) : 0;
    const esT = es ? (es.planned_subscriptions || 0) : 0;
    const ps = st.pubsub;
    let psA = 0;
    let psT = 0;
    if (ps && Array.isArray(ps.capabilities)) {
      for (const cap of ps.capabilities) {
        psA += cap.acknowledged_topics || 0;
        psT += cap.configured_topics || 0;
      }
    }

    let ptsTitle = "Session Points";
    let ptsVal = typeof earn.session_points === "number" ? numFmt.format(earn.session_points) : "n/a";
    let ptsSub = typeof earn.today_points === "number" ? `Today: ${numFmt.format(earn.today_points)}` : "Today: n/a";
    if (state.earnings && typeof state.earnings.total_points === "number") {
      ptsTitle = `Points (${state.range})`;
      const tot = state.earnings.total_points;
      ptsVal = tot >= 100000 ? compactFmt.format(tot) : numFmt.format(tot);
      const avg = typeof state.earnings.points_per_hour === "number"
        ? `${numFmt.format(Math.round(state.earnings.points_per_hour))} pts/hr avg`
        : ptsSub;
      ptsSub = avg;
    } else if (typeof earn.session_points === "number" && earn.session_points >= 100000) {
      ptsVal = compactFmt.format(earn.session_points);
    }

    const claimsVal = numFmt.format(counters.claims ?? 0);
    const claimsSub = `Bets: ${numFmt.format(counters.bets ?? 0)} / Refreshes: ${numFmt.format(counters.successful_refreshes ?? 0)}`;
    const dropsSub = benched > 0 ? `${claimedDrops} claimed / ${benched} benched` : `${claimedDrops} claimed`;

    const items = [
      [ptsTitle, ptsVal, ptsSub, "points", "points"],
      ["Bonus Claims", claimsVal, claimsSub, "claims", "claims"],
      ["Active Drops", numFmt.format(drops.length), dropsSub, "drops", "gift"],
      ["Transports", `${esA + psA}/${esT + psT}`, `ES ${esA}/${esT} / PS ${psA}/${psT}`, esA + psA > 0 && esA + psA === esT + psT ? "live" : "neutral", "signal"]
    ];
    const sig = JSON.stringify(items);
    if (state.sig.metrics === sig) return;
    state.sig.metrics = sig;

    strip.replaceChildren();
    for (const [k, v, sub, tone, icon] of items) {
      const cell = el("div", `kpi-cell is-tone-${tone}`);
      const head = el("div", "kpi-head");
      head.appendChild(el("span", "kpi-k", k));
      const badge = el("span", `kpi-badge is-tone-${tone}`);
      badge.setAttribute("aria-hidden", "true");
      badge.appendChild(svgIcon(icon));
      head.appendChild(badge);
      cell.appendChild(head);
      cell.appendChild(el("span", "kpi-v", v));
      const foot = el("div", "kpi-foot");
      foot.appendChild(el("span", "kpi-s", sub));
      cell.appendChild(foot);
      strip.appendChild(cell);
    }
  }

  const RANGE_BUCKET_SECS = {
    "1h": 600,
    "24h": 7200,
    "7d": 86400,
    "30d": 172800
  };
  const WEEKDAYS_SHORT = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  const pad2 = (n) => String(n).padStart(2, "0");

  function extractBucketTs(b) {
    if (!b || typeof b !== "object") return NaN;
    const raw = b.ts_unix ?? b.ts ?? b.timestamp_unix;
    return typeof raw === "number" && Number.isFinite(raw) && raw > 0 ? raw : NaN;
  }

  function inferBucketSecs(raw, list, range) {
    if (typeof raw.bucket_seconds === "number" && Number.isFinite(raw.bucket_seconds) && raw.bucket_seconds > 0) {
      return raw.bucket_seconds;
    }
    if (list.length >= 2) {
      const t0 = extractBucketTs(list[0]);
      const t1 = extractBucketTs(list[1]);
      if (Number.isFinite(t0) && Number.isFinite(t1) && t1 > t0) {
        return t1 - t0;
      }
    }
    return RANGE_BUCKET_SECS[range] || 0;
  }

  function formatBucketLabel(tsUnix, range, bucketSecs, fallbackLabel) {
    if (!Number.isFinite(tsUnix)) {
      return fallbackLabel ? String(fallbackLabel) : "";
    }
    if (range === "7d") {
      const mid = tsUnix + Math.floor((bucketSecs > 0 ? bucketSecs : 86400) / 2);
      return WEEKDAYS_SHORT[new Date(mid * 1000).getDay()];
    }
    if (range === "30d") {
      const d = new Date((tsUnix + 43200) * 1000);
      return `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
    }
    const d = new Date(tsUnix * 1000);
    return `${pad2(d.getHours())}:${pad2(d.getMinutes())}`;
  }

  function fmtBucketSpan(secs, isElapsed) {
    if (typeof secs !== "number" || !Number.isFinite(secs) || secs < 0) return "";
    if (secs < 60) {
      return isElapsed ? "<1m" : `${Math.round(secs)}s`;
    }
    const totalMins = Math.floor(secs / 60);
    const h = Math.floor(totalMins / 60);
    const m = totalMins % 60;
    if (h === 0) return `${m}m`;
    if (m === 0) return `${h}h`;
    return `${h}h ${m}m`;
  }

  function fmtBucketProgress(elapsedSecs, bucketSecs) {
    if (
      typeof bucketSecs !== "number" || !Number.isFinite(bucketSecs) || bucketSecs <= 0 ||
      typeof elapsedSecs !== "number" || !Number.isFinite(elapsedSecs) || elapsedSecs < 0
    ) {
      return "";
    }
    return `${fmtBucketSpan(elapsedSecs, true)}/${fmtBucketSpan(bucketSecs, false)}`;
  }

  function normalizeBuckets(raw) {
    if (!raw || typeof raw !== "object") return [];
    const list = Array.isArray(raw.buckets) ? raw.buckets
      : Array.isArray(raw.series) ? raw.series
      : Array.isArray(raw.points) ? raw.points
      : [];
    const range = (typeof raw.range === "string" && raw.range) ? raw.range : state.range;
    const bucketSecs = inferBucketSecs(raw, list, range);
    const nowTs = typeof raw.to_unix === "number" && Number.isFinite(raw.to_unix) && raw.to_unix > 0
      ? raw.to_unix - 1
      : nowUnix();

    return list.map((b, i) => {
      const item = b && typeof b === "object" ? b : {};
      const watch = Number(item.watch || 0);
      const claim = Number(item.claim || 0);
      const streak = Number(item.streak || 0);
      const raid = Number(item.raid || 0);
      const other = Number(item.other || 0);
      const sum = watch + claim + streak + raid + other;
      const total = typeof item.total === "number" && Number.isFinite(item.total)
        ? Math.max(item.total, sum)
        : sum;
      const tsUnix = extractBucketTs(item);
      const validTs = Number.isFinite(tsUnix);
      const label = formatBucketLabel(tsUnix, range, bucketSecs, item.label);
      const inProgress = i === list.length - 1 && validTs && bucketSecs > 0 && nowTs >= tsUnix && nowTs < tsUnix + bucketSecs;
      const elapsedSecs = inProgress
        ? Math.max(0, Math.min(bucketSecs, nowTs - tsUnix))
        : bucketSecs;
      return {
        label,
        tsUnix: validTs ? tsUnix : null,
        watch,
        claim,
        streak,
        raid,
        other,
        total,
        inProgress,
        elapsedSecs,
        bucketSecs
      };
    });
  }

  function smoothPath(pts, minY, maxY) {
    if (pts.length === 0) return "";
    if (pts.length === 1) return `M ${pts[0].x.toFixed(1)} ${pts[0].y.toFixed(1)}`;
    const clampY = (y) => Math.max(minY, Math.min(maxY, y));
    let d = `M ${pts[0].x.toFixed(1)} ${pts[0].y.toFixed(1)}`;
    for (let i = 0; i < pts.length - 1; i++) {
      const p0 = pts[Math.max(0, i - 1)];
      const p1 = pts[i];
      const p2 = pts[i + 1];
      const p3 = pts[Math.min(pts.length - 1, i + 2)];
      if (Math.abs(p1.y - maxY) < 0.2 && Math.abs(p2.y - maxY) < 0.2) {
        d += ` L ${p2.x.toFixed(1)} ${p2.y.toFixed(1)}`;
        continue;
      }
      const cp1x = p1.x + (p2.x - p0.x) / 6;
      const cp1y = clampY(p1.y + (p2.y - p0.y) / 6);
      const cp2x = p2.x - (p3.x - p1.x) / 6;
      const cp2y = clampY(p2.y - (p3.y - p1.y) / 6);
      d += ` C ${cp1x.toFixed(1)} ${cp1y.toFixed(1)}, ${cp2x.toFixed(1)} ${cp2y.toFixed(1)}, ${p2.x.toFixed(1)} ${p2.y.toFixed(1)}`;
    }
    return d;
  }

  function niceCeiling(rawMax) {
    if (rawMax <= 100) return 120;
    const step = Math.pow(10, Math.floor(Math.log10(rawMax))) / 2;
    const top = Math.ceil((rawMax * 1.1) / step) * step;
    const tick = Math.ceil(top / 3 / (step / 5)) * (step / 5);
    return Math.max(120, Math.round(tick * 3));
  }

  function renderChartLegend(hasOther) {
    const lg = $("chart-legend");
    if (!lg) return;
    lg.replaceChildren();
    const items = state.chartStyle === "area"
      ? [
          { label: "Total", cls: "legend-sw-total" },
          { label: "Watch", cls: "legend-sw-watch-dash" },
          { label: "Streaks & Raids", cls: "legend-sw-streak" }
        ]
      : [
          { label: "Watch", cls: "legend-sw-watch" },
          { label: "Claims", cls: "legend-sw-claim" },
          { label: "Streaks", cls: "legend-sw-streak" },
          { label: "Raids", cls: "legend-sw-raid" }
        ];
    if (hasOther && state.chartStyle === "bars") {
      items.push({ label: "Other", cls: "legend-sw-other" });
    }
    items.forEach((it) => {
      const sp = el("span", "legend-item");
      sp.appendChild(el("span", `legend-sw ${it.cls}`));
      sp.appendChild(document.createTextNode(it.label));
      lg.appendChild(sp);
    });
  }

  function renderChartFlat(animateReveal) {
    const well = $("chart-well");
    const rectW = well.getBoundingClientRect().width || 620;
    const W = Math.max(280, Math.min(880, Math.round(rectW) - 16));
    const chartSig = state.earningsLoading
      ? `loading|${state.range}|${state.chartStyle}`
      : JSON.stringify([state.range, state.chartStyle, W, state.earnings]);
    if (!animateReveal && state.sig.chart === chartSig && well.childElementCount > 0) {
      return;
    }
    state.sig.chart = chartSig;
    well.replaceChildren();

    const metaStack = document.querySelector(".chart-meta-stack");
    const readoutEl = $("chart-readout");
    if (state.earningsLoading) {
      if (metaStack) metaStack.hidden = false;
      if (readoutEl) readoutEl.hidden = false;
      renderChartLegend(false);
      $("chart-total").textContent = "Syncing";
      $("chart-peak").textContent = "";
      readoutEl.textContent = "";
      const row = el("div", "skel-row-bars");
      [44, 62, 78, 56, 70, 88, 60, 74, 82, 66].forEach((h) => {
        const b = el("div", "skel skel-bar");
        b.style.height = `${h}%`;
        row.appendChild(b);
      });
      well.appendChild(row);
      return;
    }

    const series = normalizeBuckets(state.earnings);
    const hasOther = series.some((p) => p.other > 0);
    const totals = series.map((p) => p.total);
    const grand = state.earnings && typeof state.earnings.total_points === "number"
      ? state.earnings.total_points
      : totals.reduce((a, b) => a + b, 0);
    const peak = totals.length > 0 ? Math.max(...totals) : 0;
    const isEmpty = series.length === 0 || (grand === 0 && peak === 0);

    $("chart-caption").textContent = `Earnings telemetry for ${state.range}: ${numFmt.format(grand)} total points.`;

    if (isEmpty) {
      if (metaStack) metaStack.hidden = true;
      $("chart-total").textContent = "";
      $("chart-peak").textContent = "";
      $("chart-legend").replaceChildren();
      if (readoutEl) {
        readoutEl.replaceChildren();
        readoutEl.hidden = true;
      }
      const emp = el("div", "chart-empty");
      emp.appendChild(el("span", "meta-text", state.earnings && state.earnings.unavailable ? "Earnings telemetry unavailable" : "No points recorded in this window"));
      well.appendChild(emp);
      return;
    }

    if (metaStack) metaStack.hidden = false;
    if (readoutEl) readoutEl.hidden = false;
    renderChartLegend(hasOther);
    $("chart-total").textContent = `${numFmt.format(grand)} pts (${state.range})`;
    $("chart-peak").textContent = `Peak ${numFmt.format(peak)} pts`;

    const readoutHead = el("span", "chart-readout-head", "");
    const readoutDetail = el("span", "chart-readout-detail", "");
    readoutEl.replaceChildren(readoutHead, readoutDetail);
    const setReadout = (idx) => {
      if (idx < 0 || idx >= series.length) {
        readoutHead.hidden = true;
        readoutHead.textContent = "";
        readoutDetail.textContent = "Hover or tab across points to inspect breakdown";
        return;
      }
      const p = series[idx];
      const prog = p.inProgress ? fmtBucketProgress(p.elapsedSecs, p.bucketSecs) : "";
      const headSuffix = p.inProgress ? (prog ? ` (in progress \u00b7 ${prog})` : " (in progress)") : "";
      readoutHead.hidden = false;
      readoutHead.textContent = `${p.label}${headSuffix}  ${numFmt.format(p.total)} pts`;
      const parts = [`Watch ${numFmt.format(p.watch)}`, `Claims ${numFmt.format(p.claim)}`];
      if (p.streak) parts.push(`Streaks ${numFmt.format(p.streak)}`);
      if (p.raid) parts.push(`Raids ${numFmt.format(p.raid)}`);
      if (p.other) parts.push(`Other ${numFmt.format(p.other)}`);
      readoutDetail.textContent = parts.join(", ");
    };
    setReadout(state.activeIdx);

    const maxVal = niceCeiling(peak);
    const H = 166;
    const padL = W < 400 ? 34 : 42;
    const padR = 14;
    const padT = 10;
    const padB = 22;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const baseY = padT + plotH;

    const svg = svgEl("svg", {
      viewBox: `0 0 ${W} ${H}`,
      class: "chart-svg",
      role: "img",
      "aria-label": $("chart-caption").textContent
    });

    const defs = svgEl("defs");
    const gTotal = svgEl("linearGradient", { id: "areaGradTotal", x1: 0, y1: 0, x2: 0, y2: 1 });
    gTotal.appendChild(svgEl("stop", { offset: "0%", "stop-color": "var(--ch-total)", "stop-opacity": "0.34" }));
    gTotal.appendChild(svgEl("stop", { offset: "58%", "stop-color": "var(--ch-total)", "stop-opacity": "0.09" }));
    gTotal.appendChild(svgEl("stop", { offset: "100%", "stop-color": "var(--ch-total)", "stop-opacity": "0" }));
    defs.appendChild(gTotal);

    const gStreak = svgEl("linearGradient", { id: "areaGradStreak", x1: 0, y1: 0, x2: 0, y2: 1 });
    gStreak.appendChild(svgEl("stop", { offset: "0%", "stop-color": "var(--ch-streak)", "stop-opacity": "0.30" }));
    gStreak.appendChild(svgEl("stop", { offset: "100%", "stop-color": "var(--ch-streak)", "stop-opacity": "0" }));
    defs.appendChild(gStreak);
    svg.appendChild(defs);

    for (let g = 0; g <= 3; g++) {
      const r = g / 3;
      const y = padT + plotH * (1 - r);
      svg.appendChild(svgEl("line", {
        x1: padL, x2: W - padR, y1: y.toFixed(1), y2: y.toFixed(1), class: "chart-grid"
      }));
      const t = svgEl("text", {
        x: padL - 7, y: (y + 3).toFixed(1), "text-anchor": "end", class: "chart-axis"
      });
      const v = Math.round(maxVal * r);
      t.textContent = v >= 1000 ? compactFmt.format(v) : String(v);
      svg.appendChild(t);
    }

    const crosshair = svgEl("line", {
      x1: 0, x2: 0, y1: padT, y2: baseY, class: "chart-crosshair"
    });

    const shouldShowLabel = (i, len, stride) => {
      if (stride <= 1) return true;
      if (i === 0 || i === len - 1) return true;
      if (i % stride !== 0) return false;
      return (len - 1 - i) >= stride;
    };

    const colAriaLabel = (pt) =>
      `${pt.label}${pt.inProgress ? " (in progress)" : ""}: ${numFmt.format(pt.total)} points`;

    const dataLayer = svgEl("g");

    if (state.chartStyle === "area") {
      const xAt = (i) => series.length <= 1 ? padL + plotW / 2 : padL + (i / (series.length - 1)) * plotW;
      const yAt = (val) => baseY - (Math.max(0, val) / maxVal) * plotH;

      const totalPts = series.map((p, i) => ({ x: xAt(i), y: yAt(p.total) }));
      const watchPts = series.map((p, i) => ({ x: xAt(i), y: yAt(p.watch) }));
      const bonusPts = series.map((p, i) => ({ x: xAt(i), y: yAt(p.streak + p.raid) }));

      const hasPartialTail = series.length > 0 && series[series.length - 1].inProgress;
      const completedCount = hasPartialTail ? series.length - 1 : series.length;

      if (completedCount >= 2) {
        const compSeries = series.slice(0, completedCount);
        const compTotal = totalPts.slice(0, completedCount);
        const compWatch = watchPts.slice(0, completedCount);
        const compBonus = bonusPts.slice(0, completedCount);

        const lineD = smoothPath(compTotal, padT, baseY);
        const areaD = `${lineD} L ${compTotal[compTotal.length - 1].x.toFixed(1)} ${baseY.toFixed(1)} L ${compTotal[0].x.toFixed(1)} ${baseY.toFixed(1)} Z`;

        dataLayer.appendChild(svgEl("path", { d: areaD, fill: "url(#areaGradTotal)" }));
        dataLayer.appendChild(svgEl("path", {
          d: smoothPath(compWatch, padT, baseY),
          fill: "none",
          stroke: "var(--ch-claim)",
          "stroke-width": "1.2",
          "stroke-dasharray": "3 3",
          opacity: "0.8"
        }));

        if (compSeries.some((p) => p.streak + p.raid > 0)) {
          const bLine = smoothPath(compBonus, padT, baseY);
          dataLayer.appendChild(svgEl("path", {
            d: `${bLine} L ${compBonus[compBonus.length - 1].x.toFixed(1)} ${baseY.toFixed(1)} L ${compBonus[0].x.toFixed(1)} ${baseY.toFixed(1)} Z`,
            fill: "url(#areaGradStreak)"
          }));
          dataLayer.appendChild(svgEl("path", {
            d: bLine, fill: "none", stroke: "var(--ch-streak)", "stroke-width": "1.35"
          }));
        }

        dataLayer.appendChild(svgEl("path", {
          d: lineD, fill: "none", stroke: "var(--ch-total)", "stroke-width": "7", "stroke-linecap": "round", opacity: "0.14"
        }));
        dataLayer.appendChild(svgEl("path", {
          d: lineD, fill: "none", stroke: "var(--ch-total)", "stroke-width": "2.2", "stroke-linecap": "round"
        }));
      } else if (completedCount === 1) {
        dataLayer.appendChild(svgEl("circle", {
          cx: totalPts[0].x.toFixed(1),
          cy: totalPts[0].y.toFixed(1),
          r: "3",
          fill: "var(--ch-total)"
        }));
      }

      if (hasPartialTail) {
        const tailPt = totalPts[series.length - 1];
        if (completedCount >= 1) {
          const anchorPt = totalPts[completedCount - 1];
          dataLayer.appendChild(svgEl("path", {
            d: `M ${anchorPt.x.toFixed(1)} ${anchorPt.y.toFixed(1)} L ${tailPt.x.toFixed(1)} ${tailPt.y.toFixed(1)}`,
            fill: "none",
            stroke: "var(--ch-total)",
            "stroke-width": "1.6",
            "stroke-dasharray": "4 4",
            opacity: "0.55",
            "stroke-linecap": "round"
          }));
        }
        dataLayer.appendChild(svgEl("circle", {
          cx: tailPt.x.toFixed(1),
          cy: tailPt.y.toFixed(1),
          r: "3.2",
          fill: "var(--well)",
          stroke: "var(--ch-total)",
          "stroke-width": "1.6",
          opacity: "0.85",
          class: "chart-live-dot"
        }));
      }

      svg.appendChild(dataLayer);
      svg.appendChild(crosshair);

      const dotOuter = svgEl("circle", {
        cx: 0, cy: 0, r: "4.5", fill: "var(--bg)", stroke: "var(--ch-total)", "stroke-width": "2", class: "chart-focus-dot"
      });
      svg.appendChild(dotOuter);

      const stepW = plotW / Math.max(1, series.length);
      const stride = W < 420 && series.length > 8 ? 3 : series.length > 8 ? 2 : 1;

      let hoverRaf = 0;
      let pendingHoverIdx = -1;
      const applyHover = (idx) => {
        state.activeIdx = idx;
        if (idx >= 0 && idx < totalPts.length) {
          const pt = totalPts[idx];
          crosshair.style.transform = `translate3d(${pt.x.toFixed(1)}px, 0, 0)`;
          crosshair.classList.add("is-on");
          dotOuter.style.transform = `translate3d(${pt.x.toFixed(1)}px, ${pt.y.toFixed(1)}px, 0)`;
          dotOuter.classList.add("is-on");
        } else {
          crosshair.classList.remove("is-on");
          dotOuter.classList.remove("is-on");
        }
        setReadout(idx);
      };
      const updateHover = (idx) => {
        pendingHoverIdx = idx;
        if (!hoverRaf) {
          hoverRaf = window.requestAnimationFrame(() => {
            hoverRaf = 0;
            applyHover(pendingHoverIdx);
          });
        }
      };

      series.forEach((pt, i) => {
        const cx = totalPts[i].x;
        const col = svgEl("g", {
          class: "chart-pt-col",
          tabindex: "0",
          role: "button",
          "aria-label": colAriaLabel(pt)
        });
        const hitLeft = Math.max(padL, cx - stepW / 2);
        const hitRight = Math.min(W - padR, cx + stepW / 2);
        col.appendChild(svgEl("rect", {
          class: "chart-bar-hit",
          x: hitLeft.toFixed(1),
          y: padT,
          width: Math.max(1, hitRight - hitLeft).toFixed(1),
          height: plotH,
          fill: "transparent"
        }));
        if (shouldShowLabel(i, series.length, stride)) {
          const xl = svgEl("text", {
            x: cx.toFixed(1),
            y: H - 4,
            "text-anchor": series.length === 1 ? "middle" : i === 0 ? "start" : i === series.length - 1 ? "end" : "middle",
            class: "chart-axis"
          });
          xl.textContent = pt.label;
          col.appendChild(xl);
        }
        col.addEventListener("pointerenter", () => updateHover(i));
        col.addEventListener("focus", () => updateHover(i));
        col.addEventListener("click", () => updateHover(i));
        svg.appendChild(col);
      });

      svg.addEventListener("pointerleave", () => updateHover(-1));
      if (state.activeIdx >= 0 && state.activeIdx < totalPts.length) applyHover(state.activeIdx);
    } else {
      const step = plotW / series.length;
      const barW = Math.min(30, Math.max(10, step * 0.56));
      const stride = W < 420 && series.length > 8 ? 3 : series.length > 8 ? 2 : 1;

      svg.appendChild(crosshair);
      svg.appendChild(dataLayer);

      let barHoverRaf = 0;
      let pendingBarIdx = -1;
      let pendingBarCx = 0;
      const applyBarHover = (idx, cxVal) => {
        state.activeIdx = idx;
        if (idx >= 0 && idx < series.length) {
          crosshair.style.transform = `translate3d(${cxVal.toFixed(1)}px, 0, 0)`;
          crosshair.classList.add("is-on");
        } else {
          crosshair.classList.remove("is-on");
        }
        setReadout(idx);
      };
      const scheduleBarHover = (idx, cxVal) => {
        pendingBarIdx = idx;
        pendingBarCx = cxVal;
        if (!barHoverRaf) {
          barHoverRaf = window.requestAnimationFrame(() => {
            barHoverRaf = 0;
            applyBarHover(pendingBarIdx, pendingBarCx);
          });
        }
      };

      series.forEach((pt, i) => {
        const gx = padL + i * step;
        const bx = gx + (step - barW) / 2;
        const cx = bx + barW / 2;
        const col = svgEl("g", {
          class: "chart-pt-col",
          tabindex: "0",
          role: "button",
          "aria-label": colAriaLabel(pt)
        });
        col.appendChild(svgEl("rect", {
          class: "chart-bar-hit",
          x: gx.toFixed(1),
          y: padT,
          width: step.toFixed(1),
          height: plotH,
          fill: "transparent"
        }));

        const segs = [
          { val: pt.watch, fill: "var(--ch-watch)" },
          { val: pt.claim, fill: "var(--ch-claim)" },
          { val: pt.streak, fill: "var(--ch-streak)" },
          { val: pt.raid, fill: "var(--ch-raid)" },
          { val: pt.other, fill: "var(--ch-other)" }
        ].filter((s) => s.val > 0);

        let yCursor = baseY;
        segs.forEach((seg, idx) => {
          const h = Math.max(2, (seg.val / maxVal) * plotH);
          const gap = idx > 0 ? 1 : 0;
          const drawH = Math.max(1.5, h - gap);
          const yTop = yCursor - h;
          const segAttrs = {
            x: bx.toFixed(1),
            y: yTop.toFixed(1),
            width: barW.toFixed(1),
            height: drawH.toFixed(1),
            rx: idx === segs.length - 1 ? "4" : "1",
            fill: seg.fill
          };
          if (pt.inProgress) segAttrs.opacity = "0.65";
          col.appendChild(svgEl("rect", segAttrs));
          yCursor = yTop;
        });

        if (pt.inProgress) {
          const outlineH = segs.length > 0 ? Math.max(6, baseY - yCursor) : 6;
          col.appendChild(svgEl("rect", {
            x: bx.toFixed(1),
            y: (baseY - outlineH).toFixed(1),
            width: barW.toFixed(1),
            height: outlineH.toFixed(1),
            rx: "2",
            fill: "none",
            stroke: "var(--border-strong)",
            "stroke-width": "1.2",
            "stroke-dasharray": "3 2",
            class: "chart-bar-partial"
          }));
        }

        if (shouldShowLabel(i, series.length, stride)) {
          const xl = svgEl("text", {
            x: cx.toFixed(1),
            y: H - 4,
            "text-anchor": "middle",
            class: "chart-axis"
          });
          xl.textContent = pt.label;
          col.appendChild(xl);
        }

        const activate = () => scheduleBarHover(i, cx);
        col.addEventListener("pointerenter", activate);
        col.addEventListener("focus", activate);
        col.addEventListener("click", activate);
        dataLayer.appendChild(col);
      });

      svg.addEventListener("pointerleave", () => scheduleBarHover(-1, 0));
      if (state.activeIdx >= 0 && state.activeIdx < series.length) {
        const activeCx = padL + state.activeIdx * step + step / 2;
        crosshair.style.transform = `translate3d(${activeCx.toFixed(1)}px, 0, 0)`;
        crosshair.classList.add("is-on");
      }
    }

    well.appendChild(svg);

    if (animateReveal && !reducedMotion() && typeof dataLayer.animate === "function") {
      dataLayer.animate(
        [{ clipPath: "inset(0 100% 0 0)", opacity: 0.6 }, { clipPath: "inset(0 0% 0 0)", opacity: 1 }],
        { duration: 220, easing: "cubic-bezier(0.23, 1, 0.32, 1)", fill: "none" }
      );
    }
  }

  function renderVitals() {
    const list = $("vitals-list");
    if (state.dashboardLoading) {
      if (state.sig.vitals === "loading") return;
      state.sig.vitals = "loading";
      list.replaceChildren();
      for (let i = 0; i < 5; i++) {
        const r = el("div", "vital-row");
        const h = el("div", "vital-head");
        const s1 = el("div", "skel skel-line"); s1.style.width = "38%";
        const s2 = el("div", "skel skel-line"); s2.style.width = "42%";
        h.appendChild(s1); h.appendChild(s2);
        r.appendChild(h);
        list.appendChild(r);
      }
      return;
    }

    const st = getStatus();
    const host = getHost();
    const counters = st.counters || {};
    const items = [];

    const rss = host.memory_rss_bytes ?? host.rss_bytes ?? null;
    if (typeof rss === "number" && Number.isFinite(rss)) {
      const rssMib = rss / (1024 * 1024);
      const limit = host.memory_limit_bytes;
      if (typeof limit === "number" && limit > 0) {
        const limitMib = limit / (1024 * 1024);
        const pct = Math.min(100, (rss / limit) * 100);
        items.push({
          k: "Memory RSS",
          v: `${rssMib.toFixed(1)} / ${limitMib.toFixed(0)} MiB`,
          pct,
          state: pct >= 85 ? "warn" : "ok"
        });
      } else {
        items.push({ k: "Memory RSS", v: `${rssMib.toFixed(1)} MiB`, pct: null, state: "ok" });
      }
    }

    if (host.session_store || typeof host.session_store_encrypted === "boolean") {
      const val = host.session_store
        ? String(host.session_store)
        : (host.session_store_encrypted ? "AES-256-GCM" : "Plaintext");
      const warn = val.toLowerCase().includes("plain");
      items.push({ k: "Session Store", v: val, pct: null, state: warn ? "warn" : "ok" });
    }

    if (st.integrity_helper) {
      const ih = st.integrity_helper;
      const refusals = ih.refusals || 0;
      const renewals = ih.renewals || 0;
      const failing = (ih.consecutive_failures || 0) > 0;
      let val = `${refusals} refusals`;
      if (ih.configured) val = `${refusals} refusals / ${renewals} renewals`;
      items.push({ k: "Integrity", v: val, pct: null, state: (refusals > 0 && !ih.configured) || failing ? "warn" : "ok" });
    } else {
      items.push({ k: "Integrity", v: "0 refusals", pct: null, state: "ok" });
    }

    const cached = counters.playback_cached_ticks || 0;
    const preflights = counters.playback_full_preflights || 0;
    const totalTicks = cached + preflights;
    if (totalTicks > 0) {
      const hitPct = Math.round((cached / totalTicks) * 100);
      items.push({
        k: "Playback Cache",
        v: `${hitPct}% cached (${cached}/${totalTicks})`,
        pct: hitPct,
        state: "ok"
      });
    } else {
      items.push({ k: "Playback Cache", v: "0 ticks", pct: null, state: "ok" });
    }

    const es = st.eventsub;
    const esA = es ? (es.active_subscriptions || 0) : 0;
    const esT = es ? (es.planned_subscriptions || 0) : 0;
    const ps = st.pubsub;
    let psA = 0;
    let psT = 0;
    if (ps && Array.isArray(ps.capabilities)) {
      for (const cap of ps.capabilities) {
        psA += cap.acknowledged_topics || 0;
        psT += cap.configured_topics || 0;
      }
    }
    const transportWarn = (esT > 0 && esA < esT) || (psT > 0 && psA < psT);
    items.push({
      k: "Transports",
      v: `ES ${esA}/${esT} / PS ${psA}/${psT}`,
      pct: null,
      state: transportWarn ? "warn" : "ok"
    });

    const uptimeSec = typeof host.uptime_seconds === "number"
      ? host.uptime_seconds
      : (typeof st.started_at_unix === "number" ? Math.max(0, nowUnix() - st.started_at_unix) : null);
    items.push({ k: "Uptime", v: fmtDuration(uptimeSec), pct: null, state: "ok" });

    const net = st.network || {};
    items.push({
      k: "Network",
      v: net.proxy_in_use ? `Proxy (${net.proxy_scheme || "enabled"})` : "Direct",
      pct: null,
      state: "ok"
    });

    const sig = JSON.stringify(items);
    if (state.sig.vitals === sig) return;
    state.sig.vitals = sig;

    list.replaceChildren();
    for (const item of items) {
      const r = el("div", "vital-row");
      const h = el("div", "vital-head");
      h.appendChild(el("span", "vital-k", item.k));
      h.appendChild(el("span", `vital-v${item.state === "warn" ? " is-warn" : ""}`, item.v));
      r.appendChild(h);
      if (typeof item.pct === "number") {
        const tk = el("div", "meter-track");
        const fl = el("div", `meter-fill${item.state === "warn" ? " is-warn" : ""}`);
        fl.style.transform = `scaleX(${Math.max(0.02, Math.min(1, item.pct / 100))})`;
        tk.appendChild(fl);
        r.appendChild(tk);
      }
      list.appendChild(r);
    }
  }

  function channelSlotBadge(c, slots) {
    const idx = slots.findIndex((s) => s.active && s.login === c.login);
    if (idx === 0 || idx === 1) {
      if (slots[idx].stalled || c.status === "stalled") return statusPill("pill-warn", "warn", `Slot ${idx + 1}`, false);
      return statusPill("pill-live", null, `Slot ${idx + 1}`, true);
    }
    if (c.live) return statusPill("pill-live-soft", null, "Live", true);
    return statusPill("pill-muted", null, "Offline", false, true);
  }

  function renderChannelRows(tbody, list, interactiveOverrides) {
    tbody.replaceChildren();
    if (state.dashboardLoading) {
      for (let i = 0; i < 4; i++) {
        const tr = document.createElement("tr");
        for (let j = 0; j < 6; j++) {
          const td = document.createElement("td");
          if (j === 2) td.className = "col-hide-xs";
          if (j === 5) td.className = "col-hide-xxs";
          const sk = el("div", "skel skel-line");
          sk.style.width = j === 0 ? "96px" : "60px";
          td.appendChild(sk);
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
      return;
    }

    if (list.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No channels configured"));
      emp.appendChild(el("span", "cfg-desc", "Paste any Twitch channel URL in Channels to begin monitoring."));
      td.appendChild(emp);
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    const slots = resolveWatchSlots();
    const pins = getSlotPins();
    const slotsLocked = isAccountWatchBlocked();
    const setupLocked = state.setupRequired;
    const cfg = state.config || {};
    const overridesMap = cfg.streamer_overrides || {};

    for (const c of list) {
      const isOpen = interactiveOverrides && state.expandedChannel === c.login;
      const tr = document.createElement("tr");
      tr.className = "is-clickable";
      tr.tabIndex = 0;
      if (interactiveOverrides) tr.setAttribute("aria-expanded", String(isOpen));
      const openFn = () => {
        if (interactiveOverrides) {
          state.expandedChannel = isOpen ? null : c.login;
          renderChannelsTab();
        } else {
          state.expandedChannel = c.login;
          setTab("channels");
        }
      };
      tr.addEventListener("click", openFn);
      tr.addEventListener("keydown", (e) => {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); openFn(); }
      });

      const tdName = document.createElement("td");
      const nameWrap = el("div", "cell-chan-wrap");
      const chAv = el("span", `chan-avatar${c.live ? " is-live" : ""}`, String(c.login || "?").charAt(0).toUpperCase());
      chAv.setAttribute("aria-hidden", "true");
      nameWrap.appendChild(chAv);
      const nameText = el("div", "cell-chan-text");
      const nm = el("div", "cell-name", c.login);
      nm.title = c.login;
      nameText.appendChild(nm);
      if (c.game) nameText.appendChild(el("div", "cell-sub-xs", c.game));
      nameWrap.appendChild(nameText);
      tdName.appendChild(nameWrap);
      tr.appendChild(tdName);

      const tdSt = document.createElement("td");
      tdSt.appendChild(channelSlotBadge(c, slots));
      tr.appendChild(tdSt);

      const tdGame = el("td", "cell-trunc col-hide-xs", c.game || "—");
      tdGame.title = c.game || "";
      tr.appendChild(tdGame);

      const tdDrop = document.createElement("td");
      if (c.dropActive && typeof c.dropPct === "number") {
        const pct = Math.max(0, Math.min(100, c.dropPct));
        const mw = el("div", "meter-wrap");
        const tk = el("div", "meter-track");
        const fl = el("div", `meter-fill${c.status === "stalled" ? " is-warn" : pct >= 100 ? " is-live" : ""}`);
        fl.style.transform = `scaleX(${pct / 100})`;
        tk.appendChild(fl);
        mw.appendChild(tk);
        mw.appendChild(el("span", "meta-text", `${pct}%`));
        tdDrop.appendChild(mw);
      } else {
        tdDrop.appendChild(el("span", "meta-text", "None"));
      }
      tr.appendChild(tdDrop);

      tr.appendChild(el("td", "num-col", numFmt.format(c.pts24h)));
      tr.appendChild(el("td", "num-col col-hide-xxs", c.balance >= 1000000 ? compactFmt.format(c.balance) : numFmt.format(c.balance)));
      tbody.appendChild(tr);

      if (isOpen) {
        const dtr = el("tr", "detail-row");
        const dtd = document.createElement("td");
        dtd.colSpan = 6;
        const ov = Object.assign({}, overridesMap[c.login] || {});
        const head = el("div", "slot-top row-wrap");
        head.appendChild(el("strong", "", `${c.login} — Slot Pin & Overrides`));

        const actRow = el("div", "btn-row-tight");
        [0, 1].forEach((si) => {
          const isPinned = pins[si] === c.login;
          const b = el("button", `key3d key3d-sm${isPinned ? " key3d-active" : ""}`, isPinned ? `Pinned Slot ${si + 1}` : `Pin Slot ${si + 1}`);
          b.type = "button";
          b.disabled = slotsLocked;
          b.addEventListener("click", async (e) => {
            e.stopPropagation();
            const nextPins = [...pins];
            if (nextPins[1 - si] === c.login) nextPins[1 - si] = null;
            nextPins[si] = isPinned ? null : c.login;
            await updateSlots({ slots: nextPins }, nextPins[si] ? `Pinned ${c.login} to Slot ${si + 1}` : `Unpinned ${c.login}`);
          });
          actRow.appendChild(b);
        });
        const rm = el("button", "key3d key3d-sm key3d-danger", "Remove");
        rm.type = "button";
        rm.disabled = setupLocked;
        rm.addEventListener("click", async (e) => {
          e.stopPropagation();
          await removeChannel(c.login);
        });
        actRow.appendChild(rm);
        head.appendChild(actRow);
        dtd.appendChild(head);

        const ogrid = el("div", "override-grid");
        const boolKeys = [
          ["farm_drops", "Farm Drops"],
          ["claim_drops", "Claim Drops"],
          ["watch_streak", "Watch Streak"],
          ["make_predictions", "Predictions"],
          ["follow_raid", "Follow Raid"],
          ["community_goals", "Community Goals"]
        ];
        boolKeys.forEach(([k, label]) => {
          const fallbackVal = k === "watch_streak" ? true : (k === "make_predictions" ? Boolean(cfg["betting(make_predictions)"]) : Boolean(cfg[k]));
          const val = k in ov && ov[k] !== null && ov[k] !== undefined ? Boolean(ov[k]) : fallbackVal;
          const b = el("button", `key3d key3d-sm ov-toggle${val ? " key3d-active" : ""}`);
          b.type = "button";
          b.setAttribute("aria-pressed", String(val));
          const dot = el("span", `ov-dot${val ? " is-on" : ""}`);
          dot.setAttribute("aria-hidden", "true");
          b.appendChild(dot);
          b.appendChild(el("span", "", `${label}: ${val ? "On" : "Off"}`));
          b.disabled = setupLocked || state.configUnavailable;
          b.addEventListener("click", async (e) => {
            e.stopPropagation();
            const nextOv = Object.assign({}, ov, { [k]: !val });
            await saveChannelOverride(c.login, nextOv, `${c.login}: ${label} ${!val ? "enabled" : "disabled"}`);
          });
          ogrid.appendChild(b);
        });

        const plWrap = el("div", "pl-field");
        const plLbl = el("label", "cfg-desc", "Points Limit (optional)");
        plLbl.htmlFor = `pl-${c.login}`;
        const plIn = el("input", "field-input pl-input");
        plIn.id = `pl-${c.login}`;
        plIn.type = "number";
        plIn.inputMode = "numeric";
        plIn.min = "1";
        plIn.placeholder = "No limit";
        plIn.disabled = setupLocked || state.configUnavailable;
        plIn.value = ov.points_limit ?? "";
        plIn.addEventListener("click", (e) => e.stopPropagation());
        plIn.addEventListener("change", async () => {
          const nextOv = Object.assign({}, ov);
          if (!plIn.value.trim()) {
            nextOv.points_limit = null;
          } else {
            const n = parseInt(plIn.value, 10);
            if (!Number.isFinite(n) || n <= 0) {
              showToast("Points limit must be a positive integer");
              plIn.value = ov.points_limit ?? "";
              return;
            }
            nextOv.points_limit = n;
          }
          await saveChannelOverride(c.login, nextOv, `Updated points limit for ${c.login}`);
        });
        plWrap.appendChild(plLbl);
        plWrap.appendChild(plIn);
        ogrid.appendChild(plWrap);

        dtd.appendChild(ogrid);
        dtr.appendChild(dtd);
        tbody.appendChild(dtr);
      }
    }
  }

  function channelStateRank(c, slots) {
    const idx = slots.findIndex((s) => s.active && s.login === c.login);
    if (idx === 0) return 0;
    if (idx === 1) return 1;
    if (c.live) return 2;
    return 3;
  }

  function compareChannels(a, b, key, dir, slots) {
    const dirSign = dir === "asc" ? 1 : -1;
    if (key === "login") {
      return a.login.toLowerCase().localeCompare(b.login.toLowerCase()) * dirSign;
    }
    if (key === "state") {
      return (channelStateRank(a, slots) - channelStateRank(b, slots)) * dirSign;
    }
    if (key === "game") {
      const ga = (a.game || "").trim();
      const gb = (b.game || "").trim();
      if (!ga && !gb) return 0;
      if (!ga) return 1;
      if (!gb) return -1;
      return ga.toLowerCase().localeCompare(gb.toLowerCase()) * dirSign;
    }
    if (key === "drop") {
      const ha = Boolean(a.dropActive) && typeof a.dropPct === "number" && Number.isFinite(a.dropPct);
      const hb = Boolean(b.dropActive) && typeof b.dropPct === "number" && Number.isFinite(b.dropPct);
      if (!ha && !hb) return 0;
      if (!ha) return 1;
      if (!hb) return -1;
      return (a.dropPct - b.dropPct) * dirSign;
    }
    if (key === "pts24h") {
      const va = Number.isFinite(a.pts24h) ? a.pts24h : 0;
      const vb = Number.isFinite(b.pts24h) ? b.pts24h : 0;
      return (va - vb) * dirSign;
    }
    if (key === "balance") {
      const va = Number.isFinite(a.balance) ? a.balance : 0;
      const vb = Number.isFinite(b.balance) ? b.balance : 0;
      return (va - vb) * dirSign;
    }
    return 0;
  }

  function sortChannels(list, slots) {
    const { key, dir } = state.chSort;
    if (!key || !dir) return list;
    return list
      .map((item, idx) => ({ item, idx }))
      .sort((a, b) => compareChannels(a.item, b.item, key, dir, slots) || (a.idx - b.idx))
      .map((entry) => entry.item);
  }

  function syncChannelSortHeaders() {
    const { key, dir } = state.chSort;
    document.querySelectorAll("[data-ch-sort]").forEach((btn) => {
      const th = btn.closest("th");
      if (!th) return;
      if (key && btn.dataset.chSort === key) {
        th.setAttribute("aria-sort", dir === "asc" ? "ascending" : "descending");
      } else {
        th.setAttribute("aria-sort", "none");
      }
    });
  }

  function cycleChannelSort(key) {
    if (typeof key !== "string" || !Object.prototype.hasOwnProperty.call(CH_SORT_DEFAULTS, key)) return;
    const defaultDir = CH_SORT_DEFAULTS[key];
    if (state.chSort.key !== key) {
      state.chSort = { key, dir: defaultDir };
    } else if (state.chSort.dir === defaultDir) {
      state.chSort = { key, dir: defaultDir === "asc" ? "desc" : "asc" };
    } else {
      state.chSort = { key: null, dir: null };
    }
    saveChannelSort(state.chSort);
    syncChannelSortHeaders();
    renderOverviewChannels();
    renderChannelsTab();
  }

  function renderOverviewChannels() {
    const rawChannels = getChannels();
    if (state.dashboardLoading) {
      if (state.sig.overviewChannels === "loading") return;
      state.sig.overviewChannels = "loading";
      $("overview-ch-meta").textContent = "Syncing";
      renderChannelRows($("overview-channels-body"), rawChannels, false);
      return;
    }
    const slots = resolveWatchSlots();
    const channels = sortChannels(rawChannels, slots);
    const live = channels.filter((c) => c.live).length;
    const sig = JSON.stringify([
      live,
      state.chSort.key,
      state.chSort.dir,
      channels.map((c) => [c.login, c.live, c.game, c.dropActive, c.dropPct, c.pts24h, c.balance, c.status]),
      slots.map((s) => [s.active, s.login, s.stalled])
    ]);
    if (state.sig.overviewChannels === sig) return;
    state.sig.overviewChannels = sig;
    $("overview-ch-meta").textContent = `${live} live / ${plural(channels.length, "channel", "channels")}`;
    renderChannelRows($("overview-channels-body"), channels, false);
  }

  function renderChannelsTab() {
    const setupLocked = state.setupRequired;
    const slotsLocked = isAccountWatchBlocked();
    $("channels-multi-note").hidden = true;
    $("streamer-url-input").disabled = setupLocked;
    $("add-streamer-btn").disabled = setupLocked;

    const channels = getChannels();
    const q = state.chSearch.trim().toLowerCase();
    const filtered = channels.filter((c) => {
      if (state.chFilter === "live" && !c.live) return false;
      if (state.chFilter === "drops" && !c.dropActive) return false;
      if (state.chFilter === "offline" && c.live) return false;
      if (q && !c.login.toLowerCase().includes(q) && !(c.game || "").toLowerCase().includes(q)) return false;
      return true;
    });

    if (state.dashboardLoading) {
      if (state.sig.channels === "loading") return;
      state.sig.channels = "loading";
      $("channels-summary").textContent = `${filtered.length} of ${plural(channels.length, "channel", "channels")}`;
      renderChannelRows($("channels-table-body"), filtered, true);
      return;
    }

    const slots = resolveWatchSlots();
    const list = sortChannels(filtered, slots);
    const pins = getSlotPins();
    const cfg = state.config || {};
    const expandedOv = state.expandedChannel
      ? [
          (cfg.streamer_overrides && cfg.streamer_overrides[state.expandedChannel]) || null,
          cfg["betting(make_predictions)"],
          cfg.farm_drops,
          cfg.claim_drops,
          cfg.follow_raid,
          cfg.community_goals
        ]
      : null;
    const sig = JSON.stringify([
      setupLocked,
      slotsLocked,
      state.configUnavailable,
      state.chFilter,
      state.chSearch,
      state.chSort.key,
      state.chSort.dir,
      state.expandedChannel,
      pins,
      slots.map((s) => [s.active, s.login, s.stalled]),
      list.map((c) => [c.login, c.live, c.game, c.dropActive, c.dropPct, c.pts24h, c.balance, c.status]),
      expandedOv
    ]);
    if (state.sig.channels === sig) return;
    state.sig.channels = sig;

    $("channels-summary").textContent = `${list.length} of ${plural(channels.length, "channel", "channels")}`;
    renderChannelRows($("channels-table-body"), list, true);
  }

  function renderDropsGameFilter(drops) {
    const wrap = $("drops-game-filter-wrap");
    if (!wrap) return;
    if (drops.length === 0) {
      state.dropsGameFilter = "";
      if (state.sig.dropsFilter !== "empty") {
        state.sig.dropsFilter = "empty";
        wrap.replaceChildren();
        wrap.hidden = true;
      }
      return;
    }

    const counts = new Map();
    for (const dr of drops) {
      const bucket = dropGameBucket(dr);
      counts.set(bucket, (counts.get(bucket) || 0) + 1);
    }
    const games = Array.from(counts.keys()).sort((a, b) =>
      a.localeCompare(b, undefined, { sensitivity: "base" })
    );
    if (state.dropsGameFilter && !counts.has(state.dropsGameFilter)) {
      state.dropsGameFilter = "";
    }

    const filterSig = JSON.stringify([
      state.dropsGameFilter,
      drops.length,
      games.map((g) => [g, counts.get(g)])
    ]);
    wrap.hidden = false;
    if (state.sig.dropsFilter === filterSig) return;
    state.sig.dropsFilter = filterSig;

    const items = [
      { value: "", label: "All games", triggerText: "All games", meta: String(drops.length) },
      ...games.map((g) => ({ value: g, label: g, triggerText: g, meta: String(counts.get(g)) }))
    ];
    wrap.replaceChildren(
      createSelect({
        id: "drops-game-filter",
        variant: "compact",
        ariaLabel: "Filter drops by game",
        items,
        value: state.dropsGameFilter,
        minWidth: 168,
        onChange: (val) => {
          state.dropsGameFilter = val || "";
          renderDropsTab();
        }
      })
    );
  }

  function renderDropsTab(preserveMenu = false) {
    $("drops-claim-btn").disabled = isAccountWatchBlocked();
    const st = getStatus();
    const drops = getDrops();
    if (!preserveMenu) renderDropsGameFilter(drops);
    const diag = st.drop_diagnostics || {};
    const benched = Array.isArray(st.drops_benched) ? st.drops_benched : [];
    const q = st.rewards;
    const sig = JSON.stringify([
      state.dropsGameFilter,
      drops,
      diag,
      benched.map((b) => [b.channel, b.strikes, b.until_unix ? fmtClock(b.until_unix) : ""]),
      q || null
    ]);
    if (state.sig.drops === sig) return;
    state.sig.drops = sig;

    const visibleDrops = state.dropsGameFilter
      ? drops.filter((dr) => dropGameBucket(dr) === state.dropsGameFilter)
      : drops;

    const list = $("drops-list");
    list.replaceChildren();
    $("drops-meta").textContent = state.dropsGameFilter
      ? `${visibleDrops.length} of ${plural(drops.length, "drop", "drops")}`
      : plural(drops.length, "drop", "drops");

    if (drops.length === 0) {
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No active Drop campaigns"));
      emp.appendChild(el("span", "cfg-desc", "Slot 1 automatically prioritizes Drops whenever an eligible streamer goes live."));
      list.appendChild(emp);
    } else if (visibleDrops.length === 0) {
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No matching Drop campaigns"));
      emp.appendChild(el("span", "cfg-desc", "Select All games to view every active campaign."));
      list.appendChild(emp);
    } else {
      for (const dr of visibleDrops) {
        const row = el("div", `drop-row${dr.claimed ? " is-claimed" : ""}${dr.status === "blocked" ? " is-hatch" : ""}`);
        const top = el("div", "drop-top");
        const left = el("div", "cfg-copy");
        left.appendChild(el("div", "drop-name", dr.name));
        if (dr.game && dr.game !== dr.campaign) {
          const sub = el("div", "drop-sub");
          sub.appendChild(el("span", "drop-game-tag", dr.game));
          if (dr.campaign) sub.appendChild(el("span", "cfg-desc", dr.campaign));
          left.appendChild(sub);
        } else {
          left.appendChild(el("div", "cfg-desc", dr.campaign || dr.game));
        }
        top.appendChild(left);

        const pct = dr.claimed ? 100 : Math.max(0, Math.min(100, Math.round((dr.cur / Math.max(1, dr.req)) * 100)));
        const right = el("div", "drop-metrics");
        if (dr.claimed) {
          right.appendChild(statusPill("pill-live", null, "Claimed", true));
        } else if (dr.status === "blocked") {
          right.appendChild(statusPill("pill-err", "error", "Blocked", false));
        } else if (dr.status === "warn") {
          right.appendChild(statusPill("pill-warn", "warn", "Skipped", false));
        } else {
          right.appendChild(el("span", "drop-pct", `${pct}%`));
        }
        right.appendChild(el("span", "drop-mins mono", `${numFmt.format(dr.cur)}/${numFmt.format(dr.req)}m`));
        top.appendChild(right);
        row.appendChild(top);

        const tk = el("div", "meter-track");
        const fl = el("div", `meter-fill${dr.claimed ? " is-live" : dr.status === "blocked" ? " is-err" : dr.status === "warn" ? " is-warn" : ""}`);
        fl.style.transform = `scaleX(${pct / 100})`;
        tk.appendChild(fl);
        row.appendChild(tk);

        const ft = el("div", "slot-top");
        ft.appendChild(el("span", "cfg-desc", dr.prereq));
        ft.appendChild(el("span", "meta-text", dr.expires));
        row.appendChild(ft);
        list.appendChild(row);
      }
    }

    const dg = $("drops-diag");
    dg.replaceChildren();
    [
      ["Unfinishable chains skipped", String(diag.unfinishable || 0)],
      ["Unlinked campaigns skipped", String(diag.unlinked_skipped || 0)],
      ["Unlinked campaigns farming", String(diag.unlinked_farming || 0)],
      ["Precondition-blocked drops", String(diag.precondition_blocked || 0)],
      ["Prerequisite drops ready", String(diag.precondition_ready_to_claim || 0)]
    ].forEach(([k, v]) => {
      const r = el("div", "vital-head diag-row");
      r.appendChild(el("span", "vital-k", k));
      r.appendChild(el("span", "vital-v", v));
      dg.appendChild(r);
    });
    if (benched.length > 0) {
      const bw = el("div", "diag-benched-row");
      benched.forEach((b) => {
        const untilBit = b.until_unix ? `, until ${fmtClock(b.until_unix)}` : "";
        bw.appendChild(statusPill("pill-warn", "warn", `${b.channel} (strike ${b.strikes ?? 1}${untilBit})`, false));
      });
      dg.appendChild(bw);
    } else {
      dg.appendChild(el("p", "cfg-desc diag-empty-note", "No stalled (channel, campaign) pairs currently benched."));
    }

    const qb = $("quests-body");
    qb.replaceChildren();
    if (!q || typeof q !== "object") {
      $("quests-meta").textContent = "Disabled";
      qb.appendChild(el("p", "cfg-desc", "Enable track_rewards or steer_rewards under Config > Priority & Drops."));
    } else {
      $("quests-meta").textContent = q.steering_enabled ? "Tracking + Steering" : "Tracking";
      [
        ["Tracked quests", numFmt.format(q.tracked ?? 0)],
        ["Completed today", numFmt.format(q.completed_today ?? 0)],
        ["Badges observed", numFmt.format(q.badges_owned ?? 0)],
        ["Spare-slot steering", q.steering_enabled ? `Active (${q.steering_targets ?? 0} targets)` : "Off"]
      ].forEach(([k, v]) => {
        const r = el("div", "vital-head diag-row");
        r.appendChild(el("span", "vital-k", k));
        r.appendChild(el("span", "vital-v", v));
        qb.appendChild(r);
      });
    }
  }

  // Config helpers
  function isSecretSet(key) {
    const s = state.secretsSet || {};
    if (key === "proxy") return Boolean(s.proxy);
    if (key === "discord.webhook_api") {
      return Boolean(s["discord.webhook_api"] ?? s.discord_webhook_api ?? (s.discord && s.discord.webhook_api));
    }
    if (key === "webhook.url") {
      return Boolean(s["webhook.url"] ?? s.webhook_url ?? (s.webhook && s.webhook.url));
    }
    return false;
  }

  function recomputeDirtyBanner() {
    if (!state.config || !state.configOriginal) return;
    const restartKeys = new Set();
    for (const key of Object.keys(state.config)) {
      if (JSON.stringify(state.config[key]) !== JSON.stringify(state.configOriginal[key])) {
        if (RESTART_TOP_KEYS.has(key)) restartKeys.add(key);
      }
    }
    if (state.secretEdits.proxy.value || state.secretEdits.proxy.clear) {
      restartKeys.add("proxy");
    }
    state.dirtyRestartKeys = restartKeys;
    const b = $("save-banner");
    b.hidden = !state.dirty;
    if (!state.dirty) return;
    const hasRestart = restartKeys.size > 0;
    b.classList.toggle("is-restart", hasRestart);
    $("save-banner-msg").textContent = hasRestart
      ? `Unsaved edits (${Array.from(restartKeys).join(", ")} require restart; remaining keys live-reload)`
      : "Unsaved edits — all changes apply live on save";
  }

  function markDirty(restartKey) {
    state.dirty = true;
    if (restartKey) state.dirtyRestartKeys.add(restartKey);
    recomputeDirtyBanner();
  }

  function makeSwitchRow(label, jsonKey, desc, checked, restartKey, disabled, onToggle) {
    const row = el("div", "cfg-row");
    const cp = el("div", "cfg-copy");
    const t = el("div", "cfg-title");
    t.appendChild(el("span", "", label));
    if (jsonKey) t.appendChild(el("code", "cfg-key", jsonKey));
    if (restartKey) t.appendChild(statusPill("pill-warn", "warn", "Restart", false));
    cp.appendChild(t);
    if (desc) cp.appendChild(el("div", "cfg-desc", desc));
    row.appendChild(cp);

    const sw = el("button", "switch3d");
    sw.type = "button";
    sw.disabled = Boolean(disabled);
    sw.setAttribute("role", "switch");
    sw.setAttribute("aria-checked", String(Boolean(checked)));
    sw.setAttribute("aria-label", label);
    sw.appendChild(el("span", "switch3d-knob"));
    sw.addEventListener("click", () => {
      onToggle(!checked);
      markDirty(restartKey || null);
      renderConfigTab();
    });
    row.appendChild(sw);
    return row;
  }

  function makeInputRow(label, jsonKey, desc, value, opts, restartKey, disabled, onChange) {
    const row = el("div", "cfg-row");
    const cp = el("div", "cfg-copy");
    const t = el("div", "cfg-title");
    t.appendChild(el("span", "", label));
    if (jsonKey) t.appendChild(el("code", "cfg-key", jsonKey));
    if (restartKey) t.appendChild(statusPill("pill-warn", "warn", "Restart", false));
    cp.appendChild(t);
    if (desc) cp.appendChild(el("div", "cfg-desc", desc));
    row.appendChild(cp);

    const wrap = el("div", "cfg-ctrl");
    if (opts.options) {
      const ctrl = createSelect({
        variant: "field",
        ariaLabel: label,
        items: opts.options.map((o) => ({ value: o, label: o === "" ? "(none)" : o })),
        value: value ?? "",
        minWidth: 152,
        disabled,
        onChange: (nextVal) => {
          onChange(nextVal);
          markDirty(restartKey || null);
        }
      });
      wrap.appendChild(ctrl);
    } else if (opts.secretKey) {
      const stack = el("div", "secret-ctrl-stack");
      const edit = state.secretEdits[opts.secretKey];
      const configured = isSecretSet(opts.secretKey);
      const ctrl = el("input", "field-input");
      ctrl.type = "password";
      ctrl.autocomplete = "off";
      ctrl.disabled = Boolean(disabled || edit.clear);
      ctrl.placeholder = edit.clear
        ? "Will be cleared on save"
        : configured
          ? "Configured (write-only)"
          : (opts.placeholder || "Not configured");
      ctrl.value = edit.value;
      ctrl.setAttribute("aria-label", label);
      ctrl.addEventListener("input", () => {
        edit.value = ctrl.value;
        markDirty(restartKey || null);
      });
      stack.appendChild(ctrl);

      if (configured || edit.clear) {
        const clearLbl = el("label", "secret-clear-row");
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.checked = Boolean(edit.clear);
        cb.disabled = Boolean(disabled);
        cb.addEventListener("change", () => {
          edit.clear = cb.checked;
          if (edit.clear) edit.value = "";
          markDirty(restartKey || null);
          renderConfigTab();
        });
        clearLbl.appendChild(cb);
        clearLbl.appendChild(el("span", "", "Clear stored secret"));
        stack.appendChild(clearLbl);
      }
      wrap.appendChild(stack);
    } else {
      const ctrl = el("input", "field-input");
      ctrl.type = opts.type || "text";
      if (ctrl.type === "number") ctrl.inputMode = "numeric";
      if (opts.placeholder) ctrl.placeholder = opts.placeholder;
      if (opts.min !== undefined) ctrl.min = String(opts.min);
      if (opts.max !== undefined) ctrl.max = String(opts.max);
      ctrl.disabled = Boolean(disabled);
      let prevValue = value ?? "";
      ctrl.value = prevValue;
      ctrl.setAttribute("aria-label", label);
      ctrl.addEventListener("change", () => {
        if (ctrl.type === "number") {
          const trimmed = ctrl.value.trim();
          if (trimmed === "") {
            if (opts.allowEmpty) {
              prevValue = "";
              onChange("");
              markDirty(restartKey || null);
            } else {
              ctrl.value = prevValue;
              showToast(`${label} cannot be blank`);
            }
            return;
          }
          const num = Number(trimmed);
          if (!Number.isFinite(num)) {
            ctrl.value = prevValue;
            showToast(`${label} must be a valid number`);
            return;
          }
          prevValue = trimmed;
          onChange(num);
          markDirty(restartKey || null);
          return;
        }
        prevValue = ctrl.value;
        onChange(ctrl.value);
        markDirty(restartKey || null);
      });
      wrap.appendChild(ctrl);
    }
    row.appendChild(wrap);
    return row;
  }

  function makeReadOnlyRow(label, jsonKey, desc, displayValue) {
    const row = el("div", "cfg-row");
    const cp = el("div", "cfg-copy");
    const t = el("div", "cfg-title");
    t.appendChild(el("span", "", label));
    if (jsonKey) t.appendChild(el("code", "cfg-key", jsonKey));
    cp.appendChild(t);
    if (desc) cp.appendChild(el("div", "cfg-desc", desc));
    row.appendChild(cp);

    row.appendChild(el("div", "cfg-readonly-val", displayValue));
    return row;
  }

  function renderConfigTab() {
    closeActiveMenu(false, true);
    $("config-multi-note").hidden = true;
    const host = $("cfg-sub-body");
    host.classList.toggle("show-cfg-keys", Boolean(state.showConfigKeys));
    host.replaceChildren();

    if (state.setupRequired) {
      const p = el("div", "panel");
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No Twitch account linked yet"));
      emp.appendChild(el("span", "cfg-desc", "Connect a Twitch account on Overview to configure watch priority, Drops, and predictions."));
      p.appendChild(emp);
      host.appendChild(p);
      return;
    }

    if (state.configUnavailable) {
      const p = el("div", "panel");
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "Configuration editor unavailable"));
      emp.appendChild(el("span", "cfg-desc", "The connected backend does not expose /api/config."));
      p.appendChild(emp);
      host.appendChild(p);
      return;
    }

    if (!state.config) {
      const p = el("div", "panel panel-body");
      for (let i = 0; i < 4; i++) {
        const sk = el("div", "skel skel-line skel-kpi-mid");
        sk.style.width = `${65 + (i % 3) * 10}%`;
        p.appendChild(sk);
      }
      host.appendChild(p);
      return;
    }

    const cfg = state.config;
    const locked = state.setupRequired;
    const watchPriority = Array.isArray(cfg.watch_priority) ? cfg.watch_priority : ["ORDER"];
    const dropPrefs = (cfg.drop_preferences && typeof cfg.drop_preferences === "object") ? cfg.drop_preferences : {};
    const betCfg = (cfg.bet && typeof cfg.bet === "object") ? cfg.bet : {};
    const filterCond = (betCfg.filter_condition && typeof betCfg.filter_condition === "object") ? betCfg.filter_condition : {};
    const privacyCfg = (cfg.privacy && typeof cfg.privacy === "object") ? cfg.privacy : {};
    const discordCfg = (cfg.discord && typeof cfg.discord === "object") ? cfg.discord : {};
    const ihCfg = (cfg.integrity_helper && typeof cfg.integrity_helper === "object") ? cfg.integrity_helper : {};
    const webUiCfg = (cfg.web_ui && typeof cfg.web_ui === "object") ? cfg.web_ui : {};

    const ensureDropPrefs = () => { cfg.drop_preferences ||= {}; return cfg.drop_preferences; };
    const ensureBet = () => { cfg.bet ||= {}; return cfg.bet; };
    const ensureFilterCond = () => {
      cfg.bet ||= {};
      cfg.bet.filter_condition ||= {};
      return cfg.bet.filter_condition;
    };

    if (state.cfgSub === "drops") {
      const grid = el("div", "cfg-grid");

      const pCard = el("div", "panel");
      const pHead = el("div", "panel-head");
      const pTitleRow = el("div", "panel-title-row");
      pTitleRow.appendChild(el("h2", "panel-title", "Watch Priority Order"));
      pTitleRow.appendChild(el("code", "cfg-key", "watch_priority"));
      pHead.appendChild(pTitleRow);
      const addWrap = el("div", "btn-row-tight");
      const remaining = ALL_PRIORITIES.filter((p) => !watchPriority.includes(p));
      if (remaining.length > 0) {
        const sel = createSelect({
          variant: "compact",
          ariaLabel: "Add watch priority rule",
          items: remaining.map((r) => ({ value: r, label: PRIORITY_LABELS[r] || r, meta: r })),
          value: remaining[0],
          minWidth: 230,
          disabled: locked
        });
        const addB = el("button", "key3d key3d-sm key3d-primary", "Add");
        addB.type = "button";
        addB.disabled = locked;
        addB.addEventListener("click", () => {
          cfg.watch_priority = [...watchPriority, sel.value];
          markDirty();
          renderConfigTab();
        });
        addWrap.appendChild(sel);
        addWrap.appendChild(addB);
      }
      pHead.appendChild(addWrap);
      pCard.appendChild(pHead);

      const ol = el("ol", "prio-list");
      watchPriority.forEach((key, idx) => {
        const li = el("li", "prio-item");
        const left = el("div", "prio-left");
        left.appendChild(el("span", "prio-rank", String(idx + 1)));
        const lblWrap = el("div", "cfg-title");
        lblWrap.appendChild(el("span", "", PRIORITY_LABELS[key] || key));
        lblWrap.appendChild(el("code", "cfg-key", key));
        left.appendChild(lblWrap);
        li.appendChild(left);
        const ctrls = el("div", "btn-row-xs");
        const up = el("button", "key3d key3d-sm", "Up");
        up.type = "button"; up.disabled = locked || idx === 0; up.setAttribute("aria-label", `Move ${PRIORITY_LABELS[key] || key} up`);
        up.addEventListener("click", () => {
          const next = [...watchPriority];
          [next[idx - 1], next[idx]] = [next[idx], next[idx - 1]];
          cfg.watch_priority = next;
          markDirty();
          renderConfigTab();
        });
        const dn = el("button", "key3d key3d-sm", "Down");
        dn.type = "button"; dn.disabled = locked || idx === watchPriority.length - 1; dn.setAttribute("aria-label", `Move ${PRIORITY_LABELS[key] || key} down`);
        dn.addEventListener("click", () => {
          const next = [...watchPriority];
          [next[idx + 1], next[idx]] = [next[idx], next[idx + 1]];
          cfg.watch_priority = next;
          markDirty();
          renderConfigTab();
        });
        const rm = el("button", "key3d key3d-sm key3d-danger", "Remove");
        rm.type = "button"; rm.disabled = locked || watchPriority.length <= 1; rm.setAttribute("aria-label", `Remove ${PRIORITY_LABELS[key] || key}`);
        rm.addEventListener("click", () => {
          const next = [...watchPriority];
          next.splice(idx, 1);
          cfg.watch_priority = next;
          markDirty();
          renderConfigTab();
        });
        ctrls.appendChild(up); ctrls.appendChild(dn); ctrls.appendChild(rm);
        li.appendChild(ctrls);
        ol.appendChild(li);
      });
      pCard.appendChild(ol);
      const pFoot = el("div", "prio-foot");
      pFoot.appendChild(el("span", "prio-foot-title", "How the 2-slot scheduler evaluates rules"));
      pFoot.appendChild(el("span", "", "Rules run top-to-bottom across live monitored channels to fill Twitch's 2 creditable watch slots. Keeping Active Drops first guarantees Drop campaigns outrank points and streaks."));
      pFoot.appendChild(el("span", "meta-text", "Manual slot pins on Overview override this order until unpinned."));
      pCard.appendChild(pFoot);
      grid.appendChild(pCard);

      const dCard = el("div", "panel");
      const dHead = el("div", "panel-head");
      dHead.appendChild(el("h2", "panel-title", "Drops & Rewards Policy"));
      dCard.appendChild(dHead);
      dCard.appendChild(makeSwitchRow("Farm Drops", "farm_drops", "Prioritize live channels with active Drop campaigns.", cfg.farm_drops, null, locked, (v) => { cfg.farm_drops = v; }));
      dCard.appendChild(makeSwitchRow("Auto-Claim Drops", "claim_drops", "Automatically claim finished Drop rewards.", cfg.claim_drops, null, locked, (v) => { cfg.claim_drops = v; }));
      dCard.appendChild(makeSwitchRow("Claim Drops on Startup", "claim_drops_startup", "Claim already-earned Drops when the miner starts.", cfg.claim_drops_startup, "claim_drops_startup", locked, (v) => { cfg.claim_drops_startup = v; }));
      dCard.appendChild(makeSwitchRow("Single-Stream Drops Focus", "watch_one_stream_when_drops_active", "Pause Slot 2 while Drops are active on Slot 1.", cfg.watch_one_stream_when_drops_active, null, locked, (v) => { cfg.watch_one_stream_when_drops_active = v; }));
      dCard.appendChild(makeInputRow("Linked Account Filter", "drop_account_link", "Filter Drop campaigns by linked game account.", cfg.drop_account_link || "linked", { options: ["linked", "all", "none"] }, "drop_account_link", locked, (v) => { cfg.drop_account_link = v; }));
      dCard.appendChild(makeSwitchRow("Track Global Rewards", "track_rewards", "Poll global Twitch badge and quest campaigns.", cfg.track_rewards, "track_rewards", locked, (v) => { cfg.track_rewards = v; }));
      dCard.appendChild(makeSwitchRow("Steer Spare Slot to Quests", "steer_rewards", "Use an idle slot for finishable watch quests without displacing Drops.", cfg.steer_rewards, "steer_rewards", locked, (v) => { cfg.steer_rewards = v; }));
      grid.appendChild(dCard);
      host.appendChild(grid);

      const lCard = el("div", "panel panel-wide-fields panel-top-gap");
      const lHead = el("div", "panel-head");
      lHead.appendChild(el("h2", "panel-title", "Games, Discovery & Drop Preferences"));
      lCard.appendChild(lHead);
      const parseCsv = (s) => s.split(",").map((x) => x.trim()).filter(Boolean);
      lCard.appendChild(makeInputRow("Preferred Games", "game_priority", "Comma-separated preferred games, in order.", (cfg.game_priority || []).join(", "), { placeholder: "Game A, Game B" }, null, locked, (v) => { cfg.game_priority = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Excluded Games", "game_exclude", "Games never watched.", (cfg.game_exclude || []).join(", "), { placeholder: "Just Chatting" }, null, locked, (v) => { cfg.game_exclude = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Drop Discovery Games", "drop_discovery_games", "Twitch directory slugs for Drop auto-discovery.", (cfg.drop_discovery_games || []).join(", "), { placeholder: "rocket-league" }, "drop_discovery_games", locked, (v) => { cfg.drop_discovery_games = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Streak Discovery Games", "streak_discovery_games", "Slugs refreshed every 6h for streak hunting.", (cfg.streak_discovery_games || []).join(", "), { placeholder: "valorant" }, null, locked, (v) => { cfg.streak_discovery_games = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Preferred Drop Campaigns", "drop_preferences.campaign_priority", "Campaign names or id:<uuid> to prefer.", (dropPrefs.campaign_priority || []).join(", "), {}, null, locked, (v) => { ensureDropPrefs().campaign_priority = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Preferred Drop Rewards", "drop_preferences.reward_priority", "Specific reward names to prioritize.", (dropPrefs.reward_priority || []).join(", "), {}, null, locked, (v) => { ensureDropPrefs().reward_priority = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Excluded Drop Campaigns", "drop_preferences.campaign_exclude", "Campaigns to skip.", (dropPrefs.campaign_exclude || []).join(", "), {}, null, locked, (v) => { ensureDropPrefs().campaign_exclude = parseCsv(v); }));
      lCard.appendChild(makeInputRow("Excluded Drop Rewards", "drop_preferences.reward_exclude", "Rewards to skip.", (dropPrefs.reward_exclude || []).join(", "), {}, null, locked, (v) => { ensureDropPrefs().reward_exclude = parseCsv(v); }));
      host.appendChild(lCard);
      return;
    }

    if (state.cfgSub === "earning") {
      const grid = el("div", "cfg-grid");
      const eCard = el("div", "panel");
      const eHead = el("div", "panel-head");
      eHead.appendChild(el("h2", "panel-title", "Earning & Presence"));
      eCard.appendChild(eHead);
      eCard.appendChild(makeSwitchRow("Claim Moments", "claim_moments", "Auto-claim channel moment rewards.", cfg.claim_moments, null, locked, (v) => { cfg.claim_moments = v; }));
      eCard.appendChild(makeSwitchRow("Streak VOD Recovery", "watch_streak_vod_recovery", "Recover missed streaks via VOD/clip playback.", cfg.watch_streak_vod_recovery, null, locked, (v) => { cfg.watch_streak_vod_recovery = v; }));
      eCard.appendChild(makeSwitchRow("Follow Raids", "follow_raid", "Join raids started by watched channels.", cfg.follow_raid, null, locked, (v) => { cfg.follow_raid = v; }));
      eCard.appendChild(makeSwitchRow("Community Goals", "community_goals", "Contribute points to channel community goals.", cfg.community_goals, null, locked, (v) => { cfg.community_goals = v; }));
      eCard.appendChild(makeInputRow("Chat Presence", "chat_presence", "When to join IRC chat.", cfg.chat_presence || "ONLINE", { options: ["ONLINE", "ALWAYS", "OFFLINE", "NEVER"] }, null, locked, (v) => { cfg.chat_presence = v; }));
      eCard.appendChild(makeInputRow("Followers Order", "followers_order", "Order when streamers list is empty.", cfg.followers_order || "DESC", { options: ["DESC", "ASC"] }, "followers_order", locked, (v) => { cfg.followers_order = v; }));
      eCard.appendChild(makeSwitchRow("Plain Nickname Mentions", "disable_at_in_nickname", "Treat plain username without @ as chat mention.", cfg.disable_at_in_nickname, "disable_at_in_nickname", locked, (v) => { cfg.disable_at_in_nickname = v; }));
      grid.appendChild(eCard);

      const bCard = el("div", "panel");
      const bHead = el("div", "panel-head");
      bHead.appendChild(el("h2", "panel-title", "Predictions & Betting"));
      bCard.appendChild(bHead);
      bCard.appendChild(makeSwitchRow("Automatic Predictions", "betting(make_predictions)", "Place automatic prediction bets.", cfg["betting(make_predictions)"], null, locked, (v) => { cfg["betting(make_predictions)"] = v; }));
      bCard.appendChild(makeInputRow("Bet Strategy", "bet.strategy", "Outcome selection strategy.", betCfg.strategy || "SMART", { options: BET_STRATEGIES }, null, locked, (v) => { ensureBet().strategy = v; }));
      bCard.appendChild(makeInputRow("Stake Percentage", "bet.percentage", "Stake percent of balance (0-100).", betCfg.percentage ?? 5, { type: "number", min: 0, max: 100 }, null, locked, (v) => { ensureBet().percentage = Number(v); }));
      bCard.appendChild(makeInputRow("Smart Gap Threshold", "bet.percentage_gap", "SMART strategy gap threshold (0-100).", betCfg.percentage_gap ?? 20, { type: "number", min: 0, max: 100 }, null, locked, (v) => { ensureBet().percentage_gap = Number(v); }));
      bCard.appendChild(makeInputRow("Maximum Stake", "bet.max_points", "Max stake per bet (<= 250,000).", betCfg.max_points ?? 50000, { type: "number", min: 10, max: 250000 }, null, locked, (v) => { ensureBet().max_points = Number(v); }));
      bCard.appendChild(makeInputRow("Minimum Balance", "bet.minimum_points", "Minimum balance before betting.", betCfg.minimum_points ?? 0, { type: "number", min: 0 }, null, locked, (v) => { ensureBet().minimum_points = Number(v); }));
      bCard.appendChild(makeSwitchRow("Stealth Mode", "bet.stealth_mode", "Stay 1-5 pts below top predictor.", Boolean(betCfg.stealth_mode), null, locked, (v) => { ensureBet().stealth_mode = v; }));
      bCard.appendChild(makeSwitchRow("Deduct Stake Immediately", "bet.deduct_stake_on_place", "Subtract stake immediately on place.", Boolean(betCfg.deduct_stake_on_place), null, locked, (v) => { ensureBet().deduct_stake_on_place = v; }));
      bCard.appendChild(makeInputRow("Delay Mode", "bet.delay_mode", "Timing mode for bet placement.", betCfg.delay_mode || "FROM_END", { options: ["FROM_END", "FROM_START", "PERCENTAGE"] }, null, locked, (v) => { ensureBet().delay_mode = v; }));
      bCard.appendChild(makeInputRow("Placement Delay", "bet.delay", "Seconds (or 0-1 fraction for PERCENTAGE).", betCfg.delay ?? 6, { type: "number", min: 0 }, null, locked, (v) => { ensureBet().delay = Number(v); }));
      bCard.appendChild(makeInputRow("Filter Metric", "bet.filter_condition.by", "Optional prediction filter metric.", filterCond.by || "", { options: FILTER_BY }, null, locked, (v) => { ensureFilterCond().by = v || null; }));
      bCard.appendChild(makeInputRow("Filter Operator", "bet.filter_condition.where", "Comparison operator.", filterCond.where || "", { options: ["", "GT", "LT", "GTE", "LTE"] }, null, locked, (v) => { ensureFilterCond().where = v || null; }));
      bCard.appendChild(makeInputRow("Filter Threshold", "bet.filter_condition.value", "Numeric filter threshold.", filterCond.value ?? "", { type: "number", placeholder: "Disabled", allowEmpty: true }, null, locked, (v) => { ensureFilterCond().value = v === "" ? null : Number(v); }));
      grid.appendChild(bCard);
      host.appendChild(grid);
      return;
    }

    if (state.cfgSub === "system") {
      const grid = el("div", "cfg-grid");
      const sCard = el("div", "panel");
      const sHead = el("div", "panel-head");
      sHead.appendChild(el("h2", "panel-title", "Logging, Privacy & Runtime"));
      sCard.appendChild(sHead);
      sCard.appendChild(makeReadOnlyRow("Twitch Username", "username", "Managed via Accounts modal or host config.json.", cfg.username || "Not connected"));
      sCard.appendChild(makeInputRow("Timezone", "timezone", "IANA timezone for daily boundaries.", cfg.timezone || "", { placeholder: "Europe/Athens" }, "timezone", locked, (v) => { cfg.timezone = v.trim() || null; }));
      sCard.appendChild(makeInputRow("Log Format", "log_format", "Console and file log encoding.", cfg.log_format || "text", { options: ["text", "json"] }, "log_format", locked, (v) => { cfg.log_format = v; }));
      sCard.appendChild(makeSwitchRow("Anonymize Logs", "privacy.anonymize_logs", "Redact streamer names and balances in logs.", Boolean(privacyCfg.anonymize_logs), "privacy", locked, (v) => { cfg.privacy ||= {}; cfg.privacy.anonymize_logs = v; }));
      sCard.appendChild(makeSwitchRow("Save Rotating Logs", "save_logs", "Write rotating 10 MiB logs to /data/log/.", Boolean(cfg.save_logs), "save_logs", locked, (v) => { cfg.save_logs = v; }));
      sCard.appendChild(makeSwitchRow("Debug Logging", "debug", "Verbose diagnostic logging.", Boolean(cfg.debug), "debug", locked, (v) => { cfg.debug = v; }));
      sCard.appendChild(makeSwitchRow("Log Claimed Bonuses", "show_claimed_bonus_msg", "Log each claimed bonus chest.", Boolean(cfg.show_claimed_bonus_msg), null, locked, (v) => { cfg.show_claimed_bonus_msg = v; }));
      sCard.appendChild(makeSwitchRow("Show Game Names", "show_game", "Show game name in point messages.", Boolean(cfg.show_game), null, locked, (v) => { cfg.show_game = v; }));
      sCard.appendChild(makeSwitchRow("Log Emojis", "emojis", "Include emoji in log output.", Boolean(cfg.emojis), null, locked, (v) => { cfg.emojis = v; }));
      grid.appendChild(sCard);

      const nCard = el("div", "panel");
      const nHead = el("div", "panel-head");
      nHead.appendChild(el("h2", "panel-title", "Notifications, Network & Opt-In"));
      nCard.appendChild(nHead);
      nCard.appendChild(makeInputRow("Discord Webhook", "discord.webhook_api", "Write-only secret (never returned in plaintext).", "", { secretKey: "discord.webhook_api", placeholder: "Enter Discord webhook URL" }, null, locked, () => {}));
      nCard.appendChild(makeInputRow("Discord Events", "discord.events", "Comma-separated events (empty = all).", (discordCfg.events || []).join(", "), {}, null, locked, (v) => { cfg.discord ||= {}; cfg.discord.events = v.split(",").map((x) => x.trim()).filter(Boolean); }));
      nCard.appendChild(makeInputRow("Generic Webhook URL", "webhook.url", "HTTP(S) webhook for ntfy, Gotify, or Home Assistant.", "", { secretKey: "webhook.url", placeholder: "Enter webhook URL" }, null, locked, () => {}));
      nCard.appendChild(makeSwitchRow("Device Login Alerts", "notify_device_login", "Send device-login verification code to alerts.", Boolean(cfg.notify_device_login), "notify_device_login", locked, (v) => { cfg.notify_device_login = v; }));
      nCard.appendChild(makeInputRow("Outbound Proxy", "proxy", "socks5h:// or http:// proxy (write-only secret).", "", { secretKey: "proxy", placeholder: "socks5h://host:port" }, "proxy", locked, () => {}));
      const ihStatus = Array.isArray(ihCfg.command) && ihCfg.command.length > 0
        ? `Configured (${ihCfg.timeout_seconds ?? 60}s)`
        : "Disabled";
      const accountsLabel = Array.isArray(cfg.accounts) && cfg.accounts.length > 0
        ? cfg.accounts.join(", ")
        : "Single-account mode";
      nCard.appendChild(makeReadOnlyRow("Integrity Helper", "integrity_helper", "Host-managed in config.json for security.", ihStatus));
      nCard.appendChild(makeReadOnlyRow("Web UI Bind Address", "web_ui.bind", "Host-managed in config.json. Rotate password via --hash-web-password.", webUiCfg.bind || "127.0.0.1:8787"));
      nCard.appendChild(makeReadOnlyRow("Multi-Account IDs", "accounts", "Managed via Accounts modal or host config.json.", accountsLabel));
      grid.appendChild(nCard);
      host.appendChild(grid);
      return;
    }

    // Raw config.json two-way synced editor
    const jCard = el("div", "panel");
    const jHead = el("div", "panel-head");
    jHead.appendChild(el("h2", "panel-title", "Raw config.json (Two-Way Synced)"));
    const jBtns = el("div", "btn-row-tight");
    const fmtBtn = el("button", "key3d key3d-sm", "Format JSON");
    fmtBtn.type = "button";
    fmtBtn.disabled = locked;
    const applyBtn = el("button", "key3d key3d-sm key3d-primary", "Validate & Apply");
    applyBtn.type = "button";
    applyBtn.disabled = locked;
    jBtns.appendChild(fmtBtn);
    jBtns.appendChild(applyBtn);
    jHead.appendChild(jBtns);
    jCard.appendChild(jHead);

    const body = el("div", "panel-body");
    const note = el("p", "cfg-desc raw-json-note", "Host-managed fields (username, accounts, web_ui, integrity_helper) are read-only and rejected if modified.");
    const lbl = el("label", "sr-only", "Raw config.json text");
    lbl.htmlFor = "raw-json-editor";
    const ta = el("textarea", "field-textarea");
    ta.id = "raw-json-editor";
    ta.spellcheck = false;
    ta.disabled = locked;
    ta.value = JSON.stringify(buildFlatConfigDraft(), null, 2);
    state.rawJsonDirty = false;
    ta.addEventListener("input", () => {
      state.rawJsonDirty = true;
    });
    const err = el("p", "field-error raw-json-err");
    err.setAttribute("role", "alert");
    err.hidden = true;

    const validateAndParse = () => {
      try {
        const parsed = JSON.parse(ta.value);
        if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
          throw new Error("Root must be a JSON object.");
        }
        if ("clear_secrets" in parsed && "config" in parsed && typeof parsed.config === "object") {
          throw new Error("Root must be a flat config.json object, not an API save wrapper.");
        }
        if (parsed.bet && typeof parsed.bet.max_points === "number" && parsed.bet.max_points > 250000) {
          throw new Error("bet.max_points exceeds Twitch maximum (250000).");
        }
        if (typeof parsed.proxy === "string" && parsed.proxy && parsed.proxy !== "[REDACTED]" && !/^(socks5h|http):\/\//.test(parsed.proxy)) {
          throw new Error("proxy must use socks5h:// or http:// (socks5:// leaks DNS).");
        }
        ta.removeAttribute("aria-invalid");
        err.hidden = true;
        return parsed;
      } catch (ex) {
        ta.setAttribute("aria-invalid", "true");
        err.textContent = `Validation error: ${ex.message}`;
        err.hidden = false;
        return null;
      }
    };

    fmtBtn.addEventListener("click", () => {
      const p = validateAndParse();
      if (p) { ta.value = JSON.stringify(p, null, 2); showToast("Formatted valid JSON"); }
    });
    applyBtn.addEventListener("click", () => {
      const p = validateAndParse();
      if (p) {
        const syncSecret = (rawVal, secretKey, clearOnDraft) => {
          const s = typeof rawVal === "string" ? rawVal.trim() : "";
          if (s && s !== "[REDACTED]") {
            state.secretEdits[secretKey] = { value: s, clear: false };
          } else {
            state.secretEdits[secretKey].value = "";
          }
          clearOnDraft();
        };

        syncSecret(p.proxy, "proxy", () => {
          if (typeof p.proxy === "string") p.proxy = "";
        });
        syncSecret(
          p.discord && typeof p.discord === "object" ? p.discord.webhook_api : "",
          "discord.webhook_api",
          () => {
            if (p.discord && typeof p.discord === "object" && typeof p.discord.webhook_api === "string") {
              p.discord.webhook_api = "";
            }
          }
        );
        syncSecret(
          p.webhook && typeof p.webhook === "object" ? p.webhook.url : "",
          "webhook.url",
          () => {
            if (p.webhook && typeof p.webhook === "object" && typeof p.webhook.url === "string") {
              p.webhook.url = "";
            }
          }
        );

        state.config = p;
        state.rawJsonDirty = false;
        markDirty();
        renderAll();
        showToast("Validated & synced config.json to UI");
      }
    });

    body.appendChild(note);
    body.appendChild(lbl);
    body.appendChild(ta);
    body.appendChild(err);
    jCard.appendChild(body);
    host.appendChild(jCard);
  }

  function buildFlatConfigDraft() {
    const payload = JSON.parse(JSON.stringify(state.config || {}));
    if (state.secretEdits.proxy.clear) {
      payload.proxy = "";
    } else if (state.secretEdits.proxy.value) {
      payload.proxy = state.secretEdits.proxy.value;
    }
    if (state.secretEdits["discord.webhook_api"].clear) {
      payload.discord ||= {};
      payload.discord.webhook_api = "";
    } else if (state.secretEdits["discord.webhook_api"].value) {
      payload.discord ||= {};
      payload.discord.webhook_api = state.secretEdits["discord.webhook_api"].value;
    }
    if (state.secretEdits["webhook.url"].clear) {
      payload.webhook ||= {};
      payload.webhook.url = "";
    } else if (state.secretEdits["webhook.url"].value) {
      payload.webhook ||= {};
      payload.webhook.url = state.secretEdits["webhook.url"].value;
    }
    return payload;
  }

  function buildConfigPayloadForSave() {
    return {
      config: buildFlatConfigDraft(),
      clear_secrets: {
        proxy: Boolean(state.secretEdits.proxy.clear),
        discord_webhook_api: Boolean(state.secretEdits["discord.webhook_api"].clear),
        webhook_url: Boolean(state.secretEdits["webhook.url"].clear)
      }
    };
  }

  function renderActivityTab() {
    const filtered = state.events.filter((e) => state.feedFilter === "all" || classifyEvent(e.event) === state.feedFilter);
    const st = getStatus();
    const tasks = Array.isArray(st.tasks) ? st.tasks : [];
    const sig = JSON.stringify([
      state.feedFilter,
      filtered.map((ev) => [ev.event || "event", ev.timestamp_unix || 0, ev.message || ""]),
      tasks.map((t) => [t.name || "task", fmtAge(t.last_success_unix), t.consecutive_failures || 0, t.last_error_class || "OK"])
    ]);
    if (state.sig.activity === sig) return;
    state.sig.activity = sig;

    const list = $("feed-list");
    list.replaceChildren();
    if (filtered.length === 0) {
      const li = document.createElement("li");
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No matching events"));
      emp.appendChild(el("span", "cfg-desc", "Live events stream over SSE as drops, claims, and transports update."));
      li.appendChild(emp);
      list.appendChild(li);
    } else {
      filtered.forEach((ev) => {
        const li = el("li", "feed-item");
        const top = el("div", "slot-top");
        top.appendChild(el("span", "meta-text", ev.event || "event"));
        top.appendChild(el("span", "meta-text", fmtClock(ev.timestamp_unix)));
        li.appendChild(top);
        li.appendChild(el("div", "", ev.message || ""));
        list.appendChild(li);
      });
    }

    const tb = $("tasks-body");
    tb.replaceChildren();
    const failing = tasks.filter((t) => (t.consecutive_failures || 0) > 0).length;
    $("tasks-meta").textContent = tasks.length === 0 ? "0 tasks" : failing ? `${tasks.length} tasks / ${failing} failing` : `${tasks.length} healthy`;
    if (tasks.length === 0) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 4;
      td.appendChild(el("span", "cfg-desc", "No background tasks reported."));
      tr.appendChild(td);
      tb.appendChild(tr);
      return;
    }
    tasks.forEach((t) => {
      const tr = document.createElement("tr");
      tr.appendChild(el("td", "", t.name || "task"));
      tr.appendChild(el("td", "meta-text", fmtAge(t.last_success_unix)));
      const tf = document.createElement("td");
      const fails = t.consecutive_failures || 0;
      tf.appendChild(fails === 0 ? statusInline("status-dot is-ready", "0", "is-live") : statusPill("pill-warn", "warn", String(fails), false));
      tr.appendChild(tf);
      tr.appendChild(el("td", "meta-text", t.last_error_class || "OK"));
      tb.appendChild(tr);
    });
  }

  function renderTabContent(tab, options = {}) {
    const fromSse = Boolean(options.fromSse);
    const preserveMenu = Boolean(fromSse && activeMenu);
    if (tab === "overview") {
      renderAccounts();
      if (!preserveMenu) renderWatchSlots();
      renderMetrics();
      if (!fromSse || state.sig.chart === "") renderChartFlat();
      renderVitals();
      renderOverviewChannels();
    } else if (tab === "channels") {
      if (!fromSse || !$("channels-table-body").contains(document.activeElement)) {
        renderChannelsTab();
      }
    } else if (tab === "drops") {
      renderDropsTab(preserveMenu);
    } else if (tab === "config") {
      if (!fromSse && !options.skipConfig) {
        renderConfigTab();
      }
    } else if (tab === "activity") {
      renderActivityTab();
    }
  }

  function renderAll(options = {}) {
    if (document.hidden) {
      state.pendingRender = true;
      return;
    }
    state.pendingRender = false;
    const fromSse = Boolean(options.fromSse);
    const preserveMenu = Boolean(fromSse && activeMenu);
    if (!preserveMenu) closeActiveMenu(false, true);

    renderHeader();

    const tabs = ["overview", "channels", "drops", "config", "activity"];
    for (const t of tabs) {
      if (t !== state.tab && !(fromSse && t === "config") && !(t === "config" && options.skipConfig)) {
        state.dirtyTabs.add(t);
      }
    }
    state.dirtyTabs.delete(state.tab);
    renderTabContent(state.tab, options);
  }

  // Modal Focus Trap & Lifecycle
  function getFocusableIn(container) {
    if (!container) return [];
    const nodes = container.querySelectorAll(
      'a[href], button:not(:disabled), input:not(:disabled), textarea:not(:disabled), summary, [tabindex]:not([tabindex="-1"])'
    );
    return Array.from(nodes).filter((n) => !n.hidden && n.offsetParent !== null);
  }

  function openModal(modalId, initialFocusEl, returnFocusEl) {
    closeActiveMenu(false, true);
    const prev = state.modal.open;
    if (prev && prev !== modalId) {
      const prevEl = $(prev);
      if (prevEl) prevEl.hidden = true;
    }
    if (!state.modal.lastFocus) {
      state.modal.lastFocus = returnFocusEl || document.activeElement;
    }
    state.modal.open = modalId;
    document.documentElement.classList.add("has-modal");
    const modal = $(modalId);
    modal.hidden = false;
    window.requestAnimationFrame(() => {
      const target = initialFocusEl && !initialFocusEl.disabled ? initialFocusEl : getFocusableIn(modal)[0];
      if (target && typeof target.focus === "function") target.focus();
    });
  }

  function closeModal(modalId, restoreFocus = true) {
    if (modalId === "auth-modal") {
      clearAuthTimers();
      const tok = $("auth-token-input");
      if (tok) tok.value = "";
    }
    if (modalId === "accounts-modal") {
      state.accountsModal.confirmRemoveId = null;
    }
    const modal = $(modalId);
    if (modal) modal.hidden = true;
    if (state.modal.open === modalId) {
      state.modal.open = null;
      document.documentElement.classList.remove("has-modal");
      const rf = state.modal.lastFocus;
      state.modal.lastFocus = null;
      if (restoreFocus) {
        if (rf && rf.isConnected && rf.offsetParent !== null && typeof rf.focus === "function") {
          rf.focus();
        } else {
          const fallback = state.setupRequired ? $("onboarding-connect-btn") : $("account-switcher-btn");
          if (fallback && fallback.offsetParent !== null) fallback.focus();
        }
      }
    }
  }

  // API actions
  async function fetchAccounts() {
    try {
      const resp = await apiFetch("/api/accounts");
      if (resp.status === 401) {
        showAuth("Session expired. Please sign in again.");
        return false;
      }
      if (!resp.ok) return false;
      const data = await resp.json();
      applyAccountsPayload(data);
      return true;
    } catch (_) {
      return false;
    }
  }

  async function fetchDashboard(opts = {}) {
    const resp = await apiFetch(withAccountQuery("/api/dashboard"));
    if (resp.status === 401) {
      showAuth("Session expired. Please sign in again.");
      return { ok: false, status: 401 };
    }
    if (!resp.ok) {
      if (!opts.silentOnInvalidAccount || (resp.status !== 400 && resp.status !== 404)) {
        showToast(await readErrorMsg(resp, "Failed to load dashboard."));
      }
      return { ok: false, status: resp.status };
    }
    const data = await resp.json();
    state.csrf = data.csrf || state.csrf;
    applyDashboard(data.dashboard);
    return { ok: true, status: resp.status };
  }

  async function fetchEarnings(range) {
    if (state.setupRequired) {
      state.earningsLoading = false;
      state.earnings = { buckets: [] };
      return;
    }
    state.earningsLoading = true;
    renderChartFlat();
    try {
      const resp = await apiFetch(withAccountQuery(`/api/earnings?range=${encodeURIComponent(range)}`));
      if (resp.status === 401) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        state.earnings = { buckets: [], unavailable: true };
      } else {
        state.earnings = await resp.json();
      }
    } catch (_) {
      state.earnings = { buckets: [], unavailable: true };
    } finally {
      state.earningsLoading = false;
      if (document.hidden) {
        state.sig.chart = "";
        state.dirtyTabs.add("overview");
        state.pendingRender = true;
      } else if (state.tab === "overview") {
        renderMetrics();
        renderChartFlat(true);
      } else {
        state.sig.chart = "";
        state.dirtyTabs.add("overview");
      }
    }
  }

  async function fetchConfig() {
    if (state.setupRequired) {
      state.configUnavailable = false;
      state.config = null;
      state.configOriginal = null;
      state.dirty = false;
      $("save-banner").hidden = true;
      return;
    }
    try {
      const resp = await apiFetch(withAccountQuery("/api/config"));
      if (resp.status === 401) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        state.configUnavailable = true;
        state.config = null;
        state.configOriginal = null;
      } else {
        const data = await resp.json();
        const cfgObj = (data && data.config && typeof data.config === "object") ? data.config : data;
        state.configUnavailable = false;
        state.config = JSON.parse(JSON.stringify(cfgObj || {}));
        state.configOriginal = JSON.parse(JSON.stringify(cfgObj || {}));
        state.secretsSet = (data && data.secrets_set && typeof data.secrets_set === "object") ? data.secrets_set : {};
        state.secretEdits = {
          proxy: { value: "", clear: false },
          "discord.webhook_api": { value: "", clear: false },
          "webhook.url": { value: "", clear: false }
        };
        state.dirty = false;
        state.rawJsonDirty = false;
        state.dirtyRestartKeys.clear();
        $("save-banner").hidden = true;
      }
    } catch (_) {
      state.configUnavailable = true;
    }
    if (document.hidden) {
      state.dirtyTabs.add("config");
      state.dirtyTabs.add("overview");
      state.pendingRender = true;
      return;
    }
    if (state.tab === "config") renderConfigTab();
    else state.dirtyTabs.add("config");
    if (state.tab === "overview") renderWatchSlots();
    else state.dirtyTabs.add("overview");
  }

  async function syncChannelConfigFields() {
    if (!state.dirty) {
      await fetchConfig();
      return;
    }
    try {
      const resp = await apiFetch(withAccountQuery("/api/config"));
      if (resp.status === 401) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) return;
      const data = await resp.json();
      const cfgObj = (data && data.config && typeof data.config === "object") ? data.config : data;
      if (!cfgObj || typeof cfgObj !== "object") return;
      const freshStreamers = Array.isArray(cfgObj.streamers) ? JSON.parse(JSON.stringify(cfgObj.streamers)) : [];
      const freshOverrides = (cfgObj.streamer_overrides && typeof cfgObj.streamer_overrides === "object")
        ? JSON.parse(JSON.stringify(cfgObj.streamer_overrides))
        : {};
      if (state.config && typeof state.config === "object") {
        state.config.streamers = JSON.parse(JSON.stringify(freshStreamers));
        state.config.streamer_overrides = JSON.parse(JSON.stringify(freshOverrides));
      }
      if (state.configOriginal && typeof state.configOriginal === "object") {
        state.configOriginal.streamers = JSON.parse(JSON.stringify(freshStreamers));
        state.configOriginal.streamer_overrides = JSON.parse(JSON.stringify(freshOverrides));
      }
      if (data && data.secrets_set && typeof data.secrets_set === "object") {
        state.secretsSet = data.secrets_set;
      }
      recomputeDirtyBanner();
    } catch (_) {}
  }

  async function selectAccount(accountId, opts = {}) {
    const nextId = accountId || null;
    if (!opts.force && nextId === state.selectedAccount) return;
    if (!opts.force && state.dirty) {
      showToast("Save or discard config changes before switching accounts");
      $("save-banner").hidden = false;
      return;
    }
    closeActiveMenu(false, true);
    state.selectedAccount = nextId;
    saveStoredAccount(nextId);
    state.expandedChannel = null;
    state.dropsGameFilter = "";
    state.activeIdx = -1;
    state.pendingRemovedLogins.clear();
    state.events = [];
    state.receivedDashboardEvent = false;
    state.dirty = false;
    state.rawJsonDirty = false;
    state.dirtyRestartKeys.clear();
    $("save-banner").hidden = true;
    state.config = null;
    state.configOriginal = null;
    state.configUnavailable = false;
    for (const k of Object.keys(state.sig)) state.sig[k] = "";
    state.dashboardLoading = true;
    state.earningsLoading = true;
    renderAll();
    if (!nextId) {
      await fetchDashboard();
      if (!state.setupRequired && !state.selectedAccount && state.accounts.length > 0) {
        state.selectedAccount = state.accounts[0].id;
        saveStoredAccount(state.selectedAccount);
        await fetchDashboard();
      }
      openStream();
      if (!state.setupRequired) {
        await Promise.all([
          fetchEarnings(state.range),
          fetchConfig()
        ]);
      } else {
        state.earnings = { buckets: [] };
        state.earningsLoading = false;
      }
      renderAll();
      if (!opts.silent) playSyncSettle();
      return;
    }
    openStream();
    await Promise.all([
      fetchDashboard(),
      fetchEarnings(state.range),
      fetchConfig()
    ]);
    renderAll();
    if (!opts.silent) playSyncSettle();
  }

  async function updateSlots(payload, okMessage) {
    try {
      const resp = await apiFetch(withAccountQuery("/api/slots"), { method: "POST", body: payload });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, "Watch slot update failed."));
        return;
      }
      const resData = await resp.json().catch(() => null);
      if (resData && resData.dashboard) {
        applyDashboard(resData.dashboard);
      } else {
        await fetchDashboard();
      }
      renderAll({ skipConfig: state.dirty });
      showToast(okMessage);
    } catch (_) {
      showToast("Network error while updating watch slots.");
    }
  }

  async function addChannel(login, okMessage) {
    try {
      const resp = await apiFetch(withAccountQuery("/api/channels"), { method: "POST", body: { login } });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return false;
      }
      if (!resp.ok) {
        const msg = await readErrorMsg(resp, `Could not add ${login}.`);
        showToast(msg);
        return false;
      }
      state.pendingRemovedLogins.delete(String(login || "").toLowerCase());
      await fetchDashboard();
      await syncChannelConfigFields();
      renderAll({ skipConfig: state.dirty });
      showToast(okMessage || `Added ${login} to roster`);
      return true;
    } catch (_) {
      showToast("Network error while adding channel.");
      return false;
    }
  }

  async function removeChannel(login) {
    try {
      const resp = await apiFetch(withAccountQuery(`/api/channels/${encodeURIComponent(login)}`), { method: "DELETE" });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, `Could not remove ${login}.`));
        return;
      }
      state.expandedChannel = null;
      state.pendingRemovedLogins.add(String(login || "").toLowerCase());
      await fetchDashboard();
      await syncChannelConfigFields();
      renderAll({ skipConfig: state.dirty });
      showToast(`Removed ${login}`, () => {
        addChannel(login, `Restored ${login}`);
      });
    } catch (_) {
      showToast("Network error while removing channel.");
    }
  }

  async function saveChannelOverride(login, overrideObj, okMessage) {
    try {
      const resp = await apiFetch(withAccountQuery(`/api/channels/${encodeURIComponent(login)}/override`), {
        method: "PUT",
        body: overrideObj
      });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, `Failed to update override for ${login}.`));
        return;
      }
      await syncChannelConfigFields();
      renderChannelsTab();
      showToast(okMessage);
    } catch (_) {
      showToast("Network error while saving channel override.");
    }
  }

  async function requestClaimDrops() {
    const b1 = $("claim-btn");
    const b2 = $("drops-claim-btn");
    b1.disabled = true;
    b2.disabled = true;
    try {
      const resp = await apiFetch(withAccountQuery("/api/actions/claim-drops"), { method: "POST", body: {} });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
      } else if (resp.status === 429) {
        const retry = resp.headers.get("Retry-After") || "60";
        showToast(`Drop claim rate-limited; retry in ${retry}s`);
      } else if (resp.ok) {
        showToast("Drop claim check requested");
      } else {
        showToast(await readErrorMsg(resp, "Drop claim is not active for this configuration."));
      }
    } catch (_) {
      showToast("Network error while requesting drop claim.");
    } finally {
      const blocked = isAccountWatchBlocked();
      b1.disabled = blocked;
      b2.disabled = blocked;
    }
  }

  // Account Lifecycle Actions & Account Manager Modal
  async function setAccountRunning(accountId, start) {
    const endpoint = `/api/accounts/${encodeURIComponent(accountId)}/${start ? "start" : "stop"}`;
    try {
      const resp = await apiFetch(endpoint, { method: "POST", body: {} });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return false;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, `Failed to ${start ? "resume" : "pause"} ${accountId}.`));
        return false;
      }
      const data = await resp.json().catch(() => null);
      if (data && Array.isArray(data.accounts)) applyAccountsPayload(data);
      await fetchDashboard();
      renderAll({ skipConfig: state.dirty });
      if (state.modal.open === "accounts-modal") renderAccountsModal();
      showToast(start ? `Resumed @${accountId}` : `Paused @${accountId}`);
      return true;
    } catch (_) {
      showToast(`Network error while ${start ? "resuming" : "pausing"} account.`);
      return false;
    }
  }

  async function removeManagedAccount(accountId, deleteData) {
    const url = `/api/accounts/${encodeURIComponent(accountId)}?delete_data=${deleteData ? "true" : "false"}`;
    try {
      const resp = await apiFetch(url, { method: "DELETE" });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return false;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, `Could not remove ${accountId}.`));
        return false;
      }
      const data = await resp.json().catch(() => null);
      state.accountsModal.confirmRemoveId = null;
      delete state.accountsModal.deleteDataById[accountId];
      if (data && Array.isArray(data.accounts)) applyAccountsPayload(data);
      else await fetchAccounts();

      const remaining = getManagedAccounts();
      if (state.selectedAccount === accountId) {
        const nextAcc = remaining[0] ? remaining[0].id : null;
        await selectAccount(nextAcc, { force: true, silent: true });
      } else {
        await fetchDashboard();
        renderAll({ skipConfig: state.dirty });
      }
      if (state.modal.open === "accounts-modal") {
        if (remaining.length === 0) closeModal("accounts-modal");
        else renderAccountsModal();
      }
      showToast(deleteData ? `Removed ${accountId} and deleted local data` : `Removed ${accountId}`);
      return true;
    } catch (_) {
      showToast("Network error while removing account.");
      return false;
    }
  }

  function renderAccountsModal() {
    const list = $("accounts-modal-list");
    const accounts = getManagedAccounts();
    $("accounts-modal-counter").textContent = `${accounts.length} / ${state.maxAccounts} accounts`;
    $("accounts-modal-add-btn").disabled = accounts.length >= state.maxAccounts;
    list.replaceChildren();

    if (accounts.length === 0) {
      const emp = el("div", "empty-state");
      emp.appendChild(el("strong", "", "No Twitch accounts connected"));
      emp.appendChild(el("span", "cfg-desc", "Add a Twitch account to begin mining."));
      list.appendChild(emp);
      return;
    }

    for (const acc of accounts) {
      const id = String(acc.id || "");
      const uname = acc.username || id;
      const accState = String(acc.state || (acc.paused ? "paused" : "ready"));
      const meta = getAccountStateMeta(accState);
      const isSelected = id === state.selectedAccount;
      const isPaused = Boolean(acc.paused || accState === "paused" || accState === "stopped");
      const card = el("div", `acct-mgr-card${isSelected ? " is-selected" : ""}`);

      const top = el("div", "acct-mgr-top");
      const idRow = el("div", "acct-mgr-id-row");
      idRow.appendChild(el("span", "acct-mgr-name", `@${uname}`));
      if (acc.username && acc.id && acc.username !== acc.id) {
        idRow.appendChild(el("code", "cfg-key", acc.id));
      }
      idRow.appendChild(renderAccountStateIndicator(meta));
      if (acc.session_encrypted === false) {
        idRow.appendChild(statusPill("pill-warn", "warn", "Unencrypted", false));
      }
      if (isSelected) {
        idRow.appendChild(el("span", "acct-selected-label", "Selected"));
      }
      top.appendChild(idRow);

      const actRow = el("div", "acct-mgr-actions");
      const selBtn = el("button", "key3d key3d-sm", isSelected ? "Active" : "Select");
      selBtn.type = "button";
      selBtn.disabled = isSelected;
      selBtn.addEventListener("click", () => {
        selectAccount(id);
        closeModal("accounts-modal");
      });
      actRow.appendChild(selBtn);

      const reauthBtn = el("button", `key3d key3d-sm${accState === "needs_auth" ? " key3d-primary" : ""}`, "Reconnect");
      reauthBtn.type = "button";
      reauthBtn.addEventListener("click", () => {
        openAuthModal({ mode: "reauth", targetAccount: id, method: "device", autoStart: true, returnFocus: reauthBtn });
      });
      actRow.appendChild(reauthBtn);

      const toggleBtn = el("button", "key3d key3d-sm", isPaused ? "Resume" : "Pause");
      toggleBtn.type = "button";
      toggleBtn.addEventListener("click", async () => {
        toggleBtn.disabled = true;
        await setAccountRunning(id, isPaused);
        toggleBtn.disabled = false;
      });
      actRow.appendChild(toggleBtn);

      const rmBtn = el("button", "key3d key3d-sm key3d-danger", "Remove");
      rmBtn.type = "button";
      rmBtn.addEventListener("click", () => {
        state.accountsModal.confirmRemoveId = state.accountsModal.confirmRemoveId === id ? null : id;
        renderAccountsModal();
      });
      actRow.appendChild(rmBtn);
      top.appendChild(actRow);
      card.appendChild(top);

      const metaLine = el("div", "acct-mgr-meta");
      const telemetryBits = [];
      if (typeof acc.session_points === "number") telemetryBits.push(`${numFmt.format(acc.session_points)} session pts`);
      if (typeof acc.today_points === "number") telemetryBits.push(`${numFmt.format(acc.today_points)} today`);
      if (typeof acc.live_channels === "number" && typeof acc.total_channels === "number") {
        telemetryBits.push(`${acc.live_channels}/${acc.total_channels} channels live`);
      } else if (typeof acc.channels_count === "number") {
        telemetryBits.push(plural(acc.channels_count, "channel", "channels"));
      }
      if (typeof acc.watch_slots_active === "number") telemetryBits.push(`${acc.watch_slots_active}/2 slots`);
      if (typeof acc.active_drops === "number") telemetryBits.push(plural(acc.active_drops, "drop", "drops"));
      if (acc.proxy_in_use) telemetryBits.push(acc.proxy_scheme ? `Proxy (${acc.proxy_scheme})` : "Proxy");
      if (telemetryBits.length === 0) telemetryBits.push(plural(acc.restarts ?? 0, "restart", "restarts"));
      const itemsWrap = el("div", "acct-meta-items");
      telemetryBits.forEach((b) => itemsWrap.appendChild(el("span", "acct-meta-item", b)));
      metaLine.appendChild(itemsWrap);
      if (acc.auth_error) {
        metaLine.appendChild(el("span", "field-error", acc.auth_error));
      }
      card.appendChild(metaLine);

      if (state.accountsModal.confirmRemoveId === id) {
        const box = el("div", "acct-remove-confirm");
        const cbId = `del-data-${id}`;
        const lbl = el("label", "check-row");
        lbl.htmlFor = cbId;
        const cb = document.createElement("input");
        cb.type = "checkbox";
        cb.id = cbId;
        cb.checked = Boolean(state.accountsModal.deleteDataById[id]);
        cb.addEventListener("change", () => {
          state.accountsModal.deleteDataById[id] = cb.checked;
        });
        lbl.appendChild(cb);
        lbl.appendChild(el("span", "", "Also delete saved cookies, config, and earnings history"));
        box.appendChild(lbl);

        const cActs = el("div", "acct-remove-confirm-actions");
        const confirmBtn = el("button", "key3d key3d-sm key3d-danger", "Confirm Remove");
        confirmBtn.type = "button";
        confirmBtn.addEventListener("click", async () => {
          confirmBtn.disabled = true;
          await removeManagedAccount(id, Boolean(state.accountsModal.deleteDataById[id]));
          confirmBtn.disabled = false;
        });
        const cancelBtn = el("button", "key3d key3d-sm", "Cancel");
        cancelBtn.type = "button";
        cancelBtn.addEventListener("click", () => {
          state.accountsModal.confirmRemoveId = null;
          renderAccountsModal();
        });
        cActs.appendChild(confirmBtn);
        cActs.appendChild(cancelBtn);
        box.appendChild(cActs);
        card.appendChild(box);
      }

      list.appendChild(card);
    }
  }

  async function openAccountsModal(returnFocus) {
    state.accountsModal.confirmRemoveId = null;
    renderAccountsModal();
    openModal("accounts-modal", $("accounts-modal-add-btn"), returnFocus);
    const ok = await fetchAccounts();
    if (ok && state.modal.open === "accounts-modal") {
      renderAccountsModal();
    }
  }

  // Connect / Reconnect / Add Account Modal
  function getCopySourceAccount() {
    const accounts = getManagedAccounts();
    if (accounts.length === 0) return null;
    const found = state.selectedAccount ? accounts.find((a) => a && a.id === state.selectedAccount) : null;
    return found || accounts[0];
  }

  function setAuthMethod(method) {
    state.authModal.method = method === "token" ? "token" : "device";
    const isDevice = state.authModal.method === "device";
    $("auth-tab-device").setAttribute("aria-selected", String(isDevice));
    $("auth-tab-token").setAttribute("aria-selected", String(!isDevice));
    $("auth-device-panel").hidden = !isDevice;
    $("auth-token-form").hidden = isDevice;
    if (!isDevice) {
      window.requestAnimationFrame(() => $("auth-token-input").focus());
    }
  }

  function formatCountdown(secs) {
    const clamped = Math.max(0, Math.floor(secs));
    const m = Math.floor(clamped / 60);
    const s = clamped % 60;
    return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")} remaining`;
  }

  function updateDeviceCountdownUi() {
    const flow = state.authModal.flow;
    if (!flow || flow.status !== "pending") return;
    const now = nowUnix();
    const exp = Number(flow.expires_at_unix || 0);
    const started = Number(flow.started_at_unix || now);
    if (exp > 0) {
      const rem = Math.max(0, exp - now);
      const total = Math.max(1, exp - started);
      const frac = Math.max(0, Math.min(1, rem / total));
      $("auth-countdown").textContent = formatCountdown(rem);
      $("auth-progress-fill").style.transform = `scaleX(${frac.toFixed(4)})`;
    } else {
      $("auth-countdown").textContent = "Active";
      $("auth-progress-fill").style.transform = "scaleX(1)";
    }
  }

  function renderDeviceFlowState() {
    const flow = state.authModal.flow;
    const optEl = $("auth-device-options");
    const actEl = $("auth-device-active");
    const cmpEl = $("auth-device-complete");
    const errEl = $("auth-device-error-state");
    optEl.hidden = true;
    actEl.hidden = true;
    cmpEl.hidden = true;
    errEl.hidden = true;

    if (!flow) {
      optEl.hidden = false;
      return;
    }
    const status = String(flow.status || "pending");
    if (status === "pending") {
      actEl.hidden = false;
      $("auth-user-code").textContent = flow.user_code || "----";
      const rawUri = typeof flow.verification_uri === "string" ? flow.verification_uri : "";
      const safeUri = rawUri.startsWith("https://www.twitch.tv/activate")
        ? rawUri
        : "https://www.twitch.tv/activate";
      $("auth-activate-link").href = safeUri;
      $("auth-flow-status").textContent = "Waiting for Twitch approval...";
      updateDeviceCountdownUi();
    } else if (status === "completed") {
      cmpEl.hidden = false;
      const login = flow.discovered_login || flow.account_id || state.authModal.targetAccount || "account";
      $("auth-complete-msg").textContent = `Connected as @${login} — starting miner...`;
    } else {
      errEl.hidden = false;
      const fallback = status === "expired"
        ? "Authorization code expired. Generate a new code to try again."
        : status === "cancelled"
          ? "Authorization cancelled."
          : "Twitch authorization failed.";
      $("auth-device-fail-msg").textContent = flow.error || fallback;
    }
  }

  function currentAuthTargetQuery() {
    if (state.authModal.flow && state.authModal.flow.target) {
      return state.authModal.flow.target;
    }
    return state.authModal.mode === "reauth" && state.authModal.targetAccount
      ? state.authModal.targetAccount
      : "__new__";
  }

  async function completeAuthConnection(nextAccountId, loginLabel) {
    clearAuthTimers();
    await fetchAccounts();
    const targetId = nextAccountId || state.selectedAccount;
    if (targetId) {
      state.selectedAccount = targetId;
      saveStoredAccount(targetId);
    }
    state.setupRequired = false;
    state.expandedChannel = null;
    state.dropsGameFilter = "";
    state.activeIdx = -1;
    state.pendingRemovedLogins.clear();
    state.events = [];
    state.receivedDashboardEvent = false;
    for (const k of Object.keys(state.sig)) state.sig[k] = "";
    openStream();
    await Promise.all([
      fetchDashboard(),
      fetchEarnings(state.range),
      fetchConfig()
    ]);
    renderAll();
    if (loginLabel) showToast(`Connected as @${loginLabel}`);
  }

  function startDevicePolling() {
    clearAuthTimers();
    updateDeviceCountdownUi();
    state.authModal.tickTimer = window.setInterval(() => {
      updateDeviceCountdownUi();
    }, 1000);
    state.authModal.pollTimer = window.setInterval(async () => {
      if (state.modal.open !== "auth-modal" || !state.authModal.flow || state.authModal.flow.status !== "pending") {
        clearAuthTimers();
        return;
      }
      try {
        const target = currentAuthTargetQuery();
        const url = target ? `/api/auth/device/status?target=${encodeURIComponent(target)}` : "/api/auth/device/status";
        const resp = await apiFetch(url);
        if (resp.status === 401) {
          showAuth("Session expired. Please sign in again.");
          return;
        }
        if (!resp.ok) return;
        const data = await resp.json().catch(() => null);
        const nextFlow = data && ("flow" in data) ? data.flow : data;
        if (!nextFlow) {
          clearAuthTimers();
          state.authModal.flow = { status: "expired", error: "Authorization session is no longer active." };
          renderDeviceFlowState();
          return;
        }
        state.authModal.flow = nextFlow;
        renderDeviceFlowState();
        if (nextFlow.status === "completed") {
          const nextAccId = nextFlow.account_id || nextFlow.discovered_login || state.authModal.targetAccount;
          const loginName = nextFlow.discovered_login || nextAccId;
          await completeAuthConnection(nextAccId, loginName);
          state.authModal.autoCloseTimer = window.setTimeout(() => {
            if (state.modal.open === "auth-modal") closeModal("auth-modal");
          }, 900);
        } else if (nextFlow.status !== "pending") {
          clearAuthTimers();
        }
      } catch (_) {}
    }, 2000);
  }

  async function startDeviceAuth() {
    if (state.authModal.starting) return;
    const errEl = $("auth-device-options-error");
    errEl.hidden = true;

    const body = {};
    const mode = state.authModal.mode;
    if (mode === "reauth" && state.authModal.targetAccount) {
      body.account = state.authModal.targetAccount;
    } else {
      const customId = $("auth-device-account-id").value.trim().toLowerCase();
      if (customId) {
        if (!/^[a-z0-9_]{1,25}$/.test(customId)) {
          errEl.textContent = "Custom Account ID must be 1-25 lowercase letters, digits, or underscores.";
          errEl.hidden = false;
          return;
        }
        body.account_id = customId;
      }
      const proxy = $("auth-device-proxy").value.trim();
      if (proxy) body.proxy = proxy;
      if (mode === "add" && $("auth-device-copy-from").checked) {
        const src = getCopySourceAccount();
        if (src && src.id) body.copy_from = src.id;
      }
    }
    if ($("auth-include-predictions").checked) {
      body.include_predictions = true;
    }

    state.authModal.starting = true;
    $("auth-generate-btn").disabled = true;
    try {
      const resp = await apiFetch("/api/auth/device/start", { method: "POST", body });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (resp.status === 429) {
        const retry = resp.headers.get("Retry-After") || "a few";
        const msg = `Rate-limited by server. Try again in ${retry}s.`;
        errEl.textContent = msg;
        errEl.hidden = false;
        if (mode === "reauth") {
          state.authModal.flow = { status: "failed", error: msg };
          renderDeviceFlowState();
        }
        return;
      }
      if (!resp.ok) {
        const msg = await readErrorMsg(resp, "Could not start Twitch Device Login.");
        errEl.textContent = msg;
        errEl.hidden = false;
        if (mode === "reauth") {
          state.authModal.flow = { status: "failed", error: msg };
          renderDeviceFlowState();
        }
        return;
      }
      const data = await resp.json();
      state.authModal.flow = data && data.flow ? data.flow : data;
      renderDeviceFlowState();
      if (state.authModal.flow && state.authModal.flow.status === "pending") {
        startDevicePolling();
      }
    } catch (_) {
      errEl.textContent = "Network error while starting Twitch Device Login.";
      errEl.hidden = false;
    } finally {
      state.authModal.starting = false;
      $("auth-generate-btn").disabled = false;
    }
  }

  async function cancelDeviceAuth() {
    clearAuthTimers();
    const target = currentAuthTargetQuery();
    try {
      await apiFetch("/api/auth/device/cancel", {
        method: "POST",
        body: target ? { target } : {}
      });
    } catch (_) {}
    state.authModal.flow = null;
    if (state.authModal.mode === "reauth") {
      closeModal("auth-modal");
    } else {
      renderDeviceFlowState();
    }
  }

  function openAuthModal({ mode = "onboarding", targetAccount = null, method = "device", autoStart = false, returnFocus = null } = {}) {
    clearAuthTimers();
    state.authModal.mode = mode;
    state.authModal.targetAccount = targetAccount;
    state.authModal.flow = null;

    const accounts = getManagedAccounts();
    const targetObj = targetAccount ? accounts.find((a) => a && a.id === targetAccount) : null;
    const isReauth = mode === "reauth";
    const isAdd = mode === "add";

    if (isReauth) {
      $("auth-modal-title").textContent = `Reconnect ${formatAccountHandle(targetAccount, targetObj && targetObj.username)}`;
      $("auth-modal-badge").textContent = "Re-authorize";
      $("auth-modal-badge").hidden = false;
    } else if (isAdd) {
      $("auth-modal-title").textContent = "Add Twitch Account";
      $("auth-modal-badge").textContent = `${accounts.length} / ${state.maxAccounts}`;
      $("auth-modal-badge").hidden = false;
    } else {
      $("auth-modal-title").textContent = "Connect Twitch Account";
      $("auth-modal-badge").textContent = "First-time setup";
      $("auth-modal-badge").hidden = false;
    }

    const showPromote = isAdd && state.mode === "single";
    $("auth-promote-note").hidden = !showPromote;
    $("auth-token-promote-note").hidden = !showPromote;

    const src = isAdd ? getCopySourceAccount() : null;
    const showCopy = Boolean(isAdd && src && src.id);
    $("auth-device-copy-row").hidden = !showCopy;
    $("auth-token-copy-row").hidden = !showCopy;
    if (showCopy) {
      const copyTxt = `Copy monitored channels & drop defaults from ${formatAccountHandle(src)}`;
      $("auth-device-copy-label").textContent = copyTxt;
      $("auth-token-copy-label").textContent = copyTxt;
      $("auth-device-copy-from").checked = true;
      $("auth-token-copy-from").checked = true;
    }

    $("auth-device-advanced").hidden = isReauth;
    $("auth-token-advanced").hidden = isReauth;
    $("auth-device-advanced").open = false;
    $("auth-token-advanced").open = false;
    const devIdGroup = $("auth-device-account-id").closest(".auth-field-group");
    const tokIdGroup = $("auth-token-account-id").closest(".auth-field-group");
    if (devIdGroup) devIdGroup.hidden = !isAdd;
    if (tokIdGroup) tokIdGroup.hidden = !isAdd;
    $("auth-device-account-id").value = "";
    $("auth-device-proxy").value = "";
    $("auth-include-predictions").checked = false;
    $("auth-token-input").value = "";
    $("auth-token-account-id").value = "";
    $("auth-token-proxy").value = "";
    $("auth-device-options-error").hidden = true;
    $("auth-token-error").hidden = true;

    setAuthMethod(method);

    const targetPending = targetObj && (targetObj.pending_auth || targetObj.active_auth_flow);
    const existingPending = isReauth
      ? (targetPending && targetPending.status === "pending" ? targetPending : null)
      : (state.pendingNewAuth && state.pendingNewAuth.status === "pending" ? state.pendingNewAuth : null);

    if (existingPending) {
      state.authModal.flow = existingPending;
      renderDeviceFlowState();
      openModal("auth-modal", $("auth-copy-code-btn"), returnFocus);
      startDevicePolling();
      return;
    }

    renderDeviceFlowState();
    const focusEl = method === "token" ? $("auth-token-input") : $("auth-generate-btn");
    openModal("auth-modal", focusEl, returnFocus);
    if (autoStart && method === "device") {
      startDeviceAuth();
    }
  }

  function playSyncSettle() {
    if (reducedMotion()) return;
    const targets = [$("slots-grid"), $("kpi-strip"), document.querySelector(".overview-mid"), $("overview-channels-body")?.closest(".panel")].filter(Boolean);
    targets.forEach((node) => {
      node.classList.remove("is-settling", "is-settling-1", "is-settling-2", "is-settling-3", "is-settling-4");
    });
    window.requestAnimationFrame(() => {
      targets.forEach((node, i) => {
        const cls = `is-settling-${Math.min(4, i + 1)}`;
        node.classList.add("is-settling", cls);
        window.setTimeout(() => node.classList.remove("is-settling", cls), 420);
      });
    });
  }

  function openStream() {
    closeStream();
    const es = new EventSource(withAccountQuery("/api/events"));
    state.stream = es;

    es.onopen = () => {
      state.sseReconnectAttempt = 0;
      state.sseConnected = true;
      if (!document.hidden) renderHeader();
      else state.pendingRender = true;
    };

    es.addEventListener("status", (evt) => {
      if (state.receivedDashboardEvent) return;
      try {
        const parsed = JSON.parse(evt.data);
        state.sseReconnectAttempt = 0;
        state.sseConnected = true;
        if (!state.dashboard || typeof state.dashboard !== "object") state.dashboard = {};
        state.dashboard.status = parsed;
        state.dashboardLoading = false;
        renderAll({ fromSse: true });
      } catch (_) {}
    });

    es.addEventListener("dashboard", (evt) => {
      try {
        const parsed = JSON.parse(evt.data);
        state.sseReconnectAttempt = 0;
        state.receivedDashboardEvent = true;
        state.sseConnected = true;
        applyDashboard(parsed);
        renderAll({ fromSse: true });
        if (state.modal.open === "accounts-modal" && !state.accountsModal.confirmRemoveId) {
          renderAccountsModal();
        }
      } catch (_) {}
    });

    es.addEventListener("notify", (evt) => {
      try {
        pushEvent(JSON.parse(evt.data));
      } catch (_) {}
    });

    es.onerror = () => {
      state.sseConnected = false;
      if (!document.hidden) renderHeader();
      else state.pendingRender = true;
      if (es.readyState === EventSource.CLOSED) {
        closeStream();
        scheduleStreamReconnect();
      }
    };
  }

  function scheduleStreamReconnect() {
    if (!state.authenticated || state.sseReconnectTimer) return;
    const delay = SSE_BACKOFF_MS[Math.min(state.sseReconnectAttempt, SSE_BACKOFF_MS.length - 1)];
    state.sseReconnectAttempt += 1;
    state.sseReconnectTimer = window.setTimeout(async () => {
      state.sseReconnectTimer = 0;
      if (!state.authenticated) return;
      try {
        const probe = await apiFetch(withAccountQuery("/api/status"));
        if (probe.status === 401) {
          showAuth("Session expired. Please sign in again.");
          return;
        }
      } catch (_) {
        scheduleStreamReconnect();
        return;
      }
      if (!state.authenticated) return;
      openStream();
    }, delay);
  }

  async function bootstrapSession() {
    state.dashboardLoading = true;
    state.earningsLoading = true;
    try {
      let res = await fetchDashboard({ silentOnInvalidAccount: Boolean(state.selectedAccount) });
      if (!res.ok && state.selectedAccount && (res.status === 400 || res.status === 404)) {
        state.selectedAccount = null;
        saveStoredAccount(null);
        res = await fetchDashboard();
      }
      if (!res.ok) {
        showAuth(res.status === 401 ? "" : "Unable to load miner dashboard.");
        return;
      }
      if (!state.setupRequired && !state.selectedAccount && state.accounts.length > 0) {
        state.selectedAccount = state.accounts[0].id;
        saveStoredAccount(state.selectedAccount);
        const scoped = await fetchDashboard();
        if (!scoped.ok) {
          showAuth(scoped.status === 401 ? "" : "Unable to load selected account.");
          return;
        }
      }
      showConsole();
      renderAll();
      openStream();
      fetchEarnings(state.range);
      fetchConfig();
    } catch (_) {
      showAuth("Connection to local Web UI failed.");
    }
  }

  // Navigation sync across desktop left rail & mobile tabs
  const sideTabs = Array.from(document.querySelectorAll(".side-btn"));
  const mobTabs = Array.from(document.querySelectorAll(".m-tab"));
  function setTab(next) {
    closeActiveMenu(false, true);
    state.tab = next;
    $("view-heading").textContent = TAB_TITLES[next] || "Overview";
    sideTabs.forEach((t) => {
      const act = t.dataset.tab === next;
      t.setAttribute("aria-selected", String(act));
      t.tabIndex = act ? 0 : -1;
      const p = $(`panel-${t.dataset.tab}`);
      if (p) p.hidden = !act;
    });
    mobTabs.forEach((t) => t.setAttribute("aria-selected", String(t.dataset.mtab === next)));
    if (state.dirtyTabs.has(next)) {
      state.dirtyTabs.delete(next);
      renderTabContent(next, { fromSse: false, skipConfig: next === "config" && state.dirty });
    } else if (next === "overview") {
      renderChartFlat();
    }
  }

  sideTabs.forEach((tab, idx) => {
    tab.addEventListener("click", () => setTab(tab.dataset.tab));
    tab.addEventListener("keydown", (e) => {
      if (["ArrowDown", "ArrowUp", "Home", "End"].includes(e.key)) {
        e.preventDefault();
        const ni = e.key === "ArrowDown" ? (idx + 1) % sideTabs.length
          : e.key === "ArrowUp" ? (idx - 1 + sideTabs.length) % sideTabs.length
          : e.key === "Home" ? 0 : sideTabs.length - 1;
        sideTabs[ni].focus();
        setTab(sideTabs[ni].dataset.tab);
      }
    });
  });

  mobTabs.forEach((t) => t.addEventListener("click", () => setTab(t.dataset.mtab)));

  // Auth handlers
  $("login-form").addEventListener("submit", async (evt) => {
    evt.preventDefault();
    const btn = $("login-btn");
    const input = $("password-input");
    const err = $("auth-error");
    err.hidden = true;
    btn.disabled = true;
    try {
      const resp = await apiFetch("/api/login", {
        method: "POST",
        body: { password: input.value },
        withCsrf: false
      });
      if (resp.ok) {
        const data = await resp.json();
        state.csrf = data.csrf || "";
        input.value = "";
        await bootstrapSession();
      } else if (resp.status === 429) {
        const retry = resp.headers.get("Retry-After") || "a few";
        err.textContent = `Too many failed attempts. Try again in ${retry}s.`;
        err.hidden = false;
      } else {
        err.textContent = "Invalid password.";
        err.hidden = false;
      }
    } catch (_) {
      err.textContent = "Network error while signing in.";
      err.hidden = false;
    } finally {
      btn.disabled = false;
    }
  });

  const handleLogout = async () => {
    try {
      await apiFetch("/api/logout", { method: "POST", body: {} });
    } catch (_) {}
    showAuth("");
  };
  $("logout-btn").addEventListener("click", handleLogout);
  $("mobile-logout-btn").addEventListener("click", handleLogout);

  // URL-aware Add Streamer
  const urlIn = $("streamer-url-input");
  const urlPrev = $("url-parse-preview");
  const urlErr = $("url-parse-error");
  urlIn.addEventListener("input", () => {
    urlPrev.replaceChildren();
    urlErr.hidden = true;
    urlIn.removeAttribute("aria-invalid");
    const parsed = parseTwitchLogin(urlIn.value);
    if (parsed.empty) return;
    if (parsed.ok) {
      urlPrev.appendChild(statusPill("pill-live", "check", `Parsed login: ${parsed.login}`, false));
      if (parsed.fromUrl) urlPrev.appendChild(el("span", "", "Extracted directly from Twitch link"));
    } else {
      urlPrev.appendChild(statusPill("pill-warn", "warn", parsed.error, false));
    }
  });

  $("add-streamer-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (state.setupRequired) return;
    const parsed = parseTwitchLogin(urlIn.value);
    if (!parsed.ok) {
      urlIn.setAttribute("aria-invalid", "true");
      urlErr.textContent = parsed.error || "Paste a Twitch channel link or username.";
      urlErr.hidden = false;
      urlIn.focus();
      return;
    }
    if (getChannels().some((c) => c.login === parsed.login)) {
      urlIn.setAttribute("aria-invalid", "true");
      urlErr.textContent = `${parsed.login} is already in your roster.`;
      urlErr.hidden = false;
      urlIn.focus();
      return;
    }
    urlErr.hidden = true;
    urlIn.removeAttribute("aria-invalid");
    const btn = $("add-streamer-btn");
    btn.disabled = true;
    const ok = await addChannel(parsed.login);
    btn.disabled = state.setupRequired;
    if (ok) {
      urlIn.value = "";
      urlPrev.replaceChildren();
    }
  });

  // Account Switcher, Onboarding, Banners & Modal controls
  [$("account-switcher-btn"), $("account-switcher-mobile-btn")].forEach((btn) => {
    btn.addEventListener("click", () => openAccountSwitcherMenu(btn));
    btn.addEventListener("keydown", (e) => {
      const isOpen = activeMenu && activeMenu.trigger === btn;
      if (!isOpen) {
        if (e.key === "ArrowDown" || e.key === "ArrowUp" || e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          openAccountSwitcherMenu(btn);
        }
        return;
      }
      handleMenuKeydown(e, btn);
    });
  });

  $("onboarding-connect-btn").addEventListener("click", () => {
    openAuthModal({ mode: "onboarding", method: "device", returnFocus: $("onboarding-connect-btn") });
  });
  $("onboarding-token-btn").addEventListener("click", () => {
    openAuthModal({ mode: "onboarding", method: "token", returnFocus: $("onboarding-token-btn") });
  });

  $("auth-alert-btn").addEventListener("click", () => {
    const target = $("auth-alert-btn").dataset.targetAccount || state.selectedAccount;
    openAuthModal({ mode: "reauth", targetAccount: target, method: "device", autoStart: true, returnFocus: $("auth-alert-btn") });
  });
  $("paused-resume-btn").addEventListener("click", async () => {
    if (!state.selectedAccount) return;
    const btn = $("paused-resume-btn");
    btn.disabled = true;
    await setAccountRunning(state.selectedAccount, true);
    btn.disabled = false;
  });

  $("overview-manage-accounts-btn").addEventListener("click", () => openAccountsModal($("overview-manage-accounts-btn")));
  $("overview-add-account-btn").addEventListener("click", () => {
    openAuthModal({ mode: "add", method: "device", returnFocus: $("overview-add-account-btn") });
  });

  $("accounts-modal-close").addEventListener("click", () => closeModal("accounts-modal"));
  $("accounts-modal-add-btn").addEventListener("click", () => {
    openAuthModal({ mode: "add", method: "device", returnFocus: $("accounts-modal-add-btn") });
  });
  $("accounts-modal").addEventListener("click", (e) => {
    if (e.target === $("accounts-modal")) closeModal("accounts-modal");
  });

  $("auth-modal-close").addEventListener("click", () => closeModal("auth-modal"));
  $("auth-modal").addEventListener("click", (e) => {
    if (e.target === $("auth-modal")) closeModal("auth-modal");
  });

  document.querySelectorAll("[data-auth-method]").forEach((btn) => {
    btn.addEventListener("click", () => setAuthMethod(btn.dataset.authMethod));
  });
  $("auth-generate-btn").addEventListener("click", startDeviceAuth);
  $("auth-retry-btn").addEventListener("click", () => {
    state.authModal.flow = null;
    startDeviceAuth();
  });
  $("auth-fail-back-btn").addEventListener("click", () => {
    state.authModal.flow = null;
    if (state.authModal.mode === "reauth") closeModal("auth-modal");
    else renderDeviceFlowState();
  });
  $("auth-cancel-btn").addEventListener("click", cancelDeviceAuth);

  $("auth-copy-code-btn").addEventListener("click", async () => {
    const code = $("auth-user-code").textContent || "";
    if (!code || code === "----") return;
    let copied = false;
    if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
      try {
        await navigator.clipboard.writeText(code);
        copied = true;
      } catch (_) {}
    }
    if (!copied) {
      const ta = document.createElement("textarea");
      ta.value = code;
      ta.setAttribute("readonly", "");
      ta.className = "sr-only";
      document.body.appendChild(ta);
      ta.select();
      try { copied = document.execCommand("copy"); } catch (_) {}
      ta.remove();
    }
    if (copied) {
      const btn = $("auth-copy-code-btn");
      btn.textContent = "Copied";
      window.setTimeout(() => {
        if (btn.isConnected) btn.textContent = "Copy Code";
      }, 1800);
    }
  });

  $("auth-token-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    if (state.authModal.importing) return;
    const tokIn = $("auth-token-input");
    const errEl = $("auth-token-error");
    errEl.hidden = true;
    const token = tokIn.value.trim();
    if (!token) {
      errEl.textContent = "Paste your Twitch OAuth token to continue.";
      errEl.hidden = false;
      tokIn.focus();
      return;
    }

    const body = { token };
    const mode = state.authModal.mode;
    if (mode === "reauth" && state.authModal.targetAccount) {
      body.account = state.authModal.targetAccount;
    } else {
      const customId = $("auth-token-account-id").value.trim().toLowerCase();
      if (customId) {
        if (!/^[a-z0-9_]{1,25}$/.test(customId)) {
          errEl.textContent = "Custom Account ID must be 1-25 lowercase letters, digits, or underscores.";
          errEl.hidden = false;
          return;
        }
        body.account_id = customId;
      }
      const proxy = $("auth-token-proxy").value.trim();
      if (proxy) body.proxy = proxy;
      if (mode === "add" && $("auth-token-copy-from").checked) {
        const src = getCopySourceAccount();
        if (src && src.id) body.copy_from = src.id;
      }
    }

    state.authModal.importing = true;
    $("auth-import-btn").disabled = true;
    try {
      const resp = await apiFetch("/api/auth/import-token", { method: "POST", body });
      tokIn.value = "";
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        errEl.textContent = await readErrorMsg(resp, "Token validation failed.");
        errEl.hidden = false;
        return;
      }
      const res = await resp.json();
      if (res.client_id_warning) {
        showToast(typeof res.client_id_warning === "string"
          ? res.client_id_warning
          : "Token belongs to a different Twitch client ID; some requests may be rejected.");
      }
      const nextId = res.account_id || res.login || state.authModal.targetAccount;
      const loginName = res.login || nextId;
      await completeAuthConnection(nextId, loginName);
      closeModal("auth-modal");
    } catch (_) {
      tokIn.value = "";
      errEl.textContent = "Network error while validating token.";
      errEl.hidden = false;
    } finally {
      tokIn.value = "";
      state.authModal.importing = false;
      $("auth-import-btn").disabled = false;
    }
  });

  document.addEventListener("keydown", (e) => {
    if (!state.modal.open) return;
    if (e.key === "Escape") {
      if (activeMenu) {
        e.preventDefault();
        closeActiveMenu(true, false);
        return;
      }
      e.preventDefault();
      closeModal(state.modal.open);
      return;
    }
    if (e.key === "Tab") {
      const modalEl = $(state.modal.open);
      const focusable = getFocusableIn(modalEl);
      if (focusable.length === 0) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (e.shiftKey && document.activeElement === first) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && document.activeElement === last) {
        e.preventDefault();
        first.focus();
      }
    }
  });

  // Top & overview controls
  $("goto-channels-btn").addEventListener("click", () => setTab("channels"));
  $("swap-slots-btn").addEventListener("click", () => updateSlots({ action: "swap" }, "Swapped Slot 1 and Slot 2"));
  $("auto-slots-btn").addEventListener("click", () => updateSlots({ action: "auto" }, "Both Watch Slots returned to Auto priority"));

  $("sync-btn").addEventListener("click", async () => {
    if (state.dashboardLoading || state.setupRequired) return;
    const syncBtn = $("sync-btn");
    syncBtn.disabled = true;
    state.dashboardLoading = true;
    renderWatchSlots();
    renderMetrics();
    renderVitals();
    renderOverviewChannels();
    try {
      await apiFetch(withAccountQuery("/api/actions/reload-config"), { method: "POST", body: {} });
      const res = await fetchDashboard();
      await fetchEarnings(state.range);
      if (!state.dirty) await fetchConfig();
      if (res && res.ok) {
        renderAll({ skipConfig: state.dirty });
        playSyncSettle();
        const hostName = getHost().hostname || getHost().host || "node";
        showToast(`Synced live telemetry from ${hostName}`);
      }
    } catch (_) {
      state.dashboardLoading = false;
      renderAll({ skipConfig: state.dirty });
      showToast("Sync failed");
    } finally {
      syncBtn.disabled = state.setupRequired || state.dashboardLoading;
    }
  });

  $("claim-btn").addEventListener("click", requestClaimDrops);
  $("drops-claim-btn").addEventListener("click", requestClaimDrops);
  $("theme-btn").addEventListener("click", toggleTheme);
  $("auth-theme-btn").addEventListener("click", toggleTheme);

  $("save-btn").addEventListener("click", async () => {
    if (!state.config || state.setupRequired) return;
    if (state.cfgSub === "json" && state.rawJsonDirty) {
      showToast("Click 'Validate & Apply' in Raw JSON before saving.");
      return;
    }
    const btn = $("save-btn");
    btn.disabled = true;
    try {
      const payload = buildConfigPayloadForSave();
      const resp = await apiFetch(withAccountQuery("/api/config"), { method: "PUT", body: payload });
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
        return;
      }
      if (!resp.ok) {
        showToast(await readErrorMsg(resp, "Failed to save configuration."));
        return;
      }
      const resData = await resp.json().catch(() => null);
      const restartKeys = resData && Array.isArray(resData.restart_keys)
        ? resData.restart_keys
        : Array.from(state.dirtyRestartKeys);
      const needsRestart = restartKeys.length > 0;
      await fetchConfig();
      await fetchDashboard();
      renderAll();
      showToast(needsRestart
        ? `Saved config.json (${restartKeys.join(", ")} require restart)`
        : "Saved config.json atomically — live reload queued");
    } catch (_) {
      showToast("Network error while saving configuration.");
    } finally {
      btn.disabled = false;
    }
  });

  $("discard-btn").addEventListener("click", async () => {
    await fetchConfig();
    renderAll();
    showToast("Discarded unsaved edits");
  });

  document.querySelectorAll("[data-chart-style]").forEach((b) => {
    b.addEventListener("click", () => {
      state.chartStyle = b.dataset.chartStyle;
      state.activeIdx = -1;
      document.querySelectorAll("[data-chart-style]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
      renderChartFlat(true);
    });
  });

  document.querySelectorAll("[data-range]").forEach((b) => {
    b.addEventListener("click", () => {
      state.range = b.dataset.range;
      state.activeIdx = -1;
      document.querySelectorAll("[data-range]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
      fetchEarnings(state.range);
    });
  });

  document.querySelectorAll("[data-ch-filter]").forEach((b) => {
    b.addEventListener("click", () => {
      state.chFilter = b.dataset.chFilter;
      document.querySelectorAll("[data-ch-filter]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
      renderChannelsTab();
    });
  });

  document.querySelectorAll("[data-ch-sort]").forEach((b) => {
    b.addEventListener("click", () => {
      cycleChannelSort(b.dataset.chSort);
    });
  });
  syncChannelSortHeaders();

  $("channel-search").addEventListener("input", (e) => {
    state.chSearch = e.target.value;
    renderChannelsTab();
  });

  document.querySelectorAll("[data-cfg-sub]").forEach((b) => {
    b.addEventListener("click", () => {
      state.cfgSub = b.dataset.cfgSub;
      if (state.cfgSub !== "json") state.rawJsonDirty = false;
      document.querySelectorAll("[data-cfg-sub]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
      renderConfigTab();
    });
  });

  $("cfg-show-keys").addEventListener("change", (e) => {
    state.showConfigKeys = Boolean(e.target.checked);
    $("cfg-sub-body").classList.toggle("show-cfg-keys", state.showConfigKeys);
  });

  document.querySelectorAll("[data-feed-filter]").forEach((b) => {
    b.addEventListener("click", () => {
      state.feedFilter = b.dataset.feedFilter;
      document.querySelectorAll("[data-feed-filter]").forEach((x) => x.setAttribute("aria-pressed", String(x === b)));
      renderActivityTab();
    });
  });

  if (typeof ResizeObserver !== "undefined") {
    let lastW = 0;
    new ResizeObserver(() => {
      if (document.hidden || state.tab !== "overview") return;
      const well = $("chart-well");
      if (!well) return;
      const w = Math.round(well.getBoundingClientRect().width || 0);
      if (w > 0 && Math.abs(w - lastW) > 10) {
        lastW = w;
        renderChartFlat();
      }
    }).observe($("chart-well"));
  }

  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && state.authenticated && state.pendingRender) {
      state.pendingRender = false;
      renderAll({ fromSse: true });
    }
  });

  initTheme();
  bootstrapSession();
})();
