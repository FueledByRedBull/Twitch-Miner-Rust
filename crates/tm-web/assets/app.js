(() => {
  "use strict";

  const state = {
    csrf: "",
    status: null,
    events: [],
    filter: "all",
    stream: null,
  };

  const $ = (id) => document.getElementById(id);

  function fmtInt(value) {
    if (typeof value !== "number" || !Number.isFinite(value)) return "0";
    return value.toLocaleString();
  }

  function fmtAge(unix) {
    if (typeof unix !== "number" || unix <= 0) return "n/a";
    const diff = Math.max(0, Math.floor(Date.now() / 1000) - unix);
    if (diff < 60) return `${diff}s ago`;
    if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
    if (diff < 86400) return `${Math.floor(diff / 3600)}h ${Math.floor((diff % 3600) / 60)}m ago`;
    return `${Math.floor(diff / 86400)}d ago`;
  }

  function fmtDuration(seconds) {
    if (typeof seconds !== "number" || seconds < 0) return "0m";
    const d = Math.floor(seconds / 86400);
    const h = Math.floor((seconds % 86400) / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    if (d > 0) return `${d}d ${h}h`;
    if (h > 0) return `${h}h ${m}m`;
    return `${m}m`;
  }

  function fmtClock(unix) {
    const date = unix ? new Date(unix * 1000) : new Date();
    return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function toast(message) {
    const region = $("toast-region");
    const item = el("div", "toast", message);
    region.appendChild(item);
    window.setTimeout(() => item.remove(), 3400);
  }

  function showAuth(message) {
    closeStream();
    state.csrf = "";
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
    $("auth-gate").hidden = true;
    $("console").hidden = false;
  }

  function setSseState(mode, label) {
    const pill = $("sse-pill");
    pill.classList.remove("is-live", "is-reconnecting");
    if (mode === "live") pill.classList.add("is-live");
    if (mode === "reconnecting") pill.classList.add("is-reconnecting");
    $("sse-label").textContent = label;
  }

  function renderStatus(s) {
    if (!s || typeof s !== "object") return;
    state.status = s;

    const dot = $("status-dot");
    dot.classList.remove("is-ready", "is-degraded", "is-bad");
    if (s.state === "ready") dot.classList.add("is-ready");
    else if (s.state === "degraded") dot.classList.add("is-degraded");
    else dot.classList.add("is-bad");

    const rev = s.revision ? ` · ${s.revision.slice(0, 7)}` : "";
    $("brand-meta").textContent = `v${s.version || "?"}${rev} · ${s.state || "unknown"} · heartbeat ${fmtAge(s.heartbeat_at_unix)}`;

    const earnings = s.earnings || {};
    $("kpi-session-points").textContent =
      typeof earnings.session_points === "number" ? fmtInt(earnings.session_points) : "n/a";
    $("kpi-today-points").textContent =
      typeof earnings.today_points === "number"
        ? `Today: ${fmtInt(earnings.today_points)}`
        : "Today: n/a";

    const counters = s.counters || {};
    $("kpi-claims").textContent = fmtInt(counters.claims ?? 0);
    $("kpi-bets").textContent = `Bets: ${fmtInt(counters.bets ?? 0)} · Refreshes: ${fmtInt(counters.successful_refreshes ?? 0)}`;

    const es = s.eventsub;
    const ps = s.pubsub;
    const esText = es ? `ES ${es.active_subscriptions}/${es.planned_subscriptions}` : "ES idle";
    let psAck = 0;
    let psCfg = 0;
    if (ps && Array.isArray(ps.capabilities)) {
      for (const cap of ps.capabilities) {
        psAck += cap.acknowledged_topics || 0;
        psCfg += cap.configured_topics || 0;
      }
    }
    const psText = ps ? `PS ${psAck}/${psCfg}` : "PS idle";
    $("kpi-transports").textContent = `${esText} · ${psText}`;
    $("kpi-reconnects").textContent = `Reconnects: ${fmtInt(counters.reconnects ?? 0)}`;

    const uptimeSec =
      typeof s.started_at_unix === "number"
        ? Math.max(0, Math.floor(Date.now() / 1000) - s.started_at_unix)
        : null;
    $("kpi-uptime").textContent = fmtDuration(uptimeSec);
    const net = s.network || {};
    $("kpi-network").textContent = net.proxy_in_use
      ? `Proxy (${net.proxy_scheme || "enabled"})`
      : "Direct connection";

    renderAccounts(s.accounts);
    renderWatchSlots(s.watch_slots, counters);
    renderDrops(counters.drop_progress, s.drops_benched, s.rewards);
    renderTasks(s.tasks);
    renderAuxBadges(s);
  }

  function renderAccounts(accounts) {
    const section = $("accounts-section");
    const list = $("accounts-list");
    list.replaceChildren();
    if (!Array.isArray(accounts) || accounts.length === 0) {
      section.hidden = true;
      return;
    }
    section.hidden = false;
    $("accounts-count").textContent = `${accounts.length} configured`;
    for (const acc of accounts) {
      const chip = el("div", "account-chip");
      const row = el("div", "account-row");
      row.appendChild(el("span", "account-id", acc.id));
      const badgeCls =
        acc.state === "ready" ? "badge badge-ok" : acc.state === "restarting" ? "badge badge-warn" : "badge badge-bad";
      row.appendChild(el("span", badgeCls, acc.state));
      chip.appendChild(row);
      const detail = `Restarts: ${acc.restarts ?? 0}${acc.last_exit_class ? ` · ${acc.last_exit_class}` : ""}`;
      chip.appendChild(el("span", "slot-detail", detail));
      list.appendChild(chip);
    }
  }

  function renderWatchSlots(slots, counters) {
    const list = $("slots-list");
    list.replaceChildren();
    $("playback-meta").textContent = `Preflights: ${fmtInt(counters.playback_full_preflights ?? 0)} · Cached: ${fmtInt(counters.playback_cached_ticks ?? 0)}`;

    if (!Array.isArray(slots) || slots.length === 0) {
      list.appendChild(el("p", "empty-note", "No active watch slots reported."));
      return;
    }
    for (const slot of slots) {
      const card = el("div", "slot-row");
      const top = el("div", "slot-top");
      const label = slot.selected
        ? `Slot ${slot.slot + 1} · ${slot.channel_key || "channel"}`
        : `Slot ${slot.slot + 1} · Idle`;
      top.appendChild(el("span", "slot-name", label));
      const prog = String(slot.progress || "idle").replace(/_/g, " ");
      const badgeCls =
        slot.progress === "earning"
          ? "badge badge-ok"
          : slot.progress === "stalled" || slot.progress === "first_credit_overdue"
            ? "badge badge-warn"
            : "badge";
      top.appendChild(el("span", badgeCls, slot.selected ? prog : "idle"));
      card.appendChild(top);
      const bits = [];
      if (slot.selection_reason) bits.push(slot.selection_reason);
      if (slot.last_accepted_watch_unix) bits.push(`watch ${fmtAge(slot.last_accepted_watch_unix)}`);
      if (slot.consecutive_failures > 0) bits.push(`${slot.consecutive_failures} failures`);
      card.appendChild(el("span", "slot-detail", bits.join(" · ") || "Standing by"));
      list.appendChild(card);
    }
  }

  function renderDrops(drops, benched, rewards) {
    const list = $("drops-list");
    list.replaceChildren();
    const items = Array.isArray(drops) ? drops : [];
    $("drops-meta").textContent = items.length ? `${items.length} tracked` : "No active drops";

    if (items.length === 0) {
      list.appendChild(el("p", "empty-note", "No Drop campaigns currently in progress."));
    } else {
      for (const drop of items) {
        const wrap = el("div", "drop-item");
        const head = el("div", "drop-head");
        const left = el("div");
        left.appendChild(el("div", "drop-title", drop.reward_name || drop.drop_key));
        if (drop.campaign_name) {
          left.appendChild(el("div", "drop-campaign", drop.campaign_name));
        }
        head.appendChild(left);
        const cur = Number(drop.current_minutes_watched || 0);
        const req = Math.max(1, Number(drop.required_minutes_watched || 1));
        const pct = Math.min(100, Math.round((cur / req) * 100));
        head.appendChild(
          el("span", "drop-mins", drop.is_claimed ? "Claimed" : `${cur}/${req}m (${pct}%)`)
        );
        wrap.appendChild(head);
        const track = el("div", "progress-track");
        const fill = el("div", drop.is_claimed ? "progress-fill is-claimed" : "progress-fill");
        fill.style.width = `${drop.is_claimed ? 100 : pct}%`;
        track.appendChild(fill);
        wrap.appendChild(track);
        list.appendChild(wrap);
      }
    }

    const benchedBlock = $("benched-block");
    const benchedList = $("benched-list");
    benchedList.replaceChildren();
    if (Array.isArray(benched) && benched.length > 0) {
      benchedBlock.hidden = false;
      for (const b of benched) {
        benchedList.appendChild(
          el("span", "badge badge-warn", `${b.channel} · strikes ${b.strikes}`)
        );
      }
    } else {
      benchedBlock.hidden = true;
    }

    const rewardsBlock = $("rewards-block");
    if (rewards && typeof rewards === "object") {
      rewardsBlock.hidden = false;
      const steerBit = rewards.steering_enabled
        ? ` · Steering active (${rewards.steering_targets ?? 0})`
        : "";
      $("rewards-summary").textContent =
        `Tracked quests: ${rewards.tracked ?? 0} · Completed today: ${rewards.completed_today ?? 0} · Badges observed: ${rewards.badges_owned ?? 0}${steerBit}`;
    } else {
      rewardsBlock.hidden = true;
    }
  }

  function renderTasks(tasks) {
    const body = $("tasks-body");
    body.replaceChildren();
    const list = Array.isArray(tasks) ? tasks : [];
    const failing = list.filter((t) => (t.consecutive_failures || 0) > 0).length;
    $("tasks-meta").textContent = failing > 0 ? `${list.length} tasks · ${failing} with failures` : `${list.length} tasks healthy`;

    for (const task of list) {
      const tr = document.createElement("tr");
      tr.appendChild(el("td", "task-name", task.name));
      tr.appendChild(el("td", "", fmtAge(task.last_success_unix)));
      const failTd = document.createElement("td");
      const fails = task.consecutive_failures || 0;
      failTd.appendChild(
        el("span", fails === 0 ? "badge badge-ok" : "badge badge-warn", String(fails))
      );
      tr.appendChild(failTd);
      tr.appendChild(el("td", "slot-detail", task.last_error_class || "OK"));
      body.appendChild(tr);
    }
  }

  function renderAuxBadges(s) {
    const row = $("aux-badges");
    row.replaceChildren();
    const reload = s.config_reload || {};
    if (Array.isArray(reload.needs_restart) && reload.needs_restart.length > 0) {
      row.appendChild(
        el("span", "badge badge-warn", `Restart needed: ${reload.needs_restart.join(", ")}`)
      );
    }
    if (s.integrity_helper) {
      const ih = s.integrity_helper;
      const nowSec = Math.floor(Date.now() / 1000);
      if (!ih.configured && (ih.refusals || 0) > 0) {
        const op = ih.last_refusal_operation ? ` (${ih.last_refusal_operation})` : "";
        row.appendChild(
          el("span", "badge badge-warn", `Integrity refusals: ${ih.refusals}${op} · no helper`)
        );
      } else if (ih.configured && (ih.consecutive_failures || 0) > 0) {
        const cls = ih.last_error_class ? `: ${ih.last_error_class}` : "";
        row.appendChild(
          el("span", "badge badge-warn", `Integrity helper failing (${ih.consecutive_failures}${cls})`)
        );
      } else if (ih.configured && ih.token_expires_at_unix && ih.token_expires_at_unix > nowSec + 60) {
        row.appendChild(
          el("span", "badge badge-ok", `Integrity token active · ${ih.renewals ?? 0} renewals`)
        );
      } else if (ih.configured) {
        row.appendChild(
          el("span", "badge", `Integrity helper: ${ih.renewals ?? 0} renewals (${ih.last_outcome || "idle"})`)
        );
      }
    }
    if (s.drop_diagnostics) {
      const dd = s.drop_diagnostics;
      if ((dd.unfinishable || 0) > 0) {
        row.appendChild(
          el("span", "badge badge-warn", `Unfinishable drops skipped: ${dd.unfinishable}`)
        );
      }
      if ((dd.unlinked_skipped || 0) > 0) {
        row.appendChild(
          el("span", "badge badge-warn", `Unlinked campaigns skipped: ${dd.unlinked_skipped}`)
        );
      }
      if ((dd.unlinked_farming || 0) > 0) {
        row.appendChild(
          el("span", "badge badge-warn", `Unlinked campaigns farming: ${dd.unlinked_farming}`)
        );
      }
      if ((dd.precondition_ready_to_claim || 0) > 0) {
        row.appendChild(
          el("span", "badge badge-warn", `Prerequisite drops ready to claim: ${dd.precondition_ready_to_claim}`)
        );
      }
      if ((dd.precondition_blocked || 0) > 0) {
        row.appendChild(
          el("span", "badge badge-warn", `Precondition-blocked drops: ${dd.precondition_blocked}`)
        );
      }
    }
    if (s.earnings && s.earnings.earnings_stall) {
      row.appendChild(el("span", "badge badge-warn", "Earnings stall"));
    }
    if (s.earnings && s.earnings.drops_stall) {
      row.appendChild(el("span", "badge badge-warn", "Drops stall"));
    }
  }

  function classifyEvent(name) {
    const lower = String(name || "").toLowerCase();
    if (lower.includes("drop") || lower.includes("reward") || lower.includes("badge")) return "drops";
    return "system";
  }

  function renderFeed() {
    const list = $("feed-list");
    list.replaceChildren();
    const filtered = state.events.filter(
      (ev) => state.filter === "all" || classifyEvent(ev.event) === state.filter
    );
    if (filtered.length === 0) {
      list.appendChild(el("li", "empty-note", "Waiting for live notifications."));
      return;
    }
    for (const ev of filtered) {
      const li = el("li", "feed-item");
      const meta = el("div", "feed-meta");
      meta.appendChild(el("span", "", ev.event || "event"));
      meta.appendChild(el("span", "", fmtClock(ev.timestamp_unix)));
      li.appendChild(meta);
      li.appendChild(el("div", "feed-msg", ev.message || ""));
      list.appendChild(li);
    }
  }

  function pushEvent(ev) {
    state.events.unshift(ev);
    if (state.events.length > 80) state.events.length = 80;
    renderFeed();
  }

  function closeStream() {
    if (state.stream) {
      state.stream.close();
      state.stream = null;
    }
  }

  function openStream() {
    closeStream();
    setSseState("reconnecting", "Connecting");
    const es = new EventSource("/api/events");
    state.stream = es;

    es.onopen = () => setSseState("live", "Live");

    es.addEventListener("status", (evt) => {
      try {
        renderStatus(JSON.parse(evt.data));
        setSseState("live", "Live");
      } catch (_) {}
    });

    es.addEventListener("notify", (evt) => {
      try {
        pushEvent(JSON.parse(evt.data));
      } catch (_) {}
    });

    es.onerror = () => {
      setSseState("reconnecting", "Reconnecting");
      if (es.readyState === EventSource.CLOSED) {
        bootstrapSession();
      }
    };
  }

  async function postJson(url, body, withCsrf) {
    const headers = { "Content-Type": "application/json" };
    if (withCsrf && state.csrf) {
      headers["X-TM-CSRF"] = state.csrf;
    }
    return fetch(url, {
      method: "POST",
      credentials: "same-origin",
      headers,
      body: JSON.stringify(body || {}),
    });
  }

  async function bootstrapSession() {
    try {
      const resp = await fetch("/api/status", { credentials: "same-origin" });
      if (resp.status === 401) {
        showAuth("");
        return;
      }
      if (!resp.ok) {
        showAuth("Unable to load miner status.");
        return;
      }
      const data = await resp.json();
      state.csrf = data.csrf || "";
      renderStatus(data.status);
      renderFeed();
      showConsole();
      openStream();
    } catch (_) {
      showAuth("Connection to local Web UI failed.");
    }
  }

  $("login-form").addEventListener("submit", async (evt) => {
    evt.preventDefault();
    const btn = $("login-btn");
    const input = $("password-input");
    const err = $("auth-error");
    err.hidden = true;
    btn.disabled = true;
    try {
      const resp = await postJson("/api/login", { password: input.value }, false);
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

  $("reload-btn").addEventListener("click", async () => {
    const btn = $("reload-btn");
    btn.disabled = true;
    try {
      const resp = await postJson("/api/actions/reload-config", {}, true);
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
      } else if (resp.ok) {
        toast("Config reload check requested.");
      } else {
        toast("Reload request could not be queued.");
      }
    } finally {
      btn.disabled = false;
    }
  });

  $("drops-btn").addEventListener("click", async () => {
    const btn = $("drops-btn");
    btn.disabled = true;
    try {
      const resp = await postJson("/api/actions/claim-drops", {}, true);
      if (resp.status === 401 || resp.status === 403) {
        showAuth("Session expired. Please sign in again.");
      } else if (resp.status === 429) {
        const retry = resp.headers.get("Retry-After") || "60";
        toast(`Drop claim rate-limited; retry in ${retry}s.`);
      } else if (resp.ok) {
        toast("Drop claim check requested.");
      } else {
        toast("Drop claim is not active for this configuration.");
      }
    } finally {
      btn.disabled = false;
    }
  });

  $("logout-btn").addEventListener("click", async () => {
    try {
      await postJson("/api/logout", {}, true);
    } catch (_) {}
    showAuth("");
  });

  $("theme-btn").addEventListener("click", () => {
    const root = document.documentElement;
    const current = root.getAttribute("data-theme");
    const prefersDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    const next = current ? (current === "dark" ? "light" : "dark") : prefersDark ? "light" : "dark";
    root.setAttribute("data-theme", next);
  });

  document.querySelectorAll(".seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".seg-btn").forEach((other) => {
        other.classList.remove("is-active");
        other.setAttribute("aria-selected", "false");
      });
      btn.classList.add("is-active");
      btn.setAttribute("aria-selected", "true");
      state.filter = btn.getAttribute("data-filter") || "all";
      renderFeed();
    });
  });

  bootstrapSession();
})();
