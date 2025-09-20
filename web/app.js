const $ = (sel) => document.querySelector(sel);
const tape = $("#tape");
const bidVal = $("#bidVal");
const askVal = $("#askVal");
const spreadVal = $("#spreadVal");
const levelSelect = $("#levelSelect");
const symbolInput = $("#symbolInput");
const statusPill = $("#status");
const connectBtn = $("#connectBtn");
const stopBtn = $("#stopBtn");
const clearBtn = $("#clearBtn");
const silentCheck = $("#silentCheck");

let levels = [];
let ws = null;
let currentSilent = false;
let historyLimit = 1000;
let lastBid = null;
let lastAsk = null;

// ---- Audio (DOM fallback references still present in HTML) ----
const sAboveAsk = $("#sndAboveAsk");
const sBelowBid = $("#sndBelowBid");
const sBetween  = $("#sndBetween");
const sBuy      = $("#sndBuy");
const sSell     = $("#sndSell");
const sU        = $("#sndU");
const sD        = $("#sndD");

const AUDIO_URLS = {
  above_ask: "/sounds/above_ask.wav",
  below_bid: "/sounds/below_bid.wav",
  between   : "/sounds/between_bid_ask.wav",
  buy       : "/sounds/buy.wav",
  sell      : "/sounds/sell.wav",
  u         : "/sounds/letter_u.wav",
  d         : "/sounds/letter_d.wav",
};

const DOM_SAMPLES = {
  above_ask: sAboveAsk,
  below_bid: sBelowBid,
  between  : sBetween,
  buy      : sBuy,
  sell     : sSell,
  u        : sU,
  d        : sD,
};

// ---- Per-tab storage (sessionStorage) + one-time migration ----
const TABSTORE = window.sessionStorage;
const LEGACY = window.localStorage;
const STORE = {
  symbol: "ts.symbol",
  levelLabel: "ts.levelLabel",
  silent: "ts.silent",
  migrated: "ts.migratedToSession",
};

function migrateFromLocalStorageOnce() {
  if (TABSTORE.getItem(STORE.migrated) === "1") return;
  const sym = LEGACY.getItem(STORE.symbol);
  const lab = LEGACY.getItem(STORE.levelLabel);
  const sil = LEGACY.getItem(STORE.silent);
  if (sym !== null) TABSTORE.setItem(STORE.symbol, sym);
  if (lab !== null) TABSTORE.setItem(STORE.levelLabel, lab);
  if (sil !== null) TABSTORE.setItem(STORE.silent, sil);
  TABSTORE.setItem(STORE.migrated, "1");
}

// =====================
// Low-latency AudioEngine
// =====================
class AudioEngine {
  constructor(urlMap) {
    this.urlMap = urlMap;
    this.ctx = null;
    this.buffers = new Map();
    this.gain = null;
    this.active = [];
    this.ready = false;
    this.silent = false;
  }
  async init() {
    const AC = window.AudioContext || window.webkitAudioContext;
    if (!AC) return false;
    this.ctx = new AC();
    this.gain = this.ctx.createGain();
    this.gain.gain.value = 1.0;
    this.gain.connect(this.ctx.destination);

    // Preload & decode each sound once; SW/HTTP cache will ensure single network fetch.
    for (const [key, url] of Object.entries(this.urlMap)) {
      try {
        const resp = await fetch(url, { cache: "force-cache" });
        const buf = await resp.arrayBuffer();
        const audioBuf = await this.ctx.decodeAudioData(buf);
        this.buffers.set(key, audioBuf);
      } catch (_) {
        // ignore; will fallback to <audio>
      }
    }
    this.ready = this.buffers.size > 0;
    return this.ready;
  }
  async resume() {
    if (this.ctx && this.ctx.state === "suspended") {
      try { await this.ctx.resume(); } catch (_) {}
    }
  }
  setSilent(v) {
    this.silent = !!v;
    if (this.silent) this.stopAll();
  }
  setVolume(v) {
    if (this.gain) this.gain.gain.value = Math.max(0, Math.min(1, v));
  }
  play(key, rate = 1.0) {
    if (!this.ready || this.silent) return;
    const buf = this.buffers.get(key);
    if (!buf) return;
    const src = this.ctx.createBufferSource();
    src.buffer = buf;
    src.playbackRate.value = rate;
    src.connect(this.gain);
    src.start();
    this.active.push(src);
    src.onended = () => {
      const i = this.active.indexOf(src);
      if (i >= 0) this.active.splice(i, 1);
    };
  }
  stopAll() {
    for (const s of this.active) { try { s.stop(0); } catch(_){} }
    this.active.length = 0;
  }
}

let audioEngine = null;
let audioReady = false;

(async () => {
  audioEngine = new AudioEngine({
    above_ask: AUDIO_URLS.above_ask,
    below_bid: AUDIO_URLS.below_bid,
    between  : AUDIO_URLS.between,
    buy      : AUDIO_URLS.buy,
    sell     : AUDIO_URLS.sell,
    u        : AUDIO_URLS.u,
    d        : AUDIO_URLS.d,
  });
  // fire-and-forget; when ready, we’ll prefer Web Audio
  try { audioReady = await audioEngine.init(); } catch (_) { audioReady = false; }
})();

// ======= Fallback DOM audio =======
let activeDomSounds = [];
function playDOM(sampleEl, rate = 1.0) {
  if (currentSilent || !sampleEl) return;
  try {
    const node = sampleEl.cloneNode(true);
    node.playbackRate = rate;
    node.volume = 1.0;
    activeDomSounds.push(node);
    node.addEventListener("ended", () => {
      const i = activeDomSounds.indexOf(node);
      if (i >= 0) activeDomSounds.splice(i, 1);
    });
    node.play().catch(() => {});
  } catch (_) {}
}
function stopAllDom() {
  activeDomSounds.forEach(n => { try { n.pause(); n.currentTime = 0; } catch(_){} });
  activeDomSounds = [];
}

function playSample(key, rate = 1.0) {
  if (currentSilent) return;
  if (audioReady) {
    audioEngine.play(key, rate);
  } else {
    // minimal mapping for fallback keys
    switch (key) {
      case "above_ask": playDOM(DOM_SAMPLES.above_ask, rate); break;
      case "below_bid": playDOM(DOM_SAMPLES.below_bid, rate); break;
      case "between":   playDOM(DOM_SAMPLES.between,  rate); break;
      case "buy":       playDOM(DOM_SAMPLES.buy,      rate); break;
      case "sell":      playDOM(DOM_SAMPLES.sell,     rate); break;
      case "u":         playDOM(DOM_SAMPLES.u,        rate); break;
      case "d":         playDOM(DOM_SAMPLES.d,        rate); break;
    }
  }
}

function stopAllSounds() {
  if (audioReady) audioEngine.stopAll();
  stopAllDom();
}

// ======= UI helpers =======
function setStatus(text, ok = false) {
  statusPill.textContent = text;
  statusPill.style.background = ok ? "var(--pill-on)" : "var(--pill)";
}

function fmtPrice(p) {
  const r4 = Math.round(p * 1e4) / 1e4;
  const r2 = Math.round(p * 1e2) / 1e2;
  if (r4 === r2) return r2.toFixed(2);
  return r4.toFixed(4).replace(/\.?0+$/, "");
}

function updateSpread() {
  if (typeof lastBid === "number" && typeof lastAsk === "number") {
    const sp = Math.abs(lastAsk - lastBid);
    spreadVal.textContent = fmtPrice(sp);
  }
}

// ======= Tape rendering: batch in rAF =======
let pendingRows = [];
let rafPending = false;

function flushRows() {
  const frag = document.createDocumentFragment();
  for (const row of pendingRows) frag.appendChild(row);
  pendingRows.length = 0;
  tape.appendChild(frag);
  pruneTape();
  // keep newest visible at bottom (do once per frame)
  tape.scrollTop = tape.scrollHeight;
  rafPending = false;
}

function scheduleFlush() {
  if (rafPending) return;
  rafPending = true;
  requestAnimationFrame(flushRows);
}

function pruneTape() {
  if (historyLimit <= 0) return; // unlimited
  const excess = tape.childElementCount - historyLimit;
  if (excess > 0) {
    for (let i = 0; i < excess; i++) {
      tape.removeChild(tape.firstElementChild);
    }
  }
}

function addRow(ev) {
  const row = document.createElement("div");
  row.className = "row" + (ev.big ? " big" : "");
  const colorClass = {
    "above_ask": "col-yellow",
    "at_ask": "col-green",
    "between_mid": "col-white",
    "between_ask": "col-white",
    "between_bid": "col-white",
    "at_bid": "col-red",
    "below_bid": "col-magenta",
  }[ev.side] || "col-white";

  const amountStr = ev.amountStr || "";
  const priceStr  = fmtPrice(ev.price);

  row.innerHTML = `
    <div class="left">
      <span class="badge ${colorClass}">${ev.side.replace("_"," ")}</span>
      <span class="price ${colorClass}">${priceStr}</span>
      <span class="amt">$${amountStr}</span>
    </div>
    <div class="time">${ev.time}</div>
    <div class="sym">${ev.sym}</div>
  `;
  pendingRows.push(row);
  scheduleFlush();
}

function onTrade(ev) {
  addRow(ev);
  const big = !!ev.big;
  switch (ev.side) {
    case "above_ask":   playSample("above_ask", big ? 1.5 : 1.0); break;
    case "at_ask":      playSample("buy",       big ? 1.5 : 1.0); break;
    case "between_mid": playSample("between",   1.0); break;
    case "between_ask": playSample("u",         1.0); break;
    case "between_bid": playSample("d",         1.0); break;
    case "at_bid":      playSample("sell",      big ? 0.85 : 1.0); break;
    case "below_bid":   playSample("below_bid", big ? 0.85 : 1.0); break;
  }
}

function onQuote(ev) {
  if (typeof ev.bid === "number") {
    lastBid = ev.bid;
    bidVal.textContent = fmtPrice(ev.bid);
  }
  if (typeof ev.ask === "number") {
    lastAsk = ev.ask;
    askVal.textContent = fmtPrice(ev.ask);
  }
  updateSpread();
}

function wireWS(symbol, threshold, big) {
  // if already connected, close first
  if (ws && ws.readyState === WebSocket.OPEN) ws.close(1000);

  ws = new WebSocket(
    (location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws"
  );
  ws.onopen = async () => {
    setStatus("Connected", true);
    // ensure audio can play after explicit user gesture (Connect btn)
    if (audioReady) { try { await audioEngine.resume(); } catch(_){} }
    ws.send(JSON.stringify({
      type: "subscribe",
      symbol,
      threshold,
      big,
      silent: currentSilent, // client-side only; server ignores
    }));
  };
  ws.onmessage = (evt) => {
    try {
      const msg = JSON.parse(evt.data);
      if (msg.type === "status") {
        setStatus(msg.text, msg.level === "success" || msg.level === "info");
      } else if (msg.type === "quote") {
        onQuote(msg);
      } else if (msg.type === "trade") {
        onTrade(msg);
      }
    } catch (_) {}
  };
  ws.onclose = () => setStatus("Disconnected");
  ws.onerror  = () => setStatus("Error");
}

function stopStream() {
  if (ws) {
    try { ws.close(1000); } catch(_) {}
    ws = null;
  }
  setStatus("Stopped");
}

async function init() {
  setStatus("Loading…");
  try {
    migrateFromLocalStorageOnce();

    const res = await fetch("/api/config", { cache: "no-store" });
    const cfg = await res.json();
    levels = Array.isArray(cfg?.levels) ? cfg.levels : [];
    historyLimit = Number(cfg?.historyLimit) || 1000;

    levelSelect.innerHTML = "";
    for (const lv of levels) {
      const label = lv.label ?? lv.Label ?? "";
      const t = lv.threshold ?? lv.Threshold ?? 0;
      const b = lv.bigThreshold ?? lv.BigThreshold ?? t * 10;
      const opt = document.createElement("option");
      opt.value = JSON.stringify({ t, b, label });
      opt.textContent = String(label);
      levelSelect.appendChild(opt);
    }

    const savedLabel  = TABSTORE.getItem(STORE.levelLabel);
    const savedSymbol = TABSTORE.getItem(STORE.symbol);
    const savedSilent = TABSTORE.getItem(STORE.silent);

    if (savedLabel) {
      const opts = Array.from(levelSelect.options);
      const idx = opts.findIndex(o => (o.text || "").trim() === savedLabel.trim());
      if (idx >= 0) levelSelect.selectedIndex = idx;
    } else {
      levelSelect.selectedIndex = 0;
    }

    symbolInput.value = savedSymbol || "tsla";
    if (savedSilent !== null) {
      silentCheck.checked = savedSilent === "1";
      currentSilent = silentCheck.checked;
    }
    // if Web Audio is alive, keep silent state in sync
    if (audioReady) audioEngine.setSilent(currentSilent);

    setStatus("Ready", true);
  } catch (e) {
    console.error(e);
    setStatus("Config load failed", false);
  }
}

// ---- UI wiring ----
connectBtn.addEventListener("click", async () => {
  const sym = symbolInput.value.trim().toUpperCase();
  if (!sym) { symbolInput.focus(); return; }

  // Wake audio context after explicit user interaction
  if (audioReady) { try { await audioEngine.resume(); } catch(_){} }

  const selectedOpt = levelSelect.options[levelSelect.selectedIndex];
  const sel = JSON.parse(selectedOpt.value);
  TABSTORE.setItem(STORE.levelLabel, selectedOpt.text);
  TABSTORE.setItem(STORE.symbol, sym);
  TABSTORE.setItem(STORE.silent, currentSilent ? "1" : "0");

  setStatus(`Connecting ${sym} (${selectedOpt.text})…`);
  lastBid = null; lastAsk = null; spreadVal.textContent = "—";
  wireWS(sym, sel.t, sel.b);
});

stopBtn.addEventListener("click", stopStream);

clearBtn.addEventListener("click", () => {
  tape.innerHTML = "";
});

silentCheck.addEventListener("change", (e) => {
  currentSilent = !!e.target.checked;
  TABSTORE.setItem(STORE.silent, currentSilent ? "1" : "0");
  if (audioReady) audioEngine.setSilent(currentSilent);
  if (currentSilent) stopAllSounds(); // instant mute
});

// keep the last-selected label in storage whenever user changes it
levelSelect.addEventListener("change", () => {
  const selectedOpt = levelSelect.options[levelSelect.selectedIndex];
  TABSTORE.setItem(STORE.levelLabel, selectedOpt.text);
});

// optional: Enter key to connect
symbolInput.addEventListener("keydown", (e) => {
  if (e.key === "Enter") connectBtn.click();
});

// Clean up if tab closes/reloads
window.addEventListener("beforeunload", () => {
  try { if (ws) ws.close(1000); } catch(_) {}
});

init();
