"use strict";

const http = require("http");
const WebSocket = require("ws");

// ============================================================
// ENVIRONMENT VARIABLES
// ============================================================

const env = process.env;

const API_KEY =
  env.MASSIVE_API_KEY || env.POLYGON_API_KEY;

const PORT = Number(env.PORT || 8080);

const TOP_GAINERS_LIMIT = Number(
  env.TOP_GAINERS_LIMIT || 50
);

const PRICE_MIN = Number(env.PRICE_MIN || 0);
const PRICE_MAX = Number(env.PRICE_MAX || 10);

// EXISTING VOLUME SCANNER

const MIN_TRIGGER_VOLUME = Number(
  env.MIN_TRIGGER_VOLUME || 50000
);

const VOLUME_MULTIPLIER = Number(
  env.VOLUME_MULTIPLIER || 3
);

const REQUIRE_HIGHER_CLOSE =
  env.REQUIRE_HIGHER_CLOSE !== "false";

const SCAN_START_HOUR_PT = Number(
  env.SCAN_START_HOUR_PT || 6
);

const SCAN_END_HOUR_PT = Number(
  env.SCAN_END_HOUR_PT || 13
);

const ALERT_COOLDOWN_SEC = Number(
  env.ALERT_COOLDOWN_SEC || 0
);

const RANK_REFRESH_MS = Number(
  env.RANK_REFRESH_MS || 1000
);

const TOP50_LOG_MS = Number(
  env.TOP50_LOG_MS || 15000
);

// NEW STOCHASTIC SCANNER

const STOCH_ENABLED =
  env.STOCH_ENABLED !== "false";

const STOCH_TIMEFRAME_SEC = Number(
  env.STOCH_TIMEFRAME_SEC || 60
);

const STOCH_K_LENGTH = Number(
  env.STOCH_K_LENGTH || 14
);

const STOCH_K_SMOOTH = Number(
  env.STOCH_K_SMOOTH || 3
);

const STOCH_D_LENGTH = Number(
  env.STOCH_D_LENGTH || 3
);

const STOCH_OVERSOLD = Number(
  env.STOCH_OVERSOLD || 20
);

const STOCH_MIN_CURL = Number(
  env.STOCH_MIN_CURL || 2
);

const STOCH_REQUIRE_CROSSOVER =
  env.STOCH_REQUIRE_CROSSOVER === "true";

const STOCH_REQUIRE_ABOVE_VWAP =
  env.STOCH_REQUIRE_ABOVE_VWAP !== "false";

const STOCH_REQUIRE_GREEN =
  env.STOCH_REQUIRE_GREEN !== "false";

const STOCH_REQUIRE_VOLUME_SPIKE =
  env.STOCH_REQUIRE_VOLUME_SPIKE === "true";

const STOCH_MIN_VOLUME = Number(
  env.STOCH_MIN_VOLUME || 0
);

const STOCH_START_HOUR_PT = Number(
  env.STOCH_START_HOUR_PT || 6.75
);

const STOCH_END_HOUR_PT = Number(
  env.STOCH_END_HOUR_PT || 9
);

const STOCH_COOLDOWN_SEC = Number(
  env.STOCH_COOLDOWN_SEC || 180
);

const COMBINED_WINDOW_SEC = Number(
  env.COMBINED_WINDOW_SEC || 90
);

const COMBINED_ALERT_ENABLED =
  env.COMBINED_ALERT_ENABLED !== "false";

const STOCH_LOG =
  env.STOCH_LOG === "true";

const BAR_GRACE_MS = Number(
  env.BAR_GRACE_MS || 1500
);

const WS_URL =
  env.MASSIVE_WS_URL ||
  "wss://socket.massive.com/stocks";

const TELEGRAM_BOT_TOKEN =
  env.TELEGRAM_BOT_TOKEN || "";

const TELEGRAM_CHAT_ID =
  env.TELEGRAM_CHAT_ID || "";

if (!API_KEY) {
  throw new Error("Missing MASSIVE_API_KEY");
}

for (const n of [
  STOCH_TIMEFRAME_SEC,
  STOCH_K_LENGTH,
  STOCH_K_SMOOTH,
  STOCH_D_LENGTH
]) {
  if (!Number.isInteger(n) || n < 1) {
    throw new Error("Invalid stochastic settings");
  }
}

const STOCH_MS = STOCH_TIMEFRAME_SEC * 1000;

const STOCH_HISTORY_LIMIT = Math.max(
  60,
  STOCH_K_LENGTH +
  STOCH_K_SMOOTH +
  STOCH_D_LENGTH + 10
);

// ============================================================
// STOCK FILTERS
// ============================================================

const ALLOWED_EXCHANGES = new Set([
  "XNYS",
  "XNAS",
  "ARCX",
  "XASE",
  "BATS",
  "IEXG"
]);

const excludedTypeCodes = new Set([
  "PFD", "WARRANT", "RIGHT",
  "ETF", "ETN", "ADRP",
  "ADRW", "ADRR", "BASKET",
  "UNIT", "ETS"
]);

// ============================================================
// RUNTIME STATE
// ============================================================

const eligible = new Set();
const previousClose = new Map();
const liveMarket = new Map();

const top50 = new Set();
const top50Info = new Map();

const currentBars = new Map();
const barHistory = new Map();

const stochBars = new Map();
const stochHistory = new Map();
const stochValues = new Map();

const sessionVWAP = new Map();

const lastAlert = new Map();
const lastStochAlert = new Map();

const lastVolumeSignal = new Map();
const lastStochSignal = new Map();
const lastCombinedPair = new Map();

let ws = null;
let reconnectTimer = null;

let authenticated = false;
let subscribed = false;
let stopping = false;
let ready = false;
let refreshingSession = false;

let lastRankAt = 0;
let lastTop50LogAt = 0;
let lastDataAt = 0;

let previousCloseDate = null;
let sessionDate = null;

let volumeAlertCount = 0;
let stochAlertCount = 0;
let combinedAlertCount = 0;

let telegramSuccess = 0;
let telegramErrors = 0;

// ============================================================
// PACIFIC TIME HELPERS
// ============================================================

const pacificFormatter =
  new Intl.DateTimeFormat("en-US", {
    timeZone: "America/Los_Angeles",
    hourCycle: "h23",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit"
  });

let cachedSecond = -1;
let cachedParts = null;

function pacificParts(timestamp = Date.now()) {
  const second = Math.floor(timestamp / 1000);

  if (second === cachedSecond && cachedParts) {
    return cachedParts;
  }

  cachedSecond = second;

  cachedParts = Object.fromEntries(
    pacificFormatter
      .formatToParts(new Date(timestamp))
      .map(x => [x.type, x.value])
  );

  return cachedParts;
}

function pacificDate(timestamp = Date.now()) {
  const p = pacificParts(timestamp);

  return `${p.year}-${p.month}-${p.day}`;
}

function decimalHour(timestamp) {
  const p = pacificParts(timestamp);

  return Number(p.hour) +
    Number(p.minute) / 60 +
    Number(p.second) / 3600;
}

function scannerActive(timestamp = Date.now()) {
  const hour = decimalHour(timestamp);

  return hour >= SCAN_START_HOUR_PT &&
    hour < SCAN_END_HOUR_PT;
}

function stochasticActive(timestamp) {
  const hour = decimalHour(timestamp);

  return hour >= STOCH_START_HOUR_PT &&
    hour < STOCH_END_HOUR_PT;
}

function timeLabel(timestamp) {
  const p = pacificParts(timestamp);

  return `${p.hour}:${p.minute}:${p.second} PT`;
}

function dateFromPacificOffset(daysBack) {
  const today = pacificDate();

  const d = new Date(
    `${today}T12:00:00Z`
  );

  d.setUTCDate(d.getUTCDate() - daysBack);

  return d.toISOString().slice(0, 10);
}

function bucket(timestamp, duration) {
  return Math.floor(timestamp / duration) *
    duration;
}

// ============================================================
// HTTP HELPER
// ============================================================

async function fetchJson(url) {
  const response = await fetch(url, {
    signal: AbortSignal.timeout(30000)
  });

  const text = await response.text();

  if (!response.ok) {
    throw new Error(
      `${response.status} ${text.slice(0, 500)}`
    );
  }

  return JSON.parse(text);
}

function withApiKey(url) {
  const u = new URL(url);

  u.searchParams.set("apiKey", API_KEY);

  return u.toString();
}

// ============================================================
// FILTER SECURITY TYPES
// ============================================================

function descriptionLooksLikeJunk(description = "") {
  const d = String(description).toLowerCase();

  return [
    "warrant",
    "right",
    "unit",
    "preferred",
    "preference",
    "exchange traded fund",
    "exchange-traded fund",
    "etf",
    "exchange traded note",
    "exchange-traded note",
    "etn",
    "closed end fund",
    "closed-end fund",
    "index",
    "basket"
  ].some(word => d.includes(word));
}

async function loadTickerTypeBlacklist() {
  try {
    const data = await fetchJson(
      withApiKey(
        "https://api.massive.com/v3/reference/tickers/types" +
        "?asset_class=stocks&locale=us"
      )
    );

    for (const item of data.results || []) {
      const code = String(
        item.code || ""
      ).toUpperCase();

      if (
        code &&
        descriptionLooksLikeJunk(item.description)
      ) {
        excludedTypeCodes.add(code);
      }
    }

    console.log(
      `[TYPES] Excluding ${excludedTypeCodes.size} types`
    );
  } catch (error) {
    console.error("[TYPES]", error.message);
  }
}

// ============================================================
// LOAD ELIGIBLE STOCKS
// ============================================================

async function loadEligibleStocks() {
  const nextEligible = new Set();

  let url = withApiKey(
    "https://api.massive.com/v3/reference/tickers" +
    "?market=stocks&active=true&limit=1000" +
    "&sort=ticker&order=asc"
  );

  let pages = 0;
  let rejectedType = 0;
  let rejectedExchange = 0;
  let rejectedSymbol = 0;

  while (url && pages < 100) {
    const data = await fetchJson(url);

    for (const stock of data.results || []) {
      const ticker = String(
        stock.ticker || ""
      ).toUpperCase();

      const type = String(
        stock.type || ""
      ).toUpperCase();

      const exchange = String(
        stock.primary_exchange || ""
      ).toUpperCase();

      if (!/^[A-Z]{1,5}$/.test(ticker)) {
        rejectedSymbol++;
        continue;
      }

      if (excludedTypeCodes.has(type)) {
        rejectedType++;
        continue;
      }

      if (!ALLOWED_EXCHANGES.has(exchange)) {
        rejectedExchange++;
        continue;
      }

      nextEligible.add(ticker);
    }

    url = data.next_url
      ? withApiKey(data.next_url)
      : null;

    pages++;
  }

  if (!nextEligible.size) {
    throw new Error("Empty stock universe");
  }

  eligible.clear();

  for (const ticker of nextEligible) {
    eligible.add(ticker);
  }

  console.log(
    `[UNIVERSE] eligible=${eligible.size} ` +
    `rejectedType=${rejectedType} ` +
    `rejectedExchange=${rejectedExchange} ` +
    `rejectedSymbol=${rejectedSymbol}`
  );
}

// ============================================================
// PREVIOUS TRADING-DAY CLOSE
// ============================================================

async function loadPreviousCloses() {
  for (let daysBack = 1; daysBack <= 10; daysBack++) {
    const date = dateFromPacificOffset(daysBack);

    try {
      const data = await fetchJson(
        withApiKey(
          "https://api.massive.com/v2/aggs/grouped/" +
          `locale/us/market/stocks/${date}` +
          "?adjusted=false&include_otc=false"
        )
      );

      const results = data.results || [];

      if (results.length < 100) {
        continue;
      }

      const closes = new Map();

      for (const row of results) {
        const ticker = String(
          row.T || ""
        ).toUpperCase();

        const close = Number(row.c || 0);

        if (eligible.has(ticker) && close > 0) {
          closes.set(ticker, close);
        }
      }

      if (closes.size > 100) {
        previousClose.clear();

        for (const [ticker, close] of closes) {
          previousClose.set(ticker, close);
        }

        previousCloseDate = date;

        console.log(
          `[PREVCLOSE] Loaded ${previousClose.size} ` +
          `UNADJUSTED closes from ${date}`
        );

        return;
      }
    } catch (error) {
      console.error(
        `[PREVCLOSE] ${date}`,
        error.message
      );
    }
  }

  throw new Error(
    "Could not load previous trading-day closes"
  );
}

// ============================================================
// DAILY SESSION RESET
// ============================================================

function clearSessionState() {
  for (const map of [
    liveMarket,
    top50Info,
    currentBars,
    barHistory,
    stochBars,
    stochHistory,
    stochValues,
    sessionVWAP,
    lastAlert,
    lastStochAlert,
    lastVolumeSignal,
    lastStochSignal,
    lastCombinedPair
  ]) {
    map.clear();
  }

  top50.clear();

  lastRankAt = 0;
  lastTop50LogAt = 0;
  lastDataAt = 0;
}

async function refreshDailySession() {
  const today = pacificDate();

  if (
    today === sessionDate ||
    refreshingSession
  ) {
    return;
  }

  refreshingSession = true;
  ready = false;

  try {
    console.log(`[SESSION] Refreshing ${today}`);

    clearSessionState();

    await loadEligibleStocks();
    await loadPreviousCloses();

    sessionDate = today;
    ready = true;

    console.log(`[SESSION] Ready ${sessionDate}`);
  } catch (error) {
    console.error("[SESSION]", error.message);
  } finally {
    refreshingSession = false;
  }
}

// ============================================================
// LIVE TOP 50 RANKING
// ============================================================

function rebuildTop50() {
  if (!ready) return;

  const ranked = [];

  for (const [ticker, live] of liveMarket) {
    if (!eligible.has(ticker)) continue;

    const prev = previousClose.get(ticker);

    if (!(prev > 0)) continue;

    const price = live.price;

    if (
      price < PRICE_MIN ||
      price > PRICE_MAX
    ) {
      continue;
    }

    const pct = ((price - prev) / prev) * 100;

    if (!Number.isFinite(pct) || pct <= 0) {
      continue;
    }

    ranked.push({
      ticker,
      price,
      pct,
      dayVolume: live.dayVolume,
      updatedAt: live.updatedAt
    });
  }

  ranked.sort(
    (a, b) =>
      b.pct - a.pct ||
      b.dayVolume - a.dayVolume
  );

  const leaders = ranked.slice(
    0,
    TOP_GAINERS_LIMIT
  );

  top50.clear();
  top50Info.clear();

  leaders.forEach((stock, index) => {
    const info = {
      ...stock,
      rank: index + 1
    };

    top50.add(stock.ticker);
    top50Info.set(stock.ticker, info);
  });

  lastRankAt = Date.now();

  if (
    Date.now() - lastTop50LogAt >=
    TOP50_LOG_MS
  ) {
    lastTop50LogAt = Date.now();

    console.log(
      `[TOP50] count=${leaders.length} | ` +
      [...top50Info.values()]
        .map(
          x =>
            `#${x.rank} ${x.ticker} ` +
            `+${x.pct.toFixed(1)}%`
        )
        .join(" | ")
    );
  }
}

// ============================================================
// CANDLE BUILDING
// ============================================================

function createBar(message, start) {
  const price = Number(message.c);

  return {
    start,
    open: Number(message.o || price),
    high: Number(message.h || price),
    low: Number(message.l || price),
    close: price,
    volume: Number(message.v || 0),
    lastSecond: Number(message.s)
  };
}

function updateBar(bar, message) {
  const timestamp = Number(message.s);

  // Ignore duplicate or out-of-order seconds.
  if (timestamp <= bar.lastSecond) return;

  const price = Number(message.c);

  bar.high = Math.max(
    bar.high,
    Number(message.h || price)
  );

  bar.low = Math.min(
    bar.low,
    Number(message.l || price)
  );

  bar.close = price;
  bar.volume += Number(message.v || 0);
  bar.lastSecond = timestamp;
}

function processBar(
  map,
  ticker,
  message,
  duration,
  onComplete
) {
  const start = bucket(
    Number(message.s),
    duration
  );

  let bar = map.get(ticker);

  if (bar && start < bar.start) {
    return;
  }

  if (!bar || start > bar.start) {
    if (bar) {
      map.delete(ticker);
      onComplete(ticker, bar);
    }

    map.set(
      ticker,
      createBar(message, start)
    );

    return;
  }

  updateBar(bar, message);
}

function rememberBar(map, ticker, bar, limit) {
  const history = map.get(ticker) || [];

  const last = history[history.length - 1];

  if (last && last.start >= bar.start) {
    return false;
  }

  history.push(bar);

  if (history.length > limit) {
    history.shift();
  }

  map.set(ticker, history);

  return true;
}

// ============================================================
// VWAP
// ============================================================

function updateVWAP(ticker, message) {
  const timestamp = Number(message.s);

  // Regular-session VWAP: 6:30 AM PT onward.
  if (decimalHour(timestamp) < 6.5) {
    return;
  }

  const volume = Number(message.v || 0);

  if (!(volume > 0)) return;

  const typicalPrice =
    (
      Number(message.h || message.c) +
      Number(message.l || message.c) +
      Number(message.c)
    ) / 3;

  const price = Number(
    message.vw || typicalPrice
  );

  const state = sessionVWAP.get(ticker) || {
    pv: 0,
    volume: 0,
    lastSecond: -1
  };

  if (timestamp <= state.lastSecond) return;

  state.pv += price * volume;
  state.volume += volume;
  state.lastSecond = timestamp;

  sessionVWAP.set(ticker, state);
}

function getVWAP(ticker) {
  const state = sessionVWAP.get(ticker);

  return state && state.volume > 0
    ? state.pv / state.volume
    : null;
}

// ============================================================
// STOCHASTIC CALCULATION
// ============================================================

function average(values) {
  return values.reduce(
    (sum, value) => sum + value,
    0
  ) / values.length;
}

function calculateStochastic(history) {
  const required =
    STOCH_K_LENGTH +
    STOCH_K_SMOOTH +
    STOCH_D_LENGTH - 2;

  if (history.length < required) {
    return null;
  }

  const rawK = [];

  for (
    let i = STOCH_K_LENGTH - 1;
    i < history.length;
    i++
  ) {
    const window = history.slice(
      i - STOCH_K_LENGTH + 1,
      i + 1
    );

    let highest = -Infinity;
    let lowest = Infinity;

    for (const bar of window) {
      highest = Math.max(highest, bar.high);
      lowest = Math.min(lowest, bar.low);
    }

    const range = highest - lowest;

    rawK.push(
      range > 0
        ? 100 *
          (history[i].close - lowest) /
          range
        : null
    );
  }

  const smoothK = [];

  for (
    let i = STOCH_K_SMOOTH - 1;
    i < rawK.length;
    i++
  ) {
    const window = rawK.slice(
      i - STOCH_K_SMOOTH + 1,
      i + 1
    );

    smoothK.push(
      window.every(Number.isFinite)
        ? average(window)
        : null
    );
  }

  const dWindow = smoothK.slice(
    -STOCH_D_LENGTH
  );

  const k = smoothK[smoothK.length - 1];

  if (
    !Number.isFinite(k) ||
    dWindow.length !== STOCH_D_LENGTH ||
    !dWindow.every(Number.isFinite)
  ) {
    return null;
  }

  return {
    k,
    d: average(dWindow)
  };
}

// ============================================================
// TELEGRAM
// ============================================================

async function sendTelegram(text, type) {
  console.log(
    `[${type}]`,
    text.replace(/\n/g, " | ")
  );

  if (
    !TELEGRAM_BOT_TOKEN ||
    !TELEGRAM_CHAT_ID
  ) {
    console.error(
      "[TELEGRAM] Missing token or chat ID"
    );

    telegramErrors++;
    return;
  }

  try {
    const response = await fetch(
      `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`,
      {
        method: "POST",

        headers: {
          "content-type": "application/json"
        },

        body: JSON.stringify({
          chat_id: TELEGRAM_CHAT_ID,
          text
        }),

        signal: AbortSignal.timeout(10000)
      }
    );

    const result = await response.json();

    if (!response.ok || !result.ok) {
      telegramErrors++;

      console.error(
        "[TELEGRAM]",
        response.status,
        result.description || "Send failed"
      );

      return;
    }

    telegramSuccess++;

    console.log(
      `[TELEGRAM] Sent ${type}`
    );
  } catch {
    telegramErrors++;

    console.error(
      "[TELEGRAM] Request failed or timed out"
    );
  }
}

function dispatch(text, type) {
  sendTelegram(text, type).catch(() => {
    console.error("[TELEGRAM] Unexpected error");
  });
}

// ============================================================
// COMBINED CONFIRMATION
// ============================================================

function checkCombined(ticker) {
  if (!COMBINED_ALERT_ENABLED) return;

  const volume = lastVolumeSignal.get(ticker);
  const stoch = lastStochSignal.get(ticker);
  const info = top50Info.get(ticker);

  if (!volume || !stoch || !info) return;

  const difference = Math.abs(
    volume.time - stoch.time
  );

  if (
    difference >
    COMBINED_WINDOW_SEC * 1000
  ) {
    return;
  }

  const pair = `${volume.time}:${stoch.time}`;

  if (lastCombinedPair.get(ticker) === pair) {
    return;
  }

  lastCombinedPair.set(ticker, pair);
  combinedAlertCount++;

  dispatch(
`🔥 STOCHASTIC + VOLUME CONFIRMATION

${ticker} | Rank #${info.rank}

Price: $${info.price.toFixed(2)}
Day: +${info.pct.toFixed(2)}%

30s Volume: ${volume.volume.toLocaleString()}
Volume spike: ${volume.ratio.toFixed(2)}x

Stochastic %K: ${stoch.k.toFixed(2)}
Stochastic %D: ${stoch.d.toFixed(2)}

Both signals within ${COMBINED_WINDOW_SEC} seconds

${timeLabel(Math.max(volume.time, stoch.time))}`,
    "COMBINED"
  );
}

// ============================================================
// EXISTING 30-SECOND VOLUME SCANNER
// ============================================================

function completeVolumeBar(ticker, bar) {
  const history = barHistory.get(ticker) || [];

  const previous = history.find(
    x => x.start === bar.start - 30000
  );

  if (
    !rememberBar(
      barHistory,
      ticker,
      bar,
      4
    )
  ) {
    return;
  }

  if (!previous) return;

  const info = top50Info.get(ticker);

  if (!info) return;

  if (!scannerActive(bar.start)) return;

  if (
    bar.close < PRICE_MIN ||
    bar.close > PRICE_MAX
  ) {
    return;
  }

  const green = bar.close > bar.open;

  const higherClose =
    bar.close > previous.close;

  const ratio =
    previous.volume > 0
      ? bar.volume / previous.volume
      : 0;

  const enoughVolume =
    bar.volume >= MIN_TRIGGER_VOLUME;

  console.log(
    `[SCAN50] #${info.rank} ${ticker} ` +
    `day=+${info.pct.toFixed(2)}% ` +
    `V=${Math.round(bar.volume)} ` +
    `prevV=${Math.round(previous.volume)} ` +
    `x=${ratio.toFixed(2)} ` +
    `green=${green} ` +
    `higherClose=${higherClose} ` +
    `minVolPass=${enoughVolume}`
  );

  if (!green) return;

  if (
    REQUIRE_HIGHER_CLOSE &&
    !higherClose
  ) {
    return;
  }

  if (!enoughVolume) return;
  if (previous.volume <= 0) return;
  if (ratio < VOLUME_MULTIPLIER) return;

  const signalTime = bar.start + 30000;

  lastVolumeSignal.set(ticker, {
    time: signalTime,
    volume: Math.round(bar.volume),
    ratio
  });

  const now = Date.now();
  const last = lastAlert.get(ticker) || 0;

  if (
    ALERT_COOLDOWN_SEC > 0 &&
    now - last < ALERT_COOLDOWN_SEC * 1000
  ) {
    checkCombined(ticker);
    return;
  }

  lastAlert.set(ticker, now);
  volumeAlertCount++;

  dispatch(
`🚨 TOP-50 30-SEC VOLUME SPIKE

${ticker} | Rank #${info.rank}

Price: $${bar.close.toFixed(2)}

Day: +${info.pct.toFixed(2)}%

30s Volume:
${Math.round(bar.volume).toLocaleString()}

Previous 30s:
${Math.round(previous.volume).toLocaleString()}

Spike:
${ratio.toFixed(2)}x

GREEN candle

Higher close:
${higherClose ? "YES" : "NO"}

${timeLabel(bar.start)}`,
    "ALERT"
  );

  checkCombined(ticker);
}

// ============================================================
// NEW STOCHASTIC BOTTOM CURL SCANNER
// ============================================================

function completeStochBar(ticker, bar) {
  if (!STOCH_ENABLED) return;

  const history = stochHistory.get(ticker) || [];

  const lastBar = history[history.length - 1];

  // Reset indicator history after a missing candle.
  // Prevent false curls across trading gaps.
  if (
    lastBar &&
    bar.start > lastBar.start + STOCH_MS
  ) {
    stochHistory.delete(ticker);
    stochValues.delete(ticker);
  }

  if (
    !rememberBar(
      stochHistory,
      ticker,
      bar,
      STOCH_HISTORY_LIMIT
    )
  ) {
    return;
  }

  const current = calculateStochastic(
    stochHistory.get(ticker)
  );

  if (!current) return;

  const values = stochValues.get(ticker) || [];

  values.push({
    ...current,
    start: bar.start
  });

  if (values.length > 3) {
    values.shift();
  }

  stochValues.set(ticker, values);

  if (values.length < 3) return;

  const older = values[0];
  const previous = values[1];
  const latest = values[2];

  const info = top50Info.get(ticker);

  if (!info) return;

  if (!stochasticActive(bar.start)) return;

  if (
    bar.close < PRICE_MIN ||
    bar.close > PRICE_MAX
  ) {
    return;
  }

  const curl = latest.k - previous.k;

  const wasFalling =
    previous.k < older.k;

  const rising =
    latest.k > previous.k;

  const oversold =
    previous.k <= STOCH_OVERSOLD;

  const previousGap =
    previous.d - previous.k;

  const currentGap =
    latest.d - latest.k;

  const narrowing =
    previousGap > 0 &&
    currentGap < previousGap;

  const crossover =
    previous.k <= previous.d &&
    latest.k > latest.d;

  const green =
    bar.close > bar.open;

  const vwap = getVWAP(ticker);

  const aboveVWAP =
    vwap !== null &&
    bar.close > vwap;

  const earlyCurl =
    oversold &&
    wasFalling &&
    rising &&
    curl >= STOCH_MIN_CURL &&
    (narrowing || crossover);

  const confirmedCross =
    crossover &&
    Math.min(previous.k, older.k)
      <= STOCH_OVERSOLD &&
    curl >= STOCH_MIN_CURL;

  if (STOCH_LOG) {
    console.log(
      `[STOCH50] #${info.rank} ${ticker} ` +
      `K=${latest.k.toFixed(2)} ` +
      `D=${latest.d.toFixed(2)} ` +
      `curl=${curl.toFixed(2)} ` +
      `oversold=${oversold} ` +
      `earlyCurl=${earlyCurl} ` +
      `cross=${crossover} ` +
      `aboveVWAP=${aboveVWAP}`
    );
  }

  if (STOCH_REQUIRE_CROSSOVER) {
    if (!confirmedCross) return;
  } else {
    if (!earlyCurl) return;
  }

  if (STOCH_REQUIRE_GREEN && !green) {
    return;
  }

  if (
    STOCH_REQUIRE_ABOVE_VWAP &&
    !aboveVWAP
  ) {
    return;
  }

  if (bar.volume < STOCH_MIN_VOLUME) {
    return;
  }

  const signalTime = bar.start + STOCH_MS;

  if (STOCH_REQUIRE_VOLUME_SPIKE) {
    const volume = lastVolumeSignal.get(ticker);

    if (
      !volume ||
      Math.abs(signalTime - volume.time) >
        COMBINED_WINDOW_SEC * 1000
    ) {
      return;
    }
  }

  lastStochSignal.set(ticker, {
    time: signalTime,
    k: latest.k,
    d: latest.d
  });

  const now = Date.now();

  const last =
    lastStochAlert.get(ticker) || 0;

  if (
    STOCH_COOLDOWN_SEC > 0 &&
    now - last < STOCH_COOLDOWN_SEC * 1000
  ) {
    checkCombined(ticker);
    return;
  }

  lastStochAlert.set(ticker, now);
  stochAlertCount++;

  dispatch(
`🟢 STOCHASTIC BOTTOM CURL

${ticker} | Rank #${info.rank}

Price: $${bar.close.toFixed(2)}
Day: +${info.pct.toFixed(2)}%

Timeframe: ${STOCH_TIMEFRAME_SEC} seconds

Stochastic %K:
${previous.k.toFixed(2)} → ${latest.k.toFixed(2)}

Stochastic %D:
${latest.d.toFixed(2)}

Upward curl: +${curl.toFixed(2)}

Bullish crossover: ${crossover ? "YES" : "NO"}

Green candle: ${green ? "YES" : "NO"}

VWAP: ${vwap === null ? "N/A" : "$" + vwap.toFixed(3)}

Above VWAP: ${aboveVWAP ? "YES" : "NO"}

Candle volume: ${Math.round(bar.volume).toLocaleString()}

${timeLabel(signalTime)}`,
    "STOCH_ALERT"
  );

  checkCombined(ticker);
}

// ============================================================
// PROCESS MASSIVE SECOND AGGREGATES
// ============================================================

function onSecondAggregate(message) {
  if (!ready) return;

  const ticker = String(
    message.sym || ""
  ).toUpperCase();

  const timestamp = Number(message.s);
  const price = Number(message.c);

  if (
    !eligible.has(ticker) ||
    !Number.isFinite(timestamp) ||
    !(price > 0)
  ) {
    return;
  }

  if (pacificDate(timestamp) !== sessionDate) {
    return;
  }

  const previous = liveMarket.get(ticker);

  if (
    previous &&
    timestamp <= previous.updatedAt
  ) {
    return;
  }

  lastDataAt = Date.now();

  liveMarket.set(ticker, {
    price,
    dayVolume: Number(message.av || 0),
    updatedAt: timestamp
  });

  // Track all eligible stocks, not only
  // the stocks currently in the Top 50.

  if (STOCH_ENABLED) {
    updateVWAP(ticker, message);
  }

  if (scannerActive(timestamp)) {
    processBar(
      currentBars,
      ticker,
      message,
      30000,
      completeVolumeBar
    );
  }

  // Build stochastic history before the
  // stochastic alert window begins.

  if (STOCH_ENABLED) {
    processBar(
      stochBars,
      ticker,
      message,
      STOCH_MS,
      completeStochBar
    );
  }
}

// ============================================================
// COMPLETE CANDLES ON TIME
// ============================================================

// Do not wait for another trade to arrive
// before evaluating a completed candle.

function flushCompletedBars() {
  if (!ready) return;

  const cutoff = Date.now() - BAR_GRACE_MS;

  for (const [ticker, bar] of currentBars) {
    if (bar.start + 30000 <= cutoff) {
      currentBars.delete(ticker);

      completeVolumeBar(ticker, bar);
    }
  }

  if (STOCH_ENABLED) {
    for (const [ticker, bar] of stochBars) {
      if (bar.start + STOCH_MS <= cutoff) {
        stochBars.delete(ticker);

        completeStochBar(ticker, bar);
      }
    }
  }
}

// ============================================================
// WEBSOCKET
// ============================================================

function scheduleReconnect() {
  if (stopping || reconnectTimer) return;

  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;

    connectWebSocket();
  }, 5000);
}

function connectWebSocket() {
  if (stopping) return;

  if (
    ws &&
    (
      ws.readyState === WebSocket.OPEN ||
      ws.readyState === WebSocket.CONNECTING
    )
  ) {
    return;
  }

  authenticated = false;
  subscribed = false;

  console.log("[WS] connecting");

  const socket = new WebSocket(WS_URL);

  ws = socket;

  socket.on("open", () => {
    console.log("[WS] connected");

    socket.send(
      JSON.stringify({
        action: "auth",
        params: API_KEY
      })
    );
  });

  socket.on("message", raw => {
    let messages;

    try {
      messages = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!Array.isArray(messages)) {
      messages = [messages];
    }

    for (const message of messages) {
      if (message.ev === "status") {
        console.log(
          "[WS]",
          message.status,
          message.message || ""
        );

        if (message.status === "auth_success") {
          authenticated = true;

          socket.send(
            JSON.stringify({
              action: "subscribe",
              params: "A.*"
            })
          );

          console.log("[WS] subscribing to A.*");
        }

        if (
          message.status === "success" &&
          String(message.message || "")
            .includes("subscribed")
        ) {
          subscribed = true;
        }

        if (
          message.status === "error" ||
          message.status === "auth_failed" ||
          message.status === "max_connections"
        ) {
          subscribed = false;
        }
      } else if (message.ev === "A") {
        subscribed = true;

        try {
          onSecondAggregate(message);
        } catch (error) {
          console.error(
            "[AGGREGATE]",
            error.message
          );
        }
      }
    }
  });

  socket.on("error", error => {
    console.error("[WS]", error.message);
  });

  socket.on("close", () => {
    if (ws !== socket) return;

    console.log("[WS] closed");

    ws = null;
    authenticated = false;
    subscribed = false;

    // Avoid using incomplete candles after
    // a connection interruption.
    currentBars.clear();
    barHistory.clear();
    stochBars.clear();
    stochHistory.clear();
    stochValues.clear();

    scheduleReconnect();
  });
}

// ============================================================
// HTTP HEALTH ENDPOINT
// ============================================================

const server = http.createServer((req, res) => {
  res.setHeader(
    "content-type",
    "application/json"
  );

  const path = req.url.split("?")[0];

  if (path === "/" || path === "/health") {
    const leaders = [...top50Info.values()]
      .map(x => ({
        rank: x.rank,
        ticker: x.ticker,
        price: Number(x.price.toFixed(4)),
        pct: Number(x.pct.toFixed(2)),
        dayVolume: Math.round(x.dayVolume),

        stochastic:
          stochValues.get(x.ticker)?.slice(-1)[0]
          || null,

        vwap: getVWAP(x.ticker)
      }));

    res.end(
      JSON.stringify({
        ok: ready,

        scanner:
          "TOP50_VOLUME_STOCHASTIC_V6",

        sessionDate,
        previousCloseDate,

        websocket:
          ws?.readyState === WebSocket.OPEN
            ? "open"
            : "closed",

        authenticated,
        subscribed,

        lastDataAt:
          lastDataAt
            ? new Date(lastDataAt).toISOString()
            : null,

        secondsSinceData:
          lastDataAt
            ? Math.round(
                (Date.now() - lastDataAt) / 1000
              )
            : null,

        eligibleStocks: eligible.size,

        previousCloseTickers:
          previousClose.size,

        liveStocksSeen:
          liveMarket.size,

        top50Count:
          top50.size,

        stochasticHistoryTickers:
          stochHistory.size,

        stochasticReadyTickers:
          [...stochValues.values()]
            .filter(x => x.length >= 3)
            .length,

        alerts: {
          volume: volumeAlertCount,
          stochastic: stochAlertCount,
          combined: combinedAlertCount,
          telegramSuccess,
          telegramErrors
        },

        config: {
          TOP_GAINERS_LIMIT,
          PRICE_MIN,
          PRICE_MAX,

          MIN_TRIGGER_VOLUME,
          VOLUME_MULTIPLIER,
          REQUIRE_HIGHER_CLOSE,

          SCAN_START_HOUR_PT,
          SCAN_END_HOUR_PT,

          ALERT_COOLDOWN_SEC,
          RANK_REFRESH_MS,
          TOP50_LOG_MS,

          STOCH_ENABLED,
          STOCH_TIMEFRAME_SEC,
          STOCH_K_LENGTH,
          STOCH_K_SMOOTH,
          STOCH_D_LENGTH,
          STOCH_OVERSOLD,
          STOCH_MIN_CURL,

          STOCH_REQUIRE_CROSSOVER,
          STOCH_REQUIRE_ABOVE_VWAP,
          STOCH_REQUIRE_GREEN,
          STOCH_REQUIRE_VOLUME_SPIKE,

          STOCH_MIN_VOLUME,
          STOCH_START_HOUR_PT,
          STOCH_END_HOUR_PT,
          STOCH_COOLDOWN_SEC,

          COMBINED_ALERT_ENABLED,
          COMBINED_WINDOW_SEC
        },

        top50: leaders
      }, null, 2)
    );

    return;
  }

  res.statusCode = 404;

  res.end(
    JSON.stringify({
      error: "not found"
    })
  );
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[HTTP] ${PORT}`);
});

// ============================================================
// GRACEFUL SHUTDOWN
// ============================================================

function shutdown() {
  stopping = true;

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
  }

  if (ws) {
    ws.close();
  }

  server.close(() => process.exit(0));

  setTimeout(
    () => process.exit(0),
    3000
  ).unref();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

// ============================================================
// START
// ============================================================

async function start() {
  console.log(
    "=========================================="
  );

  console.log(
    "TOP-50 VOLUME + STOCHASTIC SCANNER V6"
  );

  console.log(
    "=========================================="
  );

  console.log(
    `Top gainers: ${TOP_GAINERS_LIMIT}`
  );

  console.log(
    `Price: $${PRICE_MIN} - $${PRICE_MAX}`
  );

  console.log(
    `Minimum 30s volume: ${MIN_TRIGGER_VOLUME}`
  );

  console.log(
    `Volume multiplier: ${VOLUME_MULTIPLIER}x`
  );

  console.log(
    `Volume hours: ${SCAN_START_HOUR_PT}-${SCAN_END_HOUR_PT} PT`
  );

  console.log(
    `Stochastic enabled: ${STOCH_ENABLED}`
  );

  console.log(
    `Stochastic timeframe: ${STOCH_TIMEFRAME_SEC}s`
  );

  console.log(
    `Stochastic settings: ${STOCH_K_LENGTH},` +
    `${STOCH_K_SMOOTH},${STOCH_D_LENGTH}`
  );

  console.log(
    `Oversold: ${STOCH_OVERSOLD}`
  );

  console.log(
    `Minimum curl: ${STOCH_MIN_CURL}`
  );

  console.log(
    `Stochastic hours: ${STOCH_START_HOUR_PT}-${STOCH_END_HOUR_PT} PT`
  );

  console.log(
    "=========================================="
  );

  await loadTickerTypeBlacklist();
  await loadEligibleStocks();
  await loadPreviousCloses();

  sessionDate = pacificDate();
  ready = true;

  connectWebSocket();

  setInterval(
    rebuildTop50,
    RANK_REFRESH_MS
  );

  setInterval(
    flushCompletedBars,
    500
  );

  setInterval(() => {
    refreshDailySession().catch(error => {
      console.error(
        "[SESSION]",
        error.message
      );
    });
  }, 30000);
}

start().catch(error => {
  console.error(
    "[FATAL]",
    error.message
  );

  process.exit(1);
});
