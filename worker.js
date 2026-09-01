const http = require("http");
const WebSocket = require("ws");

const API_KEY = process.env.MASSIVE_API_KEY;
const PORT = Number(process.env.PORT || 8080);

const TOP_GAINERS_LIMIT = Number(process.env.TOP_GAINERS_LIMIT || 50);
const PRICE_MIN = Number(process.env.PRICE_MIN || 0);
const PRICE_MAX = Number(process.env.PRICE_MAX || 10);

const VOLUME_MULTIPLIER = Number(process.env.VOLUME_MULTIPLIER || 3);
const MIN_TRIGGER_VOLUME = Number(process.env.MIN_TRIGGER_VOLUME || 50000);
const REQUIRE_HIGHER_CLOSE = process.env.REQUIRE_HIGHER_CLOSE !== "false";

const SCAN_START_HOUR_PT = Number(process.env.SCAN_START_HOUR_PT || 6);
const SCAN_END_HOUR_PT = Number(process.env.SCAN_END_HOUR_PT || 13);
const ALERT_COOLDOWN_SEC = Number(process.env.ALERT_COOLDOWN_SEC || 0);

const RANK_REFRESH_MS = Number(process.env.RANK_REFRESH_MS || 1000);
const TOP50_LOG_MS = Number(process.env.TOP50_LOG_MS || 15000);

const WS_URL = process.env.MASSIVE_WS_URL || "wss://socket.massive.com/stocks";
const TG_TOKEN = process.env.TELEGRAM_BOT_TOKEN || "";
const TG_CHAT = process.env.TELEGRAM_CHAT_ID || "";

if (!API_KEY) throw new Error("Set MASSIVE_API_KEY in Railway");

// Major U.S. listing exchanges. This blocks OTC while still allowing
// legitimate U.S.-listed foreign issuers / ADRs when Massive classifies them
// differently from ordinary common stock.
const ALLOWED_EXCHANGES = new Set([
  "XNYS", // NYSE
  "XNAS", // Nasdaq
  "ARCX", // NYSE Arca
  "XASE", // NYSE American
  "BATS", // Cboe BZX
  "IEXG", // IEX
]);

// Build this dynamically from Massive ticker-type descriptions.
// We reject obvious non-stock trading vehicles but do NOT require type=CS.
const excludedTypeCodes = new Set();

const eligible = new Set();
const prevClose = new Map();
const live = new Map();
const top50 = new Set();
const top50Info = new Map();

const currentBars = new Map();
const barHistory = new Map();
const lastAlert = new Map();

let ws = null;
let lastRankAt = 0;
let lastTop50LogAt = 0;
let previousCloseDate = null;

function pt(ts = Date.now()) {
  return Object.fromEntries(
    new Intl.DateTimeFormat("en-US", {
      timeZone: "America/Los_Angeles",
      hour12: false,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    }).formatToParts(new Date(ts)).map(x => [x.type, x.value])
  );
}

function active(ts = Date.now()) {
  const h = Number(pt(ts).hour);
  return h >= SCAN_START_HOUR_PT && h < SCAN_END_HOUR_PT;
}

function bucket30s(ts) {
  return Math.floor(ts / 30000) * 30000;
}

function yyyyMmDdUTC(ms) {
  return new Date(ms).toISOString().slice(0, 10);
}

async function fetchJson(url) {
  const r = await fetch(url);
  const body = await r.text();

  if (!r.ok) {
    throw new Error(`${r.status} ${body.slice(0, 500)}`);
  }

  try {
    return JSON.parse(body);
  } catch {
    throw new Error(`Invalid JSON: ${body.slice(0, 300)}`);
  }
}

function descriptionLooksLikeJunk(description = "") {
  const d = String(description).toLowerCase();

  // We want operating-company equities, including legitimate foreign/ADR listings.
  // Explicitly reject instruments that commonly pollute raw % gainer rankings.
  return (
    d.includes("warrant") ||
    d.includes("right") ||
    d.includes("unit") ||
    d.includes("preferred") ||
    d.includes("preference") ||
    d.includes("exchange traded fund") ||
    d.includes("exchange-traded fund") ||
    d.includes("etf") ||
    d.includes("exchange traded note") ||
    d.includes("exchange-traded note") ||
    d.includes("etn") ||
    d.includes("closed end fund") ||
    d.includes("closed-end fund") ||
    d.includes("index") ||
    d.includes("basket")
  );
}

async function loadTickerTypeBlacklist() {
  excludedTypeCodes.clear();

  try {
    const d = await fetchJson(
      `https://api.massive.com/v3/reference/tickers/types` +
      `?asset_class=stocks&locale=us&apiKey=${encodeURIComponent(API_KEY)}`
    );

    const rows = Array.isArray(d?.results)
      ? d.results
      : d?.results
        ? [d.results]
        : [];

    for (const r of rows) {
      const code = String(r?.code || "").toUpperCase();
      const description = String(r?.description || "");

      if (code && descriptionLooksLikeJunk(description)) {
        excludedTypeCodes.add(code);
      }
    }

    console.log(
      `[TYPES] Excluding ${excludedTypeCodes.size} junk instrument types: ` +
      `${[...excludedTypeCodes].join(",") || "none returned"}`
    );
  } catch (e) {
    // Reference classification is a quality filter, not a reason to kill the scanner.
    console.error("[TYPES] Could not load ticker types:", e.message);
  }
}

function tickerLooksLikeJunkSymbol(ticker) {
  // Keep normal 1-5 letter tickers such as GPRO, SSM, AEHL, NCRA, LABT, PETZ.
  // This naturally drops many warrant/unit/right symbols with punctuation/suffixes.
  return !/^[A-Z]{1,5}$/.test(ticker);
}

async function loadEligibleListedEquities() {
  eligible.clear();

  let url =
    `https://api.massive.com/v3/reference/tickers` +
    `?market=stocks&active=true&limit=1000&sort=ticker&order=asc` +
    `&apiKey=${encodeURIComponent(API_KEY)}`;

  let pages = 0;
  let rejectedType = 0;
  let rejectedExchange = 0;
  let rejectedSymbol = 0;

  while (url && pages < 100) {
    const d = await fetchJson(url);
    const rows = Array.isArray(d?.results) ? d.results : [];

    for (const r of rows) {
      const ticker = String(r?.ticker || "").toUpperCase();
      const type = String(r?.type || "").toUpperCase();
      const exchange = String(r?.primary_exchange || "").toUpperCase();

      if (!ticker || tickerLooksLikeJunkSymbol(ticker)) {
        rejectedSymbol++;
        continue;
      }

      if (excludedTypeCodes.has(type)) {
        rejectedType++;
        continue;
      }

      // Require an actual major U.S. primary listing. No OTC.
      if (!ALLOWED_EXCHANGES.has(exchange)) {
        rejectedExchange++;
        continue;
      }

      eligible.add(ticker);
    }

    const next = d?.next_url;
    if (!next) break;

    url = next.includes("apiKey=")
      ? next
      : `${next}${next.includes("?") ? "&" : "?"}apiKey=${encodeURIComponent(API_KEY)}`;

    pages++;
  }

  console.log(
    `[UNIVERSE] eligible=${eligible.size} ` +
    `rejectedType=${rejectedType} rejectedExchange=${rejectedExchange} ` +
    `rejectedSymbol=${rejectedSymbol}`
  );
}

// CRITICAL FIX:
// adjusted=false keeps yesterday's close on the same raw price basis as today's
// live WebSocket price. This avoids fake huge gainers caused by split-adjusted
// historical closes being compared with unadjusted real-time prices.
async function loadPreviousCloses() {
  prevClose.clear();
  const now = Date.now();

  for (let daysBack = 1; daysBack <= 10; daysBack++) {
    const date = yyyyMmDdUTC(now - daysBack * 86400000);

    try {
      const d = await fetchJson(
        `https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/${date}` +
        `?adjusted=false&include_otc=false&apiKey=${encodeURIComponent(API_KEY)}`
      );

      const rows = Array.isArray(d?.results) ? d.results : [];
      if (rows.length < 100) continue;

      for (const r of rows) {
        const ticker = String(r?.T || "").toUpperCase();
        const close = Number(r?.c || 0);

        if (eligible.has(ticker) && close > 0) {
          prevClose.set(ticker, close);
        }
      }

      if (prevClose.size > 100) {
        previousCloseDate = date;
        console.log(
          `[PREVCLOSE] Loaded ${prevClose.size} UNADJUSTED closes from ${date}`
        );
        return;
      }
    } catch (e) {
      console.error(`[PREVCLOSE] ${date}: ${e.message}`);
    }
  }

  throw new Error("Could not load previous trading-day closes.");
}

function rebuildTop50() {
  const ranked = [];

  for (const [ticker, x] of live) {
    if (!eligible.has(ticker)) continue;

    const prev = prevClose.get(ticker);
    if (!(prev > 0)) continue;

    const price = Number(x.price || 0);
    if (!(price >= PRICE_MIN && price <= PRICE_MAX)) continue;

    const pct = ((price - prev) / prev) * 100;
    if (!Number.isFinite(pct) || pct <= 0) continue;

    ranked.push({
      ticker,
      price,
      pct,
      dayVolume: Number(x.dayVolume || 0),
      updatedAt: x.updatedAt,
    });
  }

  ranked.sort((a, b) => {
    if (b.pct !== a.pct) return b.pct - a.pct;
    return b.dayVolume - a.dayVolume;
  });

  const leaders = ranked.slice(0, TOP_GAINERS_LIMIT);

  top50.clear();
  top50Info.clear();

  leaders.forEach((x, i) => {
    top50.add(x.ticker);
    top50Info.set(x.ticker, {
      ...x,
      rank: i + 1,
    });
  });

  lastRankAt = Date.now();

  if (Date.now() - lastTop50LogAt >= TOP50_LOG_MS) {
    lastTop50LogAt = Date.now();

    console.log(
      `[TOP50] count=${leaders.length} eligibleLive=${ranked.length} | ` +
      leaders.map((x, i) =>
        `#${i + 1} ${x.ticker} +${x.pct.toFixed(1)}% V=${Math.round(x.dayVolume)}`
      ).join(" | ")
    );
  }
}

function rememberCompletedBar(sym, bar) {
  const arr = barHistory.get(sym) || [];
  arr.push(bar);
  if (arr.length > 3) arr.shift();
  barHistory.set(sym, arr);
}

function getPreviousCompletedBar(sym, barStart) {
  const arr = barHistory.get(sym) || [];
  return [...arr].reverse().find(b => b.start === barStart - 30000) || null;
}

function onSecondAggregate(m) {
  const sym = String(m?.sym || "").toUpperCase();
  const ts = Number(m?.s || Date.now());
  const price = Number(m?.c || 0);

  if (!sym || !eligible.has(sym) || !(price > 0)) return;

  live.set(sym, {
    price,
    dayVolume: Number(m?.av || 0),
    updatedAt: ts,
  });

  if (Date.now() - lastRankAt >= RANK_REFRESH_MS) {
    rebuildTop50();
  }

  // Build 30-second candles BEFORE a stock enters Top 50.
  // That way a fast-rising stock already has a previous 30-second baseline
  // the moment it becomes a Top-50 gainer.
  if (!active(ts)) return;
  if (!(price >= PRICE_MIN && price <= PRICE_MAX)) return;

  const start = bucket30s(ts);
  let bar = currentBars.get(sym);

  if (!bar || bar.start !== start) {
    if (bar) {
      const prior = getPreviousCompletedBar(sym, bar.start);
      rememberCompletedBar(sym, bar);

      evaluateCompletedBar(sym, bar, prior).catch(e =>
        console.error(`[EVAL][${sym}]`, e.message)
      );
    }

    currentBars.set(sym, {
      start,
      open: Number(m?.o || price),
      high: Number(m?.h || price),
      low: Number(m?.l || price),
      close: price,
      volume: Number(m?.v || 0),
    });

    return;
  }

  bar.high = Math.max(bar.high, Number(m?.h || price));
  bar.low = Math.min(bar.low, Number(m?.l || price));
  bar.close = price;
  bar.volume += Number(m?.v || 0);
}

async function evaluateCompletedBar(sym, bar, prior) {
  if (!prior) return;

  const info = top50Info.get(sym);
  const isTop50 = top50.has(sym);

  const green = bar.close > bar.open;
  const higherClose = bar.close > prior.close;
  const ratio = prior.volume > 0 ? bar.volume / prior.volume : 0;
  const enoughVolume = bar.volume >= MIN_TRIGGER_VOLUME;

  // IMPORTANT:
  // Every completed candle for EVERY current Top-50 name gets logged.
  // This lets you confirm a big mover was scanned even when it failed a trigger rule.
  if (isTop50) {
    console.log(
      `[SCAN50] #${info?.rank || "?"} ${sym} ` +
      `day=+${Number(info?.pct || 0).toFixed(2)}% ` +
      `V=${Math.round(bar.volume)} prevV=${Math.round(prior.volume)} ` +
      `x=${ratio.toFixed(2)} green=${green} ` +
      `higherClose=${higherClose} minVol=${enoughVolume}`
    );
  }

  if (!isTop50) return;
  if (!green) return;
  if (REQUIRE_HIGHER_CLOSE && !higherClose) return;
  if (!enoughVolume) return;
  if (prior.volume <= 0) return;
  if (ratio < VOLUME_MULTIPLIER) return;

  const now = Date.now();
  const last = lastAlert.get(sym) || 0;

  if (
    ALERT_COOLDOWN_SEC > 0 &&
    now - last < ALERT_COOLDOWN_SEC * 1000
  ) {
    return;
  }

  lastAlert.set(sym, now);

  const q = pt(bar.start);

  const text =
`🚨 TOP-50 30-SEC VOLUME SPIKE
${sym} | Rank #${info?.rank || "?"}
Price: $${bar.close.toFixed(2)}
Day: +${Number(info?.pct || 0).toFixed(2)}%
30s Volume: ${Math.round(bar.volume).toLocaleString()}
Previous 30s: ${Math.round(prior.volume).toLocaleString()}
Spike: ${ratio.toFixed(2)}x
GREEN: YES
Higher close: ${higherClose ? "YES" : "NO"}
${q.hour}:${q.minute}:${q.second} PT`;

  console.log("[ALERT]", text.replace(/\n/g, " | "));

  if (TG_TOKEN && TG_CHAT) {
    const r = await fetch(
      `https://api.telegram.org/bot${TG_TOKEN}/sendMessage`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          chat_id: TG_CHAT,
          text,
        }),
      }
    );

    if (!r.ok) {
      console.error(
        "[TELEGRAM]",
        r.status,
        (await r.text()).slice(0, 300)
      );
    }
  }
}

function connectWebSocket() {
  ws = new WebSocket(WS_URL);

  ws.on("open", () => {
    ws.send(JSON.stringify({
      action: "auth",
      params: API_KEY,
    }));
  });

  ws.on("message", raw => {
    let messages;

    try {
      messages = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (!Array.isArray(messages)) messages = [messages];

    for (const m of messages) {
      if (m.ev === "status") {
        console.log("[WS]", m.status, m.message || "");

        if (m.status === "auth_success") {
          ws.send(JSON.stringify({
            action: "subscribe",
            params: "A.*",
          }));

          console.log("[WS] subscribing to A.*");
        }
      } else if (m.ev === "A") {
        onSecondAggregate(m);
      }
    }
  });

  ws.on("error", e => {
    console.error("[WS]", e.message);
  });

  ws.on("close", () => {
    console.log("[WS] closed; reconnecting in 3 seconds");
    setTimeout(connectWebSocket, 3000);
  });
}

http.createServer((req, res) => {
  res.setHeader("content-type", "application/json");

  if (req.url === "/health") {
    const leaders = [...top50Info.values()]
      .sort((a, b) => a.rank - b.rank)
      .map(x => ({
        rank: x.rank,
        ticker: x.ticker,
        price: Number(x.price.toFixed(4)),
        pct: Number(x.pct.toFixed(2)),
        dayVolume: Math.round(x.dayVolume),
      }));

    res.end(JSON.stringify({
      ok: true,
      scanner: "TOP50_RANKED_30SEC_FIXED",
      previousCloseDate,
      previousCloseAdjusted: false,
      eligibleListedEquities: eligible.size,
      excludedTypeCodes: [...excludedTypeCodes],
      previousCloseTickers: prevClose.size,
      liveEligibleTickers: live.size,
      top50Count: top50.size,
      top50: leaders,
      websocket:
        ws?.readyState === WebSocket.OPEN ? "open" : "closed",
      config: {
        TOP_GAINERS_LIMIT,
        PRICE_MIN,
        PRICE_MAX,
        VOLUME_MULTIPLIER,
        MIN_TRIGGER_VOLUME,
        REQUIRE_HIGHER_CLOSE,
        SCAN_START_HOUR_PT,
        SCAN_END_HOUR_PT,
        ALERT_COOLDOWN_SEC,
        RANK_REFRESH_MS,
      }
    }));

    return;
  }

  res.statusCode = 404;
  res.end(JSON.stringify({ error: "not found" }));
}).listen(PORT, "0.0.0.0", () => {
  console.log(`[HTTP] ${PORT}`);
});

async function start() {
  console.log("TOP-50 RANKED / 30-SECOND SCANNER — FIXED");
  console.log(
    `Rules: top ${TOP_GAINERS_LIMIT}, price ${PRICE_MIN}-${PRICE_MAX}, ` +
    `30s volume >= ${MIN_TRIGGER_VOLUME}, spike >= ${VOLUME_MULTIPLIER}x, ` +
    `green=true, higherClose=${REQUIRE_HIGHER_CLOSE}, ` +
    `${SCAN_START_HOUR_PT}:00-${SCAN_END_HOUR_PT}:00 PT`
  );

  await loadTickerTypeBlacklist();
  await loadEligibleListedEquities();
  await loadPreviousCloses();
  connectWebSocket();
}

start().catch(e => {
  console.error("[FATAL]", e.message);
  process.exit(1);
});
