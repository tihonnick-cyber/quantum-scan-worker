"use strict";

const http = require("http");
const WebSocket = require("ws");

// ============================================================
// ENVIRONMENT VARIABLES
// ============================================================

const API_KEY = process.env.MASSIVE_API_KEY;

const PORT = Number(process.env.PORT || 8080);

// Top gainers universe
const TOP_GAINERS_LIMIT = Number(process.env.TOP_GAINERS_LIMIT || 50);

// Stock price range
const PRICE_MIN = Number(process.env.PRICE_MIN || 0);
const PRICE_MAX = Number(process.env.PRICE_MAX || 10);

// YOUR TWO MAIN ADJUSTABLE TRIGGER VARIABLES
const MIN_TRIGGER_VOLUME = Number(
  process.env.MIN_TRIGGER_VOLUME || 50000
);

const VOLUME_MULTIPLIER = Number(
  process.env.VOLUME_MULTIPLIER || 3
);

// Optional bullish filter
const REQUIRE_HIGHER_CLOSE =
  process.env.REQUIRE_HIGHER_CLOSE !== "false";

// Scanner hours Pacific Time
const SCAN_START_HOUR_PT = Number(
  process.env.SCAN_START_HOUR_PT || 6
);

const SCAN_END_HOUR_PT = Number(
  process.env.SCAN_END_HOUR_PT || 13
);

// Alert cooldown
const ALERT_COOLDOWN_SEC = Number(
  process.env.ALERT_COOLDOWN_SEC || 0
);

// Recalculate Top 50 once per second
const RANK_REFRESH_MS = Number(
  process.env.RANK_REFRESH_MS || 1000
);

// Print Top 50 list every 15 seconds
const TOP50_LOG_MS = Number(
  process.env.TOP50_LOG_MS || 15000
);

// Massive WebSocket
const WS_URL =
  process.env.MASSIVE_WS_URL ||
  "wss://socket.massive.com/stocks";

// Telegram
const TELEGRAM_BOT_TOKEN =
  process.env.TELEGRAM_BOT_TOKEN || "";

const TELEGRAM_CHAT_ID =
  process.env.TELEGRAM_CHAT_ID || "";

if (!API_KEY) {
  throw new Error("Missing MASSIVE_API_KEY");
}

// ============================================================
// ALLOWED / EXCLUDED STOCK TYPES
// ============================================================

// Major U.S. exchanges
const ALLOWED_EXCHANGES = new Set([
  "XNYS",
  "XNAS",
  "ARCX",
  "XASE",
  "BATS",
  "IEXG",
]);

// These are populated from Massive's ticker-types endpoint.
const excludedTypeCodes = new Set();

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

const lastAlert = new Map();

let ws = null;

let reconnectTimer = null;

let lastRankAt = 0;

let lastTop50LogAt = 0;

let previousCloseDate = null;

// ============================================================
// TIME HELPERS
// ============================================================

function pacificParts(timestamp = Date.now()) {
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
    })
      .formatToParts(new Date(timestamp))
      .map(x => [x.type, x.value])
  );
}

function scannerActive(timestamp = Date.now()) {
  const hour = Number(
    pacificParts(timestamp).hour
  );

  return (
    hour >= SCAN_START_HOUR_PT &&
    hour < SCAN_END_HOUR_PT
  );
}

function bucket30Seconds(timestamp) {
  return (
    Math.floor(timestamp / 30000) *
    30000
  );
}

function dateFromPacificOffset(daysBack = 0) {
  const now = new Date();

  const parts = pacificParts(
    now.getTime() -
      daysBack * 86400000
  );

  return (
    `${parts.year}-` +
    `${parts.month}-` +
    `${parts.day}`
  );
}

// ============================================================
// HTTP HELPER
// ============================================================

async function fetchJson(url) {
  const response = await fetch(url);

  const text = await response.text();

  if (!response.ok) {
    throw new Error(
      `${response.status} ${text.slice(0, 500)}`
    );
  }

  try {
    return JSON.parse(text);
  } catch {
    throw new Error(
      `Invalid JSON response: ${text.slice(0, 300)}`
    );
  }
}

// ============================================================
// FILTER BAD SECURITY TYPES
// ============================================================

function descriptionLooksLikeJunk(description = "") {
  const d =
    String(description).toLowerCase();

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
  try {
    const url =
      `https://api.massive.com/v3/reference/tickers/types` +
      `?asset_class=stocks` +
      `&locale=us` +
      `&apiKey=${encodeURIComponent(API_KEY)}`;

    const data =
      await fetchJson(url);

    const results =
      Array.isArray(data?.results)
        ? data.results
        : [];

    for (const item of results) {
      const code =
        String(item?.code || "")
          .toUpperCase();

      const description =
        String(item?.description || "");

      if (
        code &&
        descriptionLooksLikeJunk(
          description
        )
      ) {
        excludedTypeCodes.add(code);
      }
    }

    console.log(
      `[TYPES] Excluding ${excludedTypeCodes.size} instrument types`
    );
  } catch (error) {
    console.error(
      "[TYPES]",
      error.message
    );
  }
}

// ============================================================
// BUILD ELIGIBLE STOCK UNIVERSE
// ============================================================

function validTickerSymbol(ticker) {
  return /^[A-Z]{1,5}$/.test(ticker);
}

async function loadEligibleStocks() {
  eligible.clear();

  let url =
    `https://api.massive.com/v3/reference/tickers` +
    `?market=stocks` +
    `&active=true` +
    `&limit=1000` +
    `&sort=ticker` +
    `&order=asc` +
    `&apiKey=${encodeURIComponent(API_KEY)}`;

  let pages = 0;

  let rejectedType = 0;
  let rejectedExchange = 0;
  let rejectedSymbol = 0;

  while (url && pages < 100) {
    const data =
      await fetchJson(url);

    const results =
      Array.isArray(data?.results)
        ? data.results
        : [];

    for (const stock of results) {
      const ticker =
        String(stock?.ticker || "")
          .toUpperCase();

      const type =
        String(stock?.type || "")
          .toUpperCase();

      const exchange =
        String(
          stock?.primary_exchange || ""
        ).toUpperCase();

      if (
        !ticker ||
        !validTickerSymbol(ticker)
      ) {
        rejectedSymbol++;
        continue;
      }

      if (
        excludedTypeCodes.has(type)
      ) {
        rejectedType++;
        continue;
      }

      if (
        !ALLOWED_EXCHANGES.has(exchange)
      ) {
        rejectedExchange++;
        continue;
      }

      eligible.add(ticker);
    }

    const next =
      data?.next_url;

    if (!next) break;

    url = next.includes("apiKey=")
      ? next
      : `${next}${
          next.includes("?") ? "&" : "?"
        }apiKey=${encodeURIComponent(
          API_KEY
        )}`;

    pages++;
  }

  console.log(
    `[UNIVERSE] eligible=${eligible.size} ` +
    `rejectedType=${rejectedType} ` +
    `rejectedExchange=${rejectedExchange} ` +
    `rejectedSymbol=${rejectedSymbol}`
  );
}

// ============================================================
// LOAD TRUE PREVIOUS TRADING-DAY CLOSE
// ============================================================

// Important:
// This never uses today's trading date.
//
// We start with "yesterday Pacific time"
// and work backward until Massive returns
// a real trading session.
//
// adjusted=false is intentional.
// We are comparing raw prior close
// against raw live prices.

async function loadPreviousCloses() {
  previousClose.clear();

  for (
    let daysBack = 1;
    daysBack <= 10;
    daysBack++
  ) {
    const date =
      dateFromPacificOffset(daysBack);

    try {
      const url =
        `https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/${date}` +
        `?adjusted=false` +
        `&include_otc=false` +
        `&apiKey=${encodeURIComponent(API_KEY)}`;

      const data =
        await fetchJson(url);

      const results =
        Array.isArray(data?.results)
          ? data.results
          : [];

      if (results.length < 100) {
        continue;
      }

      for (const row of results) {
        const ticker =
          String(row?.T || "")
            .toUpperCase();

        const close =
          Number(row?.c || 0);

        if (
          eligible.has(ticker) &&
          close > 0
        ) {
          previousClose.set(
            ticker,
            close
          );
        }
      }

      if (
        previousClose.size > 100
      ) {
        previousCloseDate =
          date;

        console.log(
          `[PREVCLOSE] Loaded ${previousClose.size} UNADJUSTED closes from ${date}`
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
// BUILD LIVE TOP 50
// ============================================================

function rebuildTop50() {
  const ranked = [];

  for (
    const [ticker, live]
    of liveMarket
  ) {
    if (
      !eligible.has(ticker)
    ) {
      continue;
    }

    const prev =
      previousClose.get(ticker);

    if (!(prev > 0)) {
      continue;
    }

    const price =
      Number(live.price || 0);

    if (
      price < PRICE_MIN ||
      price > PRICE_MAX
    ) {
      continue;
    }

    const percent =
      ((price - prev) / prev) *
      100;

    if (
      !Number.isFinite(percent) ||
      percent <= 0
    ) {
      continue;
    }

    ranked.push({
      ticker,
      price,
      pct: percent,

      dayVolume:
        Number(
          live.dayVolume || 0
        ),

      updatedAt:
        live.updatedAt,
    });
  }

  ranked.sort(
    (a, b) => {

      if (b.pct !== a.pct) {
        return b.pct - a.pct;
      }

      return (
        b.dayVolume -
        a.dayVolume
      );
    }
  );

  const leaders =
    ranked.slice(
      0,
      TOP_GAINERS_LIMIT
    );

  top50.clear();

  top50Info.clear();

  leaders.forEach(
    (stock, index) => {

      const info = {
        ...stock,
        rank:
          index + 1,
      };

      top50.add(
        stock.ticker
      );

      top50Info.set(
        stock.ticker,
        info
      );
    }
  );

  lastRankAt =
    Date.now();

  if (
    Date.now() -
      lastTop50LogAt >=
    TOP50_LOG_MS
  ) {
    lastTop50LogAt =
      Date.now();

    console.log(
      `[TOP50] count=${leaders.length} | ` +
      leaders
        .map(
          x =>
            `#${x.rank || ""}${x.ticker} +${x.pct.toFixed(1)}%`
        )
        .join(" | ")
    );
  }
}

// ============================================================
// 30-SECOND BAR HISTORY
// ============================================================

function rememberCompletedBar(
  ticker,
  bar
) {
  const history =
    barHistory.get(ticker) || [];

  history.push(bar);

  if (
    history.length > 4
  ) {
    history.shift();
  }

  barHistory.set(
    ticker,
    history
  );
}

function getPreviousCompletedBar(
  ticker,
  currentStart
) {
  const history =
    barHistory.get(ticker) || [];

  return (
    [...history]
      .reverse()
      .find(
        bar =>
          bar.start ===
          currentStart - 30000
      ) || null
  );
}

// ============================================================
// PROCESS MASSIVE PER-SECOND AGGREGATES
// ============================================================

function onSecondAggregate(message) {
  const ticker =
    String(message?.sym || "")
      .toUpperCase();

  const timestamp =
    Number(
      message?.s ||
      Date.now()
    );

  const price =
    Number(
      message?.c || 0
    );

  if (
    !ticker ||
    !eligible.has(ticker) ||
    !(price > 0)
  ) {
    return;
  }

  // Update live market price
  liveMarket.set(
    ticker,
    {
      price,

      dayVolume:
        Number(
          message?.av || 0
        ),

      updatedAt:
        timestamp,
    }
  );

  // Rebuild Top 50 periodically
  if (
    Date.now() -
      lastRankAt >=
    RANK_REFRESH_MS
  ) {
    rebuildTop50();
  }

  // Outside scan hours:
  // still track live prices
  // but do not build trigger bars.
  if (
    !scannerActive(timestamp)
  ) {
    return;
  }

  // Keep only stocks inside price range
  if (
    price < PRICE_MIN ||
    price > PRICE_MAX
  ) {
    return;
  }

  const start =
    bucket30Seconds(
      timestamp
    );

  let bar =
    currentBars.get(
      ticker
    );

  // New 30-second candle
  if (
    !bar ||
    bar.start !== start
  ) {
    if (bar) {
      const previous =
        getPreviousCompletedBar(
          ticker,
          bar.start
        );

      rememberCompletedBar(
        ticker,
        bar
      );

      evaluateCompletedBar(
        ticker,
        bar,
        previous
      ).catch(error => {
        console.error(
          `[EVAL][${ticker}]`,
          error.message
        );
      });
    }

    currentBars.set(
      ticker,
      {
        start,

        open:
          Number(
            message?.o ||
            price
          ),

        high:
          Number(
            message?.h ||
            price
          ),

        low:
          Number(
            message?.l ||
            price
          ),

        close:
          price,

        volume:
          Number(
            message?.v || 0
          ),
      }
    );

    return;
  }

  // Update current 30-second bar
  bar.high =
    Math.max(
      bar.high,
      Number(
        message?.h ||
        price
      )
    );

  bar.low =
    Math.min(
      bar.low,
      Number(
        message?.l ||
        price
      )
    );

  bar.close =
    price;

  bar.volume +=
    Number(
      message?.v || 0
    );
}

// ============================================================
// ALERT LOGIC
// ============================================================

async function evaluateCompletedBar(
  ticker,
  bar,
  previous
) {
  if (!previous) {
    return;
  }

  const info =
    top50Info.get(ticker);

  const isTop50 =
    top50.has(ticker);

  const green =
    bar.close >
    bar.open;

  const higherClose =
    bar.close >
    previous.close;

  const ratio =
    previous.volume > 0
      ? bar.volume /
        previous.volume
      : 0;

  const enoughVolume =
    bar.volume >=
    MIN_TRIGGER_VOLUME;

  // Log EVERY Top-50 completed candle.
  //
  // This tells you whether a stock was scanned
  // even when it did not alert.
  if (isTop50) {
    console.log(
      `[SCAN50] ` +
      `#${info?.rank || "?"} ` +
      `${ticker} ` +
      `day=+${Number(
        info?.pct || 0
      ).toFixed(2)}% ` +
      `V=${Math.round(
        bar.volume
      )} ` +
      `prevV=${Math.round(
        previous.volume
      )} ` +
      `x=${ratio.toFixed(
        2
      )} ` +
      `green=${green} ` +
      `higherClose=${higherClose} ` +
      `minVolPass=${enoughVolume}`
    );
  }

  // ========================================================
  // EXACT ALERT RULES
  // ========================================================

  // Must be current Top 50
  if (!isTop50) {
    return;
  }

  // Current candle must be green
  if (!green) {
    return;
  }

  // Optional:
  // current close > previous 30-sec close
  if (
    REQUIRE_HIGHER_CLOSE &&
    !higherClose
  ) {
    return;
  }

  // YOUR MINIMUM VOLUME VARIABLE
  if (
    bar.volume <
    MIN_TRIGGER_VOLUME
  ) {
    return;
  }

  if (
    previous.volume <= 0
  ) {
    return;
  }

  // YOUR MULTIPLIER VARIABLE
  if (
    ratio <
    VOLUME_MULTIPLIER
  ) {
    return;
  }

  // ========================================================
  // COOLDOWN
  // ========================================================

  const now =
    Date.now();

  const last =
    lastAlert.get(ticker) ||
    0;

  if (
    ALERT_COOLDOWN_SEC >
      0 &&
    now - last <
      ALERT_COOLDOWN_SEC *
        1000
  ) {
    return;
  }

  lastAlert.set(
    ticker,
    now
  );

  // ========================================================
  // TELEGRAM MESSAGE
  // ========================================================

  const time =
    pacificParts(
      bar.start
    );

  const text =
`🚨 TOP-50 30-SEC VOLUME SPIKE

${ticker} | Rank #${info?.rank || "?"}

Price: $${bar.close.toFixed(2)}

Day: +${Number(info?.pct || 0).toFixed(2)}%

30s Volume:
${Math.round(bar.volume).toLocaleString()}

Previous 30s:
${Math.round(previous.volume).toLocaleString()}

Spike:
${ratio.toFixed(2)}x

GREEN candle

Higher close:
${higherClose ? "YES" : "NO"}

${time.hour}:${time.minute}:${time.second} PT`;

  console.log(
    "[ALERT]",
    text.replace(
      /\n/g,
      " | "
    )
  );

  if (
    TELEGRAM_BOT_TOKEN &&
    TELEGRAM_CHAT_ID
  ) {
    try {
      const response =
        await fetch(
          `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`,
          {
            method:
              "POST",

            headers: {
              "content-type":
                "application/json",
            },

            body:
              JSON.stringify({
                chat_id:
                  TELEGRAM_CHAT_ID,

                text,
              }),
          }
        );

      if (!response.ok) {
        console.error(
          "[TELEGRAM]",
          response.status,
          (
            await response.text()
          ).slice(
            0,
            300
          )
        );
      }
    } catch (error) {
      console.error(
        "[TELEGRAM]",
        error.message
      );
    }
  }
}

// ============================================================
// WEBSOCKET
// ============================================================

function scheduleReconnect() {
  if (reconnectTimer) {
    return;
  }

  reconnectTimer =
    setTimeout(() => {
      reconnectTimer =
        null;

      connectWebSocket();
    }, 5000);
}

function connectWebSocket() {
  // Prevent accidental duplicate sockets
  if (
    ws &&
    (
      ws.readyState ===
        WebSocket.OPEN ||
      ws.readyState ===
        WebSocket.CONNECTING
    )
  ) {
    return;
  }

  console.log(
    "[WS] connecting"
  );

  ws =
    new WebSocket(
      WS_URL
    );

  ws.on(
    "open",
    () => {
      console.log(
        "[WS] connected"
      );

      ws.send(
        JSON.stringify({
          action:
            "auth",

          params:
            API_KEY,
        })
      );
    }
  );

  ws.on(
    "message",
    raw => {
      let messages;

      try {
        messages =
          JSON.parse(
            raw.toString()
          );
      } catch {
        return;
      }

      if (
        !Array.isArray(
          messages
        )
      ) {
        messages =
          [messages];
      }

      for (
        const message
        of messages
      ) {
        if (
          message.ev ===
          "status"
        ) {
          console.log(
            "[WS]",
            message.status,
            message.message ||
              ""
          );

          if (
            message.status ===
            "auth_success"
          ) {
            ws.send(
              JSON.stringify({
                action:
                  "subscribe",

                params:
                  "A.*",
              })
            );

            console.log(
              "[WS] subscribing to A.*"
            );
          }
        }

        else if (
          message.ev ===
          "A"
        ) {
          onSecondAggregate(
            message
          );
        }
      }
    }
  );

  ws.on(
    "error",
    error => {
      console.error(
        "[WS] error",
        error.message
      );
    }
  );

  ws.on(
    "close",
    () => {
      console.log(
        "[WS] closed"
      );

      ws = null;

      scheduleReconnect();
    }
  );
}

// ============================================================
// HTTP HEALTH ENDPOINT
// ============================================================

http
  .createServer(
    (req, res) => {
      res.setHeader(
        "content-type",
        "application/json"
      );

      if (
        req.url ===
        "/health"
      ) {
        const leaders =
          [
            ...top50Info.values()
          ]
            .sort(
              (a, b) =>
                a.rank -
                b.rank
            )
            .map(
              x => ({
                rank:
                  x.rank,

                ticker:
                  x.ticker,

                price:
                  Number(
                    x.price.toFixed(
                      4
                    )
                  ),

                pct:
                  Number(
                    x.pct.toFixed(
                      2
                    )
                  ),

                dayVolume:
                  Math.round(
                    x.dayVolume
                  ),
              })
            );

        res.end(
          JSON.stringify(
            {
              ok: true,

              scanner:
                "TOP50_30SEC_SIMPLE",

              previousCloseDate,

              websocket:
                ws?.readyState ===
                WebSocket.OPEN
                  ? "open"
                  : "closed",

              eligibleStocks:
                eligible.size,

              previousCloseTickers:
                previousClose.size,

              liveStocksSeen:
                liveMarket.size,

              top50Count:
                top50.size,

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
              },

              top50:
                leaders,
            },
            null,
            2
          )
        );

        return;
      }

      res.statusCode =
        404;

      res.end(
        JSON.stringify({
          error:
            "not found",
        })
      );
    }
  )
  .listen(
    PORT,
    "0.0.0.0",
    () => {
      console.log(
        `[HTTP] ${PORT}`
      );
    }
  );

// ============================================================
// START
// ============================================================

async function start() {
  console.log(
    "=========================================="
  );

  console.log(
    "TOP-50 / 30-SECOND VOLUME SCANNER"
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
    `Minimum 30s volume: ${MIN_TRIGGER_VOLUME.toLocaleString()}`
  );

  console.log(
    `Volume multiplier: ${VOLUME_MULTIPLIER}x`
  );

  console.log(
    `Require green candle: true`
  );

  console.log(
    `Require higher close: ${REQUIRE_HIGHER_CLOSE}`
  );

  console.log(
    `Hours: ${SCAN_START_HOUR_PT}:00 - ${SCAN_END_HOUR_PT}:00 PT`
  );

  console.log(
    "=========================================="
  );

  await loadTickerTypeBlacklist();

  await loadEligibleStocks();

  await loadPreviousCloses();

  connectWebSocket();
}

start().catch(
  error => {
    console.error(
      "[FATAL]",
      error.message
    );

    process.exit(1);
  }
);
