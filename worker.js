"use strict";
const http = require('http');
const WebSocket = require('ws');
const E = process.env;
const num = (k, d) => {
    const n = Number(E[k] ?? d);
    if (!Number.isFinite(n))
        throw Error('Invalid ' + k);
    return n;
};
const bool = (k, d) => E[k] == null ? d : E[k] === 'true';
const C = {
    TOP_GAINERS_LIMIT: num('TOP_GAINERS_LIMIT', 50), PRICE_MIN: num('PRICE_MIN', 0), PRICE_MAX: num('PRICE_MAX', 10),
    MIN_TRIGGER_VOLUME: num('MIN_TRIGGER_VOLUME', 50000), VOLUME_MULTIPLIER: num('VOLUME_MULTIPLIER', 3), REQUIRE_HIGHER_CLOSE: bool('REQUIRE_HIGHER_CLOSE', true),
    SCAN_START_HOUR_PT: num('SCAN_START_HOUR_PT', 0), SCAN_END_HOUR_PT: num('SCAN_END_HOUR_PT', 24), ALERT_COOLDOWN_SEC: num('ALERT_COOLDOWN_SEC', 0),
    RANK_REFRESH_MS: num('RANK_REFRESH_MS', 1000), TOP50_LOG_MS: num('TOP50_LOG_MS', 15000),
    STOCH_ENABLED: bool('STOCH_ENABLED', true), STOCH_TOP_LIMIT: num('STOCH_TOP_LIMIT', 20), STOCH_TIMEFRAME_SEC: 60,
    STOCH_RSI_LENGTH: num('STOCH_RSI_LENGTH', 14), STOCH_K_LENGTH: num('STOCH_K_LENGTH', 14), STOCH_K_SMOOTH: num('STOCH_K_SMOOTH', 3), STOCH_D_LENGTH: num('STOCH_D_LENGTH', 3),
    STOCH_OVERSOLD: num('STOCH_OVERSOLD', 20), STOCH_MIN_CURL: num('STOCH_MIN_CURL', 2), STOCH_EMA_LENGTH: num('STOCH_EMA_LENGTH', 20), STOCH_TREND_LOOKBACK: num('STOCH_TREND_LOOKBACK', 3),
    STOCH_MIN_VOLUME: num('STOCH_MIN_VOLUME', 0),
    STOCH_REQUIRE_CROSSOVER: bool('STOCH_REQUIRE_CROSSOVER', false), STOCH_REQUIRE_GREEN: bool('STOCH_REQUIRE_GREEN', false), STOCH_REQUIRE_ABOVE_VWAP: bool('STOCH_REQUIRE_ABOVE_VWAP', false),
    STOCH_START_HOUR_PT: num('STOCH_START_HOUR_PT', 0), STOCH_END_HOUR_PT: num('STOCH_END_HOUR_PT', 24), STOCH_COOLDOWN_SEC: num('STOCH_COOLDOWN_SEC', 180), STOCH_LOG: bool('STOCH_LOG', true),
    COMBINED_ALERT_ENABLED: bool('COMBINED_ALERT_ENABLED', true), COMBINED_WINDOW_SEC: num('COMBINED_WINDOW_SEC', 90), BAR_GRACE_MS: num('BAR_GRACE_MS', 1500), STOCH_BACKFILL: bool('STOCH_BACKFILL', true)
};
for (const k of ['TOP_GAINERS_LIMIT', 'STOCH_TOP_LIMIT', 'STOCH_RSI_LENGTH', 'STOCH_K_LENGTH', 'STOCH_K_SMOOTH', 'STOCH_D_LENGTH', 'STOCH_EMA_LENGTH', 'STOCH_TREND_LOOKBACK'])
    if (!Number.isInteger(C[k]) || C[k] < 1)
        throw Error('Invalid ' + k);
if (C.STOCH_MIN_VOLUME < 0)
    throw Error('Invalid STOCH_MIN_VOLUME');
const KEY = E.MASSIVE_API_KEY || E.POLYGON_API_KEY;
const PORT = num('PORT', 8080), WS = E.MASSIVE_WS_URL || 'wss://socket.massive.com/stocks';
const token = E.TELEGRAM_BOT_TOKEN, chat = E.TELEGRAM_CHAT_ID;
const fmt = new Intl.DateTimeFormat('en-US', {
    timeZone: 'America/Los_Angeles', hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit'
});
function parts(t = Date.now()) {
    return Object.fromEntries(fmt.formatToParts(new Date(t)).map(x => [x.type, x.value]));
}
function date(t = Date.now()) {
    const p = parts(t);
    return `${p.year}-${p.month}-${p.day}`;
}
function hour(t) {
    const p = parts(t);
    return +p.hour + p.minute / 60 + p.second / 3600;
}
function label(t) {
    const p = parts(t);
    return `${p.hour}:${p.minute}:${p.second} PT`;
}
// Alert windows use Pacific time; overnight windows are supported.
function active(t, a, b) {
    const h = hour(t);
    return a < b ? h >= a && h < b : a > b ? h >= a || h < b : false;
}
for (const k of ["SCAN_START_HOUR_PT", "STOCH_START_HOUR_PT"])
    if (C[k] < 0 || C[k] >= 24)
        throw Error("Invalid " + k);
for (const k of ["SCAN_END_HOUR_PT", "STOCH_END_HOUR_PT"])
    if (C[k] < 0 || C[k] > 24)
        throw Error("Invalid " + k);
function priorDate(n) {
    const d = new Date(date() + 'T12:00:00Z');
    d.setUTCDate(d.getUTCDate() - n);
    return d.toISOString().slice(0, 10);
}
const bucket = (t, d) => Math.floor(t / d) * d;
const eligible = new Set(), closes = new Map(), live = new Map(), leaders = new Map(), bars30 = new Map(), bars60 = new Map(), hist30 = new Map(), hist60 = new Map(), readings = new Map(), vwap = new Map(), lastVol = new Map(), lastStoch = new Map(), pairs = new Map(), cooldownV = new Map(), cooldownS = new Map(), pending = new Map(), backfilled = new Set(), retryAt = new Map();
let session = null, previousCloseDate = null, ready = false, refreshing = false, socket = null, authenticated = false, subscribed = false, stopping = false, reconnect = null, lastDataAt = 0, lastLog = 0, generation = 0, backfillBusy = 0;
const counts = {
    volume: 0, stochastic: 0, combined: 0, telegramSuccess: 0, telegramErrors: 0
};
async function api(path) {
    const u = new URL(path, 'https://api.massive.com');
    u.searchParams.set('apiKey', KEY);
    const r = await fetch(u, {
        signal: AbortSignal.timeout(30000)
    });
    if (!r.ok)
        throw Error('Massive HTTP ' + r.status);
    return r.json();
}
const exchanges = new Set(['XNYS', 'XNAS', 'ARCX', 'XASE', 'BATS', 'IEXG']);
const excluded = new Set(['PFD', 'WARRANT', 'RIGHT', 'ETF', 'ETN', 'ADRP', 'ADRW', 'ADRR', 'BASKET', 'UNIT', 'ETS']);
async function universe() {
    let url = '/v3/reference/tickers?market=stocks&active=true&limit=1000&sort=ticker&order=asc';
    const next = new Set();
    while (url) {
        const d = await api(url);
        for (const s of d.results || []) {
            if (/^[A-Z]{1,5}$/.test(s.ticker) && exchanges.has(s.primary_exchange) && !excluded.has(s.type))
                next.add(s.ticker);
        }
        url = d.next_url;
    }
    if (!next.size)
        throw Error('Empty universe');
    eligible.clear();
    for (const t of next)
        eligible.add(t);
    console.log('[UNIVERSE]', eligible.size);
}
async function previousCloses() {
    for (let n = 1; n <= 10; n++) {
        const day = priorDate(n);
        try {
            const d = await api(`/v2/aggs/grouped/locale/us/market/stocks/${day}?adjusted=false&include_otc=false`);
            const m = new Map();
            for (const r of d.results || [])
                if (eligible.has(r.T) && r.c > 0)
                    m.set(r.T, r.c);
            if (m.size < 100)
                continue;
            closes.clear();
            for (const [t, c] of m)
                closes.set(t, c);
            previousCloseDate = day;
            console.log('[PREVCLOSE]', day, m.size);
            return;
        }
        catch (e) {
            console.error('[PREVCLOSE]', day, e.message);
        }
    }
    throw Error('No previous closes');
}
function reset() {
    generation++;
    for (const m of [live, leaders, bars30, bars60, hist30, hist60, readings, vwap, lastVol, lastStoch, pairs, cooldownV, cooldownS, pending, retryAt])
        m.clear();
    backfilled.clear();
    lastDataAt = 0;
}
async function refresh() {
    if (refreshing || session === date() && ready)
        return;
    refreshing = true;
    ready = false;
    reset();
    try {
        await universe();
        await previousCloses();
        session = date();
        ready = true;
        console.log('[SESSION]', session);
    }
    finally {
        refreshing = false;
    }
}
function rank() {
    if (!ready)
        return;
    const a = [];
    for (const [t, x] of live) {
        const p = closes.get(t);
        if (!(p > 0) || x.price < C.PRICE_MIN || x.price > C.PRICE_MAX)
            continue;
        const pct = 100 * (x.price / p - 1);
        if (pct > 0)
            a.push({
                ticker: t, ...x, pct
            });
    }
    a.sort((a, b) => b.pct - a.pct || b.dayVolume - a.dayVolume);
    leaders.clear();
    a.slice(0, Math.max(C.TOP_GAINERS_LIMIT, C.STOCH_TOP_LIMIT)).forEach((x, i) => leaders.set(x.ticker, {
        ...x, rank: i + 1
    }));
    if (Date.now() - lastLog >= C.TOP50_LOG_MS) {
        lastLog = Date.now();
        console.log('[TOP50] count=' + Math.min(leaders.size, C.TOP_GAINERS_LIMIT), [...leaders.values()].map(x => `#${x.rank} ${x.ticker} +${x.pct.toFixed(1)}%`).join(' | '));
    }
    if (C.STOCH_ENABLED && C.STOCH_BACKFILL)
        for (const x of leaders.values()) {
            if (x.rank > C.STOCH_TOP_LIMIT)
                break;
            if (backfillBusy >= 2)
                break;
            if (!backfilled.has(x.ticker) && !pending.has(x.ticker) && (retryAt.get(x.ticker) || 0) < Date.now())
                backfill(x.ticker);
        }
}
function remember(map, t, b, limit) {
    const a = map.get(t) || [];
    if (a.length && a.at(-1).start >= b.start)
        return false;
    a.push(b);
    if (a.length > limit)
        a.splice(0, a.length - limit);
    map.set(t, a);
    return true;
}
function processBar(map, t, m, d, complete) {
    const start = bucket(m.s, d);
    let b = map.get(t);
    if (b && start < b.start)
        return;
    if (!b || start > b.start) {
        if (b) {
            map.delete(t);
            complete(t, b);
        }
        map.set(t, {
            start, open: m.o ?? m.c, high: m.h ?? m.c, low: m.l ?? m.c, close: m.c, volume: m.v || 0, lastSecond: m.s
        });
        return;
    }
    if (m.s <= b.lastSecond)
        return;
    b.high = Math.max(b.high, m.h ?? m.c);
    b.low = Math.min(b.low, m.l ?? m.c);
    b.close = m.c;
    b.volume += m.v || 0;
    b.lastSecond = m.s;
}
function sma(a, n) {
    const out = Array(a.length).fill(null);
    for (let i = n - 1; i < a.length; i++) {
        const w = a.slice(i - n + 1, i + 1);
        if (w.every(Number.isFinite))
            out[i] = w.reduce((s, x) => s + x, 0) / n;
    }
    return out;
}
function indicators(b) {
    const p = b.map(x => x.close), n = C.STOCH_RSI_LENGTH, r = Array(p.length).fill(null);
    let g = 0, l = 0;
    for (let i = 1; i < p.length; i++) {
        const delta = p[i] - p[i - 1], up = Math.max(delta, 0), dn = Math.max(-delta, 0);
        if (i <= n) {
            g += up / n;
            l += dn / n;
        }
        else {
            g = (g * (n - 1) + up) / n;
            l = (l * (n - 1) + dn) / n;
        }
        if (i >= n)
            r[i] = l === 0 ? (g === 0 ? 50 : 100) : 100 - 100 / (1 + g / l);
    }
    const raw = r.map((v, i) => {
        const w = r.slice(Math.max(0, i - C.STOCH_K_LENGTH + 1), i + 1);
        if (w.length !== C.STOCH_K_LENGTH || !w.every(Number.isFinite))
            return null;
        const lo = Math.min(...w), hi = Math.max(...w);
        return hi > lo ? 100 * (v - lo) / (hi - lo) : null;
    });
    const k = sma(raw, C.STOCH_K_SMOOTH), d = sma(k, C.STOCH_D_LENGTH);
    const ema = Array(p.length).fill(null), m = C.STOCH_EMA_LENGTH;
    for (let i = m - 1; i < p.length; i++)
        ema[i] = i === m - 1 ? p.slice(0, m).reduce((s, x) => s + x, 0) / m : ema[i - 1] + 2 / (m + 1) * (p[i] - ema[i - 1]);
    return b.map((x, i) => ({
        start: x.start, k: k[i], d: d[i], ema: ema[i]
    }));
}
async function backfill(t) {
    const gen = generation, mark = {};
    pending.set(t, mark);
    backfillBusy++;
    try {
        const end = bucket(Date.now(), 60000) - 1;
        const start = end - 7 * 86400000;
        const data = await api(`/v2/aggs/ticker/${encodeURIComponent(t)}/range/1/minute/${start}/${end}?adjusted=false&sort=desc&limit=5000`);
        if (gen !== generation)
            return;
        const merged = new Map();
        for (const x of data.results || []) {
            if (x.t + 60000 <= end + 1 && x.c > 0)
                merged.set(x.t, {
                    start: x.t, open: x.o, high: x.h, low: x.l, close: x.c, volume: x.v
                });
        }
        for (const x of hist60.get(t) || [])
            if (!merged.has(x.start) || x.start > end)
                merged.set(x.start, x);
        const a = [...merged.values()].sort((a, b) => a.start - b.start).slice(-500);
        hist60.set(t, a);
        const v = indicators(a).at(-1);
        if (v)
            readings.set(t, v);
        backfilled.add(t);
        console.log('[STOCH_BACKFILL]', t, a.length);
    }
    catch (e) {
        if (gen === generation) {
            retryAt.set(t, Date.now() + 60000);
            console.error('[STOCH_BACKFILL]', t, e.message);
        }
    }
    finally {
        backfillBusy--;
        if (pending.get(t) === mark)
            pending.delete(t);
    }
}
async function send(text, type) {
    console.log('[' + type + ']', text.replace(/\n/g, ' | '));
    try {
        if (!token || !chat)
            throw Error('Missing Telegram configuration');
        const r = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
            method: 'POST', headers: {
                'content-type': 'application/json'
            }, body: JSON.stringify({
                chat_id: chat, text
            }), signal: AbortSignal.timeout(10000)
        });
        const d = await r.json();
        if (!r.ok || !d.ok)
            throw Error('Telegram HTTP ' + r.status);
        counts.telegramSuccess++;
        console.log('[TELEGRAM] Sent', type);
    }
    catch (e) {
        counts.telegramErrors++;
        console.error('[TELEGRAM]', e.message.replace(/https?:\S+/g, '[redacted]'));
    }
}
function combined(t) {
    if (!C.COMBINED_ALERT_ENABLED || !active(Date.now(), C.SCAN_START_HOUR_PT, C.SCAN_END_HOUR_PT) || !active(Date.now(), C.STOCH_START_HOUR_PT, C.STOCH_END_HOUR_PT))
        return;
    const a = lastVol.get(t), b = lastStoch.get(t), x = leaders.get(t);
    if (!a || !b || !x || Math.abs(a.time - b.time) > C.COMBINED_WINDOW_SEC * 1000)
        return;
    const pair = a.time + ':' + b.time;
    if (pairs.get(t) === pair)
        return;
    pairs.set(t, pair);
    counts.combined++;
    send(`🔥 STOCH RSI + VOLUME CONFIRMATION\n${t} | Rank #${x.rank}\nPrice: $${x.price.toFixed(2)}\nVolume spike: ${a.ratio.toFixed(2)}x\nStoch RSI K: ${b.k.toFixed(2)} D: ${b.d.toFixed(2)}\n${label(Math.max(a.time, b.time))}`, 'COMBINED');
}
function complete30(t, b) {
    const prev = (hist30.get(t) || []).find(x => x.start === b.start - 30000);
    if (!remember(hist30, t, b, 4) || !prev)
        return;
    const x = leaders.get(t);
    if (!x || x.rank > C.TOP_GAINERS_LIMIT || b.close < C.PRICE_MIN || b.close > C.PRICE_MAX)
        return;
    const ratio = prev.volume > 0 ? b.volume / prev.volume : 0, green = b.close > b.open, higher = b.close > prev.close, vol = b.volume >= C.MIN_TRIGGER_VOLUME;
    console.log(`[SCAN50] #${x.rank} ${t} V=${b.volume} prevV=${prev.volume} x=${ratio.toFixed(2)} green=${green} higherClose=${higher} minVolPass=${vol}`);
    if (!active(b.start, C.SCAN_START_HOUR_PT, C.SCAN_END_HOUR_PT) || !green || C.REQUIRE_HIGHER_CLOSE && !higher || !vol || prev.volume <= 0 || ratio < C.VOLUME_MULTIPLIER)
        return;
    lastVol.set(t, {
        time: b.start + 30000, ratio
    });
    if (Date.now() - (cooldownV.get(t) || 0) >= C.ALERT_COOLDOWN_SEC * 1000) {
        cooldownV.set(t, Date.now());
        counts.volume++;
        send(`🚨 TOP-${C.TOP_GAINERS_LIMIT} 30-SEC VOLUME SPIKE\n${t} | Rank #${x.rank}\nPrice: $${b.close.toFixed(2)}\nDay: +${x.pct.toFixed(2)}%\n30s Volume: ${b.volume.toLocaleString()}\nPrevious 30s: ${prev.volume.toLocaleString()}\nSpike: ${ratio.toFixed(2)}x\nGREEN candle\nHigher close: ${higher ? 'YES' : 'NO'}\n${label(b.start)}`, 'ALERT');
    }
    combined(t);
}
function complete60(t, b) {
    if (!remember(hist60, t, b, 500))
        return;
    const x = leaders.get(t);
    if (!x || x.rank > C.STOCH_TOP_LIMIT)
        return;
    const a = hist60.get(t), v = indicators(a), z = v.at(-1), p = v.at(-2), o = v.at(-3), old = v.at(-1 - C.STOCH_TREND_LOOKBACK);
    readings.set(t, z);
    if (![z?.k, z?.d, p?.k, p?.d, o?.k, old?.ema, z?.ema].every(Number.isFinite)) {
        if (C.STOCH_LOG)
            console.log('[STOCH20] warming', t, a.length);
        return;
    }
    const curl = z.k - p.k, bottom = p.k <= C.STOCH_OVERSOLD && p.k <= o.k && curl >= C.STOCH_MIN_CURL, trend = b.close > z.ema && z.ema > old.ema, cross = p.k <= p.d && z.k > z.d, consecutive = b.start - p.start === 60000 && p.start - o.start === 60000;
    const vw = vwap.get(t), above = vw && b.close > vw.pv / vw.volume;
    const minVolPass = Number.isFinite(b.volume) && b.volume >= C.STOCH_MIN_VOLUME;
    if (C.STOCH_LOG)
        console.log(`[STOCH20] #${x.rank} ${t} K=${z.k.toFixed(2)} D=${z.d.toFixed(2)} curl=${curl.toFixed(2)} bottom=${bottom} trend=${trend} cross=${cross} consecutive=${consecutive} V=${b.volume} minVol=${C.STOCH_MIN_VOLUME} minVolPass=${minVolPass}`);
    if (!active(b.start, C.STOCH_START_HOUR_PT, C.STOCH_END_HOUR_PT) || !bottom || !trend || !consecutive || !minVolPass || b.close < C.PRICE_MIN || b.close > C.PRICE_MAX || C.STOCH_REQUIRE_CROSSOVER && !cross || C.STOCH_REQUIRE_GREEN && b.close <= b.open || C.STOCH_REQUIRE_ABOVE_VWAP && !above)
        return;
    lastStoch.set(t, {
        time: b.start + 60000, k: z.k, d: z.d
    });
    if (Date.now() - (cooldownS.get(t) || 0) >= C.STOCH_COOLDOWN_SEC * 1000) {
        cooldownS.set(t, Date.now());
        counts.stochastic++;
        send(`🟢 TOP-${C.STOCH_TOP_LIMIT} STOCH RSI BOTTOM CURL\n${t} | Rank #${x.rank}\nPrice: $${b.close.toFixed(2)}\nDay: +${x.pct.toFixed(2)}%\n1-minute Stoch RSI (${C.STOCH_RSI_LENGTH}, ${C.STOCH_K_LENGTH}, ${C.STOCH_K_SMOOTH}, ${C.STOCH_D_LENGTH})\nK: ${p.k.toFixed(2)} → ${z.k.toFixed(2)}\nD: ${z.d.toFixed(2)}\nCurl: +${curl.toFixed(2)}\nTrend: Above rising EMA ${C.STOCH_EMA_LENGTH}\n1-minute volume: ${b.volume.toLocaleString()} shares\nMinimum volume: ${C.STOCH_MIN_VOLUME.toLocaleString()} shares\nVolume spike: Not required\n${label(b.start + 60000)}`, 'STOCH_ALERT');
    }
    combined(t);
}
function aggregate(m) {
    if (!ready || !eligible.has(m.sym) || !(m.c > 0) || !Number.isFinite(m.s) || date(m.s) !== session)
        return;
    const t = m.sym;
    if (m.s <= (live.get(t)?.updatedAt ?? -1))
        return;
    lastDataAt = Date.now();
    live.set(t, {
        price: m.c, dayVolume: m.av || 0, updatedAt: m.s
    });
    if (hour(m.s) >= 6.5 && m.v > 0) {
        const v = vwap.get(t) || {
            pv: 0, volume: 0
        };
        v.pv += (m.vw || ((m.h + m.l + m.c) / 3)) * m.v;
        v.volume += m.v;
        vwap.set(t, v);
    }
    if (m.s >= bucket(Date.now() - C.BAR_GRACE_MS, 30000))
        processBar(bars30, t, m, 30000, complete30);
    if (C.STOCH_ENABLED && m.s >= bucket(Date.now() - C.BAR_GRACE_MS, 60000))
        processBar(bars60, t, m, 60000, complete60);
}
function flush() {
    if (!ready)
        return;
    const cutoff = Date.now() - C.BAR_GRACE_MS;
    for (const [map, d, fn] of [[bars30, 30000, complete30], [bars60, 60000, complete60]])
        for (const [t, b] of map)
            if (b.start + d <= cutoff) {
                map.delete(t);
                fn(t, b);
            }
}
function connect() {
    if (stopping || socket)
        return;
    const s = new WebSocket(WS);
    socket = s;
    s.on('open', () => s.send(JSON.stringify({
        action: 'auth', params: KEY
    })));
    s.on('message', raw => {
        try {
            const data = JSON.parse(raw.toString());
            for (const m of Array.isArray(data) ? data : [data]) {
                if (m.ev === 'status') {
                    console.log('[WS]', m.status, m.message || '');
                    if (m.status === 'auth_success') {
                        authenticated = true;
                        s.send(JSON.stringify({
                            action: 'subscribe', params: 'A.*'
                        }));
                    }
                    if (m.status === 'success' && String(m.message).includes('subscribed'))
                        subscribed = true;
                    if (['error', 'auth_failed', 'max_connections'].includes(m.status))
                        subscribed = false;
                }
                else if (m.ev === 'A') {
                    subscribed = true;
                    aggregate(m);
                }
            }
        }
        catch (e) {
            console.error('[WS DATA]', e.message);
        }
    });
    s.on('error', e => console.error('[WS]', e.message));
    s.on('close', () => {
        if (socket !== s)
            return;
        socket = null;
        authenticated = subscribed = false;
        generation++;
        bars30.clear();
        bars60.clear();
        hist30.clear();
        backfilled.clear();
        pending.clear();
        retryAt.clear();
        if (!stopping)
            reconnect = setTimeout(connect, 5000);
    });
}
const server = http.createServer((req, res) => {
    res.setHeader('content-type', 'application/json');
    if (!['/', '/health'].includes(req.url.split('?')[0])) {
        res.statusCode = 404;
        return res.end('{}');
    }
    res.end(JSON.stringify({
        ok: ready, scanner: 'QUANTUM_V8_1_24H_STOCH_RSI', sessionDate: session, previousCloseDate, websocket: socket?.readyState === WebSocket.OPEN ? 'open' : 'closed', authenticated, subscribed, secondsSinceData: lastDataAt ? Math.round((Date.now() - lastDataAt) / 1000) : null, eligibleStocks: eligible.size, liveStocksSeen: live.size, top50Count: Math.min(leaders.size, C.TOP_GAINERS_LIMIT), stochasticReadyTickers: [...leaders.values()].filter(x => x.rank <= C.STOCH_TOP_LIMIT && Number.isFinite(readings.get(x.ticker)?.d)).length, alertWindows: {
            volume: active(Date.now(), C.SCAN_START_HOUR_PT, C.SCAN_END_HOUR_PT), stochastic: active(Date.now(), C.STOCH_START_HOUR_PT, C.STOCH_END_HOUR_PT)
        }, alerts: counts, config: C, top50: [...leaders.values()].map(x => ({
            ...x, stochastic: readings.get(x.ticker) || null, historyBars: hist60.get(x.ticker)?.length || 0, backfilled: backfilled.has(x.ticker)
        }))
    }, null, 2));
});
async function start() {
    if (!KEY)
        throw Error('Missing MASSIVE_API_KEY');
    server.listen(PORT, '0.0.0.0');
    console.log('[START] QUANTUM V8.1', C);
    await refresh();
    connect();
    setInterval(rank, C.RANK_REFRESH_MS);
    setInterval(flush, 500);
    setInterval(() => refresh().catch(e => console.error('[SESSION]', e.message)), 30000);
}
function shutdown() {
    stopping = true;
    clearTimeout(reconnect);
    socket?.close();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 3000).unref();
}
if (require.main === module) {
    process.on('SIGTERM', shutdown);
    process.on('SIGINT', shutdown);
    start().catch(e => {
        console.error('[FATAL]', e.message);
        process.exit(1);
    });
}
module.exports = {
    indicators, active
};
