import asyncio
import ccxt.async_support as ccxt_async
import requests
import uvicorn
import os
import json
import time
import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from typing import Dict, Any

# ================== 配置区 V31.03 连续25根K相对EMA200 + EMA发散已关闭 ==================
CLASH_PROXY = 'http://127.0.0.1:7897'
USE_PROXY = True

EMA_SHORT = 21
EMA_MID = 55
EMA_LONG = 200
CHART_CANDLES_COUNT = 50
PINBAR_DELAY_SECONDS = 20
NOTIFY_INTERVAL_APPROACH_TOUCH_200 = 1200
TOUCH_APPROACH_PERCENT_200 = 0.0015
SHADOW_CHECK_COUNT = 12
PINBAR_UPPER_MULTIPLIER = 1.5
SMALL_ENTITY_THRESHOLD = 0.0008
SHADOW_RATIO_MIN = 0.60
CONTINUOUS_K_COUNT = 25

# 已关闭EMA发散报警
# EMA_DIVERGE_CONFIRM_COUNT = 15
# EMA_DIVERGE_STABLE_COUNT = 25
# NOTIFY_INTERVAL_EMA_DIVERGE = 1800

TOKEN = '8503611889:AAEYnSN3NjMqzYBe5QN4RbAr_2iII4ZwExA'
MY_ID = '8001797733'
DINGTALK_WEBHOOK = 'https://oapi.dingtalk.com/robot/send?access_token=bbad010e1f4adaf51b77b6fe3e407c38a6bc95992ffa998e55d82117a6ed7e38'

DB_FILE = 'symbols_data.json'

class AppState:
    def __init__(self):
        self.symbol_data: Dict[str, Any] = {}
        self.price_alerts: Dict[str, Dict[str, bool]] = {}
        self.strategy_tracker: Dict[str, Any] = {}
        self.cached_status: list = []
        self.refresh_event = asyncio.Event()
        self.load_data()

    def load_data(self):
        self.symbol_data = {}
        self.price_alerts = {}
        if os.path.exists(DB_FILE):
            with open(DB_FILE, 'r', encoding='utf-8') as f:
                try:
                    raw_data = json.load(f)
                    if isinstance(raw_data, dict):
                        symbols_dict = raw_data.get('symbols', {})
                        if isinstance(symbols_dict, dict):
                            for key, val in symbols_dict.items():
                                if isinstance(key, str) and ':USDT' in key:
                                    self.symbol_data[key] = val if isinstance(val, dict) else {"paused": False}
                        alerts = raw_data.get('price_alerts', {})
                        for s, alert in alerts.items():
                            if isinstance(alert, dict):
                                self.price_alerts[s] = {"approach_touch_200": alert.get("approach_touch_200", False)}
                            else:
                                self.price_alerts[s] = {"approach_touch_200": False}
                    elif isinstance(raw_data, list):
                        for item in raw_data:
                            if isinstance(item, str) and ':USDT' in item:
                                self.symbol_data[item] = {"paused": False}
                                self.price_alerts[item] = {"approach_touch_200": False}
                except Exception as e:
                    print(f"DB加载错误: {e}")
        for s in self.symbol_data:
            if s not in self.price_alerts:
                self.price_alerts[s] = {"approach_touch_200": False}

    def save_symbol_data(self):
        save_data = {'symbols': self.symbol_data, 'price_alerts': self.price_alerts}
        with open(DB_FILE, 'w', encoding='utf-8') as f:
            json.dump(save_data, f, ensure_ascii=False, indent=4)

app_state = AppState()

class SymbolReq(BaseModel):
    symbol: str

sem = asyncio.Semaphore(5)
app = FastAPI()

@app.get("/status")
async def get_status():
    for item in app_state.cached_status:
        s = item['s']
        alerts = app_state.price_alerts.get(s, {"approach_touch_200": False})
        item['approach_touch_200_enabled'] = alerts.get("approach_touch_200", False)
    return {"data": app_state.cached_status}

proxy_dict = {'http': CLASH_PROXY, 'https': CLASH_PROXY} if USE_PROXY else None

ex = ccxt_async.okx({
    'proxies': proxy_dict,
    'options': {'defaultType': 'swap'},
    'enableRateLimit': True,
})
if USE_PROXY:
    ex.aiohttp_proxy = CLASH_PROXY

def send_notification(msg: str):
    if TOKEN and MY_ID:
        tg_url = f"https://api.telegram.org/bot{TOKEN}/sendMessage"
        try:
            requests.post(tg_url, data={"chat_id": MY_ID, "text": msg}, proxies=proxy_dict, timeout=10)
        except Exception as e:
            print(f"Telegram发送失败: {e}")
    if DINGTALK_WEBHOOK:
        headers = {'Content-Type': 'application/json'}
        data = {"msgtype": "text", "text": {"content": f"监控报警\n{msg}"}}
        try:
            requests.post(DINGTALK_WEBHOOK, headers=headers, data=json.dumps(data), timeout=10)
        except Exception as e:
            print(f"钉钉发送失败: {e}")

async def fetch_one(s, info):
    async with sem:
        try:
            await asyncio.sleep(0.1)
            t_task = ex.fetch_ticker(s)
            o5_task = ex.fetch_ohlcv(s, '5m', limit=1000)
            t, o5 = await asyncio.gather(t_task, o5_task)
            lp = float(t.get('last', 0)) if t.get('last') is not None else 0.0
            df = pd.DataFrame(o5, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            def calculate_ema(series, period):
                if len(series) == 0:
                    return pd.Series([0.0] * len(series))
                ema = [series.iloc[0]] * len(series)
                alpha = 2 / (period + 1)
                for i in range(1, len(series)):
                    ema[i] = series.iloc[i] * alpha + ema[i-1] * (1 - alpha)
                return pd.Series(ema)
            df['EMA_21'] = calculate_ema(df['close'], EMA_SHORT)
            df['EMA_55'] = calculate_ema(df['close'], EMA_MID)
            df['EMA_200'] = calculate_ema(df['close'], EMA_LONG)
            df['EMA_21'] = df['EMA_21'].ffill().fillna(0)
            df['EMA_55'] = df['EMA_55'].ffill().fillna(0)
            df['EMA_200'] = df['EMA_200'].ffill().fillna(0)
            recent = o5[-CHART_CANDLES_COUNT:]
            chart_ema_short = df['EMA_21'].tolist()[-CHART_CANDLES_COUNT:]
            chart_ema_mid = df['EMA_55'].tolist()[-CHART_CANDLES_COUNT:]
            chart_ema_long = df['EMA_200'].tolist()[-CHART_CANDLES_COUNT:]
            return {
                "s": s,
                "lp": lp,
                "tracker_msg": "自动监控中",
                "ema_short": df['EMA_21'].tolist(),
                "ema_mid": df['EMA_55'].tolist(),
                "ema_long": df['EMA_200'].tolist(),
                "raw_ohlcv": o5,
                "chart_candles": recent,
                "chart_ema_short": chart_ema_short,
                "chart_ema_mid": chart_ema_mid,
                "chart_ema_long": chart_ema_long
            }
        except Exception as e:
            print(f"❌ {s} 拉取失败: {e}")
            return None

async def main_loop():
    await asyncio.sleep(5)
    while True:
        app_state.refresh_event.clear()
        if not app_state.symbol_data:
            await asyncio.sleep(2)
            continue
        valid_symbols = [s for s in app_state.symbol_data.keys() if isinstance(s, str) and ':USDT' in s]
        tasks = [fetch_one(s, app_state.symbol_data[s]) for s in valid_symbols]
        results = await asyncio.gather(*tasks)
        app_state.cached_status = [r for r in results if r]
        current_time = time.time()
        below_all = []
        above_all = []
        others = []
        for r in app_state.cached_status:
            s = r['s']
            info = app_state.symbol_data.get(s, {})
            if info.get('paused', False):
                r['tracker_msg'] = "暂停中"
                others.append(r)
                continue
            lp = r['lp']
            ema_short = r['ema_short']
            ema_mid = r['ema_mid']
            ema_long = r['ema_long']
            raw_ohlcv = r['raw_ohlcv']
            tr = app_state.strategy_tracker.get(s)
            if not tr:
                tr = {
                    "last_approach_touch_200_time": 0,
                    "shadow_check_count": 0,
                    "pending_ts": None,
                    "last_candle_ts": 0,
                    # 发散相关字段已移除
                }
                app_state.strategy_tracker[s] = tr

            approach_touch_200_allowed = (current_time - tr.get('last_approach_touch_200_time', 0) >= NOTIFY_INTERVAL_APPROACH_TOUCH_200)
            extra_msg = ""
            is_below_all = False
            is_above_all = False

            # 连续25根K相对EMA200趋势判断（保留）
            is_bull_trend = False
            is_bear_trend = False
            if len(raw_ohlcv) >= CONTINUOUS_K_COUNT and len(ema_long) >= CONTINUOUS_K_COUNT:
                closes_25 = [candle[4] for candle in raw_ohlcv[-CONTINUOUS_K_COUNT:]]
                ema200_25 = ema_long[-CONTINUOUS_K_COUNT:]
                all_above_ema200 = all(close > ema for close, ema in zip(closes_25, ema200_25))
                all_below_ema200 = all(close < ema for close, ema in zip(closes_25, ema200_25))
                current_ema21 = ema_short[-1]
                current_ema55 = ema_mid[-1]
                current_ema200 = ema_long[-1]
                if all_above_ema200 and current_ema21 > current_ema200 and current_ema55 > current_ema200:
                    is_bull_trend = True
                    is_above_all = True
                    extra_msg += " 📈 多头趋势确立（连续25根>EMA200 + 21/55>200）"
                elif all_below_ema200 and current_ema21 < current_ema200 and current_ema55 < current_ema200:
                    is_bear_trend = True
                    is_below_all = True
                    extra_msg += " 📉 空头趋势确立（连续25根<EMA200 + 21/55<200）"

            # ================== EMA排列发散报警已关闭 ==================
            # if len(ema_short) >= 3 and len(ema_mid) >= 3 and len(ema_long) >= 3:
            #     ... （已删除）

            # 即将触及EMA200报警（保留）
            approach_200_enabled = app_state.price_alerts.get(s, {}).get("approach_touch_200", False)
            if approach_200_enabled and len(ema_long) >= 1:
                ema200 = ema_long[-1]
                if ema200 == 0:
                    ema200 = lp
                distance = abs(lp - ema200) / lp if lp > 0 else 0
                if distance < TOUCH_APPROACH_PERCENT_200:
                    if is_bull_trend and lp < ema200:
                        extra_msg += " ⚠️ 多头回踩即将触及EMA200支撑"
                        if approach_touch_200_allowed:
                            send_notification(
                                f"⚠️ [即将触及EMA200报警] {s}\n"
                                f"多头趋势中，价格下跌回踩EMA200支撑（距离 < 0.15%）\n"
                                f"当前价格: {lp:.4f} EMA200: {ema200:.4f}\n"
                                f"注意潜在买入机会"
                            )
                            tr['last_approach_touch_200_time'] = current_time
                            tr['shadow_check_count'] = 0
                    elif is_bear_trend and lp > ema200:
                        extra_msg += " ⚠️ 空头反弹即将触及EMA200压力"
                        if approach_touch_200_allowed:
                            send_notification(
                                f"⚠️ [即将触及EMA200报警] {s}\n"
                                f"空头趋势中，价格上涨反弹EMA200压力（距离 < 0.15%）\n"
                                f"当前价格: {lp:.4f} EMA200: {ema200:.4f}\n"
                                f"注意潜在卖出机会"
                            )
                            tr['last_approach_touch_200_time'] = current_time
                            tr['shadow_check_count'] = 0

            # 长上影/长下影拒绝报警（保留）
            if (current_time - tr.get('last_approach_touch_200_time', 0) < NOTIFY_INTERVAL_APPROACH_TOUCH_200 and tr.get('shadow_check_count', 0) < SHADOW_CHECK_COUNT):
                if raw_ohlcv and len(raw_ohlcv) >= 2:
                    current_candle_ts = raw_ohlcv[-1][0]
                    if current_candle_ts != tr.get('last_candle_ts', 0):
                        tr['pending_ts'] = raw_ohlcv[-2][0]
                        tr['last_candle_ts'] = current_candle_ts
                        tr['shadow_check_count'] = tr.get('shadow_check_count', 0) + 1
                    if tr.get('pending_ts') and (current_time - (tr['pending_ts'] // 1000) >= PINBAR_DELAY_SECONDS):
                        stable_candle = raw_ohlcv[-2] if len(raw_ohlcv) >= 3 else raw_ohlcv[-1]
                        ts, o, h, l, c, v = stable_candle
                        entity = abs(c - o)
                        if entity == 0:
                            entity = 0.000001
                        upper_shadow = h - max(o, c)
                        lower_shadow = min(o, c) - l
                        candle_range = h - l if h > l else 0.000001
                        rel_entity = entity / o if o > 0 else 0
                        shadow_ratio_full_upper = upper_shadow / candle_range
                        shadow_ratio_full_lower = lower_shadow / candle_range
                        if is_bear_trend and rel_entity > SMALL_ENTITY_THRESHOLD and shadow_ratio_full_upper >= SHADOW_RATIO_MIN and upper_shadow >= entity * PINBAR_UPPER_MULTIPLIER:
                            shadow_ratio = round(upper_shadow / entity, 2)
                            extra_msg += f" 🔔 空头长上影拒绝({shadow_ratio}x)"
                            if approach_touch_200_allowed:
                                send_notification(
                                    f"🔔 [空头长上影拒绝] {s}\n"
                                    f"上影/实体 {shadow_ratio}x\n"
                                    f"占比 {round(shadow_ratio_full_upper*100,1)}%\n"
                                    f"当前价格: {lp:.4f}\n"
                                    f"注: EMA200报警后12根内"
                                )
                        if is_bull_trend and rel_entity > SMALL_ENTITY_THRESHOLD and shadow_ratio_full_lower >= SHADOW_RATIO_MIN and lower_shadow >= entity * PINBAR_UPPER_MULTIPLIER:
                            shadow_ratio = round(lower_shadow / entity, 2)
                            extra_msg += f" 🔔 多头长下影支撑({shadow_ratio}x)"
                            if approach_touch_200_allowed:
                                send_notification(
                                    f"🔔 [多头长下影支撑] {s}\n"
                                    f"下影/实体 {shadow_ratio}x\n"
                                    f"占比 {round(shadow_ratio_full_lower*100,1)}%\n"
                                    f"当前价格: {lp:.4f}\n"
                                    f"注: EMA200报警后12根内"
                                )
                        tr['pending_ts'] = None

            r['tracker_msg'] = f"自动监控中{extra_msg}"

            if is_below_all:
                below_all.append(r)
            elif is_above_all:
                above_all.append(r)
            else:
                others.append(r)

        app_state.cached_status = below_all + above_all + others

        try:
            await asyncio.wait_for(app_state.refresh_event.wait(), timeout=30)
        except asyncio.TimeoutError:
            pass

async def initialize_app():
    try:
        await ex.load_markets()
    except Exception as e:
        print(f"启动时加载市场数据失败: {e}")
    asyncio.create_task(main_loop())
    app_state.refresh_event.set()

@app.on_event("startup")
async def startup():
    asyncio.create_task(initialize_app())

@app.post("/add_symbol")
async def add_s(req: SymbolReq):
    raw = req.symbol.upper().strip().replace('/USDT:USDT', '').replace('/USDT', '').replace(':USDT', '').replace('USDT', '').replace('/', '').replace('-SWAP', '')
    if not ex.markets:
        await ex.load_markets()
    matched = None
    for market_symbol, market in ex.markets.items():
        if market.get('swap') and market_symbol.endswith(':USDT') and raw == market['base']:
            matched = market_symbol
            break
    if not matched:
        for market_symbol, market in ex.markets.items():
            if market.get('swap') and raw == market['base']:
                matched = market_symbol
                break
    if not matched:
        raise HTTPException(status_code=404, detail=f"未找到 {req.symbol} 的OKX永续合约")
    if matched not in app_state.symbol_data:
        app_state.symbol_data[matched] = {"paused": False}
        app_state.price_alerts[matched] = {"approach_touch_200": False}
        app_state.save_symbol_data()
        app_state.refresh_event.set()
    return {"status": "ok", "symbol": matched}

@app.post("/del_symbol")
async def del_s(req: SymbolReq):
    s = req.symbol
    if s in app_state.symbol_data:
        del app_state.symbol_data[s]
    if s in app_state.strategy_tracker:
        del app_state.strategy_tracker[s]
    if s in app_state.price_alerts:
        del app_state.price_alerts[s]
    app_state.save_symbol_data()
    app_state.refresh_event.set()
    return {"status": "ok"}

@app.post("/manual_trade")
async def manual_trade(req: SymbolReq):
    s = req.symbol
    if s not in app_state.symbol_data:
        raise HTTPException(status_code=404, detail="Symbol not found")
    info = app_state.symbol_data[s]
    if info.get('paused', False):
        info['paused'] = False
        send_notification(f"🖐️ [手动恢复] {s}")
    else:
        info['paused'] = True
        send_notification(f"🖐️ [手动暂停] {s}")
    app_state.save_symbol_data()
    app_state.refresh_event.set()
    return {"status": "ok"}

@app.post("/toggle_approach_touch_200")
async def toggle_approach_touch_200(req: SymbolReq):
    s = req.symbol
    if s not in app_state.symbol_data:
        raise HTTPException(status_code=404, detail="Symbol not found")
    if s not in app_state.price_alerts:
        app_state.price_alerts[s] = {"approach_touch_200": False}
    app_state.price_alerts[s]["approach_touch_200"] = not app_state.price_alerts[s]["approach_touch_200"]
    app_state.save_symbol_data()
    app_state.refresh_event.set()
    return {"status": "ok"}

@app.get("/", response_class=HTMLResponse)
async def index():
    return """
<!DOCTYPE html>
<html lang="zh">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>SIG MATRIX V31.03 连续25根K相对EMA200（EMA发散已关闭）</title>
    <style>
        body { font-family: Arial, sans-serif; background: #121212; color: #e0e0e0; margin: 0; padding: 20px; }
        h1 { text-align: center; color: #00ff00; }
        #loading { text-align: center; color: #00ff00; margin: 100px; font-size: 24px; }
        .spinner { border: 4px solid #333; border-top: 4px solid #00ff00; border-radius: 50%; width: 50px; height: 50px; animation: spin 1s linear infinite; margin: 20px auto; }
        @keyframes spin { 0% { transform: rotate(0deg); } 100% { transform: rotate(360deg); } }
        #main-content { display: none; }
        #search { width: 100%; max-width: 500px; padding: 10px; margin: 20px auto; display: block; font-size: 16px; }
        #add-form { text-align: center; margin: 20px; }
        #add-symbol { padding: 10px; width: 200px; }
        #cards-container { display: grid; grid-template-columns: repeat(auto-fill, minmax(380px, 1fr)); gap: 20px; }
        .card { background: #1e1e1e; border-radius: 10px; padding: 15px; box-shadow: 0 4px 8px rgba(0,0,0,0.5); }
        .card h2 { margin: 0; color: #00ff00; }
        .price { font-size: 24px; font-weight: bold; }
        .tracker-msg { font-size: 16px; margin: 10px 0; white-space: pre-wrap; }
        .below-ema { border: 3px solid yellow; background: #333300; }
        .above-ema { border: 3px solid lime; background: #003300; }
        canvas { width: 100%; height: 220px; background: #000; margin-top: 10px; position: relative; }
        .chart-message { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); color: #888; font-size: 16px; pointer-events: none; width: 100%; text-align: center; }
        .buttons { margin-top: 15px; display: flex; gap: 10px; flex-wrap: wrap; }
        button { padding: 8px 12px; cursor: pointer; border: none; border-radius: 5px; }
        .del-btn { background: #ff4444; color: white; }
        .pause-btn { background: #ff8800; color: white; }
        .approach-btn { background: #4444ff; color: white; }
        .paused { opacity: 0.6; }
    </style>
</head>
<body>
    <div id="loading">
        <div class="spinner"></div>
        程序启动中，请稍等10-30秒...<br>
        首次加载需拉取数据，耐心等待～
    </div>
    <div id="main-content">
        <h1>SIG MATRIX V31.03 连续25根K相对EMA200（EMA发散已关闭）</h1>
        <input type="text" id="search" placeholder="搜索币种（如 BTC、ETH）" oninput="filterCards()">
        <div id="add-form">
            <input type="text" id="add-symbol" placeholder="输入币种，如 BTC">
            <button onclick="addSymbol()">添加监控</button>
        </div>
        <div id="cards-container"></div>
    </div>
    <script>
        function createCardHTML(item) {
            const pausedClass = item.tracker_msg.includes('暂停') ? 'paused' : '';
            const belowClass = item.tracker_msg.includes('空头趋势确立') ? 'below-ema' : '';
            const aboveClass = item.tracker_msg.includes('多头趋势确立') ? 'above-ema' : '';
            let trackerMsg = item.tracker_msg || '自动监控中';
            trackerMsg = trackerMsg
                .replace(/多头回踩即将触及EMA200支撑/g, '<span style="color:lime;font-weight:bold;">⚠️ 多头回踩即将触及EMA200支撑</span>')
                .replace(/空头反弹即将触及EMA200压力/g, '<span style="color:yellow;font-weight:bold;">⚠️ 空头反弹即将触及EMA200压力</span>')
                .replace(/空头长上影拒绝/g, '<span style="color:orange;font-weight:bold;">🔔 空头长上影拒绝</span>')
                .replace(/多头长下影支撑/g, '<span style="color:cyan;font-weight:bold;">🔔 多头长下影支撑</span>');
            const approach200Text = item.approach_touch_200_enabled ? '禁用即将触EMA200报警' : '启用即将触EMA200报警';
            const safeSymbol = item.s.replace(/:/g, '-');
            return `
            <div class="card ${pausedClass} ${belowClass} ${aboveClass}" data-symbol="${item.s}">
                <h2>${item.s.replace(':USDT', '')}</h2>
                <p class="price">价格: ${item.lp.toFixed(4)}</p>
                <p class="tracker-msg">${trackerMsg}</p>
                <div style="position: relative;">
                    <canvas id="chart-${safeSymbol}"></canvas>
                    <div class="chart-message" id="msg-${safeSymbol}">加载图表...</div>
                </div>
                <div class="buttons">
                    <button class="del-btn" onclick="delSymbol('${item.s}')">删除</button>
                    <button class="pause-btn" onclick="manualAction('${item.s}')">
                        ${item.tracker_msg.includes('暂停') ? '恢复' : '暂停'}
                    </button>
                    <button class="approach-btn" onclick="toggleApproachTouch200('${item.s}')">${approach200Text}</button>
                </div>
            </div>`;
        }

        function drawChart(item) {
            const safeSymbol = item.s.replace(/:/g, '-');
            const canvas = document.getElementById(`chart-${safeSymbol}`);
            const message = document.getElementById(`msg-${safeSymbol}`);
            if (!canvas) return;
            if (!item.chart_candles || item.chart_candles.length === 0) {
                message.textContent = '无K线数据';
                return;
            }
            const ctx = canvas.getContext('2d');
            const width = canvas.width = canvas.clientWidth;
            const height = canvas.height = 220;
            ctx.clearRect(0, 0, width, height);
            const candles = item.chart_candles;
            const n = candles.length;
            if (n < 2) {
                message.textContent = '数据不足';
                return;
            }
            let minP = Infinity, maxP = -Infinity;
            candles.forEach(c => {
                minP = Math.min(minP, c[3], c[4]);
                maxP = Math.max(maxP, c[2], c[1]);
            });
            item.chart_ema_short.forEach(v => v && (minP = Math.min(minP, v), maxP = Math.max(maxP, v)));
            item.chart_ema_mid.forEach(v => v && (minP = Math.min(minP, v), maxP = Math.max(maxP, v)));
            item.chart_ema_long.forEach(v => v && (minP = Math.min(minP, v), maxP = Math.max(maxP, v)));
            if (maxP === minP) {
                message.textContent = '价格无波动';
                return;
            }
            const range = maxP - minP;
            minP -= range * 0.1;
            maxP += range * 0.1;
            const barWidth = Math.max(width / n * 0.8, 3);
            const barGap = width / n * 0.2;
            candles.forEach((c, i) => {
                const x = i * (barWidth + barGap) + barGap / 2;
                const open = height - (c[1] - minP) / range * height * 0.9 - height * 0.05;
                const close = height - (c[4] - minP) / range * height * 0.9 - height * 0.05;
                const high = height - (c[2] - minP) / range * height * 0.9 - height * 0.05;
                const low = height - (c[3] - minP) / range * height * 0.9 - height * 0.05;
                const isGreen = c[4] >= c[1];
                ctx.strokeStyle = isGreen ? '#00ff00' : '#ff0000';
                ctx.fillStyle = isGreen ? '#00ff00' : '#ff0000';
                ctx.lineWidth = 1;
                ctx.beginPath();
                ctx.moveTo(x + barWidth / 2, high);
                ctx.lineTo(x + barWidth / 2, low);
                ctx.stroke();
                const entityHeight = Math.abs(open - close);
                if (entityHeight > 1) {
                    ctx.fillRect(x, Math.min(open, close), barWidth, entityHeight);
                }
            });
            const drawLine = (data, color) => {
                ctx.strokeStyle = color;
                ctx.lineWidth = 2;
                ctx.beginPath();
                let started = false;
                data.forEach((v, i) => {
                    if (v !== null && v !== undefined && v !== 0) {
                        const y = height - (v - minP) / range * height * 0.9 - height * 0.05;
                        const x = i * (barWidth + barGap) + barGap / 2 + barWidth / 2;
                        if (!started) {
                            ctx.moveTo(x, y);
                            started = true;
                        } else {
                            ctx.lineTo(x, y);
                        }
                    }
                });
                ctx.stroke();
            };
            drawLine(item.chart_ema_short, '#FFFF00');
            drawLine(item.chart_ema_mid, '#0000CD');
            drawLine(item.chart_ema_long, '#00FF00');
            message.style.display = 'none';
        }

        function filterCards() {
            const filter = document.getElementById('search').value.toLowerCase();
            const cards = document.querySelectorAll('.card');
            cards.forEach(card => {
                const text = card.textContent.toLowerCase();
                card.style.display = text.includes(filter) ? 'block' : 'none';
            });
        }

        async function addSymbol() {
            const input = document.getElementById('add-symbol');
            const symbol = input.value.trim();
            if (!symbol) return;
            try {
                const res = await fetch('/add_symbol', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({symbol: symbol})
                });
                if (res.ok) {
                    input.value = '';
                    loadData();
                } else {
                    alert('添加失败');
                }
            } catch (e) {
                alert('网络错误');
            }
        }

        async function delSymbol(s) {
            if (!confirm('确认删除 ' + s.replace(':USDT', '') + ' ?')) return;
            await fetch('/del_symbol', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({symbol: s})
            });
            loadData();
        }

        async function manualAction(s) {
            await fetch('/manual_trade', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({symbol: s})
            });
            loadData();
        }

        async function toggleApproachTouch200(s) {
            await fetch('/toggle_approach_touch_200', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({symbol: s})
            });
            loadData();
        }

        async function loadData() {
            try {
                const res = await fetch('/status', {cache: "no-cache"});
                if (!res.ok) throw new Error('HTTP ' + res.status);
                const json = await res.json();
                const data = json.data || [];
                const container = document.getElementById('cards-container');
                if (data.length === 0) {
                    container.innerHTML = '<div style="text-align: center; color: #ffaa00; margin: 50px; font-size: 18px;">暂无数据或拉取中<br>请添加币种（如BTC）测试</div>';
                } else {
                    container.innerHTML = data.map(createCardHTML).join('');
                    data.forEach(drawChart);
                }
                filterCards();
            } catch (e) {
                console.error('加载失败', e);
                document.getElementById('cards-container').innerHTML = '<div style="text-align: center; color: red; margin: 50px;">网络问题或数据未就绪<br>请稍等或刷新页面</div>';
            } finally {
                document.getElementById('loading').style.display = 'none';
                document.getElementById('main-content').style.display = 'block';
            }
        }

        loadData();
        setInterval(loadData, 5000);
        setTimeout(() => {
            document.getElementById('loading').style.display = 'none';
            document.getElementById('main-content').style.display = 'block';
        }, 60000);
    </script>
</body>
</html>
"""
if __name__ == "__main__":
    import os
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(app, host="0.0.0.0", port=port)