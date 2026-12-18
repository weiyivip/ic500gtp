from __future__ import annotations
import os, json, sqlite3, asyncio
from datetime import datetime, time
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager
from typing import Any
import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from dotenv import load_dotenv

load_dotenv()
TZ = ZoneInfo('Asia/Shanghai')
DB = os.getenv('DB_PATH', 'data/ic500.sqlite3')
CONTEXT_URL = os.getenv('CONTEXT_URL', 'http://ic888.ddianjin.com/api/market/context')
TICK_URL = os.getenv('TICK_URL', 'http://ic888.ddianjin.com/api/market/tick')
POLL_SECONDS = max(2, int(os.getenv('POLL_SECONDS', '5')))
INITIAL_CAPITAL = float(os.getenv('INITIAL_CAPITAL', '1000000'))
MAX_POSITIONS = int(os.getenv('MAX_POSITIONS', '2'))
STOP_POINTS = float(os.getenv('STOP_POINTS', '40'))
TRAIL_START = float(os.getenv('TRAIL_START_POINTS', '60'))
TRAIL_LOCK = float(os.getenv('TRAIL_LOCK_POINTS', '30'))
ROUND_FEE = float(os.getenv('ROUND_TRIP_FEE_POINTS', '6.6'))
MULTIPLIER = float(os.getenv('CONTRACT_MULTIPLIER')) if os.getenv('CONTRACT_MULTIPLIER') else None

templates = Jinja2Templates(directory='templates')
state: dict[str, Any] = {'connected': False, 'message': '等待首次行情轮询', 'market': None, 'tick': None, 'decision': None, 'updated_at': None}


def db():
    os.makedirs(os.path.dirname(DB) or '.', exist_ok=True)
    c = sqlite3.connect(DB)
    c.row_factory = sqlite3.Row
    return c


def init_db():
    with db() as c:
        c.execute('''CREATE TABLE IF NOT EXISTS positions (id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, side TEXT, qty INTEGER, entry REAL, opened_at TEXT, high_water REAL, low_water REAL, status TEXT DEFAULT 'OPEN', exit REAL, closed_at TEXT, pnl_points REAL, fee_points REAL, reason TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, level TEXT, message TEXT, payload TEXT)''')
        c.execute('''CREATE TABLE IF NOT EXISTS snapshots (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, symbol TEXT, price REAL, decision TEXT, payload TEXT)''')
        # Backward-compatible migration for persistent trailing-stop activation.
        cols = {r['name'] for r in c.execute('PRAGMA table_info(positions)').fetchall()}
        if 'trail_active' not in cols:
            c.execute('ALTER TABLE positions ADD COLUMN trail_active INTEGER NOT NULL DEFAULT 0')
        c.execute('''CREATE TABLE IF NOT EXISTS runtime_state (key TEXT PRIMARY KEY, value TEXT)''')

def log(level, message, payload=None):
    with db() as c:
        c.execute('INSERT INTO events(ts,level,message,payload) VALUES(?,?,?,?)', (datetime.now(TZ).isoformat(), level, message, json.dumps(payload, ensure_ascii=False, default=str) if payload is not None else None))

def pick(d, *paths):
    for path in paths:
        v = d
        try:
            for k in path.split('.'): v = v[k]
            if v is not None: return v
        except (KeyError, TypeError): pass
    return None

def unwrap(payload):
    if not isinstance(payload, dict): return {}
    d = payload.get('data', payload)
    return d if isinstance(d, dict) else {}

def in_session(now):
    t = now.time()
    return time(9,30) <= t < time(11,30) or time(13,0) <= t < time(15,0)

def tick_fresh(tick, now):
    if not isinstance(tick, dict): return False
    age = pick(tick, 'age_seconds')
    fresh = pick(tick, 'fresh')
    if fresh is False: return False
    if age is not None:
        try:
            if float(age) > 120: return False
        except (TypeError, ValueError): return False
    # API must explicitly assert freshness or provide a valid age.
    return fresh is True or age is not None

def context_fresh(m, now):
    stamp = pick(m, 'state.as_of_time', 'as_of_time', 'state.timestamp', 'timestamp')
    if not stamp: return False
    try:
        dt = datetime.fromisoformat(str(stamp).replace('Z', '+00:00'))
        if dt.tzinfo is None: dt = dt.replace(tzinfo=TZ)
        return 0 <= (now - dt.astimezone(TZ)).total_seconds() <= 120
    except (TypeError, ValueError):
        return False

def assess(m, tick, now):
    symbol = pick(m, 'state.holding_contract.symbol', 'holding_contract.symbol', 'symbol') or '合约未提供'
    p = pick(m, 'state.price.current', 'price.current', 'state.tick.last_price', 'tick.last_price')
    prob = pick(m, 'state.probability', 'probability') or {}
    scoring = pick(m, 'state.scoring', 'scoring') or {}
    direction = prob.get('direction')
    conviction = scoring.get('conviction')
    computable = scoring.get('computable_count')
    mp = pick(m, 'state.multi_period_features', 'multi_period_features') or {}
    # During live trading the unfinished 180m candle is deliberately ignored.
    periods = ['60min','30min','5min']
    alignments = [pick(mp, f'{x}.ma.alignment') for x in periods]
    macds = [pick(mp, f'{x}.macd.status') for x in periods]
    strengths = [pick(mp, f'{x}.ma.slope.ma20.strength') for x in periods]
    technical_ok = all(v is not None for v in alignments + macds + strengths)
    cap = pick(m, 'state.capital_flow', 'capital_flow')
    basis = pick(m, 'state.basis_features', 'basis_features')
    tick_ok = tick_fresh(tick, now) and in_session(now)
    context_ok = context_fresh(m, now)
    price_ok = isinstance(p, (int,float))
    # Explicit risk checks; absent data is treated as unknown and blocks entry.
    vr = pick(m, 'state.indicators.volume_ratio.value', 'indicators.volume_ratio.value')
    atr_pct = pick(m, 'state.indicators.atr.pct', 'indicators.atr.pct')
    vol_total = pick(m, 'state.volume.total', 'volume.total')
    vol_avg = pick(m, 'state.multi_period_features.5min.volume.avg', 'multi_period_features.5min.volume.avg')
    risk_flags = []
    if vr is not None and vr < 0.7: risk_flags.append(f'量比偏低 {vr}')
    if atr_pct is not None and atr_pct < 0.15: risk_flags.append(f'ATR波动率偏低 {atr_pct}')
    if vol_total is not None and vol_avg is not None and vol_total < vol_avg * 0.5: risk_flags.append('成交量低于5分钟均量一半')
    if not technical_ok: risk_flags.append('多周期关键字段不完整')
    # Capital flow and basis are contextual confirmation, not mandatory safety fields.
    # Missing values remain explicitly unknown rather than blocking every entry.
    if not tick_ok: risk_flags.append('Tick未确认新鲜/非交易时段')
    if not context_ok: risk_flags.append('Context时间戳缺失或超过120秒，禁止新开仓')
    if now.time() >= time(14,40): risk_flags.append('14:40后尾盘禁止新开仓')
    if not in_session(now): risk_flags.append('当前不在交易时段')
    if not price_ok: risk_flags.append('当前价格未提供')
    prob_value = prob.get('up') if direction == 'up' else prob.get('down') if direction == 'down' else None
    if prob_value is None: risk_flags.append('方向概率未提供')
    if direction not in ('up','down'): risk_flags.append('API方向为震荡或缺失')
    if conviction not in ('strong','medium') or not isinstance(computable, (int,float)) or computable < 4: risk_flags.append('评分置信度/可计算维数不足')
    expected_align = 'bull' if direction == 'up' else 'bear'
    if technical_ok and any(a != expected_align for a in alignments): risk_flags.append('60/30/5分钟方向未共振')
    expected_macd = 'bull' if direction == 'up' else 'bear'
    if technical_ok and any(x != expected_macd for x in macds): risk_flags.append('60/30/5分钟MACD未同向')
    adverse_strength = ('down_strong','down') if direction == 'up' else ('up_strong','up')
    if technical_ok and any(x in adverse_strength for x in strengths): risk_flags.append('均线斜率与交易方向相反')
    if prob_value is not None and prob_value < 55: risk_flags.append('方向概率低于55%')
    other_prob = max((float(v) for k, v in prob.items() if k != direction and isinstance(v, (int, float))), default=None)
    if prob_value is not None and other_prob is not None and prob_value - other_prob < 10:
        risk_flags.append('主方向概率领先不足10个百分点')
    rsi = pick(m, 'state.indicators.rsi14', 'indicators.rsi14', 'state.indicators.rsi.value', 'indicators.rsi.value')
    if isinstance(rsi, (int, float)):
        if direction == 'up' and rsi >= 75: risk_flags.append(f'RSI超买，禁止追多 ({rsi})')
        if direction == 'down' and rsi <= 25: risk_flags.append(f'RSI超卖，禁止追空 ({rsi})')
    if pick(m, 'state.tick_analysis.market_quality', 'tick_analysis.market_quality') == 'fake_breakout': risk_flags.append('Tick识别为假突破')
    can_trade = not risk_flags
    return {'symbol':symbol, 'price':p, 'direction':direction, 'direction_cn':{'up':'做多','down':'做空','range':'观望'}.get(direction,'观望'), 'probability':prob, 'scoring':scoring, 'can_trade':can_trade, 'risk_flags':risk_flags, 'periods':{k:{'alignment':pick(mp,f'{k}.ma.alignment'),'slope_strength':pick(mp,f'{k}.ma.slope.ma20.strength'),'macd':pick(mp,f'{k}.macd.status')} for k in periods}, 'capital_flow_available':cap is not None, 'basis_available':basis is not None, 'tick_fresh':tick_ok, 'context_fresh':context_ok, 'updated_at':datetime.now(TZ).isoformat()}

def open_positions(c):
    return c.execute("SELECT * FROM positions WHERE status='OPEN' ORDER BY id").fetchall()

def close_position(c, pos, price, reason):
    move = (price - pos['entry']) * (1 if pos['side']=='LONG' else -1)
    pnl = move * pos['qty']
    closed_at = datetime.now(TZ).isoformat()
    c.execute("UPDATE positions SET status='CLOSED',exit=?,closed_at=?,pnl_points=?,fee_points=?,reason=? WHERE id=?", (price,closed_at,pnl,ROUND_FEE*pos['qty'],reason,pos['id']))
    c.execute("INSERT INTO runtime_state(key,value) VALUES('last_close_at',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (closed_at,))
    c.execute("INSERT INTO runtime_state(key,value) VALUES('last_close_symbol',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (pos['symbol'],))
    c.execute('INSERT INTO events(ts,level,message,payload) VALUES(?,?,?,?)', (closed_at,'TRADE',f"模拟平仓 {pos['side']} {pos['qty']}手 @ {price:.2f}，{reason}",json.dumps({'gross_points':pnl,'fee_points':ROUND_FEE*pos['qty']},ensure_ascii=False)))

def simulate(m,tick,decision,now):
    price = decision.get('price')
    if not isinstance(price,(int,float)): return
    with db() as c:
        # Existing positions are managed whenever a valid context price exists,
        # even if Tick is stale/unavailable. Tick only gates NEW entries.
        for pos in open_positions(c):
            side_sign = 1 if pos['side']=='LONG' else -1
            favorable = (price-pos['entry'])*side_sign
            high = max(pos['high_water'] or pos['entry'], price) if pos['side']=='LONG' else pos['high_water']
            low = min(pos['low_water'] or pos['entry'], price) if pos['side']=='SHORT' else pos['low_water']
            trail_active = bool(pos['trail_active']) or favorable >= TRAIL_START
            stop_hit = favorable <= -STOP_POINTS
            trail_hit = False
            if trail_active:
                if pos['side']=='LONG':
                    high = max(high or price, price)
                    trail_hit = price <= high - TRAIL_LOCK
                else:
                    low = min(low or price, price)
                    trail_hit = price >= low + TRAIL_LOCK
            c.execute('UPDATE positions SET high_water=?,low_water=?,trail_active=? WHERE id=?',(high,low,int(trail_active),pos['id']))
            if stop_hit or trail_hit:
                close_position(c,pos,price,'固定止损40点' if stop_hit else '移动止盈回撤30点')
        # Force-flat is independent of entry eligibility and Tick freshness.
        if now.time() >= time(14,59,50):
            for pos in open_positions(c): close_position(c,pos,price,'收盘前强制平仓')
            return
        if not decision['can_trade'] or now.time() >= time(14,40): return
        positions = open_positions(c)
        if len(positions) >= MAX_POSITIONS: return
        # Require at least one complete poll interval after a close.
        row = c.execute("SELECT value FROM runtime_state WHERE key='last_close_at'").fetchone()
        if row:
            try:
                elapsed = (now - datetime.fromisoformat(row['value'])).total_seconds()
                if elapsed < POLL_SECONDS: return
            except (ValueError, TypeError):
                return
        side = 'LONG' if decision['direction']=='up' else 'SHORT'
        if positions and positions[0]['side'] != side: return
        qty = 1
        if positions:
            first = positions[0]
            first_profit = (price-first['entry'])*(1 if first['side']=='LONG' else -1)
            if first_profit < 10: return
        c.execute("INSERT INTO positions(symbol,side,qty,entry,opened_at,high_water,low_water,status,trail_active) VALUES(?,?,?,?,?,?,?,'OPEN',0)",(decision['symbol'],side,qty,price,now.isoformat(),price,price))
        c.execute('INSERT INTO events(ts,level,message,payload) VALUES(?,?,?,?)',(now.isoformat(),'TRADE',f'模拟开仓 {side} {qty}手 @ {price:.2f}',json.dumps({'symbol':decision['symbol'],'direction':decision['direction']},ensure_ascii=False)))

def extract(payload):
    d=unwrap(payload)
    return d.get('state',d)

async def poll_once():
    now=datetime.now(TZ)
    async with httpx.AsyncClient(timeout=8.0) as client:
        cr=await client.get(CONTEXT_URL); cr.raise_for_status(); cp=cr.json()
        market=extract(cp)
        symbol=pick(market,'holding_contract.symbol')
        params={'symbol':symbol} if symbol else None
        tick_error = None
        try:
            tr=await client.get(TICK_URL,params=params); tr.raise_for_status(); tick=unwrap(tr.json())
        except Exception as e:
            tick={}
            tick_error=f'{type(e).__name__}: {e}'
    decision=assess({'state':market},tick,now)
    # Explicitly block new entries when Tick retrieval failed; still manage positions.
    if tick_error:
        decision['can_trade']=False
        decision['tick_fresh']=False
        decision['risk_flags'].append('Tick接口读取失败，禁止新开仓；继续管理已有持仓')
    simulate(market,tick,decision,now)
    with db() as c:
        c.execute('INSERT INTO snapshots(ts,symbol,price,decision,payload) VALUES(?,?,?,?,?)',(now.isoformat(),decision['symbol'],decision['price'],decision['direction_cn'],json.dumps({'market':market,'tick':tick,'tick_error':tick_error},ensure_ascii=False,default=str)))
    state.update({'connected':True,'message':('行情接口连接正常' if not tick_error else f'Tick异常：{tick_error}；持仓管理仍运行'),'market':market,'tick':tick,'decision':decision,'updated_at':now.isoformat()})

async def poller():
    while True:
        try: await poll_once()
        except Exception as e:
            state.update({'connected':False,'message':f'行情读取失败：{type(e).__name__}: {e}'})
            log('ERROR',state['message'])
        await asyncio.sleep(POLL_SECONDS)

@asynccontextmanager
async def lifespan(app:FastAPI):
    init_db(); task=asyncio.create_task(poller())
    yield
    task.cancel()

app=FastAPI(title='IC500 模拟交易台',lifespan=lifespan)

@app.get('/',response_class=HTMLResponse)
async def home(request:Request): return templates.TemplateResponse('index.html',{'request':request})
@app.get('/api/status')
async def api_status():
    with db() as c:
        pos=[dict(x) for x in open_positions(c)]
        closed=[dict(x) for x in c.execute("SELECT * FROM positions WHERE status='CLOSED' ORDER BY id DESC LIMIT 30").fetchall()]
        events=[dict(x) for x in c.execute('SELECT * FROM events ORDER BY id DESC LIMIT 30').fetchall()]
        totals=c.execute("SELECT COALESCE(SUM(pnl_points-fee_points),0) AS net, COUNT(*) AS n FROM positions WHERE status='CLOSED'").fetchone()
    return JSONResponse({'state':state,'positions':pos,'closed':closed,'events':events,'stats':dict(totals),'config':{'initial_capital':INITIAL_CAPITAL,'max_positions':MAX_POSITIONS,'stop_points':STOP_POINTS,'trail_start':TRAIL_START,'trail_lock':TRAIL_LOCK,'round_trip_fee_points':ROUND_FEE,'contract_multiplier':MULTIPLIER,'pnl_rmb_enabled':MULTIPLIER is not None}})
@app.post('/api/poll-now')
async def poll_now():
    try: await poll_once(); return {'ok':True}
    except Exception as e: return JSONResponse({'ok':False,'error':str(e)},status_code=502)
@app.post('/api/reset-sim')
async def reset_sim():
    with db() as c:
        if open_positions(c): return JSONResponse({'ok':False,'error':'请先平掉所有持仓'},status_code=409)
        c.execute('DELETE FROM positions'); c.execute('DELETE FROM events'); c.execute('DELETE FROM snapshots')
    log('INFO','模拟账本已重置')
    return {'ok':True}
