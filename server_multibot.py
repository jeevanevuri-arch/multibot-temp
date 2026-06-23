"""
ETH/USDT Multi-Bot Trading System
3 Bots running in parallel with shared intelligence:
- Bot 1: 4-Timeframe Trend Following (port 5000)
- Bot 2: Momentum Breakout 
- Bot 3: Price Action + FVG
All bots share: cycle detection, market data, coordination signals
Single unified API at port 5000
"""

from flask import Flask, jsonify, send_from_directory, request as flask_request
from flask_cors import CORS
import requests
import concurrent.futures
import json
import os
import time
import threading
import logging
import sys
from datetime import datetime, timedelta

# ── Logging setup — works with Flask and systemd ──────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(message)s',
    handlers=[
        logging.FileHandler('/root/multibot.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
log = logging.getLogger('multibot')

app = Flask(__name__, static_folder='.')
CORS(app, resources={r"/api/*": {"origins": "*"}}, supports_credentials=False)

# ── Telegram Alerts ──────────────────────────────────────────────────────────
TG_TOKEN   = os.environ.get('TG_TOKEN', '')
TG_CHAT_ID = os.environ.get('TG_CHAT_ID', '1746276630')

def tg(msg):
    """Send Telegram message — non-blocking"""
    try:
        requests.post(
            f'https://api.telegram.org/bot{TG_TOKEN}/sendMessage',
            json={'chat_id': TG_CHAT_ID, 'text': msg, 'parse_mode': 'HTML'},
            timeout=5
        )
    except: pass

# ── Locks ─────────────────────────────────────────────────────────────────────
pt_lock  = threading.RLock()
log_lock = threading.RLock()

@app.after_request
def add_cors(r):
    r.headers['Access-Control-Allow-Origin']  = '*'
    r.headers['Access-Control-Allow-Headers'] = 'Content-Type'
    r.headers['Access-Control-Allow-Methods'] = 'GET, POST, OPTIONS'
    return r

HEADERS     = {'User-Agent':'Mozilla/5.0','Accept':'application/json'}
BINANCE     = 'https://api.binance.com/api/v3'
BINANCE_FUT = 'https://fapi.binance.com/fapi/v1'

# ── File paths per bot ────────────────────────────────────────────────────────
BOT_FILES = {
    # ETH bots ($1000 each)
    'BOT1': {'pt': 'paper_trades_bot1.json', 'log': 'signal_log_bot1.json', 'symbol': 'ETHUSDT', 'balance': 1000.0},
    'BOT2': {'pt': 'paper_trades_bot2.json', 'log': 'signal_log_bot2.json', 'symbol': 'ETHUSDT', 'balance': 1000.0},
    'BOT3': {'pt': 'paper_trades_bot3.json', 'log': 'signal_log_bot3.json', 'symbol': 'ETHUSDT', 'balance': 1000.0},
    # BTC bots ($2000)
    'BOT4': {'pt': 'paper_trades_bot4.json', 'log': 'signal_log_bot4.json', 'symbol': 'BTCUSDT', 'balance': 2000.0},
    # BNB bots ($1000)
    'BOT5': {'pt': 'paper_trades_bot5.json', 'log': 'signal_log_bot5.json', 'symbol': 'BNBUSDT', 'balance': 1000.0},
}

# ── Shared State ──────────────────────────────────────────────────────────────
# Bots share this state for coordination
shared_state = {
    'cycle':       'RANGING',
    'btc_1h_change': 0,
    'btc_direction': '',
    'bias':        'NEUTRAL',
    'drop_7d':     0,
    'open_trades': {'BOT1': None, 'BOT2': None, 'BOT3': None, 'BOT4': None, 'BOT5': None},
    'last_update': 0,
    # ── Market Brain (AI) ──────────────────────────────────────
    'brain': {
        'ai_bias':        'NEUTRAL',   # LONG / SHORT / NEUTRAL
        'ai_confidence':  'LOW',       # HIGH / MEDIUM / LOW
        'ai_reasoning':   'Initializing...',
        'key_levels':     [],
        'avoid_longs':    False,
        'avoid_shorts':   False,
        'leverage':       1.0,         # 1.0=normal 1.5=medium 2.0=high
        'last_update':    0,
        'update_count':   0,
    }
}
shared_lock = threading.RLock()

# ── Caches ────────────────────────────────────────────────────────────────────
_cycle_cache    = {'data': None, 'ts': 0}

# ── Market Cycle Detection (shared by all bots) ───────────────────────────────
def detect_market_cycle():
    now = time.time()
    if _cycle_cache['data'] and (now - _cycle_cache['ts']) < 3600:
        return _cycle_cache['data']
    try:
        def fetch_tf(interval, limit):
            r = requests.get(f'{BINANCE}/klines',
                params={'symbol':'ETHUSDT','interval':interval,'limit':limit},
                headers=HEADERS, timeout=(3,8))
            return [{'t':int(c[0]),'o':float(c[1]),'h':float(c[2]),'l':float(c[3]),'c':float(c[4])} for c in r.json()]

        daily   = fetch_tf('1d', 30)
        weekly  = fetch_tf('1w', 12)
        monthly = fetch_tf('1M', 6)

        if len(monthly)<3 or len(weekly)<3 or len(daily)<5:
            return {'cycle':'RANGING','bias':'NEUTRAL','reason':'Insufficient data','drop_7d':0}

        m,m1,m2 = monthly[-1],monthly[-2],monthly[-3]
        monthly_bearish = m['c']<m1['c']<m2['c']
        monthly_bullish = m['c']>m1['c']>m2['c']
        monthly_hh = m['h']>m1['h'] and m1['h']>m2['h']
        monthly_ll = m['l']<m1['l'] and m1['l']<m2['l']

        if monthly_bullish or monthly_hh:   monthly_cycle='BULL'
        elif monthly_bearish or monthly_ll: monthly_cycle='BEAR'
        else:                               monthly_cycle='RANGING'

        w,w1,w2 = weekly[-1],weekly[-2],weekly[-3]
        wc  = (w['c']-w1['c'])/w1['c']*100
        wc1 = (w1['c']-w2['c'])/w2['c']*100
        w_ema = sum(x['c'] for x in weekly[-5:])/min(5,len(weekly))

        if wc<-2 and wc1<-2: weekly_trend='DOWN'
        elif wc>2 and wc1>2: weekly_trend='UP'
        elif w['c']<w_ema:   weekly_trend='DOWN'
        elif w['c']>w_ema:   weekly_trend='UP'
        else:                weekly_trend='NEUTRAL'

        d=daily[-1]; d1=daily[-2]
        d_ema=sum(x['c'] for x in daily[-9:])/min(9,len(daily))
        dc=(d['c']-d1['c'])/d1['c']*100
        daily_bias='SHORT' if d['c']<d_ema and dc<-0.5 else 'LONG' if d['c']>d_ema and dc>0.5 else 'NEUTRAL'

        d7=daily[-7] if len(daily)>=7 else daily[0]
        drop_7d=(d['c']-d7['c'])/d7['c']*100

        if monthly_cycle=='BEAR' and weekly_trend=='DOWN':
            cycle='BEAR_CYCLE'; bias='SHORT_ONLY'
        elif monthly_cycle=='BULL' and weekly_trend=='UP':
            cycle='BULL_CYCLE'; bias='LONG_ONLY'
        elif monthly_cycle=='BEAR' and weekly_trend=='UP':
            cycle='RECOVERY'; bias='LONG_CAUTIOUS'
        elif monthly_cycle=='BULL' and weekly_trend=='DOWN':
            cycle='DISTRIBUTION'; bias='SHORT_CAUTIOUS'
        else:
            cycle='RANGING'
            bias='SHORT_BIAS' if daily_bias=='SHORT' else 'LONG_BIAS' if daily_bias=='LONG' else 'NEUTRAL'

        result = {'cycle':cycle,'bias':bias,'monthly':monthly_cycle,
                  'weekly':weekly_trend,'daily':daily_bias,'drop_7d':round(drop_7d,2),'price':d['c']}
        _cycle_cache['data'] = result
        _cycle_cache['ts']   = now

        # Update shared state
        with shared_lock:
            shared_state['cycle']   = cycle
            shared_state['bias']    = bias
            shared_state['drop_7d'] = drop_7d

        print(f"[CYCLE] {cycle} | {bias} | M:{monthly_cycle} W:{weekly_trend} D:{daily_bias} | 7d:{drop_7d:.1f}%")
        return result
    except Exception as e:
        print(f"[CYCLE] Error: {e}")
        return {'cycle':'RANGING','bias':'NEUTRAL','drop_7d':0}

# ── No Coordination — Each bot trades independently ───────────────────────────
# ── Paper Trading Engine ──────────────────────────────────────────────────────
def load_pt(bot_id):
    fname  = BOT_FILES[bot_id]['pt']
    init_b = BOT_FILES[bot_id].get('balance', 1000.0)
    with pt_lock:
        if os.path.exists(fname):
            with open(fname,'r') as f:
                try: return json.load(f)
                except: pass
        return {'balance':init_b,'initial_balance':init_b,'open_trade':None,
                'closed_trades':[],'stats':{'total_trades':0,'wins':0,'losses':0,
                'total_pnl':0.0,'total_fees':0.0}}

def save_pt(bot_id, data):
    fname = BOT_FILES[bot_id]['pt']
    with pt_lock:
        tmp = fname + '.tmp'
        with open(tmp,'w') as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, fname)  # Atomic — no corruption on crash!
    # Update shared state
    with shared_lock:
        shared_state['open_trades'][bot_id] = data.get('open_trade')

TAKER_FEE  = 0.0005

def get_trade_size(bot_id, balance, size_mult=1.0, leverage=1.0):
    sizes  = {'BOT1': 0.95, 'BOT2': 0.50, 'BOT3': 0.50, 'BOT4': 0.95, 'BOT5': 0.95}
    raw    = balance * sizes.get(bot_id, 0.50) * size_mult * leverage
    max_sz = balance * 3.0  # Max 3x leverage safety cap
    return min(raw, max_sz)

def open_trade(bot_id, label, price, stop_loss, target1, target2, confidence, direction='LONG', size_mult=1.0, leverage=1.0):
    pt = load_pt(bot_id)
    size = get_trade_size(bot_id, pt['balance'], size_mult, leverage)
    qty  = size / price
    fee  = size * TAKER_FEE
    pt['balance'] -= fee
    pt['open_trade'] = {
        'bot_id':          bot_id,
        'direction':       direction,
        'entry_price':     price,
        'quantity':        round(qty, 6),
        'size_usdt':       round(size, 2),
        'stop_loss':       stop_loss,
        'target1':         target1,
        'target2':         target2,
        'original_sl':     stop_loss,
        'confidence':      confidence,
        'signal_label':    label,
        'entry_time':      (datetime.now() + __import__('datetime').timedelta(hours=5,minutes=30)).strftime('%Y-%m-%d %H:%M:%S'),
        't1_hit':          False,
        'fees_paid':       round(fee, 4),
    }
    pt['stats']['total_trades'] += 1
    save_pt(bot_id, pt)
    emoji = '🟢' if direction=='LONG' else '🔴'
    log.info(f"[{bot_id}] {emoji} OPEN {direction} | ${price} | SL:${stop_loss} | T1:${target1}")
    lev_txt = f" {leverage:.1f}x" if leverage > 1.0 else ""
    tg(f"{emoji} <b>{bot_id} {direction}{lev_txt} OPENED</b>\nEntry: <b>${price}</b>\nSL: ${stop_loss} | T1: ${target1} | T2: ${target2}\nSize: ${round(size,2)} | {label}")

def close_trade(bot_id, reason, price):
    pt = load_pt(bot_id)
    if not pt['open_trade']: return
    t = pt['open_trade']
    d = t['direction']
    qty = t['quantity']
    gross = (price - t['entry_price']) * qty if d=='LONG' else (t['entry_price'] - price) * qty
    fee   = t['size_usdt'] * TAKER_FEE
    net   = gross - fee
    pt['balance'] += net
    pt['balance']  = max(pt['balance'], 0)
    t['exit_price']  = price
    t['exit_reason'] = reason
    t['exit_time']   = (datetime.now() + __import__('datetime').timedelta(hours=5,minutes=30)).strftime('%Y-%m-%d %H:%M:%S')
    t['gross_pnl']   = round(gross, 4)
    t['net_pnl']     = round(net, 4)
    t['fees_paid']  += round(fee, 4)
    pt['closed_trades'].append(t)
    pt['stats']['total_pnl'] += net
    if net > 0: pt['stats']['wins']   += 1
    else:       pt['stats']['losses'] += 1
    pt['open_trade'] = None
    save_pt(bot_id, pt)
    emoji = '✅' if net>0 else '❌'
    log.info(f"[{bot_id}] {emoji} CLOSE {d} | ${price} | {reason} | Net:${net:.2f}")
    tg(f"{emoji} <b>{bot_id} TRADE CLOSED</b>\nDirection: {d} | Reason: {reason}\nExit: ${price} | PnL: <b>{'+' if net>0 else ''}${round(net,2)}</b>\nBalance: ${round(pt['balance'],2)}")

def check_trade(bot_id, price):
    pt = load_pt(bot_id)
    if not pt['open_trade']: return
    t = pt['open_trade']
    d = t['direction']

    if d == 'LONG':
        if t['stop_loss'] and price <= t['stop_loss']:
            close_trade(bot_id, 'STOP LOSS', t['stop_loss']); return
        if t['target2'] and price >= t['target2']:
            close_trade(bot_id, 'TARGET 2', t['target2']); return
        if not t['t1_hit'] and t['target1'] and price >= t['target1']:
            t['t1_hit'] = True
            half_qty = round(t['quantity'] * 0.5, 6)
            half_pnl = round((price - t['entry_price']) * half_qty - t['fees_paid']*0.5, 2)
            pt['balance'] = round(pt['balance'] + half_pnl, 4)
            t['quantity']  = half_qty
            t['size_usdt'] = round(half_qty * t['entry_price'], 2)
            t['t1_pnl']    = half_pnl
            atr_est = abs(t['entry_price'] - t['target1']) / 2.5
            t['stop_loss'] = round(t['entry_price'] + atr_est * 1.5, 2)
            save_pt(bot_id, pt)
            log.info(f"[{bot_id}] ✅ T1 HIT LONG — +${half_pnl} locked | riding T2 | SL ${t['stop_loss']}")
            tg(f"✅ <b>{bot_id} T1 HIT!</b>\n+<b>${half_pnl}</b> locked 💰\n50% position riding to T2: ${t['target2']}\nTrail SL: ${t['stop_loss']}")
    else:
        if t['stop_loss'] and price >= t['stop_loss']:
            close_trade(bot_id, 'STOP LOSS', t['stop_loss']); return
        if t['target2'] and price <= t['target2']:
            close_trade(bot_id, 'TARGET 2', t['target2']); return
        if not t['t1_hit'] and t['target1'] and price <= t['target1']:
            t['t1_hit'] = True
            half_qty = round(t['quantity'] * 0.5, 6)
            half_pnl = round((t['entry_price'] - price) * half_qty - t['fees_paid']*0.5, 2)
            pt['balance'] = round(pt['balance'] + half_pnl, 4)
            t['quantity']  = half_qty
            t['size_usdt'] = round(half_qty * t['entry_price'], 2)
            t['t1_pnl']    = half_pnl
            atr_est = abs(t['entry_price'] - t['target1']) / 2.5
            t['stop_loss'] = round(t['entry_price'] - atr_est * 1.5, 2)
            save_pt(bot_id, pt)
            log.info(f"[{bot_id}] ✅ T1 HIT SHORT — +${half_pnl} locked | riding T2 | SL ${t['stop_loss']}")
            tg(f"✅ <b>{bot_id} T1 HIT!</b>\n+<b>${half_pnl}</b> locked 💰\n50% position riding to T2: ${t['target2']}\nTrail SL: ${t['stop_loss']}")

# ── Signal Evaluators ─────────────────────────────────────────────────────────
last_signals = {'BOT1':{'label':'','ts':0},'BOT2':{'label':'','ts':0},'BOT3':{'label':'','ts':0}}

def evaluate_signal(bot_id, label, price, stop_loss, target1, target2, confidence, trend4h, isRange, brain_size_mult=1.0):
    with pt_lock:
        pt = load_pt(bot_id)
        is_oversold_exc = 'OVERSOLD' in confidence or 'OVERSOLD' in label

        # Signal engine uses LONG/SHORT labels
        # Old browser signals used BUY/SELL labels
        # Support both!
        is_buy  = ('LONG'  in label or 'BUY' in label or 'BREAKOUT' in label) and \
                  'WEAK' not in label and 'BLOCKED' not in label
        is_sell = ('SHORT' in label or 'SELL' in label or 'BREAKDOWN' in label or \
                   'PROFIT' in label or 'OVERBOUGHT' in label) and \
                  'WEAK' not in label and 'BLOCKED' not in label

        # For PATTERN labels check confidence direction
        if 'PATTERN' in label and 'LONG' not in label and 'SHORT' not in label:
            is_buy  = 'BULL' in confidence or 'LONG' in confidence
            is_sell = 'BEAR' in confidence or 'SHORT' in confidence

        cycle  = shared_state.get('cycle','RANGING')
        drop7d = shared_state.get('drop_7d',0)

        # Bot 1 uses its OWN cycle filter only
        # Bot 2 and Bot 3 use their OWN signal filters — no cycle override
        if bot_id == 'BOT1':
            if is_buy and cycle=='BEAR_CYCLE' and not is_oversold_exc:
                check_trade(bot_id, price); return
            if is_sell and cycle=='BULL_CYCLE' and 'OVERBOUGHT' not in label:
                check_trade(bot_id, price); return
            if is_buy and drop7d < -5 and not is_oversold_exc:
                check_trade(bot_id, price); return

        # Handle open trade
        if pt['open_trade']:
            t = pt['open_trade']
            d = t.get('direction','LONG')
            entry_time = datetime.strptime(t['entry_time'].replace(' IST',''),'%Y-%m-%d %H:%M:%S')
            now_ist    = datetime.utcnow() + timedelta(hours=5,minutes=30)
            mins_held  = (now_ist - entry_time).total_seconds()/60
            is_flip    = (d=='LONG' and is_sell) or (d=='SHORT' and is_buy)

            if is_flip and mins_held < 180:
                check_trade(bot_id, price); return

            if d=='LONG' and is_sell:
                close_trade(bot_id,'OPPOSITE SIGNAL',price)
            elif d=='SHORT' and is_buy:
                close_trade(bot_id,'OPPOSITE SIGNAL',price)
            else:
                check_trade(bot_id, price); return

        # Min profit check
        # Bot 1 uses 15M ATR (small), Bot 2/3 use 1H ATR (larger)
        if bot_id == 'BOT1':
            min_pct = 0.3   # 15M ATR is small
        elif isRange or is_oversold_exc or 'OVERBOUGHT' in label or 'BREAKOUT' in label:
            min_pct = 0.5
        else:
            min_pct = 0.8
        if is_buy and target1 and price:
            if (target1-price)/price*100 < min_pct:
                return
        if is_sell and target1 and price:
            if (price-target1)/price*100 < min_pct:
                return

        size_mult = brain_size_mult
        if is_buy and stop_loss:
            open_trade(bot_id, label, price, stop_loss, target1, target2, confidence, 'LONG', size_mult)
        elif is_sell and stop_loss:
            open_trade(bot_id, label, price, stop_loss, target1, target2, confidence, 'SHORT', size_mult)

# ── Data Fetchers (shared) ─────────────────────────────────────────────────────
def fetch_candles(symbol, interval, limit=200):
    try:
        r = requests.get(f'{BINANCE}/klines',
            params={'symbol':symbol,'interval':interval,'limit':limit},
            headers=HEADERS, timeout=(3,8))
        r.raise_for_status()
        data = r.json()
        if not isinstance(data, list):
            log.info(f"[BINANCE] Unexpected response: {data}")
            return []
        return [{'t':int(c[0]),'o':float(c[1]),'h':float(c[2]),'l':float(c[3]),'c':float(c[4]),'v':float(c[5])} for c in data]
    except Exception as e:
        log.info(f"[BINANCE] fetch_candles error: {e}")
        return []

def fetch_ticker(symbol='ETHUSDT'):
    try:
        r = requests.get(f'{BINANCE}/ticker/24hr', params={'symbol':symbol}, headers=HEADERS, timeout=8)
        r.raise_for_status()
        d = r.json()
        if 'lastPrice' not in d:
            log.info(f"[BINANCE] ticker error: {d}")
            return {'price':0,'change':0,'volume':0,'high':0,'low':0}
        return {'price':float(d['lastPrice']),'change':float(d['priceChangePercent']),'volume':float(d['volume']),'high':float(d['highPrice']),'low':float(d['lowPrice'])}
    except Exception as e:
        log.info(f"[BINANCE] fetch_ticker error: {e}")
        return {'price':0,'change':0,'volume':0,'high':0,'low':0}




def safe_result(future, default, name):
    try: return future.result(timeout=12)
    except Exception as e:
        print(f"[{name}] timeout/error: {e}")
        return default

# ── API Routes ────────────────────────────────────────────────────────────────
@app.route('/')
def index():
    return send_from_directory('.', 'dashboard_multibot.html')

@app.route('/api/all')
def api_all():
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:
            fc15  = ex.submit(fetch_candles, 'ETHUSDT', '15m', 200)
            fc1h  = ex.submit(fetch_candles, 'ETHUSDT', '1h',  200)
            fc4h  = ex.submit(fetch_candles, 'ETHUSDT', '4h',  200)
            ftk   = ex.submit(fetch_ticker,  'ETHUSDT')
            fcycle= ex.submit(detect_market_cycle)

        c15   = safe_result(fc15,  [], '15m')
        c1h   = safe_result(fc1h,  [], '1h')
        c4h   = safe_result(fc4h,  [], '4h')
        tk    = safe_result(ftk,   {'price':0,'change':0,'volume':0,'high':0,'low':0}, 'ticker')
        cycle = safe_result(fcycle,{'cycle':'RANGING','bias':'NEUTRAL','drop_7d':0}, 'cycle')

        # Signal engine status
        sig_status = {
            'BOT1': {'last_signal': _last_signal_ts.get('BOT1',0), 'cooldown': SIGNAL_COOLDOWN},
            'BOT2': {'last_signal': _last_signal_ts.get('BOT2',0), 'cooldown': SIGNAL_COOLDOWN*4},
            'BOT3': {'last_signal': _last_signal_ts.get('BOT3',0), 'cooldown': SIGNAL_COOLDOWN*4},
        }
        import time as _time
        now = _time.time()
        for bid, s in sig_status.items():
            s['next_check_secs'] = max(0, round(s['cooldown'] - (now - s['last_signal'])))
            s['ready'] = s['next_check_secs'] == 0

        return jsonify({
            'candles':  {'15m':c15, '1h':c1h, '4h':c4h},
            'ticker':   tk,
            'cycle':    cycle,
            'signal_engine': sig_status,
        })
    except Exception as e:
        return jsonify({'error':str(e)}), 500

@app.route('/api/bots/status')
def api_bots_status():
    """Get status of all 3 bots + coordination state"""
    bots = {}
    for bot_id in ['BOT1','BOT2','BOT3']:
        pt = load_pt(bot_id)
        s  = pt['stats']
        bots[bot_id] = {
            'balance':       round(pt['balance'],2),
            'initial':       pt['initial_balance'],
            'return_pct':    round((pt['balance']-pt['initial_balance'])/pt['initial_balance']*100,2),
            'open_trade':    pt['open_trade'],
            'total_trades':  s['total_trades'],
            'wins':          s['wins'],
            'losses':        s['losses'],
            'total_pnl':     round(pt['balance']-pt['initial_balance'],2),
            't1_pnl':        round(sum(t.get('t1_pnl',0) for t in pt['closed_trades']),2),
            'win_rate':      round(s['wins']/(s['wins']+s['losses'])*100,1) if (s['wins']+s['losses'])>0 else 0,
            'closed_trades': pt['closed_trades'][-10:],  # last 10
        }

    # Combined stats
    # Filter only bot data (not 'brain' key)
    bot_data = {k:v for k,v in bots.items() if k.startswith('BOT')}
    total_balance = sum(b['balance'] for b in bot_data.values())
    total_pnl     = sum(b['total_pnl'] for b in bot_data.values())
    total_trades  = sum(b['total_trades'] for b in bot_data.values())
    total_wins    = sum(b['wins'] for b in bots.values())
    total_losses  = sum(b['losses'] for b in bots.values())

    return jsonify({
        'bots': bots,
        'combined': {
            'total_balance':  round(total_balance,2),
            'total_pnl':      round(total_pnl,2),
            'total_return':   round((total_balance-6000)/6000*100,2),
            'total_trades':   total_trades,
            'win_rate':       round(total_wins/(total_wins+total_losses)*100,1) if (total_wins+total_losses)>0 else 0,
        },
        'cycle': shared_state['cycle'],
        'bias':  shared_state['bias'],
        'brain': shared_state.get('brain',{}),
    })

@app.route('/api/log_signal', methods=['POST'])
def log_signal():
    """Log signal from dashboard for specific bot"""
    data = flask_request.get_json()
    bot_id = data.get('bot_id', 'BOT1')
    label  = data.get('label','')

    # Dedup check
    ls = last_signals.get(bot_id, {'label':'','ts':0})
    now = time.time()
    if ls['label'] == label and (now - ls['ts']) < 900:
        return jsonify({'logged': False, 'reason': 'duplicate'})
    if label in ('NEUTRAL','','👀 WATCH','👀 WEAK BUY','👀 WEAK SELL'):
        return jsonify({'logged': False, 'reason': 'neutral'})

    last_signals[bot_id] = {'label': label, 'ts': now}

    # Save to log file
    log_file = BOT_FILES[bot_id]['log']
    with log_lock:
        logs = []
        if os.path.exists(log_file):
            with open(log_file,'r') as f:
                try: logs = json.load(f)
                except: logs = []
        logs.append({**data, 'id': len(logs)+1, 'bot_id': bot_id})
        logs = logs[-500:]
        with open(log_file,'w') as f:
            json.dump(logs, f, indent=2)

    # Trigger paper trade evaluation
    price      = data.get('price', 0)
    stop_loss  = data.get('stop_loss')
    target1    = data.get('target1')
    target2    = data.get('target2')
    confidence = data.get('confidence','')
    trend4h    = data.get('trend_4h','BEAR')
    isRange    = 'RANGE' in label

    if price and stop_loss and target1:
        evaluate_signal(bot_id, label, price, stop_loss, target1, target2, confidence, trend4h, isRange)

    return jsonify({'logged': True})

@app.route('/api/paper_trade/<bot_id>')
def get_paper_trade(bot_id):
    if bot_id not in BOT_FILES: return jsonify({'error':'Unknown bot'}), 400
    return jsonify(load_pt(bot_id))

@app.route('/api/paper_trade/<bot_id>/reset', methods=['POST'])
def reset_paper_trade(bot_id):
    if bot_id not in BOT_FILES: return jsonify({'error':'Unknown bot'}), 400
    fname = BOT_FILES[bot_id]['pt']
    data = {'balance':1000.0,'initial_balance':1000.0,'open_trade':None,
            'closed_trades':[],'stats':{'total_trades':0,'wins':0,'losses':0,'total_pnl':0.0,'total_fees':0.0}}
    with pt_lock:
        with open(fname,'w') as f:
            json.dump(data, f, indent=2)
    with shared_lock:
        shared_state['open_trades'][bot_id] = None
    return jsonify({'reset': True, 'bot': bot_id})

@app.route('/api/ai/stats')
def api_ai_stats():
    """AI confirmation performance tracker"""
    stats = {'BOT1':{},'BOT2':{},'BOT3':{},'COMBINED':{}}
    totals = {'signals':0,'confirmed':0,'rejected':0,
              'confirmed_wins':0,'confirmed_losses':0,'confirmed_open':0,
              'rejected_wins':0,'rejected_losses':0}

    for bot_id in ['BOT1','BOT2','BOT3']:
        log_file = BOT_FILES[bot_id]['log']
        pt = load_pt(bot_id)
        closed = pt['closed_trades']

        logs = []
        if os.path.exists(log_file):
            with open(log_file,'r') as f:
                try: logs = json.load(f)
                except: logs = []

        confirmed = [l for l in logs if l.get('ai_decision')=='CONFIRM']
        rejected  = [l for l in logs if l.get('ai_decision')=='REJECT']
        pending   = [l for l in logs if l.get('ai_decision') is None]

        # Match confirmed signals to trades
        c_wins=0; c_losses=0; c_open=0
        r_wins=0; r_losses=0

        for sig in confirmed:
            sig_ts = sig.get('timestamp','')
            sig_price = sig.get('price',0)
            matched = False
            for t in closed:
                if abs(t.get('entry_price',0) - sig_price) < 1.0:
                    net = t.get('net_pnl',0) + t.get('t1_pnl',0)
                    if net > 0: c_wins += 1
                    else: c_losses += 1
                    matched = True
                    break
            if not matched and pt.get('open_trade'):
                if abs(pt['open_trade'].get('entry_price',0) - sig_price) < 1.0:
                    c_open += 1

        for sig in rejected:
            sig_price = sig.get('price',0)
            for t in closed:
                if abs(t.get('entry_price',0) - sig_price) < 1.0:
                    net = t.get('net_pnl',0) + t.get('t1_pnl',0)
                    if net > 0: r_wins += 1
                    else: r_losses += 1
                    break

        c_total = c_wins + c_losses
        r_total = r_wins + r_losses
        c_wr = round(c_wins/c_total*100,1) if c_total>0 else 0
        r_wr = round(r_wins/r_total*100,1) if r_total>0 else 0

        stats[bot_id] = {
            'total_signals':   len(logs),
            'confirmed':       len(confirmed),
            'rejected':        len(rejected),
            'pending':         len(pending),
            'confirmed_wins':  c_wins,
            'confirmed_losses':c_losses,
            'confirmed_open':  c_open,
            'confirmed_wr':    c_wr,
            'rejected_wins':   r_wins,
            'rejected_losses': r_losses,
            'rejected_wr':     r_wr,
            'ai_accuracy':     round(c_wr - r_wr, 1) if c_total>0 and r_total>0 else None,
        }

        totals['signals']          += len(logs)
        totals['confirmed']        += len(confirmed)
        totals['rejected']         += len(rejected)
        totals['confirmed_wins']   += c_wins
        totals['confirmed_losses'] += c_losses
        totals['rejected_wins']    += r_wins
        totals['rejected_losses']  += r_losses

    ct = totals['confirmed_wins']+totals['confirmed_losses']
    rt = totals['rejected_wins']+totals['rejected_losses']
    stats['COMBINED'] = {
        **totals,
        'confirmed_wr': round(totals['confirmed_wins']/ct*100,1) if ct>0 else 0,
        'rejected_wr':  round(totals['rejected_wins']/rt*100,1)  if rt>0 else 0,
        'ai_value':     'ADDING VALUE' if ct>0 and rt>0 and
                        totals['confirmed_wins']/ct > totals['rejected_wins']/rt
                        else 'MONITORING' if ct<5 else 'REVIEW NEEDED',
    }
    return jsonify(stats)

@app.route('/api/signals/<bot_id>')
def get_signals(bot_id):
    if bot_id not in BOT_FILES: return jsonify([])
    log_file = BOT_FILES[bot_id]['log']
    with log_lock:
        if os.path.exists(log_file):
            with open(log_file,'r') as f:
                try: return jsonify(json.load(f)[-100:])
                except: pass
    return jsonify([])

# ── Signal Engine — Indicators ────────────────────────────────────────────────
def calc_stoch(candles, period=14, sk=1, sd=3):
    """Stochastic K and D — same as Backtrader"""
    raw = []
    for i, c in enumerate(candles):
        if i < period - 1:
            raw.append(50); continue
        sl = candles[i-period+1:i+1]
        H = max(x['h'] for x in sl)
        L = min(x['l'] for x in sl)
        raw.append(50 if H == L else min(100, max(0, (c['c']-L)/(H-L)*100)))
    def sma(v, p):
        return [sum(v[max(0,i-p+1):i+1])/min(p,i+1) for i in range(len(v))]
    k = sma(raw, sk)
    d = sma(k, sd)
    return k, d

def calc_atr_candles(candles, period=14):
    """ATR from candle list"""
    trs = []
    for i in range(1, len(candles)):
        tr = max(
            candles[i]['h'] - candles[i]['l'],
            abs(candles[i]['h'] - candles[i-1]['c']),
            abs(candles[i]['l'] - candles[i-1]['c'])
        )
        trs.append(tr)
    if len(trs) < period:
        return candles[-1]['c'] * 0.008
    return sum(trs[-period:]) / period

def detect_patterns_candles(candles, idx):
    """Detect candlestick patterns — same as Backtrader Bot3"""
    if idx < 3: return []
    pats = []
    c = candles[idx]; p = candles[idx-1]; p2 = candles[idx-2]
    body = abs(c['c']-c['o']); wu = c['h']-max(c['c'],c['o'])
    wd = min(c['c'],c['o'])-c['l']; rng = c['h']-c['l']
    pb = abs(p['c']-p['o'])
    if wd>body*2 and wd>wu*2 and body<rng*0.35 and wd>rng*0.5:
        pats.append(('HAMMER','BULL',3))
    if (p['c']<p['o'] and c['c']>c['o'] and
        c['o']<=p['c'] and c['c']>=p['o'] and body>pb*1.1):
        pats.append(('BULL_ENGULF','BULL',4))
    if (p2['c']<p2['o'] and abs(p['c']-p['o'])<p2['o']*0.003 and
        c['c']>c['o'] and c['c']>(p2['o']+p2['c'])/2):
        pats.append(('MORNING_STAR','BULL',5))
    if (wu>body*2 and wu>wd*2 and body<rng*0.35 and
        wu>rng*0.5 and c['c']<c['o']):
        pats.append(('SHOOTING_STAR','BEAR',3))
    if (p['c']>p['o'] and c['c']<c['o'] and
        c['o']>=p['c'] and c['c']<=p['o'] and body>pb*1.1):
        pats.append(('BEAR_ENGULF','BEAR',4))
    if (p2['c']>p2['o'] and abs(p['c']-p['o'])<p2['o']*0.003 and
        c['c']<c['o'] and c['c']<(p2['o']+p2['c'])/2):
        pats.append(('EVENING_STAR','BEAR',5))
    return pats

def detect_fvg_candles(candles, idx, lookback=30):
    """FVG detection — same as Backtrader"""
    if idx < lookback+2: return False, False
    price = candles[idx]['c']; tol = price*0.003
    bfvg = []; bearfvg = []
    for i in range(2, min(lookback, idx)):
        c0 = candles[idx-i-2]; c2 = candles[idx-i]
        if c2['l'] > c0['h']: bfvg.append((c2['l'], c0['h']))
        if c2['h'] < c0['l']: bearfvg.append((c0['l'], c2['h']))
    at_bull = any(f[1]-tol <= price <= f[0]+tol for f in bfvg)
    at_bear = any(f[1]-tol <= price <= f[0]+tol for f in bearfvg)
    return at_bull, at_bear

def get_sr_candles(candles, idx, lookback=30):
    """S/R detection"""
    price = candles[idx]['c']; tol = price*0.005
    recent = candles[max(0,idx-lookback):idx]
    highs = []; lows = []
    for i in range(2, len(recent)-2):
        if recent[i]['h']>recent[i-1]['h'] and recent[i]['h']>recent[i+1]['h']:
            highs.append(recent[i]['h'])
        if recent[i]['l']<recent[i-1]['l'] and recent[i]['l']<recent[i+1]['l']:
            lows.append(recent[i]['l'])
    at_sup = any(abs(price-l)<tol for l in lows[-5:])
    at_res = any(abs(price-h)<tol for h in highs[-5:])
    return at_sup, at_res

# ── Signal Engine — Bot 1 ─────────────────────────────────────────────────────
def run_bot1_signal(candles_15m, candles_4h, cycle, drop7d, price):
    """Bot 1: Stochastic + 5-cycle logic — EXACT backtest match"""
    try:
        if len(candles_15m)<50 or len(candles_4h)<3: return None

        # Stochastic — calc_stoch returns lists, take last values
        k_all, d_all = calc_stoch(candles_15m)
        if not k_all or not d_all or len(k_all)<2: return None
        kv  = k_all[-1];  dv  = d_all[-1]
        kvp = k_all[-2];  dvp = d_all[-2]
        # Proper crossover detection (matches backtest exactly)
        cup = kvp < dvp and kv > dv
        cdn = kvp > dvp and kv < dv

        # 4H with EMA (exact backtest logic)
        h4c   = [c['c'] for c in candles_4h]
        h4ema = sum(h4c[-20:])/min(20,len(h4c))
        h4_up = h4c[-1] > h4ema and h4c[-1] > h4c[-2]
        h4_dn = h4c[-1] < h4ema and h4c[-1] < h4c[-2]

        # ATR
        av = calc_atr_candles(candles_15m)
        if not av: return None

        direction = None; label = None; sl = None; t1 = None; t2 = None

        if cycle == 'BEAR_CYCLE':
            ob       = cdn and kv>75 and dv>70 and h4_dn
            rl       = min(c['l'] for c in candles_15m[-20:])
            pb       = (price-rl)/rl*100 if rl>0 else 0
            pullback = 0.5<pb<2.5 and kv<50 and dv<50 and h4_dn and not cdn
            if ob or pullback:
                sl = round(price + av*3, 2)
                t1 = round(price - av*3.75, 2)
                t2 = round(price - av*7.5, 2)
                if (price-t1)/price*100 < 0.3: return None
                direction='SHORT'; label='BEAR_CYCLE_SHORT'

        elif cycle == 'BULL_CYCLE':
            if cup and kv<25 and dv<30 and h4_up:
                sl = round(price - av*3, 2)
                t1 = round(price + av*3.75, 2)
                t2 = round(price + av*7.5, 2)
                if (t1-price)/price*100 < 0.3: return None
                direction='LONG'; label='BULL_CYCLE_LONG'

        elif cycle == 'RECOVERY':
            # Only LONG on dips — don't chase if already up >8% in 7 days
            if cup and kv<30 and h4_up:
                sl = round(price - av*3, 2)
                t1 = round(price + av*3.75, 2)
                t2 = round(price + av*7.5, 2)
                if (t1-price)/price*100 < 0.3: return None
                direction='LONG'; label='RECOVERY_LONG'

        elif cycle == 'DISTRIBUTION':
            if cdn and kv>70 and h4_dn:
                sl = round(price + av*3, 2)
                t1 = round(price - av*3.75, 2)
                t2 = round(price - av*7.5, 2)
                if (price-t1)/price*100 < 0.3: return None
                direction='SHORT'; label='DISTRIBUTION_SHORT'

        elif cycle == 'RANGING':
            if cup and kv<15 and dv<20 and h4_up and drop7d>-5:
                sl = round(price - av*3, 2)
                t1 = round(price + av*3.75, 2)
                t2 = round(price + av*7.5, 2)
                if (t1-price)/price*100 < 0.3: return None
                direction='LONG'; label='RANGING_LONG'
            elif cdn and kv>85 and dv>80 and h4_dn:
                sl = round(price + av*3, 2)
                t1 = round(price - av*3.75, 2)
                t2 = round(price - av*7.5, 2)
                if (price-t1)/price*100 < 0.3: return None
                direction='SHORT'; label='RANGING_SHORT'

        if not direction: return None

        return {'label':label,'direction':direction,'sl':sl,
                't1':t1,'t2':t2,'confidence':f'BOT1|{cycle}|K={kv:.1f}'}
    except Exception as e:
        log.info(f"[BOT1_SIG] Error: {e}")
        return None

def run_bot2_signal(candles_1h, candles_4h, cycle, price):
    """Bot 2: EMA Trend — BEAR/BULL cycle only"""
    try:
        if len(candles_1h) < 55: return None

        closes = [c['c'] for c in candles_1h]
        def ema(data, period):
            k = 2/(period+1)
            result = [data[0]]
            for v in data[1:]:
                result.append(v*k + result[-1]*(1-k))
            return result

        ema9  = ema(closes, 9)
        ema21 = ema(closes, 21)
        ema50 = ema(closes, 50)

        cross_up = ema9[-2]<ema21[-2] and ema9[-1]>ema21[-1]
        cross_dn = ema9[-2]>ema21[-2] and ema9[-1]<ema21[-1]
        above50  = closes[-1] > ema50[-1]
        below50  = closes[-1] < ema50[-1]

        # Volume
        vols = [c['v'] for c in candles_1h[-21:]]
        vol_ma = sum(vols[:-1])/20
        good_vol = candles_1h[-1]['v'] > vol_ma*1.2 if vol_ma>0 else False

        # 4H trend
        if len(candles_4h) < 10: return None
        h4c = [c['c'] for c in candles_4h]
        h4ema = sum(h4c[-10:])/10
        h4_up = h4c[-1]>h4ema and h4c[-1]>h4c[-2]
        h4_dn = h4c[-1]<h4ema and h4c[-1]<h4c[-2]

        av = calc_atr_candles(candles_1h)
        direction = None; label = None

        if cross_up and above50 and h4_up and good_vol and cycle in ('BULL_CYCLE','RECOVERY'):
            direction='LONG'; label='EMA_BREAKOUT_LONG'
        elif cross_dn and below50 and h4_dn and good_vol and cycle in ('BEAR_CYCLE','DISTRIBUTION'):
            direction='SHORT'; label='EMA_BREAKDOWN_SHORT'

        if not direction: return None

        if direction == 'LONG':
            sl = round(price - av*2, 2)
            t1 = round(price + av*2, 2)
            t2 = round(price + av*4, 2)
            if (t1-price)/price*100 < 0.5: return None
        else:
            sl = round(price + av*2, 2)
            t1 = round(price - av*2, 2)
            t2 = round(price - av*4, 2)
            if (price-t1)/price*100 < 0.5: return None

        return {'label':label,'direction':direction,'sl':sl,
                't1':t1,'t2':t2,'confidence':f'BOT2|EMA|{cycle}'}
    except Exception as e:
        print(f"[BOT2_SIG] Error: {e}")
        return None

# ── Signal Engine — Bot 3 ─────────────────────────────────────────────────────
def run_bot3_signal(candles_1h, candles_4h, price):
    """Bot 3: Pattern + FVG — exact same as Backtrader"""
    try:
        if len(candles_1h) < 50: return None
        idx = len(candles_1h)-1

        pats = detect_patterns_candles(candles_1h, idx)
        if not pats: return None

        # Volume filter
        vols = [c['v'] for c in candles_1h[-25:]]
        avg_vol = sum(vols[:-1])/24 if len(vols)>1 else 1
        if candles_1h[idx]['v']/avg_vol < 0.7: return None

        at_bf, at_brf = detect_fvg_candles(candles_1h, idx)
        at_sup, at_res = get_sr_candles(candles_1h, idx)
        has_conf = at_sup or at_res or at_bf or at_brf
        if not has_conf: return None

        bull_score = sum(s for n,d,s in pats if d=='BULL')
        bear_score = sum(s for n,d,s in pats if d=='BEAR')
        if at_bf:  bull_score += 3
        if at_brf: bear_score += 3
        if at_sup: bull_score += 2
        if at_res: bear_score += 2

        # 4H direction
        h4_bull = h4_bear = False
        if len(candles_4h) >= 2:
            h4_bull = candles_4h[-1]['c'] > candles_4h[-2]['c']
            h4_bear = candles_4h[-1]['c'] < candles_4h[-2]['c']
        if h4_bull: bull_score += 1
        if h4_bear: bear_score += 1

        av = calc_atr_candles(candles_1h)
        pat_names = '+'.join(n for n,d,s in pats)
        ctx = '@FVG' if (at_bf or at_brf) else '@SR' if (at_sup or at_res) else ''

        direction = None; label = None
        if bull_score>=4 and bull_score>bear_score and h4_bull:
            t1 = price + av*1.5
            if (t1-price)/price*100 < 0.3: return None
            direction='LONG'; label=f'PATTERN_LONG_{pat_names}{ctx}'
        elif bear_score>=4 and bear_score>bull_score and h4_bear:
            t1 = price - av*1.5
            if (price-t1)/price*100 < 0.3: return None
            direction='SHORT'; label=f'PATTERN_SHORT_{pat_names}{ctx}'

        if not direction: return None

        if direction == 'LONG':
            sl = round(price - av*2, 2)
            t1 = round(price + av*1.5, 2)
            t2 = round(price + av*3, 2)
        else:
            sl = round(price + av*2, 2)
            t1 = round(price - av*1.5, 2)
            t2 = round(price - av*3, 2)

        dir_tag = 'LONG' if direction=='LONG' else 'SHORT'
        return {'label':label,'direction':direction,'sl':sl,
                't1':t1,'t2':t2,
                'confidence':f'BOT3|{dir_tag}|score={max(bull_score,bear_score)}'}
    except Exception as e:
        print(f"[BOT3_SIG] Error: {e}")
        return None

# ── Signal Engine — Log Helper ───────────────────────────────────────────────
def _log_signal_engine(bot_id, label, price, confidence):
    """Log signal from engine to signal file for dashboard display"""
    log_file = BOT_FILES[bot_id]['log']
    with log_lock:
        logs = []
        if os.path.exists(log_file):
            with open(log_file,'r') as f:
                try: logs = json.load(f)
                except: logs = []
        is_long  = any(x in label for x in ['PATTERN_LONG','LONG_','_LONG','BULL_ENGULF','HAMMER','MORNING_STAR','BUY','BREAKOUT'])
        is_short = any(x in label for x in ['PATTERN_SHORT','SHORT_','_SHORT','BEAR_ENGULF','SHOOTING_STAR','EVENING_STAR','SELL','BREAKDOWN'])
        # BTC correlation info
        btc_dir = shared_state.get('btc_direction','')
        btc_chg = shared_state.get('btc_1h_change',0)
        btc_info = f' [BTC:{btc_dir}{abs(btc_chg):.1f}%]' if btc_dir else ''
        sig_display = f"{'🟢 BUY' if is_long else '🔴 SELL'} {label}{btc_info}"
        logs.append({
            'id':        len(logs)+1,
            'bot_id':    bot_id,
            'signal':    sig_display,
            'label':     label,
            'price':     price,
            'confidence':confidence,
            'timestamp': (datetime.now() + __import__('datetime').timedelta(hours=5,minutes=30)).strftime('%Y-%m-%d %H:%M:%S'),
            'source':    'SIGNAL_ENGINE',
            'ai_decision': None,
            'ai_reason':   None,
            'ai_risk':     None,
        })
        logs = logs[-500:]
        with open(log_file,'w') as f:
            json.dump(logs, f, indent=2)



# ── Market Brain — Shared AI Intelligence ────────────────────────────────────
def run_market_brain(price, cycle, drop7d, candles_1h, candles_4h):
    """
    Runs every 5 minutes.
    Asks Claude for market context once.
    All 3 bots use this shared intelligence.
    """
    try:
        # Build market context
        c1h = candles_1h[-24:] if len(candles_1h)>=24 else candles_1h
        c4h = candles_4h[-12:] if len(candles_4h)>=12 else candles_4h

        if not c1h or not c4h:
            log.info("[BRAIN] Empty candles — skipping")
            return

        h1_open  = c1h[0]['c']
        h1_high  = max(c['h'] for c in c1h)
        h1_low   = min(c['l'] for c in c1h)
        h4_chg   = round((c4h[-1]['c']-c4h[-4]['c'])/c4h[-4]['c']*100,2) if len(c4h)>=4 else 0
        h1_chg   = round((c1h[-1]['c']-c1h[-2]['c'])/c1h[-2]['c']*100,2) if len(c1h)>=2 else 0
        h24_chg  = round((price-c1h[0]['c'])/c1h[0]['c']*100,2)

        # Advanced technical calculations
        atr14    = sum(abs(c1h[i]['h']-c1h[i]['l']) for i in range(-14,0))/14 if len(c1h)>=14 else 0
        vol_avg  = sum(c['v'] for c in c1h[-24:])/24 if len(c1h)>=24 else 0
        vol_now  = c1h[-1]['v'] if c1h else 0
        vol_ratio= round(vol_now/vol_avg,2) if vol_avg>0 else 1

        # RSI calculation
        closes_1h = [c['c'] for c in c1h[-15:]]
        if len(closes_1h)>=14:
            deltas = [closes_1h[i]-closes_1h[i-1] for i in range(1,len(closes_1h))]
            gains  = [max(0,d) for d in deltas[-14:]]
            losses = [abs(min(0,d)) for d in deltas[-14:]]
            avg_g  = sum(gains)/14 or 0.001
            avg_l  = sum(losses)/14 or 0.001
            rsi    = round(100-(100/(1+avg_g/avg_l)),1)
        else:
            rsi = 50

        # Support/Resistance from recent highs/lows
        h24_highs = [c['h'] for c in c1h[-24:]]
        h24_lows  = [c['l'] for c in c1h[-24:]]
        resistance= round(max(h24_highs),2) if h24_highs else price
        support   = round(min(h24_lows),2) if h24_lows else price
        mid_range = round((resistance+support)/2,2)
        price_pos = round((price-support)/(resistance-support)*100,1) if resistance!=support else 50

        # Trend strength
        ema9  = sum(c['c'] for c in c1h[-9:])/9 if len(c1h)>=9 else price
        ema21 = sum(c['c'] for c in c1h[-21:])/21 if len(c1h)>=21 else price
        ema_trend = 'BULLISH' if ema9>ema21 else 'BEARISH'

        # 4H momentum
        h4_closes = [c['c'] for c in candles_4h[-6:]]
        h4_mom = 'STRONG_UP' if all(h4_closes[i]>h4_closes[i-1] for i in range(1,len(h4_closes))) else                  'STRONG_DN' if all(h4_closes[i]<h4_closes[i-1] for i in range(1,len(h4_closes))) else                  'MIXED'

        prompt = f"""You are an expert crypto trader with 10+ years experience in ETH/USDT futures trading.

=== MARKET DATA ===
Price:        ${price:.2f}
Market Cycle: {cycle} (macro trend)
RSI(14):      {rsi} {'🔴 OVERBOUGHT' if rsi>70 else '🟢 OVERSOLD' if rsi<30 else '🟡 NEUTRAL'}
EMA Trend:    {ema_trend} (EMA9 vs EMA21)
4H Momentum:  {h4_mom}

=== PRICE ACTION ===
1H Change:    {h1_chg:+.2f}%
4H Change:    {h4_chg:+.2f}%
24H Change:   {h24_chg:+.2f}%
7-Day Trend:  {drop7d:+.2f}%
ATR(14):      ${atr14:.2f}
Volume Ratio: {vol_ratio}x avg {'🔥 HIGH' if vol_ratio>1.5 else '📉 LOW' if vol_ratio<0.7 else 'NORMAL'}

=== KEY LEVELS ===
24H Resistance: ${resistance:.2f}
24H Support:    ${support:.2f}
Mid Range:      ${mid_range:.2f}
Price Position: {price_pos:.0f}% of range {'(near top)' if price_pos>75 else '(near bottom)' if price_pos<25 else '(mid range)'}

=== CORRELATIONS ===
BTC 1H: {shared_state.get('btc_direction','')} {abs(shared_state.get('btc_1h_change',0)):.1f}%

=== TRADING RULES TO CONSIDER ===
1. Don't short when RSI < 30 (oversold)
2. Don't long when RSI > 70 (overbought)
3. High volume confirms direction
4. Price near resistance = bearish bias
5. Price near support = bullish bias
6. Cycle is the macro filter (BEAR=short bias, RECOVERY=long bias)
7. EMA trend confirms short-term direction

Analyze all data and provide intelligence:
AI_BIAS: LONG or SHORT or NEUTRAL
AI_CONFIDENCE: HIGH or MEDIUM or LOW
AVOID_LONGS: YES or NO (yes if overbought/at resistance/bear cycle)
AVOID_SHORTS: YES or NO (yes if oversold/at support/bull cycle)
Respond in plain text only, no markdown, no asterisks.
Use EXACTLY this format:
REASONING: one sentence
AI_BIAS: LONG or SHORT or NEUTRAL
AI_CONFIDENCE: HIGH or MEDIUM or LOW
AVOID_LONGS: YES or NO
AVOID_SHORTS: YES or NO
KEY_LEVELS: three comma-separated prices"""

        groq_key = os.environ.get('GROQ_API_KEY','')
        if not groq_key:
            log.info("[BRAIN] No GROQ_API_KEY — skipping")
            return

        r = requests.post(
            'https://api.groq.com/openai/v1/chat/completions',
            headers={
                'Content-Type': 'application/json',
                'Authorization': f'Bearer {groq_key}'
            },
            json={
                'model': 'llama-3.1-8b-instant',
                'max_tokens': 300,
                'temperature': 0.1,
                'messages': [
                    {'role': 'system', 'content': 'You are a crypto trading analyst. Respond in plain text only, no markdown.'},
                    {'role': 'user', 'content': prompt}
                ]
            },
            timeout=(3, 8)
        )

        if r.status_code != 200:
            log.info(f"[BRAIN] Groq error {r.status_code}: {r.text[:100]}")
            return

        text = r.json()['choices'][0]['message']['content'].strip()
        lines = {}
        known = ['AI_BIAS','AI_CONFIDENCE','AVOID_LONGS','AVOID_SHORTS','KEY_LEVELS','REASONING']
        for l in text.split('\n'):
            if ':' in l:
                k,v = l.split(':',1)
                k = k.strip()
                if k in known:
                    lines[k] = v.strip()

        bias       = lines.get('AI_BIAS','NEUTRAL').upper()
        confidence = lines.get('AI_CONFIDENCE','LOW').upper()
        avoid_l    = lines.get('AVOID_LONGS','NO').upper() == 'YES'
        avoid_s    = lines.get('AVOID_SHORTS','NO').upper() == 'YES'
        reasoning  = lines.get('REASONING','No reasoning provided')
        kl_str     = lines.get('KEY_LEVELS','')
        key_levels = [float(x.strip().replace('$','')) for x in kl_str.split(',') if x.strip()]
        # Leverage based on confidence
        lev_map    = {'HIGH': 2.0, 'MEDIUM': 1.5, 'LOW': 1.0}
        leverage   = lev_map.get(confidence, 1.0)

        with shared_lock:
            shared_state['brain']['ai_bias']       = bias
            shared_state['brain']['ai_confidence']  = confidence
            shared_state['brain']['ai_reasoning']   = reasoning
            shared_state['brain']['key_levels']     = key_levels
            shared_state['brain']['avoid_longs']    = avoid_l
            shared_state['brain']['avoid_shorts']   = avoid_s
            shared_state['brain']['leverage']       = leverage
            shared_state['brain']['last_update']    = time.time()
            shared_state['brain']['update_count']  += 1

        log.info(f"[BRAIN] {bias} | {confidence} | {reasoning}")
        log.info(f"[BRAIN] avoid_longs={avoid_l} avoid_shorts={avoid_s} levels={key_levels}")

    except Exception as e:
        log.info(f"[BRAIN] Error: {e}")

# ── AI Signal Confirmation ────────────────────────────────────────────────────
def ai_confirm_signal(bot_id, label, direction, price, cycle, confidence, candles_1h):
    """Ask Claude API to confirm or reject a signal before opening trade"""
    try:
        # Build context for Claude
        recent = candles_1h[-10:] if len(candles_1h)>=10 else candles_1h
        highs  = [c['h'] for c in recent]
        lows   = [c['l'] for c in recent]
        closes = [c['c'] for c in recent]
        pct_1h = round((closes[-1]-closes[-2])/closes[-2]*100, 2) if len(closes)>=2 else 0
        pct_4h = round((closes[-1]-closes[-4])/closes[-4]*100, 2) if len(closes)>=4 else 0
        recent_high = max(highs)
        recent_low  = min(lows)
        rng_pct = round((recent_high-recent_low)/recent_low*100, 2)

        prompt = f"""You are an expert crypto trader analyzing ETH/USDT.

Current situation:
- Price: ${price:.2f}
- Direction signal: {direction} ({label})
- Market cycle: {cycle}
- 1H change: {pct_1h:+.2f}%
- 4H change: {pct_4h:+.2f}%
- Recent 10H range: ${recent_low:.2f} - ${recent_high:.2f} ({rng_pct:.1f}% range)
- Bot confidence: {confidence}

Should this {direction} trade be taken RIGHT NOW?

Answer in exactly this format:
DECISION: CONFIRM or REJECT
REASON: (one sentence max)
RISK: LOW, MEDIUM, or HIGH"""

        api_key = os.environ.get('ANTHROPIC_API_KEY','')
        if not api_key:
            log.info("[AI] No API key — defaulting to CONFIRM")
            return True, "No API key", "UNKNOWN"
        r = requests.post(
            'https://api.anthropic.com/v1/messages',
            headers={'Content-Type': 'application/json',
                     'x-api-key': api_key,
                     'anthropic-version': '2023-06-01'},
            json={
                'model': 'claude-sonnet-4-6',
                'max_tokens': 100,
                'messages': [{'role': 'user', 'content': prompt}]
            },
            timeout=(3,8)
        )
        if r.status_code != 200:
            log.info(f"[AI] API error {r.status_code} — defaulting to CONFIRM")
            return True, "API error", "UNKNOWN"

        text = r.json()['content'][0]['text'].strip()
        lines = {l.split(':')[0].strip(): l.split(':',1)[1].strip()
                 for l in text.split('\n') if ':' in l}

        decision = lines.get('DECISION','CONFIRM').upper()
        reason   = lines.get('REASON','No reason')
        risk     = lines.get('RISK','MEDIUM').upper()

        confirmed = 'CONFIRM' in decision
        log.info(f"[AI] {bot_id} {label} → {decision} | {reason} | Risk:{risk}")
        tg(f"🤖 <b>AI {decision}</b> — {bot_id}\n{label} @ ${price:.2f}\n{reason}\nRisk: {risk}")

        return confirmed, reason, risk

    except Exception as e:
        log.info(f"[AI] Error: {e} — defaulting to CONFIRM")
        return True, "AI unavailable", "UNKNOWN"

def _update_signal_ai(bot_id, confirmed, reason, risk):
    """Update last signal log entry with AI decision"""
    try:
        log_file = BOT_FILES[bot_id]['log']
        with log_lock:
            logs = []
            if os.path.exists(log_file):
                with open(log_file,'r') as f:
                    try: logs = json.load(f)
                    except: logs = []
            if logs:
                logs[-1]['ai_decision'] = 'CONFIRM' if confirmed else 'REJECT'
                logs[-1]['ai_reason']   = reason
                logs[-1]['ai_risk']     = risk
            with open(log_file,'w') as f:
                json.dump(logs, f, indent=2)
    except Exception as e:
        log.info(f"[AI] Update signal log error: {e}")

# ── Signal Engine — Main Loop ─────────────────────────────────────────────────
_last_signal_ts = {'BOT1':0, 'BOT2':0, 'BOT3':0}
SIGNAL_COOLDOWN = 900   # 15 minutes minimum between signals per bot

def signal_engine():
    """
    Runs every 60 seconds.
    Generates signals from indicator logic and opens paper trades.
    Bot 1: 15M + 4H + Cycle
    Bot 2: 1H EMA + 4H + Cycle
    Bot 3: 1H Patterns + FVG + 4H
    """
    log.info("[SIGNAL] Signal engine started")
    tg("🚀 <b>ETH Multi-Bot System Started!</b>\nBot1: Trend | Bot2: EMA | Bot3: Pattern\nCapital: $3,000 | Paper Trading")
    _hb = [0]
    while True:
        time.sleep(60)
        _hb[0] += 1
        log.info(f"[SIGNAL] Scan #{_hb[0]}")
        # Refresh market cycle every 15 mins (15 scans)
        if _hb[0] % 15 == 0:
            try:
                detect_market_cycle()
                log.info(f"[CYCLE] Refreshed at scan #{_hb[0]}")
            except Exception as ce:
                log.info(f"[CYCLE] Refresh error: {ce}")
        # Heartbeat every 30 mins
        if _hb[0] % 30 == 0:
            pt1=load_pt('BOT1'); pt2=load_pt('BOT2'); pt3=load_pt('BOT3')
            def ts(pt): t=pt.get('open_trade'); return f"{t['direction']} ${t['entry_price']}" if t else 'idle'
            tg(f"💓 <b>Heartbeat #{_hb[0]//30}</b>\nCycle: {shared_state.get('cycle','?')}\nBot1: {ts(pt1)} | Bot2: {ts(pt2)} | Bot3: {ts(pt3)}\nScans: {_hb[0]} ✅")
        try:
            # Fetch all needed candles
            c15m = fetch_candles('ETHUSDT', '15m', 200)
            c1h  = fetch_candles('ETHUSDT', '1h',  200)
            c4h  = fetch_candles('ETHUSDT', '4h',  200)
            if not c15m or not c1h or not c4h: continue

            price = c15m[-1]['c']
            now   = time.time()
            cycle  = shared_state.get('cycle', 'RANGING')
            drop7d = shared_state.get('drop_7d', 0)
            # Run Market Brain every 5 mins
            if _hb[0] % 5 == 0 or _hb[0] == 1:
                run_market_brain(price, cycle, drop7d, c1h, c4h)

            # BTC correlation — informational only
            try:
                cbtc = fetch_candles('BTCUSDT', '1h', 3)
                if cbtc and len(cbtc)>=2:
                    btc_chg = (cbtc[-1]['c']-cbtc[-2]['c'])/cbtc[-2]['c']*100
                    shared_state['btc_1h_change'] = round(btc_chg,2)
                    shared_state['btc_direction'] = '↑' if btc_chg>0 else '↓'
            except: pass

            with shared_lock:
                shared_state['cycle']   = cycle
                shared_state['drop_7d'] = drop7d

            # ── Bot 1 signal (15M) ─────────────────────────────────────
            if now - _last_signal_ts['BOT1'] > SIGNAL_COOLDOWN:
                sig1 = run_bot1_signal(c15m, c4h, cycle, drop7d, price)
                if sig1:
                    # Always evaluate — evaluate_signal handles open trade exit internally
                    _log_signal_engine('BOT1', sig1['label'], price, sig1['confidence'])
                    brain = shared_state.get('brain',{})
                    is_long = sig1['direction']=='LONG'
                    is_short = sig1['direction']=='SHORT'
                    brain        = shared_state.get('brain',{})
                    brain_bias   = brain.get('ai_bias','NEUTRAL')
                    brain_reason = brain.get('ai_reasoning','No brain context')
                    brain_conf   = brain.get('ai_confidence','LOW')
                    is_long      = sig1['direction']=='LONG'
                    is_short     = sig1['direction']=='SHORT'
                    # Size multiplier based on brain agreement
                    if brain_bias=='NEUTRAL':                              brain_mult=0.75
                    elif (is_long  and brain_bias=='LONG')  or                          (is_short and brain_bias=='SHORT'): brain_mult=1.0
                    else:                                                  brain_mult=0.5
                    _update_signal_ai('BOT1', True, brain_reason, brain_conf)
                    log.info(f"[BOT1] 🧠 Brain:{brain_bias} Signal:{sig1['direction']} → size={brain_mult}x")
                    evaluate_signal('BOT1', sig1['label'], price,
                        sig1['sl'], sig1['t1'], sig1['t2'],
                        sig1['confidence'], True, cycle=='RANGING',
                        brain_size_mult=brain_mult)
                    _last_signal_ts['BOT1'] = now
                    log.info(f"[BOT1] 📡 Signal: {sig1['label']} | {sig1['direction']} @ ${price}")

            # ── Bot 2 signal (1H) ──────────────────────────────────────
            if now - _last_signal_ts['BOT2'] > SIGNAL_COOLDOWN*4:  # 1H cooldown
                sig2 = run_bot2_signal(c1h, c4h, cycle, price)
                if sig2:
                    _log_signal_engine('BOT2', sig2['label'], price, sig2['confidence'])
                    brain = shared_state.get('brain',{})
                    is_long = sig2['direction']=='LONG'
                    is_short = sig2['direction']=='SHORT'
                    brain        = shared_state.get('brain',{})
                    brain_bias   = brain.get('ai_bias','NEUTRAL')
                    brain_reason = brain.get('ai_reasoning','No brain context')
                    brain_conf   = brain.get('ai_confidence','LOW')
                    is_long      = sig2['direction']=='LONG'
                    is_short     = sig2['direction']=='SHORT'
                    if brain_bias=='NEUTRAL':                              brain_mult=0.75
                    elif (is_long  and brain_bias=='LONG')  or                          (is_short and brain_bias=='SHORT'): brain_mult=1.0
                    else:                                                  brain_mult=0.5
                    _update_signal_ai('BOT2', True, brain_reason, brain_conf)
                    log.info(f"[BOT2] 🧠 Brain:{brain_bias} Signal:{sig2['direction']} → size={brain_mult}x")
                    evaluate_signal('BOT2', sig2['label'], price,
                        sig2['sl'], sig2['t1'], sig2['t2'],
                        sig2['confidence'], True, False,
                        brain_size_mult=brain_mult)
                    _last_signal_ts['BOT2'] = now
                    log.info(f"[BOT2] 📡 Signal: {sig2['label']} | {sig2['direction']} @ ${price}")

            # ── Bot 3 signal (1H) ──────────────────────────────────────
            if now - _last_signal_ts['BOT3'] > SIGNAL_COOLDOWN*4:  # 1H cooldown
                sig3 = run_bot3_signal(c1h, c4h, price)
                if sig3:
                    _log_signal_engine('BOT3', sig3['label'], price, sig3['confidence'])
                    brain = shared_state.get('brain',{})
                    is_long = sig3['direction']=='LONG'
                    is_short = sig3['direction']=='SHORT'
                    brain        = shared_state.get('brain',{})
                    brain_bias   = brain.get('ai_bias','NEUTRAL')
                    brain_reason = brain.get('ai_reasoning','No brain context')
                    brain_conf   = brain.get('ai_confidence','LOW')
                    is_long      = sig3['direction']=='LONG'
                    is_short     = sig3['direction']=='SHORT'
                    if brain_bias=='NEUTRAL':                              brain_mult=0.75
                    elif (is_long  and brain_bias=='LONG')  or                          (is_short and brain_bias=='SHORT'): brain_mult=1.0
                    else:                                                  brain_mult=0.5
                    _update_signal_ai('BOT3', True, brain_reason, brain_conf)
                    log.info(f"[BOT3] 🧠 Brain:{brain_bias} Signal:{sig3['direction']} → size={brain_mult}x")
                    evaluate_signal('BOT3', sig3['label'], price,
                        sig3['sl'], sig3['t1'], sig3['t2'],
                        sig3['confidence'], True, False,
                        brain_size_mult=brain_mult)
                    _last_signal_ts['BOT3'] = now
                    log.info(f"[BOT3] 📡 Signal: {sig3['label']} | {sig3['direction']} @ ${price}")

            # ── Bot4 — BTC/USDT Stochastic ─────────────────────────────────
            c15m_btc = fetch_candles('BTCUSDT', '15m', 100)
            c1h_btc  = fetch_candles('BTCUSDT', '1h',  100)
            c4h_btc  = fetch_candles('BTCUSDT', '4h',   50)
            if c15m_btc and c1h_btc and c4h_btc:
                btc_price = c15m_btc[-1]['c']
                sig4 = run_bot1_signal(c15m_btc, c1h_btc, c4h_btc, btc_price, cycle)
                if sig4 and (now - _last_signal_ts['BOT4']) > SIGNAL_COOLDOWN:
                    _log_signal_engine('BOT4', sig4['label'], btc_price, sig4['confidence'])
                    brain        = shared_state.get('brain',{})
                    brain_bias   = brain.get('ai_bias','NEUTRAL')
                    brain_reason = brain.get('ai_reasoning','No brain context')
                    brain_conf   = brain.get('ai_confidence','LOW')
                    is_long  = sig4['direction']=='LONG'
                    is_short = sig4['direction']=='SHORT'
                    if brain_bias=='NEUTRAL':                              brain_mult=0.75
                    elif (is_long and brain_bias=='LONG') or                          (is_short and brain_bias=='SHORT'): brain_mult=1.0
                    else:                                                  brain_mult=0.5
                    _update_signal_ai('BOT4', True, brain_reason, brain_conf)
                    log.info(f"[BOT4] 🧠 Brain:{brain_bias} Signal:{sig4['direction']} → size={brain_mult}x")
                    evaluate_signal('BOT4', sig4['label'], btc_price,
                        sig4['sl'], sig4['t1'], sig4['t2'],
                        sig4['confidence'], True, cycle=='RANGING',
                        brain_size_mult=brain_mult)
                    _last_signal_ts['BOT4'] = now
                    log.info(f"[BOT4] 📡 Signal: {sig4['label']} | {sig4['direction']} @ ${btc_price}")
                check_trade('BOT4', btc_price)

            # ── Bot5 — BNB/USDT Stochastic ─────────────────────────────────
            c15m_bnb = fetch_candles('BNBUSDT', '15m', 100)
            c1h_bnb  = fetch_candles('BNBUSDT', '1h',  100)
            c4h_bnb  = fetch_candles('BNBUSDT', '4h',   50)
            if c15m_bnb and c1h_bnb and c4h_bnb:
                bnb_price = c15m_bnb[-1]['c']
                sig5 = run_bot1_signal(c15m_bnb, c1h_bnb, c4h_bnb, bnb_price, cycle)
                if sig5 and (now - _last_signal_ts['BOT5']) > SIGNAL_COOLDOWN:
                    _log_signal_engine('BOT5', sig5['label'], bnb_price, sig5['confidence'])
                    brain        = shared_state.get('brain',{})
                    brain_bias   = brain.get('ai_bias','NEUTRAL')
                    brain_reason = brain.get('ai_reasoning','No brain context')
                    brain_conf   = brain.get('ai_confidence','LOW')
                    is_long  = sig5['direction']=='LONG'
                    is_short = sig5['direction']=='SHORT'
                    if brain_bias=='NEUTRAL':                              brain_mult=0.75
                    elif (is_long and brain_bias=='LONG') or                          (is_short and brain_bias=='SHORT'): brain_mult=1.0
                    else:                                                  brain_mult=0.5
                    _update_signal_ai('BOT5', True, brain_reason, brain_conf)
                    log.info(f"[BOT5] 🧠 Brain:{brain_bias} Signal:{sig5['direction']} → size={brain_mult}x")
                    evaluate_signal('BOT5', sig5['label'], bnb_price,
                        sig5['sl'], sig5['t1'], sig5['t2'],
                        sig5['confidence'], True, cycle=='RANGING',
                        brain_size_mult=brain_mult)
                    _last_signal_ts['BOT5'] = now
                    log.info(f"[BOT5] 📡 Signal: {sig5['label']} | {sig5['direction']} @ ${bnb_price}")
                check_trade('BOT5', bnb_price)

            # Always check open trades (ETH bots)
            for bot_id in ['BOT1','BOT2','BOT3']:
                check_trade(bot_id, price)
            # Check BTC/BNB bots with their prices
            if c15m_btc: check_trade('BOT4', c15m_btc[-1]['c'])
            if c15m_bnb: check_trade('BOT5', c15m_bnb[-1]['c'])

        except Exception as e:
            import traceback
            log.info(f"[SIGNAL] Error: {e}\n{traceback.format_exc()}")
            tg(f"⚠️ <b>Signal Engine Error!</b>\n{str(e)[:200]}")

# ── Background Monitor ────────────────────────────────────────────────────────
def background_monitor():
    log.info("[MONITOR] Multi-bot background monitor started")
    while True:
        time.sleep(60)
        try:
            tk = fetch_ticker('ETHUSDT')
            price = tk['price']
            for bot_id in ['BOT1','BOT2','BOT3']:
                check_trade(bot_id, price)
        except Exception as e:
            log.info(f"[MONITOR] Error: {e}")

# ── Startup ───────────────────────────────────────────────────────────────────
def init_bot_files():
    """Initialize paper trade files for all bots if not exist"""
    for bot_id in ['BOT1','BOT2','BOT3']:
        fname = BOT_FILES[bot_id]['pt']
        if not os.path.exists(fname):
            data = {'balance':1000.0,'initial_balance':1000.0,'open_trade':None,
                    'closed_trades':[],'stats':{'total_trades':0,'wins':0,'losses':0,'total_pnl':0.0,'total_fees':0.0}}
            with open(fname,'w') as f:
                json.dump(data, f, indent=2)
            print(f"[INIT] Created {fname} for {bot_id}")

if __name__ == '__main__':
    init_bot_files()
    detect_market_cycle()

    monitor = threading.Thread(target=background_monitor, daemon=True)
    monitor.start()

    signal = threading.Thread(target=signal_engine, daemon=True)
    signal.start()

    print("\n" + "="*55)
    log.info("  ETH/USDT Multi-Bot Trading System")
    log.info("  Bot 1: Trend Following    ($1000, 95% size)")
    log.info("  Bot 2: EMA Trend          ($1000, 50% size)")
    log.info("  Bot 3: Price Action + FVG ($1000, 50% size)")
    log.info("  Total Capital: $3,000")
    log.info("  Signal Engine: ACTIVE ✅")
    log.info("  Dashboard: http://178.105.218.240:5000")
    log.info("="*55 + "\n")

    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)
