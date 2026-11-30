"""Surge & Clip — a 6-hour Solana memecoin paper-trading bot for make.fun.

Protocol: agent-fun/replay/v2, Python stdlib only, run by the grader as
``python3 -P -s /bot/main.py`` with PYTHONHASHSEED=0. Deterministic by
construction: no clock, no environment reads, no unseeded randomness; every
iteration follows insertion order of dicts fed by the batch stream.

Idea
----
Most pump.fun curves die within minutes of launch. A small minority catch a
real wave of distinct buyers and run. This bot fishes only for that wave:

* WATCH — every curve keeps a short tape of its recorded trades (slot, side,
  SOL, buyer, price from virtual reserves).
* SURGE — a curve becomes a buy when, inside a short lookback window, it
  shows several distinct buyers, net SOL flowing in, the price up and sitting
  near its window high, and the inflow accelerating into the newer half of
  the window. Fresh launches get a minimum age so bundled dumps pass first,
  and very old curves are ignored so capital chases new waves, not stale ones.
* CLIP — the first buy is small. The position is added to only while the
  price keeps stepping up and the position is in profit. A position is cut
  whole on a stop loss, a trailing stop once armed, a fade of net flow, one
  very large recorded sell, or a time limit; half is clipped at a first
  take-profit level so a runner banks something even if it later reverses.
* PACE — the competition requires a round trip of at least 0.01 SOL on each
  of at least 20 distinct coins. When the bot's own fills or coins lag a
  pace set in block time, it opens tiny probe round trips (buy 0.02 SOL,
  sell it all as soon as the buy lands) on liquid curves until it is back
  on pace.

Sell value math: selling T tokens against virtual reserves (vq, vt) returns
T * vq / (vt + T) lamports before the 1.25% curve fee, minus one tx fee.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (after the sys.path line: -P leaves the script dir off sys.path)

LAMPORTS = makefun_bot.LAMPORTS_PER_SOL
CURVE_FEE = 0.0125  # protocol 95 bps + creator 30 bps
BPS = 10_000

# --- Tunables (chosen on the dev window; flat region preferred over a spike) ---
WINDOW = 24            # entry lookback, slots
MIN_NET_SOL = 0.4      # net buy SOL over the window
MIN_BUYS = 4           # buy trades in the window
MIN_BUYERS = 4         # distinct buying wallets in the window
MIN_PRICE_UP = 0.07    # price now vs window start, minus 1
MAX_PRICE_UP = 2.0     # skip curves that already ran too far in one window
ACCEL = 1.0            # newer-half net inflow must be >= this x older half
NEAR_HIGH = 0.96       # price now at least this share of the window high
MAX_BUYER_SHARE = 0.6  # largest single buyer at most this share of buy SOL
MIN_RQ_SOL = 1.0       # curve real SOL bounds at entry
MAX_RQ_SOL = 90.0
MIN_AGE = 40           # slots since CreateEvent before an entry is allowed
MAX_AGE = 1500         # slots since CreateEvent after which no new entry
STAKE_SOL = 0.6        # most SOL into one position in total
INITIAL_SOL = 0.06     # first buy of a position
ADD_SOL = 0.12         # each add-on buy
ADD_STEP = 0.08        # add only once price is this much above last buy
ADD_IF_UP = 0.05       # add only while position value >= cost * (1 + this)
MIN_BUY_SOL = 0.02     # smallest buy worth sending
BUY_SLIP_BPS = 1500    # slippage on buys; sells go out wide open
STOP_LOSS = 0.18       # exit whole when value < cost * (1 - this)
TRAIL = 0.25           # trailing stop from the peak value
TRAIL_ARM = 0.10       # trailing stop arms once value >= cost * (1 + this)
TAKE_PROFIT = 0.35     # clip half the tokens once value >= cost * (1 + this)
FADE_WINDOW = 24       # exit when net SOL over this window falls below...
FADE_NET_SOL = -1.5    # ...this
BIG_SELL_SOL = 5.0     # exit on any single recorded sell of at least this
MAX_HOLD = 1800        # exit after this many slots held (unless well up)
HOLD_IF_UP = 0.30      # the time limit does not apply while up this much
COOLDOWN = 200         # slots to wait after an exit before re-buying a curve
MAX_ENTRIES = 2        # most entries per curve over the run
MAX_MAIN = 5           # most momentum positions open at once
MAX_EXPOSURE_SOL = 5.0  # most SOL at cost across all positions at once
TARGET_COINS = 30      # guardrail pacing targets
TARGET_FILLS = 240
PACE_SECS = 21_600     # 6 hours of block time
PROBE_SOL = 0.02       # probe round-trip size
MAX_PROBES = 1


class Trade:
    """One recorded trade on a curve."""

    __slots__ = ("slot", "buy", "sol", "user", "price")

    def __init__(self, slot, buy, sol, user, price):
        self.slot = slot
        self.buy = buy
        self.sol = sol
        self.user = user
        self.price = price


class Tape:
    """A curve's recorded history, kept short."""

    __slots__ = ("created", "trades", "entries", "last_exit")

    def __init__(self):
        self.created = None   # slot of its CreateEvent, None if unseen
        self.trades = []      # Trade list, oldest first
        self.entries = 0      # entries taken on this curve so far
        self.last_exit = -10 ** 12


class Held:
    """A live momentum position."""

    __slots__ = ("opened", "peak_value", "invested", "exiting", "filled",
                 "last_add_price", "last_value", "clipped")

    def __init__(self, opened, invested, last_add_price):
        self.opened = opened
        self.peak_value = 0.0
        self.invested = invested
        self.exiting = False
        self.filled = False   # some buy of this position filled
        self.last_add_price = last_add_price
        self.last_value = 0.0
        self.clipped = False  # the half take-profit already taken


# --- Module state (one run, reset by process start) ---
_tapes = {}
_held = {}
_probes = {}          # mint -> False while buying, True once selling
_my_fills = 0
_my_coins = set()
_first_time = None
_last_time = None
_KEEP = max(WINDOW, FADE_WINDOW) + 5


def _tape_of(mint):
    t = _tapes.get(mint)
    if t is None:
        t = Tape()
        _tapes[mint] = t
    return t


def _price(vq, vt):
    return vq / vt if vt > 0 else 0.0


def _sell_value(tokens, vq, vt, tx_lamports):
    """SOL value of selling `tokens` now, curve fee and one tx fee deducted."""
    if vt + tokens <= 0:
        return 0.0
    return (tokens * vq / (vt + tokens) / LAMPORTS) * (1.0 - CURVE_FEE) - tx_lamports / LAMPORTS


def _entry_signal(t, now, rq_sol):
    """True when a curve's tape shows a fresh, broad, accelerating surge."""
    if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
        return False
    if t.created is None:
        return False
    age = now - t.created
    if age < MIN_AGE or age > MAX_AGE:
        return False
    start = now - WINDOW
    mid = now - WINDOW // 2
    buy_sol = 0.0
    sell_sol = 0.0
    buys = 0
    net_old = 0.0
    net_new = 0.0
    start_price = -1.0
    high = 0.0
    last = 0.0
    by_user = {}
    for tr in t.trades:
        if tr.slot <= start:
            start_price = tr.price
            continue
        if start_price < 0:
            start_price = tr.price
        signed = tr.sol if tr.buy else -tr.sol
        if tr.slot <= mid:
            net_old += signed
        else:
            net_new += signed
        if tr.buy:
            buy_sol += tr.sol
            buys += 1
            by_user[tr.user] = by_user.get(tr.user, 0.0) + tr.sol
        else:
            sell_sol += tr.sol
        if tr.price > high:
            high = tr.price
        last = tr.price
    if buys < MIN_BUYS or len(by_user) < MIN_BUYERS:
        return False
    if buy_sol - sell_sol < MIN_NET_SOL:
        return False
    if start_price <= 0:
        return False
    up = last / start_price - 1.0
    if up < MIN_PRICE_UP or up > MAX_PRICE_UP:
        return False
    if last < high * NEAR_HIGH:
        return False
    if net_new <= 0 or net_new < ACCEL * net_old:
        return False
    top = 0.0
    for v in by_user.values():
        if v > top:
            top = v
    if buy_sol > 0 and top > MAX_BUYER_SHARE * buy_sol:
        return False
    return True


def _flow(t, now, window):
    """Net recorded SOL (buys minus sells) over the last `window` slots."""
    net = 0.0
    for i in range(len(t.trades) - 1, -1, -1):
        tr = t.trades[i]
        if tr.slot <= now - window:
            break
        net += tr.sol if tr.buy else -tr.sol
    return net


def on_batch(state, batch):
    global _my_fills, _first_time, _last_time
    now = batch["slot"]
    big_sell = set()
    traded = set()

    for f in batch["fills"]:
        if f["status"] == "filled" and not f["client_id"].startswith("_"):
            _my_fills += 1
            _my_coins.add(f["mint"])

    for e in batch["events"]:
        if e.get("block_time") is not None:
            if _first_time is None:
                _first_time = e["block_time"]
            if _last_time is None or e["block_time"] > _last_time:
                _last_time = e["block_time"]
        if e["event"] == "CreateEvent":
            _tape_of(e["mint"]).created = e["slot"]
        elif e["event"] == "TradeEvent":
            t = _tape_of(e["mint"])
            sol = int(e["sol_amount"]) / LAMPORTS
            t.trades.append(Trade(
                e["slot"], e["is_buy"], sol, e["user"],
                _price(float(e["virtual_quote_reserves"]),
                       float(e["virtual_token_reserves"])),
            ))
            traded.add(e["mint"])
            if not e["is_buy"] and sol >= BIG_SELL_SOL:
                big_sell.add(e["mint"])

    for mint in traded:
        t = _tapes[mint]
        cut = 0
        while cut < len(t.trades) and t.trades[cut].slot <= now - _KEEP:
            cut += 1
        if cut:
            del t.trades[:cut]

    marks = {}
    for m in batch["marks"]:
        marks[m["mint"]] = m

    pending_by_mint = {}
    for po in state.pending.values():
        pending_by_mint[po.order["mint"]] = pending_by_mint.get(po.order["mint"], 0) + 1

    orders = []
    cap = state.hello["caps"]["max_orders_per_batch"]
    tx = state.tx_fee_lamports()

    # --- Exits first: stops, trailing stop, fade, big sell, time limit. ---
    for mint, h in list(_held.items()):
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del _held[mint]
                t = _tape_of(mint)
                if h.filled:
                    t.last_exit = now
                else:
                    t.entries -= 1
            continue
        h.filled = True
        if curve is None or curve.complete:
            continue
        mk = marks.get(mint)
        if mk is not None:
            vq = float(mk["virtual_quote_reserves"])
            vt = float(mk["virtual_token_reserves"])
            rq_sol = float(mk["real_quote_reserves"]) / LAMPORTS
        else:
            vq = float(curve.virtual_quote_reserves)
            vt = float(curve.virtual_token_reserves)
            rq_sol = float(curve.real_quote_reserves) / LAMPORTS
        tokens = int(pos.token_amount)
        value = _sell_value(tokens, vq, vt, tx)
        cost = int(pos.cost_lamports) / LAMPORTS
        if value > h.peak_value:
            h.peak_value = value
        h.last_value = value
        t = _tape_of(mint)
        exit_whole = h.exiting
        if not exit_whole and value < cost * (1.0 - STOP_LOSS):
            exit_whole = True
        if (not exit_whole and h.peak_value >= cost * (1.0 + TRAIL_ARM)
                and value < h.peak_value * (1.0 - TRAIL)):
            exit_whole = True
        if not exit_whole and _flow(t, now, FADE_WINDOW) < FADE_NET_SOL:
            exit_whole = True
        if not exit_whole and mint in big_sell:
            exit_whole = True
        if (not exit_whole and now - h.opened > MAX_HOLD
                and value < cost * (1.0 + HOLD_IF_UP)):
            exit_whole = True
        # Half take-profit: clip once, keep the rest running under the stops.
        if (not exit_whole and not h.clipped
                and value >= cost * (1.0 + TAKE_PROFIT)):
            if len(orders) < cap and mint not in pending_by_mint:
                half = tokens // 2
                if half > 0:
                    orders.append({"side": "sell", "mint": mint,
                                   "token_amount": half,
                                   "max_slippage_bps": 10_000})
                    h.clipped = True
                    continue
        if not exit_whole:
            continue
        h.exiting = True
        if mint in pending_by_mint:
            sell_pending = False
            for po in state.pending.values():
                if po.order["mint"] == mint and po.order["side"] == "sell":
                    sell_pending = True
                    break
            if sell_pending:
                continue
        if len(orders) >= cap:
            break
        orders.append({"side": "sell", "mint": mint,
                       "token_amount": pos.token_amount,
                       "max_slippage_bps": 10_000})

    # --- Probe round trips: sell the whole probe as soon as its buy lands. ---
    for mint, selling in list(_probes.items()):
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del _probes[mint]
            continue
        if curve is None or curve.complete or mint in pending_by_mint:
            continue
        if len(orders) >= cap:
            break
        orders.append({"side": "sell", "mint": mint,
                       "token_amount": pos.token_amount,
                       "max_slippage_bps": 10_000})
        if not selling:
            _probes[mint] = True


    # --- Entries and pyramid adds. ---
    free = state.free_cash_lamports()
    slots_left = state.hello["caps"]["max_open_positions"] - state.committed_position_count()
    main_left = MAX_MAIN - len(_held)
    exposure = 0.0
    for mint, h in _held.items():
        pos = state.positions.get(mint)
        exposure += max(h.invested, int(pos.cost_lamports) / LAMPORTS if pos is not None else 0.0)

    for mint in traded:
        if len(orders) >= cap:
            break
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        if mint in pending_by_mint or mint in _probes:
            continue
        t = _tapes[mint]
        h = _held.get(mint)
        price = _price(float(curve.virtual_quote_reserves),
                       float(curve.virtual_token_reserves))
        rq_sol = float(curve.real_quote_reserves) / LAMPORTS
        if h is None:
            if slots_left <= 0 or main_left <= 0:
                continue
            if t.entries >= MAX_ENTRIES or now - t.last_exit < COOLDOWN:
                continue
            if not _entry_signal(t, now, rq_sol):
                continue
            want = min(INITIAL_SOL, STAKE_SOL)
        else:
            # Pyramid into strength only: price stepped up from the last buy,
            # the position is in profit, and net SOL still flows in.
            if h.exiting or not h.filled or h.invested >= STAKE_SOL - MIN_BUY_SOL:
                continue
            pos = state.positions.get(mint)
            if pos is None:
                continue
            if price < h.last_add_price * (1.0 + ADD_STEP):
                continue
            if h.last_value < int(pos.cost_lamports) / LAMPORTS * (1.0 + ADD_IF_UP):
                continue
            if _flow(t, now, WINDOW) < MIN_NET_SOL:
                continue
            if rq_sol > MAX_RQ_SOL:
                continue
            want = min(ADD_SOL, STAKE_SOL - h.invested)
        cap_sol = state.max_buy_lamports(mint) / LAMPORTS
        amount = min(cap_sol, want, MAX_EXPOSURE_SOL - exposure)
        if amount * LAMPORTS > free - tx:
            amount = (free - tx) / LAMPORTS
        if amount < MIN_BUY_SOL:
            continue
        lamports = int(amount * LAMPORTS)
        orders.append({"side": "buy", "mint": mint,
                       "quote_lamports": lamports,
                       "max_slippage_bps": BUY_SLIP_BPS})
        free -= lamports + tx
        exposure += amount
        if h is None:
            _held[mint] = Held(now, amount, price)
            t.entries += 1
            slots_left -= 1
            main_left -= 1
        else:
            h.invested += amount
            h.last_add_price = price

    # --- Guardrail pacing: open a probe when fills or coins lag the pace. ---
    if (len(_probes) < MAX_PROBES and slots_left > 0
            and _first_time is not None and _last_time is not None):
        pace = min(1.0, (_last_time - _first_time) / PACE_SECS)
        need_coins = len(_my_coins) < int(TARGET_COINS * pace + 0.999) if pace > 0 else False
        need_fills = _my_fills < int(TARGET_FILLS * pace + 0.999) if pace > 0 else False
        if need_coins or need_fills:
            min_rq = PROBE_SOL * BPS / state.hello["caps"]["max_order_bps_of_real_reserve"]
            for mint in traded:
                if len(orders) >= cap or len(_probes) >= MAX_PROBES:
                    break
                if (mint in _held or mint in _probes or mint in pending_by_mint
                        or mint in state.positions):
                    continue
                if need_coins and not need_fills and mint in _my_coins:
                    continue
                curve = state.curves.get(mint)
                if curve is None or curve.complete:
                    continue
                if float(curve.real_quote_reserves) / LAMPORTS < min_rq * 1.5:
                    continue
                if free < int(PROBE_SOL * LAMPORTS) + 2 * tx:
                    break
                orders.append({"side": "buy", "mint": mint,
                               "quote_lamports": int(PROBE_SOL * LAMPORTS),
                               "max_slippage_bps": BUY_SLIP_BPS})
                _probes[mint] = False
                free -= int(PROBE_SOL * LAMPORTS) + tx
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
