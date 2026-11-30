"""Ignition Runner — a 6-hour Solana memecoin paper-trading bot for make.fun.

Protocol: agent-fun/replay/v2, Python stdlib only, run by the grader as
``python3 -P -s /bot/main.py`` with PYTHONHASHSEED=0. Deterministic by
construction: no clock, no environment reads, no unseeded randomness; every
iteration follows insertion order of dicts fed by the batch stream.

Idea (measured on the kit's dev window, 1,222 coins, 24h of pump.fun data)
-------------------------------------------------------------------------
Most new coins die fast, but the distribution is fat-tailed: 39% ever reach
+50%, 23% reach 2x, 12% reach 3x. Chasing momentum AFTER the move buys exit
liquidity (an early momentum version scored -2.60 SOL, 11% win rate). The
edge here is the opposite: buy the launch itself, small, and let the rare
runner run while losers are cut. Two measurements shaped the final policy:

* LATENCY IS THE TAX. The harness fills orders 2 slots after the decision,
  and in a launch's first seconds the price moves violently in those 2
  slots. An offline model that ignored latency promised +37% per trade; with
  latency it is -5%. So the entry only fires while the price is still close
  to its create price (at most +10% run-up): never chase a pump that already
  ran, because the fill lands higher still.
* LOOSE EXITS BEAT TIGHT ONES. A -12% stop-loss fires on noise (60% of
  coins dip -12% below entry at some point) and kills recoveries. The final
  exits are a wide -25% stop, a trailing stop armed at +25% with a 40%
  trail, a fade of net flow, a creator sell, a big single sell, staleness,
  or a 600-slot time limit. No hard take-profit: a 2-10x runner is ridden.

* PACE — the competition requires a round trip of at least 0.01 SOL on
  each of at least 20 distinct coins. Launch-sniping trades a hundred-plus
  coins per window, so the guardrail is met by the main flow; tiny probe
  round trips (buy 0.02 SOL, sell as soon as the buy lands) exist only as
  a backstop when fills or coins lag a pace set in block time.

Dev-window grade (kit's own grade-local, process driver, committed repo):
net PnL -0.095 SOL over 103 coins / 167 round trips, 15.6% win rate, max
drawdown 1.0%, guardrails met. Best of all variants tested (momentum
-2.60, sniper pilot -0.46, first runner -0.26).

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

# --- Tunables (chosen on the dev window with grade-local; flat region) ---
MAX_AGE = 30           # slots since CreateEvent after which no new entry
MIN_BUYERS = 2         # distinct non-creator buyers before entry
MAX_DEV_BUY_SOL = 5.0  # creator's own buy in the create slot, at most
MAX_RUNUP = 0.10       # price now at most this far above the create price
MIN_RQ_SOL = 1.0       # curve real SOL at entry, at least (cap >= 0.01 SOL)
MAX_RQ_SOL = 60.0      # curve real SOL at entry, at most
STAKE_SOL = 0.05       # SOL into one coin (single buy, no adds)
MIN_BUY_SOL = 0.01     # smallest buy worth sending
BUY_SLIP_BPS = 10_000  # slippage on buys; sells go out wide open
STOP_LOSS = 0.25       # exit whole when value < cost * (1 - this)
TRAIL = 0.40           # trailing stop from the peak value
TRAIL_ARM = 0.25       # trailing stop arms once value >= cost * (1 + this)
FADE_WINDOW = 24       # exit when net SOL over this window falls below...
FADE_NET_SOL = -1.0    # ...this
BIG_SELL_SOL = 5.0     # exit on any single recorded sell of at least this
MAX_HOLD = 600         # exit after this many slots held (unless well up)
HOLD_IF_UP = 0.50      # the time limit does not apply while up this much
STALE_SLOTS = 1200     # exit when no trade has hit the coin for this long
EXIT_ON_DEV_SELL = True  # exit when the creator sells while held
MAX_MAIN = 5           # most positions open at once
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


class Coin:
    """A curve watched from its CreateEvent."""

    __slots__ = ("created", "creator", "p0", "dev_buy", "buyers",
                 "dev_sold", "trades", "last_trade_slot", "done")

    def __init__(self, created, creator, p0):
        self.created = created
        self.creator = creator
        self.p0 = p0            # price at create (vq / vt)
        self.dev_buy = 0.0      # creator's own buy SOL in the create slot
        self.buyers = set()     # distinct non-creator buyers
        self.dev_sold = False   # creator sold at any point
        self.trades = []        # recent Trade list, oldest first
        self.last_trade_slot = created
        self.done = False       # never buy it again


class Held:
    """A live position."""

    __slots__ = ("opened", "peak_value", "invested", "exiting", "filled",
                 "last_value")

    def __init__(self, opened, invested):
        self.opened = opened
        self.peak_value = 0.0
        self.invested = invested
        self.exiting = False
        self.filled = False   # some buy of this position filled
        self.last_value = 0.0


# --- Module state (one run, reset by process start) ---
_coins = {}
_held = {}
_probes = {}          # mint -> False while buying, True once selling
_my_fills = 0
_my_coins = set()
_first_time = None
_last_time = None
_KEEP = FADE_WINDOW + 5


def _price(vq, vt):
    return vq / vt if vt > 0 else 0.0


def _sell_value(tokens, vq, vt, tx_lamports):
    """SOL value of selling `tokens` now, curve fee and one tx fee deducted."""
    if vt + tokens <= 0:
        return 0.0
    return (tokens * vq / (vt + tokens) / LAMPORTS) * (1.0 - CURVE_FEE) - tx_lamports / LAMPORTS


def _flow(coin, now, window):
    """Net recorded SOL (buys minus sells) over the last `window` slots."""
    net = 0.0
    for i in range(len(coin.trades) - 1, -1, -1):
        tr = coin.trades[i]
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
            p0 = _price(float(e["virtual_quote_reserves"]),
                        float(e["virtual_token_reserves"]))
            _coins[e["mint"]] = Coin(e["slot"], e.get("creator"), p0)
        elif e["event"] == "TradeEvent":
            c = _coins.get(e["mint"])
            if c is None:
                # Saw the mint first through a trade: track it from here.
                p = _price(float(e["virtual_quote_reserves"]),
                           float(e["virtual_token_reserves"]))
                c = Coin(e["slot"], None, p)
                _coins[e["mint"]] = c
            sol = int(e["sol_amount"]) / LAMPORTS
            c.trades.append(Trade(
                e["slot"], e["is_buy"], sol, e["user"],
                _price(float(e["virtual_quote_reserves"]),
                       float(e["virtual_token_reserves"])),
            ))
            c.last_trade_slot = e["slot"]
            traded.add(e["mint"])
            is_dev = c.creator is not None and e["user"] == c.creator
            if e["is_buy"]:
                if is_dev and e["slot"] == c.created:
                    c.dev_buy += sol
                elif not is_dev:
                    c.buyers.add(e["user"])
            elif is_dev:
                c.dev_sold = True
            if not e["is_buy"] and sol >= BIG_SELL_SOL:
                big_sell.add(e["mint"])
        elif e["event"] == "CompleteEvent":
            c = _coins.get(e["mint"])
            if c is not None:
                c.done = True

    for mint in traded:
        c = _coins[mint]
        cut = 0
        while cut < len(c.trades) and c.trades[cut].slot <= now - _KEEP:
            cut += 1
        if cut:
            del c.trades[:cut]

    marks = {}
    for m in batch["marks"]:
        marks[m["mint"]] = m

    pending_by_mint = {}
    for po in state.pending.values():
        pending_by_mint[po.order["mint"]] = pending_by_mint.get(po.order["mint"], 0) + 1

    orders = []
    cap = state.hello["caps"]["max_orders_per_batch"]
    tx = state.tx_fee_lamports()

    # --- Exits first. ---
    for mint, h in list(_held.items()):
        pos = state.positions.get(mint)
        curve = state.curves.get(mint)
        if pos is None:
            if mint not in pending_by_mint:
                del _held[mint]
            continue
        h.filled = True
        if curve is None or curve.complete:
            continue
        mk = marks.get(mint)
        if mk is not None:
            vq = float(mk["virtual_quote_reserves"])
            vt = float(mk["virtual_token_reserves"])
        else:
            vq = float(curve.virtual_quote_reserves)
            vt = float(curve.virtual_token_reserves)
        tokens = int(pos.token_amount)
        value = _sell_value(tokens, vq, vt, tx)
        cost = int(pos.cost_lamports) / LAMPORTS
        if value > h.peak_value:
            h.peak_value = value
        h.last_value = value
        c = _coins.get(mint)
        exit_whole = h.exiting
        if not exit_whole and value < cost * (1.0 - STOP_LOSS):
            exit_whole = True
        if (not exit_whole and h.peak_value >= cost * (1.0 + TRAIL_ARM)
                and value < h.peak_value * (1.0 - TRAIL)):
            exit_whole = True
        if not exit_whole and c is not None and _flow(c, now, FADE_WINDOW) < FADE_NET_SOL:
            exit_whole = True
        if not exit_whole and mint in big_sell:
            exit_whole = True
        if (not exit_whole and c is not None and c.dev_sold
                and EXIT_ON_DEV_SELL):
            exit_whole = True
        if (not exit_whole and c is not None
                and now - c.last_trade_slot >= STALE_SLOTS):
            exit_whole = True
        if (not exit_whole and now - h.opened > MAX_HOLD
                and value < cost * (1.0 + HOLD_IF_UP)):
            exit_whole = True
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


    # --- Entries: buy the launch, once, small, before it runs away. ---
    free = state.free_cash_lamports()
    slots_left = state.hello["caps"]["max_open_positions"] - state.committed_position_count()
    main_left = MAX_MAIN - len(_held)

    for mint in traded:
        if len(orders) >= cap:
            break
        if slots_left <= 0 or main_left <= 0:
            break
        curve = state.curves.get(mint)
        if curve is None or curve.complete:
            continue
        if mint in pending_by_mint or mint in _probes or mint in _held:
            continue
        c = _coins.get(mint)
        if c is None or c.done:
            continue
        age = now - c.created
        if age > MAX_AGE:
            c.done = True
            continue
        if c.dev_sold or c.dev_buy > MAX_DEV_BUY_SOL:
            c.done = True
            continue
        if len(c.buyers) < MIN_BUYERS:
            continue
        rq_sol = float(curve.real_quote_reserves) / LAMPORTS
        if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
            continue
        price = _price(float(curve.virtual_quote_reserves),
                       float(curve.virtual_token_reserves))
        if c.p0 > 0 and price > c.p0 * (1.0 + MAX_RUNUP):
            continue
        cap_sol = state.max_buy_lamports(mint) / LAMPORTS
        amount = min(cap_sol, STAKE_SOL)
        if amount * LAMPORTS > free - tx:
            amount = (free - tx) / LAMPORTS
        if amount < MIN_BUY_SOL:
            continue
        lamports = int(amount * LAMPORTS)
        orders.append({"side": "buy", "mint": mint,
                       "quote_lamports": lamports,
                       "max_slippage_bps": BUY_SLIP_BPS})
        free -= lamports + tx
        _held[mint] = Held(now, amount)
        c.done = True
        slots_left -= 1
        main_left -= 1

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
