"""Sharpest-sprint bot: selective early momentum with mandatory fast exits.

Wire shape (agent-fun/replay/v2, via vendor/makefun_bot.py): the harness sends
one hello line, then a stream of batch messages; for every batch this bot must
answer with exactly one reply holding its orders for that slot.  The shim owns
the framing and keeps ``state`` (account, positions, curves, pending orders)
current, so the strategy below only decides which orders to place.

Strategy in one paragraph: most fresh pump.fun coins die within minutes, and a
round trip pays roughly 125 bps of curve fees on each side plus a fixed tx
fee, so indiscriminate buying bleeds.  This bot therefore waits for evidence
that strangers are actually piling in -- several distinct buyers, clearly
positive net SOL flow over a recent slot window, a price already rising off
its first print but not yet vertical, and real reserves in a sane band -- and
only then risks a small stake (about 0.03-0.055 SOL, capped by the harness
size cap).  Exits are not discretionary: take-profit, a trailing give-back
rule, stop-loss, flow-reversal, stall and hard time-stops all sell the whole
position, which recycles the five position slots so the bot can complete
round trips on many distinct coins.  If the pace of completed entries falls
behind what the 20-coin guardrail needs over a six-hour window, the entry
thresholds relax in steps; they never relax the risk caps.  Everything is
deterministic: sorted iteration, integer money, no clock, no randomness.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (vendor dir must be on sys.path first; grader uses -P)

SOL = makefun_bot.LAMPORTS_PER_SOL

# --- sizing and risk constants (lamports unless noted) -----------------------
MIN_STAKE = 16_000_000            # 0.016 SOL; below this, wait for the cap to grow
MIN_STAKE_RELAXED = 12_500_000    # urgency floor, still above the 0.01 round-trip bar
BASE_STAKE = 28_000_000           # 0.028 SOL before the signal-strength bonus
MAX_STAKE = 55_000_000            # 0.055 SOL hard ceiling per coin
CAP_FRACTION_NUM = 92             # use at most 92% of the size cap: reserves can
CAP_FRACTION_DEN = 100            # shrink during the 2-slot execution latency
CASH_RESERVE = 1 * SOL            # never plan to spend the last SOL of cash
MAX_TOTAL_BUYS = 140              # lifetime order budget for the whole window
MAX_TOTAL_BUY_LAMPORTS = 7 * SOL  # lifetime buy-volume budget
HALT_EQUITY_FRACTION = 0.85       # stop opening below 85% of starting capital
BUY_SLIPPAGE_BPS = 1200
SELL_SLIPPAGE_BPS = (1500, 3000, 6000)  # escalate only if a sell is refused

# --- signal windows, in slots (one slot is roughly 400 ms) -------------------
FLOW_WINDOW = 150        # entry flow is judged over roughly the last minute
REVERSAL_WINDOW = 60     # exit flow-reversal window
PRICE_HISTORY_SLOTS = 500
MIN_AGE_SLOTS = 3        # let a coin print a few trades before judging it
MAX_AGE_SLOTS = 1800     # older than ~12 min: the early-momentum edge is gone
MAX_REAL_RESERVE = 60 * SOL   # near graduation the easy part of the move is over
MAX_PRICE_RATIO = 3.5    # do not chase a coin already up 250% from first print
MAX_PEAK_DRAWDOWN = 0.15  # nor one that has already rolled over from its peak

# --- exit rules ---------------------------------------------------------------
TAKE_PROFIT_RATIO = 1.30
TRAIL_ARM_RATIO = 1.18
TRAIL_GIVEBACK = 0.90    # sell if value falls to 90% of the peak ratio
STOP_LOSS_RATIO = 0.82
STALL_SLOTS = 200        # held this long without progress: leave
STALL_RATIO = 1.04
HARD_TIME_STOP_SLOTS = 600
DEAD_SLOTS = 250         # no trades at all for this long while held: leave

# Entry thresholds per urgency level:
# (min distinct buyers, min buy flow, min net flow, min buy share,
#  min trades in window, min price ratio vs first print)
# Flows are lamports over FLOW_WINDOW slots.
THRESHOLDS = (
    (6, 1_000_000_000, 600_000_000, 0.70, 7, 1.06),
    (5, 700_000_000, 400_000_000, 0.66, 6, 1.04),
    (4, 450_000_000, 250_000_000, 0.62, 5, 1.02),
    (3, 300_000_000, 150_000_000, 0.58, 4, 1.00),
    (2, 180_000_000, 80_000_000, 0.55, 4, 0.98),
)
EXPECTED_WINDOW_SLOTS = 54_000  # six hours at ~400 ms per slot


class Coin:
    """Per-mint memory built from the batch event stream."""

    __slots__ = (
        "mint", "created_slot", "first_slot", "last_trade_slot", "creator",
        "first_price", "peak_price", "trades", "price_points",
    )

    def __init__(self, mint, slot):
        self.mint = mint
        self.created_slot = None
        self.first_slot = slot
        self.last_trade_slot = slot
        self.creator = None
        self.first_price = None    # scaled integer price, see _price()
        self.peak_price = None
        self.trades = []           # (slot, is_buy, sol_lamports, user)
        self.price_points = []     # (slot, scaled price), one per touched batch


# --- module state, reset on hello ---------------------------------------------
coins = {}               # mint -> Coin
held_since = {}          # mint -> [entry slot, peak value/cost ratio]
bought_mints = set()     # mints with a filled buy (distinct-coin guardrail)
attempted_mints = {}     # mint -> buy attempts sent (filled or not)
cooldown_until = {}      # mint -> slot before which not to retry a refused buy
sell_attempts = {}       # mint -> refused sells so far (slippage escalation)
first_slot = None
capital = 10 * SOL
total_buys = 0
total_buy_lamports = 0
batch_count = 0


def on_hello(state):
    """Reset all strategy memory when the hello line arrives."""
    global coins, held_since, bought_mints, attempted_mints, cooldown_until
    global sell_attempts, first_slot, capital, total_buys, total_buy_lamports
    global batch_count
    coins = {}
    held_since = {}
    bought_mints = set()
    attempted_mints = {}
    cooldown_until = {}
    sell_attempts = {}
    first_slot = None
    total_buys = 0
    total_buy_lamports = 0
    batch_count = 0
    try:
        capital = int(state.hello["capital"]["lamports"])
    except Exception:
        capital = 10 * SOL


def _as_int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _price(curve):
    """Scaled spot price (lamports per raw token, x 10^12) from virtual reserves."""
    if curve is None:
        return None
    vt = curve.virtual_token_reserves
    vq = curve.virtual_quote_reserves
    if vt <= 0 or vq <= 0:
        return None
    return (vq * 1_000_000_000_000) // vt


def _coin_for(mint, slot):
    coin = coins.get(mint)
    if coin is None:
        coin = Coin(mint, slot)
        coins[mint] = coin
    return coin


def _ingest_events(state, batch):
    """Fold this batch's events into per-coin memory; return touched mints.

    The shim has already applied reserves to state.curves; here we only keep
    what the shim does not: flow, distinct buyers, creator, price extremes.
    Every event is parsed defensively so one odd record cannot kill a batch.
    """
    touched = set()
    slot = state.slot
    for event in batch.get("events") or []:
        try:
            kind = event.get("event")
            mint = event.get("mint")
            if not isinstance(mint, str) or not mint:
                continue
            event_slot = _as_int(event.get("slot"), slot)
            coin = _coin_for(mint, event_slot)
            if kind == "CreateEvent":
                coin.created_slot = event_slot
                creator = event.get("creator") or event.get("user")
                if isinstance(creator, str):
                    coin.creator = creator
                touched.add(mint)
            elif kind == "TradeEvent":
                if coin.creator is None:
                    # TradeEvent also carries the creator; coins already
                    # trading when the window opens never show a CreateEvent,
                    # and without this the creator-selling veto/exit is blind.
                    creator = event.get("creator")
                    if isinstance(creator, str):
                        coin.creator = creator
                sol_amount = _as_int(event.get("sol_amount"))
                if sol_amount <= 0:
                    sol_amount = _as_int(event.get("quote_amount"))
                user = event.get("user")
                coin.trades.append(
                    (event_slot, bool(event.get("is_buy")), sol_amount,
                     user if isinstance(user, str) else "")
                )
                coin.last_trade_slot = event_slot
                # Keep only a little more than the widest window we read.
                cutoff = event_slot - FLOW_WINDOW - 60
                if len(coin.trades) > 400:
                    coin.trades = [t for t in coin.trades if t[0] >= cutoff]
                touched.add(mint)
        except Exception:
            continue
    # One price point per touched coin per batch, from post-event reserves.
    for mint in sorted(touched):
        try:
            coin = coins[mint]
            price = _price(state.curves.get(mint))
            if price is None:
                continue
            if coin.first_price is None:
                coin.first_price = price
                coin.peak_price = price
            elif price > coin.peak_price:
                coin.peak_price = price
            coin.price_points.append((slot, price))
            cutoff = slot - PRICE_HISTORY_SLOTS
            while coin.price_points and coin.price_points[0][0] < cutoff:
                coin.price_points.pop(0)
            if len(coin.price_points) > 240:
                del coin.price_points[: len(coin.price_points) - 240]
        except Exception:
            continue
    return touched


def _ingest_fills(state, batch):
    """Learn from fills: distinct coins bought, refused-buy cooldowns."""
    for fill in batch.get("fills") or []:
        try:
            mint = fill.get("mint")
            if not isinstance(mint, str):
                continue
            status = fill.get("status")
            if fill.get("side") == "buy":
                if status == "filled":
                    bought_mints.add(mint)
                    cooldown_until.pop(mint, None)
                elif status in ("rejected", "failed"):
                    # A refused order still cost its tx fee; do not spam it.
                    cooldown_until[mint] = state.slot + 60
            elif fill.get("side") == "sell":
                if status == "filled" and mint not in state.positions:
                    # Only forget the entry record once the position is
                    # actually gone; a partial fill must not reset the
                    # time-stop clock or the trailing peak for the remainder.
                    sell_attempts.pop(mint, None)
                    held_since.pop(mint, None)
                elif status in ("rejected", "failed"):
                    sell_attempts[mint] = sell_attempts.get(mint, 0) + 1
        except Exception:
            continue


def _flow(coin, slot, window):
    """(buy lamports, sell lamports, buyer set, biggest buyer, creator sold)."""
    buy = 0
    sell = 0
    buyers = set()
    per_buyer = {}
    creator_sold = False
    start = slot - window
    for trade_slot, is_buy, amount, user in coin.trades:
        if trade_slot < start:
            continue
        if is_buy:
            buy += amount
            if user:
                buyers.add(user)
                per_buyer[user] = per_buyer.get(user, 0) + amount
        else:
            sell += amount
            if coin.creator is not None and user == coin.creator:
                creator_sold = True
    biggest = max(per_buyer.values()) if per_buyer else 0
    return buy, sell, buyers, biggest, creator_sold


def _urgency_level(slot):
    """How far to relax entry thresholds to stay on pace for 20+ coins.

    The window is six hours; if distinct bought coins lag the fraction of
    the window already gone, step down the threshold table.  Once the
    guardrail count is safely reached, stay strict and protect PnL.
    """
    if first_slot is None or len(bought_mints) >= 24:
        return 0
    progress = (slot - first_slot) / EXPECTED_WINDOW_SLOTS
    bought = len(bought_mints)
    if progress > 0.75 and bought < 20:
        return 4
    if progress > 0.55 and bought < 15:
        return 3
    if progress > 0.35 and bought < 9:
        return 2
    if progress > 0.15 and bought < 4:
        return 1
    return 0


def _equity_estimate(state):
    """Cash plus mark-to-curve value of open positions (before sell fees)."""
    equity = state.cash
    for mint in sorted(state.positions):
        holding = state.positions[mint]
        curve = state.curves.get(mint)
        if curve is not None and curve.virtual_token_reserves > 0:
            equity += (
                holding.token_amount * curve.virtual_quote_reserves
                // curve.virtual_token_reserves
            )
        else:
            equity += holding.cost_lamports
    return equity


def _exit_orders(state, pending_sells):
    """Mandatory exits, evaluated for every held position on every batch."""
    orders = []
    slot = state.slot
    for mint in sorted(state.positions):
        try:
            holding = state.positions[mint]
            if holding.token_amount <= 0 or mint in pending_sells:
                continue
            curve = state.curves.get(mint)
            if curve is not None and curve.complete:
                continue  # the harness closes completed curves itself
            record = held_since.get(mint)
            if record is None:
                record = [slot, 1.0]
                held_since[mint] = record
            held_slots = slot - record[0]

            ratio = None
            if curve is not None and curve.virtual_token_reserves > 0 \
                    and holding.cost_lamports > 0:
                value = (
                    holding.token_amount * curve.virtual_quote_reserves
                    // curve.virtual_token_reserves
                )
                ratio = value / holding.cost_lamports
                if ratio > record[1]:
                    record[1] = ratio

            coin = coins.get(mint)
            reason = None
            if ratio is not None and ratio >= TAKE_PROFIT_RATIO:
                reason = "take_profit"
            elif ratio is not None and record[1] >= TRAIL_ARM_RATIO \
                    and ratio <= record[1] * TRAIL_GIVEBACK:
                # No floor on ratio: a one-batch gap from the peak straight
                # through 1.03 (a single large sell) must still exit here,
                # not wait for the stall rule or the stop-loss far below.
                reason = "trailing"
            elif ratio is not None and ratio <= STOP_LOSS_RATIO:
                reason = "stop_loss"
            elif held_slots >= HARD_TIME_STOP_SLOTS:
                reason = "time_stop"
            elif ratio is not None and held_slots >= STALL_SLOTS \
                    and ratio < STALL_RATIO:
                reason = "stall"
            elif coin is not None and held_slots >= 100 \
                    and slot - coin.last_trade_slot >= DEAD_SLOTS:
                reason = "dead"
            elif coin is not None and held_slots >= 20:
                buy, sell, _buyers, _big, creator_sold = _flow(
                    coin, slot, REVERSAL_WINDOW)
                if creator_sold and sell >= 100_000_000:
                    reason = "creator_selling"
                elif sell >= 300_000_000 and sell > buy * 3 // 2:
                    reason = "flow_reversal"

            if reason is not None:
                attempt = min(sell_attempts.get(mint, 0), len(SELL_SLIPPAGE_BPS) - 1)
                orders.append({
                    "side": "sell",
                    "mint": mint,
                    "token_amount": holding.token_amount,
                    "max_slippage_bps": SELL_SLIPPAGE_BPS[attempt],
                })
        except Exception:
            continue
    # Forget entry records for positions that are simply gone.
    for mint in sorted(held_since):
        if mint not in state.positions:
            del held_since[mint]
    return orders


def _candidate_score(state, mint, slot, level):
    """Signal score for one touched coin, or None if it fails any gate."""
    coin = coins.get(mint)
    curve = state.curves.get(mint)
    if coin is None or curve is None or curve.complete:
        return None
    born = coin.created_slot if coin.created_slot is not None else coin.first_slot
    age = slot - born
    if age < MIN_AGE_SLOTS or age > MAX_AGE_SLOTS:
        return None
    if curve.real_quote_reserves > MAX_REAL_RESERVE:
        return None
    price = _price(curve)
    if price is None or coin.first_price is None or coin.peak_price is None:
        return None
    price_ratio = price / coin.first_price
    if price_ratio > MAX_PRICE_RATIO:
        return None
    if price < coin.peak_price * (1.0 - MAX_PEAK_DRAWDOWN):
        return None  # already rolling over from its high

    buy, sell, buyers, biggest, creator_sold = _flow(coin, slot, FLOW_WINDOW)
    if creator_sold:
        return None  # the dev is exiting; do not provide the exit liquidity
    min_buyers, min_buy, min_net, min_share, min_trades, min_ratio = \
        THRESHOLDS[level]
    window_trades = sum(1 for t in coin.trades if t[0] >= slot - FLOW_WINDOW)
    net = buy - sell
    share = buy / (buy + sell) if buy + sell > 0 else 0.0
    if len(buyers) < min_buyers or buy < min_buy or net < min_net:
        return None
    if share < min_share or window_trades < min_trades:
        return None
    if price_ratio < min_ratio:
        return None
    if buy > 0 and biggest > buy * 0.55:
        return None  # one wallet is the whole bid: wash or whale, skip

    # Short-horizon direction: price must not be falling versus ~50 slots ago.
    reference = None
    for point_slot, point_price in coin.price_points:
        if point_slot <= slot - 25:
            reference = point_price
        else:
            break
    if reference is not None and price < reference * 0.99:
        return None

    # Score blends breadth, net flow, buy share and momentum; only the
    # ordering and the stake bonus use it, never a hard PnL claim.
    score = (
        min(len(buyers), 20) * 1.5
        + min(net / SOL, 4.0) * 4.0
        + (share - 0.5) * 20.0
        + min(price_ratio - 1.0, 1.0) * 6.0
        + min(window_trades, 40) * 0.15
    )
    return score


def _entry_orders(state, touched, slots_free, order_budget):
    """Pick the best fresh candidates this batch, within every risk cap."""
    global total_buys, total_buy_lamports
    if slots_free <= 0 or order_budget <= 0:
        return []
    if total_buys >= MAX_TOTAL_BUYS or total_buy_lamports >= MAX_TOTAL_BUY_LAMPORTS:
        return []
    if len(bought_mints) >= 20 \
            and _equity_estimate(state) < capital * HALT_EQUITY_FRACTION:
        # Capital preservation only once the 20-coin guardrail is met:
        # halting before that guarantees ranking below every entry that
        # meets it, while one more stake risks at most MAX_STAKE (0.055
        # SOL) against a 50% drawdown guardrail that is nowhere near.
        return []

    slot = state.slot
    level = _urgency_level(slot)
    min_stake = MIN_STAKE if level == 0 else MIN_STAKE_RELAXED
    pending_mints = {p.order["mint"] for p in state.pending.values()}

    scored = []
    for mint in sorted(touched):
        try:
            if mint in state.positions or mint in pending_mints:
                continue
            if mint in bought_mints:
                continue  # one round trip per coin; breadth over churn
            if attempted_mints.get(mint, 0) >= 2:
                continue
            if slot < cooldown_until.get(mint, 0):
                continue
            score = _candidate_score(state, mint, slot, level)
            if score is not None:
                scored.append((score, mint))
        except Exception:
            continue
    scored.sort(key=lambda item: (-item[0], item[1]))

    tx_fee = state.tx_fee_lamports()
    free = state.free_cash_lamports()
    max_new = 2 if level < 3 else 3  # avoid correlated same-slot entries
    orders = []
    for score, mint in scored:
        if len(orders) >= min(max_new, slots_free, order_budget):
            break
        cap = state.max_buy_lamports(mint) * CAP_FRACTION_NUM // CAP_FRACTION_DEN
        bonus = int(min(score, 45.0) / 45.0 * (MAX_STAKE - BASE_STAKE))
        amount = min(BASE_STAKE + bonus, cap)
        if amount < min_stake:
            continue  # reserves too small yet; re-judge on a later batch
        if amount > MAX_STAKE:
            amount = MAX_STAKE
        if free - amount - tx_fee < CASH_RESERVE:
            continue
        orders.append({
            "side": "buy",
            "mint": mint,
            "quote_lamports": amount,
            "max_slippage_bps": BUY_SLIPPAGE_BPS,
        })
        free -= amount + tx_fee
        attempted_mints[mint] = attempted_mints.get(mint, 0) + 1
        total_buys += 1
        total_buy_lamports += amount
    return orders


def _prune(slot):
    """Drop stale coin memory so a six-hour stream stays small and fast."""
    stale = [
        mint for mint in sorted(coins)
        if slot - coins[mint].last_trade_slot > 3000
        and mint not in bought_mints
    ]
    for mint in stale:
        del coins[mint]
        cooldown_until.pop(mint, None)


def on_batch(state, batch):
    """Decide this slot's orders: exits first, then a few strict entries."""
    global first_slot, batch_count
    try:
        if first_slot is None:
            first_slot = state.slot
        batch_count += 1
        _ingest_fills(state, batch)
        touched = _ingest_events(state, batch)
        if batch_count % 500 == 0:
            _prune(state.slot)

        caps = state.hello.get("caps") or {}
        max_orders = _as_int(caps.get("max_orders_per_batch"), 16)
        max_positions = _as_int(caps.get("max_open_positions"), 5)

        pending_sells = {
            p.order["mint"] for p in state.pending.values()
            if p.order.get("side") == "sell"
        }
        orders = _exit_orders(state, pending_sells)[:max_orders]

        # A position being sold still occupies its slot until the fill lands,
        # so committed count (held + pending buys) is the honest constraint.
        slots_free = max_positions - state.committed_position_count()
        orders.extend(_entry_orders(
            state, touched, slots_free, max_orders - len(orders)))
        return orders[:max_orders]
    except Exception as exc:  # never crash a batch; empty orders beat a dead bot
        sys.stderr.write("on_batch error: %r\n" % (exc,))
        return []


if __name__ == "__main__":
    makefun_bot.run(on_batch, on_hello=on_hello)
