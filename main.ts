// Pump.fun 6H Paper Bot Sprint — early-momentum scalper with fast mean-reversion exits.
//
// Strategy (deterministic, paper money only, no network, no wall clock, no
// unseeded randomness — every decision comes from the replay data the harness
// hands us in each batch):
//   * ENTRY: a coin is scored in its first few batches after creation from its
//     price gain over its creation price, its early buy volume, and how much
//     of its volume is buys. Buy only while the price is still near the
//     session start (not parabolic), the score clears its bar, and liquidity
//     is enough. Small equal stakes, a few positions at most, cash reserve kept.
//   * EXIT: take-profit in full at +20% (the rest of a tiered exit usually
//     gives its gains back in the dump that follows the first spike),
//     a tight stop-loss at -7%, a reversal exit when a +10% run-up fades
//     back to +2%, and a time-stop for positions that sit flat too long so
//     capital keeps rotating.
//   * RISK: never re-buy a coin that just stopped out (cooldown in slots),
//     never chase a coin that jumped hard inside a single batch, never
//     all-in: one fixed stake per coin and a cash reserve at all times.
//
// Wire: the harness speaks agent-fun/replay/v2 — one `hello` line, then one
// `batch` per slot carrying events, marks, fills and the account, and finally
// `done`. We answer each batch with one `orders` reply. The SDK shim in
// vendor/makefun-bot.ts owns that wire; we only decide orders in onBatch.

import {
  LAMPORTS_PER_SOL,
  runBot,
  type Batch,
  type BotState,
  type BuyInput,
  type Done,
  type OrderInput,
  type SellInput,
} from './vendor/makefun-bot.ts';

// ---------------------------------------------------------------- constants

/** SOL spent on each new position (fees included) — capped by the harness's
 *  per-order size cap (1% of the mint's real SOL reserve), so early buys are
 *  usually far smaller than this ceiling. */
const STAKE_LAMPORTS = 500_000_000n; // 0.5 SOL
/** Smallest buy worth taking: the guardrail counts round trips of >= 0.01 SOL. */
const MIN_STAKE_LAMPORTS = 10_000_000n; // 0.01 SOL
/** Never open more positions than this (also capped by hello.caps). */
const MAX_POSITIONS = 5;
/** Cash kept untouched at all times; never deploy the last SOL. */
const RESERVE_LAMPORTS = 1_000_000_000n; // 1 SOL
/** Only consider a coin this many slots after its CreateEvent. */
const ENTRY_WINDOW_SLOTS = 20;
/** Entry gates: early buy volume, trade count, buy share of volume.
 *  The bar is deliberately low — the earliest trade is the cheapest entry;
 *  the score and the gain ceiling do the selecting, and the stop-loss caps
 *  the coins that never follow through. */
const MIN_BUY_VOLUME_LAMPORTS = 50_000_000n; // 0.05 SOL of buys
const MIN_TRADES = 1;
const MIN_BUY_RATIO_BPS = 6_000; // buys >= 60% of volume
/** Entry gates: price vs creation price — near the start, not parabolic.
 *  The fill lands two slots after the decision, so the decision price must
 *  still be early in the move: buying after +8% means filling near the top
 *  of the first spike and then riding the dump down. */
const MIN_ENTRY_GAIN_BPS = 100; // +1%
const MAX_ENTRY_GAIN_BPS = 1_500; // +15%: judged at the triggering trade
/** Never chase a coin that jumped more than this inside one batch. */
const MAX_SINGLE_BATCH_JUMP_BPS = 2_000; // +20%
/** Entry score bar: gain (bps) + volume points + dominance points. */
const MIN_SCORE = 800;
/** Slippage guard on fills (bps). Buys stay tight so a spike during the
 *  2-slot latency rejects the fill instead of buying the top; sells are
 *  wider so exits actually execute instead of being left to bleed. */
const BUY_SLIPPAGE_BPS = 1_500;
const SELL_SLIPPAGE_BPS = 3_000;
/** Take-profit tier 1: sell the whole position (bank the win at once — the
 *  remainder of a tiered exit usually gives its gains back in the dump that
 *  follows the first spike, and every exit pays the 2-slot fill latency). */
const TP1_BPS = 2_000; // +20%
const TP1_FRACTION_NUM = 1n; // sell all of the tokens at tier 1
const TP1_FRACTION_DEN = 1n;
/** Take-profit tier 2: sell everything. */
const TP2_BPS = 3_000; // +30%
/** Trailing stop: once the peak is at least this, exit on a drop of this size.
 *  The trigger sits at the tier-1 take-profit so the remainder is protected
 *  as soon as the first part is banked; the drop is tight because these
 *  coins give back gains fast. */
const TRAIL_TRIGGER_BPS = 1_500; // peak +15%
const TRAIL_DROP_BPS = 400; // fall 4 points off the peak
/** Reversal exit: a run-up to at least this, faded back to at most this. */
const REVERSAL_PEAK_BPS = 1_000; // +10%
const REVERSAL_EXIT_BPS = 200; // +2%
/** Tight stop-loss from the entry price. */
const STOP_LOSS_BPS = -700; // -7%
/** Time-stop: flat positions exit after this many slots; hard exit after this. */
const TIME_STOP_SLOTS = 1_200; // ~8 minutes of slots
const MAX_HOLD_SLOTS = 2_400; // ~16 minutes of slots
/** Slots a coin stays unbuyable after it stops us out. */
const COOLDOWN_SLOTS = 3_000;

/** Basis points per unit. */
const BPS = 10_000n;

// ---------------------------------------------------------------- per-coin memory

interface CoinTrack {
  /** Slot of the coin's CreateEvent. */
  createdSlot: number;
  /** Creation price as a rational (virtual quote / virtual token reserves). */
  createNum: bigint;
  createDen: bigint;
  /** Last batch's price, same rational form, for the single-batch jump gate. */
  prevNum: bigint;
  prevDen: bigint;
  /** Price at the end of the previous batch (create price for a new coin). */
  prevBatchNum: bigint;
  prevBatchDen: bigint;
  /** SOL bought / sold on this curve since creation (lamports). */
  buyVol: bigint;
  sellVol: bigint;
  /** TradeEvents seen on this curve. */
  trades: number;
  /** First trade at which the entry gates passed (score fixed at that
   *  moment): the gates are judged on the trade that triggers them, not on
   *  the end-of-batch price, because a slot's later trades usually run the
   *  price up and buying that top is what the first spike punishes. */
  firstPass: { slot: number; score: number } | null;
}

interface HeldInfo {
  /** Slot the buy fill landed (start of the holding clock). */
  enteredSlot: number;
  /** Best return (bps) seen since entry, for the trailing stop. */
  peakBps: number;
  /** Whether the tier-1 take-profit (sell half) already fired. */
  tp1Done: boolean;
}

const tracks = new Map<string, CoinTrack>();
const held = new Map<string, HeldInfo>();
/** Slot until which a mint may not be bought again (after a stop-loss). */
const cooldownUntil = new Map<string, number>();

// ---------------------------------------------------------------- price helpers (exact bigint math)

/** Return of `num/den` against `baseNum/baseDen`, in basis points (may be negative). */
function returnBps(num: bigint, den: bigint, baseNum: bigint, baseDen: bigint): number {
  if (den <= 0n || baseDen <= 0n || baseNum <= 0n) return 0;
  // (num/den - baseNum/baseDen) / (baseNum/baseDen) * 10000
  const diff = num * baseDen - baseNum * den;
  const scaled = (diff * BPS) / (baseNum * den);
  return Number(scaled);
}

/** Current price of a curve as (virtual quote, virtual token) reserves. */
function curvePrice(state: BotState, mint: string): { num: bigint; den: bigint } | null {
  const curve = state.curves.get(mint);
  if (curve === undefined || curve.complete) return null;
  if (curve.virtual_quote_reserves <= 0n || curve.virtual_token_reserves <= 0n) return null;
  return { num: curve.virtual_quote_reserves, den: curve.virtual_token_reserves };
}

// ---------------------------------------------------------------- entry scoring

/**
 * Score a fresh coin: its price gain since creation (bps) plus points for
 * early buy volume plus points for buy dominance. Returns null when a hard
 * gate fails (too old, too parabolic, too thin, too sell-heavy, cooling down).
 */
function scoreCoin(track: CoinTrack, nowSlot: number): number | null {
  const age = nowSlot - track.createdSlot;
  if (age < 0 || age > ENTRY_WINDOW_SLOTS) return null;
  if (track.trades < MIN_TRADES) return null;
  if (track.buyVol < MIN_BUY_VOLUME_LAMPORTS) return null;
  const totalVol = track.buyVol + track.sellVol;
  if (totalVol <= 0n) return null;
  const buyRatioBps = Number((track.buyVol * BPS) / totalVol);
  if (buyRatioBps < MIN_BUY_RATIO_BPS) return null;
  const gainBps = returnBps(track.prevNum, track.prevDen, track.createNum, track.createDen);
  if (gainBps < MIN_ENTRY_GAIN_BPS || gainBps > MAX_ENTRY_GAIN_BPS) return null;
  // Never chase a coin that jumped hard inside the latest batch: compare
  // this batch's price against the price at the end of the previous batch.
  const jumpBps = returnBps(track.prevNum, track.prevDen, track.prevBatchNum, track.prevBatchDen);
  if (jumpBps > MAX_SINGLE_BATCH_JUMP_BPS) return null;
  const volPoints = Number(track.buyVol / 1_000_000n); // 0.05 SOL -> 50
  const cappedVol = volPoints > 1_000 ? 1_000 : volPoints;
  const dominancePoints = Math.floor((buyRatioBps - 5_000) / 10);
  return gainBps + cappedVol + dominancePoints;
}

// ---------------------------------------------------------------- the bot

await runBot({
  onHello(state: BotState): void {
    console.error(
      `hello: capital=${state.hello.capital.lamports} max_open_positions=${state.hello.caps.max_open_positions} ` +
        `max_orders_per_batch=${state.hello.caps.max_orders_per_batch} latency_slots=${state.hello.latency_slots}`,
    );
  },

  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const slot = batch.slot;
    const orders: OrderInput[] = [];
    const txFee = state.txFeeLamports();

    // --- fold this batch's events into per-coin tracks ---------------------
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const den = BigInt(e.virtual_token_reserves);
        const num = BigInt(e.virtual_sol_reserves);
        tracks.set(e.mint, {
          createdSlot: e.slot,
          createNum: num,
          createDen: den,
          prevNum: num,
          prevDen: den,
          prevBatchNum: num,
          prevBatchDen: den,
          buyVol: 0n,
          sellVol: 0n,
          trades: 0,
          firstPass: null,
        });
      } else if (e.event === 'TradeEvent') {
        const track = tracks.get(e.mint);
        if (track === undefined) continue;
        const vol = BigInt(e.sol_amount);
        if (e.is_buy) track.buyVol += vol;
        else track.sellVol += vol;
        track.trades += 1;
        track.prevNum = BigInt(e.virtual_sol_reserves);
        track.prevDen = BigInt(e.virtual_token_reserves);
        // Judge the entry gates on this trade, the moment they first pass.
        if (track.firstPass === null) {
          const score = scoreCoin(track, e.slot);
          if (score !== null && score >= MIN_SCORE) {
            track.firstPass = { slot: e.slot, score };
          }
        }
      } else {
        // CompleteEvent: the curve is done; drop the track, keep the cooldown.
        tracks.delete(e.mint);
      }
    }

    // --- fold fills: record entries, forget positions that closed -----------
    for (const f of batch.fills) {
      if (f.status !== 'filled') continue;
      if (f.side === 'buy') {
        held.set(f.mint, { enteredSlot: f.slot, peakBps: 0, tp1Done: false });
      }
    }
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint)) held.delete(mint);
    }

    // --- exits for every open position --------------------------------------
    const pendingSell = new Set<string>();
    const pendingBuy = new Set<string>();
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell') pendingSell.add(p.order.mint);
      else pendingBuy.add(p.order.mint);
    }

    for (const [mint, pos] of state.positions) {
      if (pendingSell.has(mint)) continue;
      const price = curvePrice(state, mint);
      if (price === null) continue;
      const info = held.get(mint) ?? { enteredSlot: slot, peakBps: 0, tp1Done: false };
      held.set(mint, info);
      const entryNum = pos.cost_lamports;
      const entryDen = pos.token_amount;
      // Return vs the average entry cost (cost per token, fees included).
      const ret = returnBps(price.num, price.den, entryNum, entryDen);
      if (ret > info.peakBps) info.peakBps = ret;
      const age = slot - info.enteredSlot;

      let sellTokens: bigint | null = null;
      let reason = '';
      if (ret >= TP2_BPS) {
        sellTokens = pos.token_amount;
        reason = 'tp2';
      } else if (!info.tp1Done && ret >= TP1_BPS) {
        sellTokens = (pos.token_amount * TP1_FRACTION_NUM) / TP1_FRACTION_DEN;
        reason = 'tp1';
      } else if (ret <= STOP_LOSS_BPS) {
        sellTokens = pos.token_amount;
        reason = 'stop-loss';
      } else if (info.peakBps >= TRAIL_TRIGGER_BPS && ret <= info.peakBps - TRAIL_DROP_BPS) {
        sellTokens = pos.token_amount;
        reason = 'trailing-stop';
      } else if (info.peakBps >= REVERSAL_PEAK_BPS && ret <= REVERSAL_EXIT_BPS) {
        sellTokens = pos.token_amount;
        reason = 'reversal';
      } else if (age > MAX_HOLD_SLOTS) {
        sellTokens = pos.token_amount;
        reason = 'max-hold';
      } else if (age > TIME_STOP_SLOTS && ret < 500) {
        sellTokens = pos.token_amount;
        reason = 'time-stop';
      }
      if (sellTokens === null || sellTokens <= 0n) continue;
      if (sellTokens > pos.token_amount) sellTokens = pos.token_amount;
      const sell: SellInput = {
        side: 'sell',
        mint,
        token_amount: sellTokens,
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      };
      orders.push(sell);
      pendingSell.add(mint);
      if (reason === 'tp1') info.tp1Done = true;
      if (reason === 'stop-loss') cooldownUntil.set(mint, slot + COOLDOWN_SLOTS);
      console.error(`sell ${reason} ${mint.slice(0, 8)} ret_bps=${ret} age_slots=${age}`);
    }

    // --- entries: score fresh coins, best first -----------------------------
    const maxPositions = Math.min(MAX_POSITIONS, state.hello.caps.max_open_positions);
    let freeSlots = maxPositions - state.committedPositionCount();
    let freeCash = state.freeCashLamports();
    // Reserve cash for the sells we just queued (their tx fees).
    freeCash -= BigInt(orders.length) * txFee;

    const candidates: { mint: string; score: number; amount: bigint }[] = [];
    for (const [mint, track] of tracks) {
      if (state.positions.has(mint) || pendingBuy.has(mint)) continue;
      const until = cooldownUntil.get(mint);
      if (until !== undefined && slot < until) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      // Only coins whose gates passed on a trade (judged at that trade's
      // price), and still inside the entry window since creation.
      const fp = track.firstPass;
      if (fp === null) continue;
      if (slot - track.createdSlot > ENTRY_WINDOW_SLOTS) continue;
      // Liquidity: this batch's buys on the mint may spend at most the cap
      // (1% of its real SOL reserve). The buy below sizes to that cap.
      const cap = state.maxBuyLamports(mint);
      const amount = cap < STAKE_LAMPORTS ? cap : STAKE_LAMPORTS;
      if (amount < MIN_STAKE_LAMPORTS) continue;
      candidates.push({ mint, score: fp.score, amount });
    }
    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));

    for (const { mint, amount } of candidates) {
      if (freeSlots <= 0) break;
      if (orders.length >= state.hello.caps.max_orders_per_batch) break;
      if (freeCash < amount + txFee + RESERVE_LAMPORTS) break;
      const buy: BuyInput = {
        side: 'buy',
        mint,
        quote_lamports: amount,
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      };
      orders.push(buy);
      pendingBuy.add(mint);
      freeCash -= amount + txFee;
      freeSlots -= 1;
    }

    // Snapshot this batch's prices as the previous-batch baseline for the
    // next batch's single-batch jump gate.
    for (const track of tracks.values()) {
      track.prevBatchNum = track.prevNum;
      track.prevBatchDen = track.prevDen;
    }

    return orders;
  },

  onDone(state: BotState, done: Done): void {
    console.error(
      `done: reason=${done.reason} cash=${state.cash} positions=${state.positions.size} batches=${state.seq + 1}`,
    );
  },
});
