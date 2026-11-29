/**
 * One key's subscription as a state machine, with no socket and no timer: it takes the
 * relay's messages and the snapshot's result, and answers what to send or fetch. A box
 * subscription goes snapshot → catching up → live, and back to a snapshot whenever its view
 * can't be trusted: the relay asks (`resync_required`), a block does not chain, or a message
 * names boxes the view does not hold as it says. It survives the socket: after a reconnect it
 * subscribes from the key's last change, and a failure that is for now waits and starts
 * again.
 *
 * The relay sends a key only the blocks that change it, each naming the key's change before
 * it (`prev`), and its overlays and balances name the key's last change. So the view follows
 * the key's chain of changes, and a skipped one shows as a message that names a change the
 * view does not have.
 */

import { ensureUTxOBigInt, type Box } from "@fleet-sdk/common";
import { RelayError } from "./error.ts";
import { keyName, type ClientMessage, type ServerMessage } from "./protocol.ts";
import type {
  Assets as WireAssets,
  BlockRef,
  ConfirmedBox as WireConfirmedBox,
  Key,
} from "./wire.ts";

/** A box in a block, amounts as `bigint`. */
export type ConfirmedBox = Box<bigint> & { inclusionHeight: number };

/** ERG and tokens. Signed when it is a change. */
export interface Assets {
  nanoErgs: bigint;
  tokens: ReadonlyMap<string, bigint>;
}

/** A pending tx as it affects the key: its outputs to the key, and the key's boxes it spends. */
export interface PendingTx {
  txId: string;
  created: readonly Box<bigint>[];
  spent: readonly string[];
}

/** An address's balance at `asOf`: confirmed, and the signed change the mempool makes to it. */
export interface Balance {
  asOf: BlockRef;
  confirmed: Assets;
  pending: Assets;
}

/**
 * A key's boxes, and the mempool's effect on them. The boxes are the key's at every block from
 * `lastChange`, the block of its last change (or of its load, before any), to the relay's tip
 * (`Relay.tip`), which is the height to show.
 */
export interface BoxView {
  lastChange: BlockRef;
  /** In `(inclusionHeight, boxId)` order. */
  confirmed: readonly ConfirmedBox[];
  /** The txs the overlay holds, parents before children. */
  pending: readonly PendingTx[];
  /**
   * What a tx can spend now: the confirmed boxes and pending outputs no pending tx spends,
   * confirmed first. For an address its total is the balance's `confirmed + pending`; for any
   * key, `utxoSum` from `@fleet-sdk/common` totals it.
   */
  spendable: readonly Box<bigint>[];
}

/**
 * - `snapshot`: reading the key's boxes; `catching_up`: subscribed, replaying to the tip;
 *   `live`: following the chain.
 * - `waiting`: the relay refused the key for now, or the snapshot failed for now (a network
 *   error, a 5xx); `error` says why, and its `retryAfter` when it starts again.
 * - `rejected`: the relay refused the key, or the snapshot failed, for good; `error` says why.
 *   A later subscribe to the key tries again.
 * - `disconnected`: the socket closed; the subscription resumes once it opens again, unless
 *   the hold or the relay was closed.
 */
export type Phase = "snapshot" | "catching_up" | "live" | "waiting" | "rejected" | "disconnected";

export interface SubscriptionError {
  code: string;
  message: string;
  /** The HTTP status, when a snapshot read failed with one. */
  status?: number;
  /** Seconds until the key starts again, when the failure is for now. */
  retryAfter?: number;
}

/**
 * A subscription's state, replaced whole on every change. `boxes` and `balance` keep their
 * last live values while the subscription recovers; `phase` says whether they are current.
 */
export interface SubscriptionState {
  key: Key;
  phase: Phase;
  /** A box subscription's boxes, once it was live. */
  boxes: BoxView | undefined;
  /** An address's latest balance. */
  balance: Balance | undefined;
  error: SubscriptionError | undefined;
}

/**
 * A box subscription's confirmed state, saved to start a later subscription to the key from
 * (`subscribe(key, { resume })`) rather than from a snapshot: the key, its boxes, and the block
 * of its last change they are at. JSON, amounts as strings, so it can be stored as it is. The
 * mempool's overlay is left out: it is stale by the time the checkpoint is used, and the relay
 * sends the current one when the subscription catches up.
 */
export interface Checkpoint {
  key: Key;
  lastChange: BlockRef;
  /** In `(inclusionHeight, boxId)` order. */
  boxes: WireConfirmedBox[];
}

/**
 * A checkpoint of a live box subscription's state; `undefined` outside `live`, when its boxes
 * may not be the key's, and for a balance-only subscription, which has no boxes.
 */
export function checkpoint(state: SubscriptionState): Checkpoint | undefined {
  if (state.phase !== "live" || !state.boxes) return undefined;
  return {
    key: state.key,
    lastChange: {
      height: state.boxes.lastChange.height,
      headerId: state.boxes.lastChange.headerId,
    },
    boxes: state.boxes.confirmed.map((box) => ({
      ...box,
      value: box.value.toString(),
      assets: box.assets.map((t) => ({ tokenId: t.tokenId, amount: t.amount.toString() })),
    })),
  };
}

/** What the machine asks of its driver. */
export type Action =
  | { kind: "send"; message: ClientMessage }
  /** Read a snapshot and hand it to {@link KeyMachine.snapshotLoaded} with `generation`. */
  | { kind: "snapshot"; generation: number }
  /** Call {@link KeyMachine.retry} with `generation` after `ms`. */
  | { kind: "retry"; generation: number; ms: number };

/** What a machine needs of its driver. */
export interface MachineContext {
  /** A subscribe's id, unique on the socket. */
  nextId(): number;
  /** Told of every new snapshot taken, and why. */
  onResync(resync: Resync): void;
  /** How long to wait before the `attempt`-th retry (from 0) of a failure with no `retryAfter`. */
  backoff(attempt: number): number;
}

/**
 * Codes a refusal or a failed read carries when it is for now: no answer, an answer that is not
 * the relay's (a proxy's page), and over the socket, which has no status, the 5xx codes. A 5xx
 * status with any code is for now too.
 */
const TRANSIENT = new Set([
  "network",
  "bad_response",
  "node_error",
  "internal_error",
  "node_unavailable",
  "not_ready",
]);

/** Statuses below 500 that are for now: a timeout and a rate limit, as a proxy may answer. */
const TRANSIENT_STATUS = new Set([408, 429]);

/** Whether a failure is for now: it has a `retryAfter`, or it is a network error or a 5xx. */
export function transient(error: SubscriptionError): boolean {
  return (
    error.retryAfter !== undefined ||
    (error.status ?? 0) >= 500 ||
    (error.status !== undefined && TRANSIENT_STATUS.has(error.status)) ||
    (error.status === undefined && TRANSIENT.has(error.code))
  );
}

/** A failed REST read as a {@link SubscriptionError}. */
export function failure(e: unknown): SubscriptionError {
  if (e instanceof RelayError) {
    return {
      code: e.code ?? `http_${String(e.status)}`,
      message: e.message,
      status: e.status,
      ...(e.retryAfter === undefined ? {} : { retryAfter: e.retryAfter }),
    };
  }
  // `fetch` fails with a `TypeError` when the request never got an answer.
  return { code: e instanceof TypeError ? "network" : "bad_response", message: String(e) };
}

/**
 * Why the machine took a new snapshot, for diagnostics: the relay asked (`resync_required`, or
 * an expired cursor), or the SDK found a message its view can't take, or a checkpoint it can't
 * resume from, which only a lost or corrupted message, a checkpoint of another key or not
 * saved as it was taken, or a bug, causes.
 */
export interface Resync {
  key: Key;
  by: "relay" | "sdk";
  reason: string;
}

interface Working {
  /** The block of the key's last change, once a message named it. */
  last: BlockRef | undefined;
  /**
   * Until then, where the boxes are known to be: the snapshot's block, or the `from` of a
   * resume. The key's last change is at or below it.
   */
  knownAt: BlockRef;
  boxes: Map<string, ConfirmedBox>;
  pending: PendingTx[];
  /**
   * `boxes` in keyset order, and what is spendable now, as last published; `undefined` once
   * stale. An overlay or a balance that leaves the boxes alone reuses the confirmed half
   * rather than sorting and copying every box again.
   */
  confirmed: ConfirmedBox[] | undefined;
  spendable: Box<bigint>[] | undefined;
}

export class KeyMachine {
  readonly key: Key;
  /** Whether the subscription follows boxes; otherwise only an address's balance. */
  readonly boxes: boolean;
  #state: SubscriptionState;
  readonly #context: MachineContext;
  /** Whether a subscribe can be sent now; otherwise it waits for {@link connected}. */
  #online: boolean;
  /** The id of the subscribe whose answer is awaited; the key's other messages are dropped. */
  #awaiting: number | undefined;
  /** Bumped whenever a snapshot read or a retry in flight stops being the current one. */
  #generation = 0;
  #working: Working | undefined;
  /** Retries since the key was last live. */
  #attempt = 0;
  /** Ended for good: nothing resumes it. */
  #ended = false;
  /** The checkpoint the first start resumes from, until it is used. */
  #resume: Checkpoint | undefined;
  /** Whether `state.boxes` are a checkpoint's, which the relay never confirmed. */
  #unconfirmed = false;

  /**
   * `online` says whether the socket is open or opening. `previous` is the state of the
   * subscription this one replaces, if any: its last boxes and balance stay visible until this
   * one has its own, as while recovering. A box subscription given `resume` starts from it
   * rather than from a snapshot.
   */
  constructor(
    key: Key,
    boxes: boolean,
    context: MachineContext,
    online = true,
    previous?: SubscriptionState,
    resume?: Checkpoint,
  ) {
    this.key = key;
    this.boxes = boxes;
    this.#context = context;
    this.#online = online;
    this.#resume = boxes ? resume : undefined;
    const phase = boxes ? "snapshot" : "catching_up";
    const view = boxes ? previous?.boxes : undefined;
    const balance = previous?.balance;
    this.#state = Object.freeze({ key, phase, boxes: view, balance, error: undefined });
  }

  get state(): SubscriptionState {
    return this.#state;
  }

  /**
   * The first actions: a subscribe from the checkpoint given, a snapshot, or a balance-only
   * subscribe.
   */
  start(): Action[] {
    if (!this.boxes) return this.#subscribe(undefined);
    const resume = this.#resume;
    // Used once: a later start, after a refusal or a resync, reads a snapshot.
    this.#resume = undefined;
    return resume ? this.#resumeFrom(resume) : this.#snapshot();
  }

  /** A retry's wait ended. Stale generations are ignored. */
  retry(generation: number): Action[] {
    if (generation !== this.#generation || this.#state.phase !== "waiting") return [];
    return this.start();
  }

  /** The snapshot read: its block and every box at it. Stale generations are ignored. */
  snapshotLoaded(generation: number, asOf: BlockRef, boxes: readonly WireConfirmedBox[]): Action[] {
    if (generation !== this.#generation || this.#state.phase !== "snapshot") return [];
    this.#working = {
      last: undefined,
      knownAt: asOf,
      boxes: new Map(boxes.map((box) => [box.boxId, ensureUTxOBigInt(box) as ConfirmedBox])),
      pending: [],
      confirmed: undefined,
      spendable: undefined,
    };
    return this.#subscribe(asOf);
  }

  /**
   * The snapshot failed. An expired cursor starts it again; a failure for now waits and starts
   * again; anything else is a refusal.
   */
  snapshotFailed(generation: number, error: SubscriptionError): Action[] {
    if (generation !== this.#generation || this.#state.phase !== "snapshot") return [];
    if (error.code === "cursor_expired") {
      this.#context.onResync({ key: this.key, by: "relay", reason: "cursor_expired" });
      return this.#snapshot();
    }
    return this.#fail(error);
  }

  /** A message for this key. */
  receive(message: ServerMessage): Action[] {
    const phase = this.#state.phase;
    if (phase !== "catching_up" && phase !== "live") return [];
    if (this.#awaiting !== undefined) {
      const answer =
        message.type === "subscribed" ||
        message.type === "rejected" ||
        message.type === "resync_required";
      if (!answer || message.id !== this.#awaiting) return [];
      this.#awaiting = undefined;
    }
    switch (message.type) {
      case "subscribed":
        return [];
      case "rejected": {
        const error: SubscriptionError = { code: message.reason, message: message.reason };
        if (message.retryAfter !== undefined) error.retryAfter = message.retryAfter;
        return this.#fail(error);
      }
      case "resync_required":
        return this.#resync(message.reason, "relay");
      case "block":
        return this.#block(message);
      case "rollback":
        return this.#rollback(message);
      case "mempool":
        return this.#mempool(message);
      case "balance":
        return this.#balance(message);
      case "tip":
        return [];
    }
    // A message type of a newer relay's.
    return [];
  }

  /**
   * The socket closed: nothing more comes for the subscription it carried. The working view
   * stays, to resume from; a snapshot read carries on, and a retry still waits.
   */
  disconnected(): Action[] {
    this.#online = false;
    this.#awaiting = undefined;
    const phase = this.#state.phase;
    if (phase === "catching_up" || phase === "live") this.#set({ phase: "disconnected" });
    return [];
  }

  /**
   * A socket is open or opening again: a subscription the cut ended subscribes from the key's
   * last change, or, balance-only, subscribes again.
   */
  connected(): Action[] {
    this.#online = true;
    if (this.#ended || this.#state.phase !== "disconnected") return [];
    if (!this.boxes) return this.#subscribe(undefined);
    const w = this.#working;
    if (!w) return this.#snapshot();
    // The replay names the last change again. After the key was loaded anew it chains from
    // the new load's changes, which may name one below `from` rather than `from` itself.
    const from = w.last ?? w.knownAt;
    w.knownAt = from;
    w.last = undefined;
    return this.#subscribe(from);
  }

  /** The subscription is over (the relay closed): nothing more is read, sent or retried. */
  end(): Action[] {
    this.#ended = true;
    this.#online = false;
    this.#awaiting = undefined;
    this.#working = undefined;
    this.#generation++;
    this.#set({ phase: "disconnected" });
    return [];
  }

  /** The app is done with the key. */
  stop(): Action[] {
    return [...this.end(), { kind: "send", message: { op: "unsubscribe", key: this.key } }];
  }

  /**
   * Seeds the view with a checkpoint's boxes, shown at once as stale, and subscribes from its
   * last change. One that is not the key's, or not a view (as one changed in storage may not
   * be), is dropped for a snapshot, and its boxes are never shown.
   */
  #resumeFrom(resume: Checkpoint): Action[] {
    let seeded: { last: BlockRef; boxes: Map<string, ConfirmedBox> } | undefined;
    try {
      seeded = seed(this.key, resume);
    } catch {
      seeded = undefined;
    }
    if (!seeded) {
      this.#context.onResync({ key: this.key, by: "sdk", reason: "unusable_checkpoint" });
      return this.#snapshot();
    }
    const confirmed = [...seeded.boxes.values()].sort(keysetOrder);
    this.#working = {
      last: undefined,
      knownAt: seeded.last,
      boxes: seeded.boxes,
      pending: [],
      confirmed,
      spendable: undefined,
    };
    const view: BoxView = { lastChange: seeded.last, confirmed, pending: [], spendable: confirmed };
    this.#set({ boxes: Object.freeze(view) });
    this.#unconfirmed = true;
    // As after a reconnect: the replay names the last change again, or one below it once the
    // key was loaded anew.
    return this.#subscribe(seeded.last);
  }

  #set(changes: Partial<SubscriptionState>): void {
    this.#state = Object.freeze({ ...this.#state, ...changes });
  }

  #snapshot(): Action[] {
    this.#awaiting = undefined;
    this.#working = undefined;
    this.#generation++;
    this.#set({ phase: "snapshot", error: undefined });
    return [{ kind: "snapshot", generation: this.#generation }];
  }

  /** Subscribes, or waits for the socket as `disconnected` when it is not open. */
  #subscribe(from: BlockRef | undefined): Action[] {
    this.#awaiting = undefined;
    if (!this.#online) {
      this.#set({ phase: "disconnected", error: undefined });
      return [];
    }
    const id = this.#context.nextId();
    this.#awaiting = id;
    this.#set({ phase: "catching_up", error: undefined });
    const message: ClientMessage = from
      ? { op: "subscribe", key: this.key, from, id }
      : { op: "subscribe", key: this.key, id };
    return [{ kind: "send", message }];
  }

  /**
   * A refusal or a failed snapshot read. With a `retryAfter`, or when it is for now (a network
   * error, a 5xx), the key waits and starts again; otherwise it is rejected for good.
   */
  #fail(error: SubscriptionError): Action[] {
    this.#awaiting = undefined;
    this.#working = undefined;
    this.#generation++;
    if (!transient(error)) {
      // A refusal for good leaves nothing to confirm a checkpoint's boxes, so none are shown.
      this.#set({ phase: "rejected", error, ...(this.#unconfirmed ? { boxes: undefined } : {}) });
      this.#unconfirmed = false;
      return [];
    }
    const ms =
      error.retryAfter === undefined
        ? this.#context.backoff(this.#attempt++)
        : error.retryAfter * 1000;
    this.#set({ phase: "waiting", error: { ...error, retryAfter: ms / 1000 } });
    return [{ kind: "retry", generation: this.#generation, ms }];
  }

  /** A new snapshot for a box subscription; a balance-only one just subscribes again. */
  #resync(reason: string, by: Resync["by"] = "sdk"): Action[] {
    this.#context.onResync({ key: this.key, by, reason });
    return this.boxes ? this.#snapshot() : this.#subscribe(undefined);
  }

  #block(m: Extract<ServerMessage, { type: "block" }>): Action[] {
    const w = this.#working;
    if (!w) return this.#resync("block_without_view");
    if (!chains(w, m.prev) || m.prev.height >= m.height) {
      return this.#resync("block_does_not_chain");
    }
    if (!m.spent.every((s) => w.boxes.has(s.boxId))) return this.#resync("spends_unknown_box");
    const created = m.created.every((b) => !w.boxes.has(b.boxId) && b.inclusionHeight === m.height);
    if (!created) return this.#resync("creates_held_box");
    const spent = new Set(m.spent.map((s) => s.boxId));
    for (const id of spent) w.boxes.delete(id);
    const confirmed = m.created.map((b) => ensureUTxOBigInt(b) as ConfirmedBox);
    for (const b of confirmed) w.boxes.set(b.boxId, b);
    // A block's boxes are the highest, so they go after the rest, in id order.
    w.confirmed = w.confirmed && [
      ...w.confirmed.filter((b) => !spent.has(b.boxId)),
      ...confirmed.sort(keysetOrder),
    ];
    w.spendable = undefined;
    w.last = { height: m.height, headerId: m.headerId };
    this.#publish();
    return [];
  }

  #rollback(m: Extract<ServerMessage, { type: "rollback" }>): Action[] {
    const w = this.#working;
    if (!w) return this.#resync("rollback_without_view");
    const block = { height: m.height, headerId: m.headerId };
    if (!chains(w, block) || m.prev.height >= m.height) {
      return this.#resync("rollback_of_another_block");
    }
    if (!m.spent.every((s) => w.boxes.has(s.boxId))) return this.#resync("undoes_unknown_box");
    const restored = m.created.every((b) => !w.boxes.has(b.boxId) && b.inclusionHeight < m.height);
    if (!restored) return this.#resync("restores_held_box");
    for (const s of m.spent) w.boxes.delete(s.boxId);
    for (const b of m.created) w.boxes.set(b.boxId, ensureUTxOBigInt(b) as ConfirmedBox);
    // Restored boxes are older ones, anywhere in the order.
    w.confirmed = undefined;
    w.spendable = undefined;
    w.last = m.prev;
    this.#publish();
    return [];
  }

  #mempool(m: Extract<ServerMessage, { type: "mempool" }>): Action[] {
    const w = this.#working;
    if (!w) return this.#resync("mempool_without_view");
    if (!m.lastChange || !chains(w, m.lastChange)) {
      return this.#resync("mempool_at_another_change");
    }
    w.pending = m.pending.map((tx) => ({
      txId: tx.txId,
      created: tx.created.map((b) => ensureUTxOBigInt(b)),
      spent: tx.spent,
    }));
    w.spendable = undefined;
    // The catch-up ends with the key's mempool, even an empty one.
    this.#publish("live");
    return [];
  }

  #balance(m: Extract<ServerMessage, { type: "balance" }>): Action[] {
    const balance = { asOf: m.asOf, confirmed: assets(m.confirmed), pending: assets(m.pending) };
    if (this.boxes) {
      // Sent after the block and the overlay it is computed with, naming the same change.
      const w = this.#working;
      if (!w || !m.lastChange || !chains(w, m.lastChange)) {
        return this.#resync("balance_at_another_change");
      }
      this.#set({ balance });
      return [];
    }
    // A balance-only subscription's catch-up is its one balance.
    this.#attempt = 0;
    this.#set({ balance, phase: "live" });
    return [];
  }

  /** Publishes the working view, once the catch-up is done or as `phase` makes it. */
  #publish(phase?: Phase): void {
    const w = this.#working;
    if (!w?.last) return;
    const next = phase ?? this.#state.phase;
    if (next !== "live") return;
    this.#attempt = 0;
    this.#unconfirmed = false;
    const confirmed = (w.confirmed ??= [...w.boxes.values()].sort(keysetOrder));
    w.spendable ??= spendableNow(confirmed, w.boxes, w.pending);
    const view: BoxView = {
      lastChange: w.last,
      confirmed,
      pending: w.pending,
      spendable: w.spendable,
    };
    this.#set({ phase: next, boxes: Object.freeze(view) });
  }
}

/**
 * A checkpoint's last change and boxes, if it is a view of `key`: its key spelled the same, a
 * block, and distinct boxes included at or below it. Throws on amounts that are not integers.
 */
function seed(
  key: Key,
  resume: Checkpoint,
): { last: BlockRef; boxes: Map<string, ConfirmedBox> } | undefined {
  const { lastChange, boxes } = resume;
  if (typeof resume.key !== "object" || keyName(resume.key) !== keyName(key)) return undefined;
  // The relay closes the socket, every key's, on a `from` it can't read.
  if (!isHeight(lastChange.height) || !isDigest(lastChange.headerId)) return undefined;
  if (!Array.isArray(boxes)) return undefined;
  const held = new Map<string, ConfirmedBox>();
  for (const box of boxes) {
    if (!isDigest(box.boxId) || held.has(box.boxId)) return undefined;
    if (!isHeight(box.inclusionHeight) || box.inclusionHeight > lastChange.height) {
      return undefined;
    }
    // Amounts as `checkpoint` writes them: a number may have lost digits already.
    if (!isAmount(box.value) || !Array.isArray(box.assets)) return undefined;
    if (!box.assets.every((t) => isDigest(t.tokenId) && isAmount(t.amount))) return undefined;
    held.set(box.boxId, ensureUTxOBigInt(box) as ConfirmedBox);
  }
  return { last: { height: lastChange.height, headerId: lastChange.headerId }, boxes: held };
}

/** A block height as the relay reads one: a `u32`. */
function isHeight(value: unknown): value is number {
  return Number.isInteger(value) && (value as number) >= 0 && (value as number) <= 0xffff_ffff;
}

/** A 32-byte id in hex, as the relay reads block, box and token ids. */
function isDigest(value: unknown): value is string {
  return typeof value === "string" && /^[0-9a-fA-F]{64}$/.test(value);
}

/** An amount in decimal, as the wire carries it. */
function isAmount(value: unknown): value is string {
  return typeof value === "string" && /^\d+$/.test(value);
}

/**
 * Whether a message naming `named` as the key's last change fits the view: it is the view's
 * last change, or, before any message named one, below where the boxes are known, or that
 * block itself. Then it is the view's last change.
 */
function chains(w: Working, named: BlockRef): boolean {
  if (w.last) return named.height === w.last.height && named.headerId === w.last.headerId;
  if (named.height > w.knownAt.height) return false;
  // At the known block's own height, only that block is on the view's chain.
  if (named.height === w.knownAt.height && named.headerId !== w.knownAt.headerId) return false;
  w.last = named;
  return true;
}

/**
 * The confirmed boxes and pending outputs no pending tx spends, confirmed first. A pending
 * output already confirmed (a block mined its tx ahead of the next overlay) is listed once.
 */
function spendableNow(
  confirmed: readonly ConfirmedBox[],
  held: ReadonlyMap<string, ConfirmedBox>,
  pending: readonly PendingTx[],
): Box<bigint>[] {
  const spent = new Set(pending.flatMap((tx) => tx.spent));
  const boxes: Box<bigint>[] = confirmed.filter((b) => !spent.has(b.boxId));
  for (const tx of pending) {
    for (const b of tx.created) {
      if (!spent.has(b.boxId) && !held.has(b.boxId)) boxes.push(b);
    }
  }
  return boxes;
}

function keysetOrder(a: ConfirmedBox, b: ConfirmedBox): number {
  if (a.inclusionHeight !== b.inclusionHeight) return a.inclusionHeight - b.inclusionHeight;
  return a.boxId < b.boxId ? -1 : a.boxId > b.boxId ? 1 : 0;
}

/** Wire amounts, as `bigint`. */
export function assets(wire: WireAssets): Assets {
  return {
    nanoErgs: BigInt(wire.nanoErgs),
    tokens: new Map(wire.tokens.map((t) => [t.tokenId, BigInt(t.amount)])),
  };
}
