import {
  REALTIME_CLIENT_EVENT,
  REALTIME_CLOSE_REASONS,
  REALTIME_CONNECTION_STATE,
  REALTIME_CONNECTION_TOPIC,
  REALTIME_SERVER_EVENT,
  type RealtimeCloseReason,
  type RealtimeConnectionState,
  REALTIME_LOG_LEVEL,
} from "./constants.js";
import { RealtimeTimeoutError } from "./errors.js";
import {
  frameOf,
  type RealtimeFrame,
  type ReplyPayload,
  replyOf,
} from "./frame.js";
import { PendingReplies } from "./pending-replies.js";
import { type RealtimeTimings, retryDelayOf } from "./timings.js";
import type {
  RealtimeLogger,
  RealtimeSocketEvents,
  RealtimeSocketInit,
  RealtimeWebSocket,
  RealtimeWebSocketFactory,
} from "./transport.js";

/** RFC 6455 section 7.4.1: the close a client asks for. */
const NORMAL_CLOSURE = 1000;
const POLICY_VIOLATION = 1008;

/** Closes the server sends only for a frame this client should never have written: dialling again would meet the same. */
const FAILED_CLOSE_REASONS: ReadonlySet<RealtimeCloseReason> = new Set([
  "frame_invalid",
  "binary_unsupported",
]);

const ACTIVE_STATES: ReadonlySet<RealtimeConnectionState> = new Set([
  REALTIME_CONNECTION_STATE.connecting,
  REALTIME_CONNECTION_STATE.connected,
]);

export interface ConnectionDeps {
  readonly url: string;
  readonly init: RealtimeSocketInit;
  readonly webSocket: RealtimeWebSocketFactory;
  readonly timings: RealtimeTimings;
  readonly log: RealtimeLogger;
  readonly random: () => number;
  readonly now: () => number;
  /** Runs before each dial: the end user's token is read again here. */
  readonly beforeDial: () => Promise<void>;
  readonly onOpen: () => void;
  /** The socket dropped or closed: every channel on it is gone. */
  readonly onDown: () => void;
  readonly onFrame: (frame: RealtimeFrame) => void;
}

function closeReasonOf(reason: string): RealtimeCloseReason | null {
  return REALTIME_CLOSE_REASONS.find((known) => known === reason) ?? null;
}

/** The drop a heartbeat with no answer stands for, as the server would close it. */
const HEARTBEAT_DROP = {
  code: POLICY_VIOLATION,
  reason: "heartbeat_timeout",
};

/** One socket at a time: dial, heartbeat, replies by `ref`, and dialling again after any drop with jittered backoff. */
export class RealtimeConnection {
  readonly #deps: ConnectionDeps;
  readonly #pending: PendingReplies;
  readonly #stateListeners = new Set<(next: RealtimeConnectionState) => void>();
  readonly #closeWaiters: (() => void)[] = [];
  #state: RealtimeConnectionState = REALTIME_CONNECTION_STATE.initialized;
  #socket: RealtimeWebSocket | null = null;
  #isStopped = false;
  #isTerminated = false;
  /** Counts dials; a dial whose number is no longer the latest after its `beforeDial` gives up, so two never open sockets at once. */
  #dialNumber = 0;
  #attempts = 0;
  #downSince: number | null = null;
  #retryTimer: ReturnType<typeof setTimeout> | undefined;
  #heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  #closeTimer: ReturnType<typeof setTimeout> | undefined;
  #heartbeatRef: string | null = null;
  #lastRef = 0;

  constructor(deps: ConnectionDeps) {
    this.#deps = deps;
    this.#pending = new PendingReplies(deps.timings.replyTimeoutMs);
  }

  state(): RealtimeConnectionState {
    return this.#state;
  }

  isConnected(): boolean {
    return this.#state === REALTIME_CONNECTION_STATE.connected;
  }

  makeRef(): string {
    this.#lastRef += 1;
    return String(this.#lastRef);
  }

  /** Told each state; answers the call that stops it. */
  onStateChange(listener: (next: RealtimeConnectionState) => void): () => void {
    this.#stateListeners.add(listener);
    return () => this.#stateListeners.delete(listener);
  }

  connect() {
    if (this.#isTerminated) return;
    this.#isStopped = false;
    const isBusy =
      ACTIVE_STATES.has(this.#state) || this.#retryTimer !== undefined;
    if (!isBusy) void this.#dial();
  }

  /** Closes the socket and stops dialling; settles once it is closed, or after the reply timeout. */
  disconnect(): Promise<void> {
    this.#isStopped = true;
    this.#dialNumber += 1;
    clearTimeout(this.#retryTimer);
    this.#retryTimer = undefined;
    const closing = this.#socket;
    if (closing === null) {
      this.#finishStop();
      return Promise.resolve();
    }
    this.#setState(REALTIME_CONNECTION_STATE.closing);
    return new Promise((resolve) => {
      this.#closeWaiters.push(resolve);
      const fallback = { code: NORMAL_CLOSURE, reason: "" };
      this.#closeTimer = setTimeout(
        () => this.#onClose(closing, fallback),
        this.#deps.timings.replyTimeoutMs,
      );
      closing.close(NORMAL_CLOSURE);
    });
  }

  /** Disconnects for good: `connect` does nothing after it. */
  terminate(): Promise<void> {
    this.#isTerminated = true;
    return this.disconnect();
  }

  /** Drops the open socket at once and dials a new one: the server keeps one user per socket, so another user, or none, needs a new socket. */
  reopen() {
    const closing = this.#socket;
    if (closing === null || this.#isStopped) return;
    this.#detach();
    closing.close(NORMAL_CLOSURE);
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.info,
      message: "the user changed; dialling again",
    });
    void this.#dial();
  }

  /** Writes a frame that expects no answer. */
  send(frame: RealtimeFrame) {
    this.#socket?.send(JSON.stringify(frame));
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.debug,
      message: "frame sent",
      topic: frame.topic,
      event: frame.event,
    });
  }

  /** Writes a frame and settles with its reply; `RealtimeTimeoutError` when none comes in time or the socket drops first. */
  request(
    frame: RealtimeFrame & { readonly ref: string },
  ): Promise<ReplyPayload> {
    if (!this.isConnected()) return Promise.reject(new RealtimeTimeoutError());
    const reply = this.#pending.wait(frame.ref);
    this.send(frame);
    return reply;
  }

  #setState(next: RealtimeConnectionState) {
    if (next === this.#state) return;
    this.#state = next;
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.debug,
      message: `connection ${next}`,
    });
    for (const listener of this.#stateListeners) listener(next);
  }

  #beat() {
    if (this.#heartbeatRef !== null) {
      this.#deps.log({
        level: REALTIME_LOG_LEVEL.warn,
        message: "heartbeat unanswered; dialling again",
      });
      return this.#heartbeatMissed();
    }
    this.#heartbeatRef = this.makeRef();
    const event = REALTIME_CLIENT_EVENT.heartbeat;
    this.send({
      topic: REALTIME_CONNECTION_TOPIC,
      event,
      payload: {},
      ref: this.#heartbeatRef,
      join_ref: null,
    });
  }

  #heartbeatMissed() {
    const closing = this.#socket;
    if (closing === null || this.#isStopped) return;
    this.#detach();
    closing.close(NORMAL_CLOSURE);
    this.#afterDrop(HEARTBEAT_DROP);
  }

  #settleReply(frame: RealtimeFrame): boolean {
    if (frame.event !== REALTIME_SERVER_EVENT.reply || frame.ref === null)
      return false;
    if (frame.ref !== this.#heartbeatRef)
      return this.#pending.settle(frame.ref, replyOf(frame.payload));
    this.#heartbeatRef = null;
    return true;
  }

  #onMessage(data: unknown) {
    const frame = frameOf(data);
    if (frame === null) {
      this.#deps.log({
        level: REALTIME_LOG_LEVEL.warn,
        message: "a message that is not a protocol frame was skipped",
      });
      return;
    }
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.debug,
      message: "frame received",
      topic: frame.topic,
      event: frame.event,
    });
    if (!this.#settleReply(frame)) this.#deps.onFrame(frame);
  }

  #onOpen(opened: RealtimeWebSocket) {
    if (opened !== this.#socket) return;
    this.#attempts = 0;
    this.#downSince = null;
    this.#setState(REALTIME_CONNECTION_STATE.connected);
    this.#heartbeatTimer = setInterval(
      () => this.#beat(),
      this.#deps.timings.heartbeatIntervalMs,
    );
    this.#deps.onOpen();
  }

  #scheduleDial(delayMs: number) {
    const { timings, now } = this.#deps;
    this.#downSince ??= now();
    const isSuspended = now() - this.#downSince >= timings.suspendAfterMs;
    const waitMs = isSuspended ? timings.suspendedRetryMs : delayMs;
    this.#setState(
      isSuspended
        ? REALTIME_CONNECTION_STATE.suspended
        : REALTIME_CONNECTION_STATE.disconnected,
    );
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.info,
      message: "dialling again",
      delayMs: waitMs,
    });
    this.#retryTimer = setTimeout(() => void this.#dial(), waitMs);
  }

  #finishStop() {
    clearTimeout(this.#closeTimer);
    this.#setState(REALTIME_CONNECTION_STATE.closed);
    for (const resolve of this.#closeWaiters.splice(0)) resolve();
  }

  #detach() {
    this.#socket = null;
    clearInterval(this.#heartbeatTimer);
    this.#heartbeatRef = null;
    this.#pending.failAll();
    this.#deps.onDown();
  }

  #onClose(closed: RealtimeWebSocket, event: RealtimeSocketEvents["close"]) {
    if (closed !== this.#socket) return;
    this.#detach();
    if (this.#isStopped) return this.#finishStop();
    this.#afterDrop(event);
  }

  #afterDrop(event: RealtimeSocketEvents["close"]) {
    const reason = closeReasonOf(event.reason);
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.info,
      message: "socket closed",
      code: reason ?? event.code,
    });
    if (reason !== null && FAILED_CLOSE_REASONS.has(reason))
      return this.#setState(REALTIME_CONNECTION_STATE.failed);
    this.#attempts += 1;
    this.#scheduleDial(
      retryDelayOf(this.#deps.timings, this.#attempts, this.#deps.random),
    );
  }

  #open(): RealtimeWebSocket | null {
    try {
      return this.#deps.webSocket(this.#deps.url, this.#deps.init);
    } catch (error) {
      this.#deps.log({
        level: REALTIME_LOG_LEVEL.error,
        message: "the WebSocket could not be opened",
        errorName: error instanceof Error ? error.name : undefined,
      });
      this.#setState(REALTIME_CONNECTION_STATE.failed);
      return null;
    }
  }

  async #dial() {
    this.#retryTimer = undefined;
    this.#dialNumber += 1;
    const dialNumber = this.#dialNumber;
    this.#setState(REALTIME_CONNECTION_STATE.connecting);
    await this.#deps.beforeDial();
    if (dialNumber !== this.#dialNumber) return;
    const opened = this.#open();
    if (opened === null) return;
    this.#socket = opened;
    opened.addEventListener("open", () => this.#onOpen(opened));
    opened.addEventListener("message", (event) => {
      if (opened === this.#socket) this.#onMessage(event.data);
    });
    opened.addEventListener("close", (event) => this.#onClose(opened, event));
    opened.addEventListener("error", () =>
      this.#deps.log({
        level: REALTIME_LOG_LEVEL.warn,
        message: "socket error",
      }),
    );
  }
}
