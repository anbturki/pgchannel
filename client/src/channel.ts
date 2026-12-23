import {
  REALTIME_CHANNEL_STATE,
  REALTIME_CLIENT_EVENT,
  REALTIME_ERROR_CODE,
  REALTIME_MESSAGE_EXTENSION,
  REALTIME_PRESENCE_OPERATION,
  REALTIME_REPLY_STATUS,
  REALTIME_SERVER_EVENT,
  REALTIME_TOPIC_PREFIX,
  type RealtimeChannelState,
  REALTIME_LOG_LEVEL,
} from "./constants.js";
import { ChangeBindings, systemMessageOf } from "./changes.js";
import type {
  BroadcastMessage,
  ChannelChange,
  ChannelEventName,
  ChannelFilter,
  ChannelListenType,
  RealtimeChannel,
  RealtimeChannelConfig,
  RealtimeChannelOptions,
  SubscribeListener,
} from "./channel-api.js";
import {
  CHANGES,
  type ChannelEvent,
  eventOf,
  isBroadcastBody,
  isChangeOf,
  isChangesFilter,
  LIVE_STATES,
} from "./channel-events.js";
import type { RealtimeConnection } from "./connection.js";
import {
  changesMismatch,
  isRealtimeError,
  type RealtimeApiError,
  RealtimeTimeoutError,
  socketRefusalOf,
} from "./errors.js";
import type { FramePayload, RealtimeFrame, ReplyPayload } from "./frame.js";
import type { HttpMessage, HttpSendOptions } from "./http-send.js";
import { type PresenceState, PresenceStore } from "./presence.js";
import { type RealtimeTimings, retryDelayOf } from "./timings.js";
import type { RealtimeLogger } from "./transport.js";

export interface ChannelDeps {
  readonly connection: RealtimeConnection;
  readonly timings: RealtimeTimings;
  readonly log: RealtimeLogger;
  readonly random: () => number;
  /** The token a join carries now, `null` for the key alone; the socket keeps its user from then on. */
  readonly joinToken: () => string | null;
  /** Reads the end user's token again; `false` when it could not be read. */
  readonly readAccessToken: () => Promise<boolean>;
  readonly sendOverHttp: (
    message: HttpMessage,
    options: HttpSendOptions,
  ) => Promise<void>;
}

/** Join refusals that pass with time or a fresh token, so the channel tries again with backoff; any other ends it until `subscribe`. */
const JOIN_AGAIN_AFTER: ReadonlySet<string> = new Set([
  REALTIME_ERROR_CODE.tokenExpired,
  REALTIME_ERROR_CODE.tooManyJoins,
  REALTIME_ERROR_CODE.unavailable,
]);

interface ExpiredJoin {
  readonly refusal: RealtimeApiError;
  readonly token: string | null;
}

/** A channel's state and its wire: joins, rejoins, replies and what the server pushes on its topic. */
export class ChannelSession implements RealtimeChannel {
  readonly name: string;
  readonly topic: string;
  readonly #deps: ChannelDeps;
  readonly #config: RealtimeChannelConfig;
  readonly #bindings: ((event: ChannelEvent) => void)[] = [];
  readonly #subscribers: SubscribeListener[] = [];
  readonly #presence = new PresenceStore((change) => this.#dispatch(change));
  readonly #changes = new ChangeBindings();
  #state: RealtimeChannelState = REALTIME_CHANNEL_STATE.closed;
  #joinRef: string | null = null;
  #wantsJoin = false;
  #listensToPresence = false;
  #attempts = 0;
  #rejoinTimer: ReturnType<typeof setTimeout> | undefined;
  #joinToken: string | null = null;
  /** The join refused for an expired token, and the token it carried: the next join waits for another. */
  #expired: ExpiredJoin | null = null;
  /** Why the server closed the channel for good, until it is joined again. */
  #closedFor: RealtimeApiError | null = null;

  constructor(
    name: string,
    options: RealtimeChannelOptions,
    deps: ChannelDeps,
  ) {
    this.name = name;
    this.topic = `${REALTIME_TOPIC_PREFIX}${name}`;
    this.#deps = deps;
    this.#config = options.config ?? {};
  }

  state(): RealtimeChannelState {
    return this.#state;
  }

  presenceState(): PresenceState {
    return this.#presence.state();
  }

  on<Type extends ChannelListenType, Event extends ChannelEventName<Type>>(
    type: Type,
    filter: ChannelFilter<Type, Event>,
    callback: (change: ChannelChange<Type, Event>) => void,
  ): this {
    const wanted = eventOf(filter);
    const deliver = (event: ChannelEvent) => {
      if (isChangeOf<Type, Event>(event, type, wanted)) callback(event);
    };
    if (isChangesFilter(type, filter)) {
      this.#changes.add(filter, deliver);
      if (this.#wantsJoin) this.#join();
      return this;
    }
    if (type === REALTIME_MESSAGE_EXTENSION.presence)
      this.#listensToPresence = true;
    this.#bindings.push(deliver);
    return this;
  }

  subscribe(listener?: SubscribeListener): this {
    if (listener !== undefined) this.#subscribers.push(listener);
    if (this.#wantsJoin) return this;
    this.#wantsJoin = true;
    this.#attempts = 0;
    this.#deps.connection.connect();
    this.#join();
    return this;
  }

  async unsubscribe(): Promise<void> {
    this.#wantsJoin = false;
    clearTimeout(this.#rejoinTimer);
    const joinRef = this.#joinRef;
    this.#joinRef = null;
    this.#presence.clear();
    if (LIVE_STATES.has(this.#state) && joinRef !== null) {
      this.#setState(REALTIME_CHANNEL_STATE.leaving);
      const leave = this.#frame(REALTIME_CLIENT_EVENT.leave, {}, joinRef);
      await this.#deps.connection.request(leave).catch(() => undefined);
    }
    this.#setState(REALTIME_CHANNEL_STATE.closed);
  }

  async send(message: BroadcastMessage): Promise<void> {
    if (this.#state !== REALTIME_CHANNEL_STATE.joined)
      return this.httpSend(message.event, message.payload);
    const body = {
      type: REALTIME_MESSAGE_EXTENSION.broadcast,
      event: message.event,
      payload: message.payload,
    };
    const frame = this.#frame(
      REALTIME_CLIENT_EVENT.broadcast,
      body,
      this.#joinRef,
    );
    if (this.#config.broadcast?.ack === true) return this.#expectOk(frame);
    this.#deps.connection.send(frame);
  }

  httpSend(
    event: string,
    payload: unknown,
    options: HttpSendOptions = {},
  ): Promise<void> {
    const message = {
      topic: this.name,
      event,
      payload,
      private: this.#config.private === true,
    };
    return this.#deps.sendOverHttp(message, options);
  }

  track(state: Readonly<Record<string, unknown>> = {}): Promise<void> {
    return this.#presenceCall(REALTIME_PRESENCE_OPERATION.track, state);
  }

  untrack(): Promise<void> {
    return this.#presenceCall(REALTIME_PRESENCE_OPERATION.untrack, {});
  }

  #presenceCall(operation: string, state: FramePayload): Promise<void> {
    const body = {
      type: REALTIME_MESSAGE_EXTENSION.presence,
      event: operation,
      payload: state,
    };
    return this.#expectOk(
      this.#frame(REALTIME_CLIENT_EVENT.presence, body, this.#joinRef),
    );
  }

  #frame(event: string, payload: FramePayload, joinRef: string | null) {
    return {
      topic: this.topic,
      event,
      payload,
      ref: this.#deps.connection.makeRef(),
      join_ref: joinRef,
    };
  }

  async #expectOk(
    frame: RealtimeFrame & { readonly ref: string },
  ): Promise<void> {
    const reply = await this.#deps.connection.request(frame);
    if (reply.status === REALTIME_REPLY_STATUS.error)
      throw socketRefusalOf(reply.response);
  }

  #joinPayload(): FramePayload {
    const presence = this.#config.presence ?? {};
    const listensToPresence = this.#listensToPresence;
    const config = {
      [REALTIME_MESSAGE_EXTENSION.broadcast]: {
        self: this.#config.broadcast?.self === true,
        ack: this.#config.broadcast?.ack === true,
      },
      [REALTIME_MESSAGE_EXTENSION.presence]: {
        key: presence.key ?? "",
        enabled: presence.enabled === true || listensToPresence,
      },
      [CHANGES]: this.#changes.joinEntries(),
      private: this.#config.private === true,
    };
    return {
      config: config,
      access_token: this.#joinToken ?? undefined,
    };
  }

  #join() {
    if (!this.#deps.connection.isConnected()) return;
    clearTimeout(this.#rejoinTimer);
    this.#presence.clear();
    this.#closedFor = null;
    this.#joinToken = this.#deps.joinToken();
    const frame = this.#frame(
      REALTIME_CLIENT_EVENT.join,
      this.#joinPayload(),
      null,
    );
    const joinRef = frame.ref;
    this.#joinRef = joinRef;
    this.#setState(REALTIME_CHANNEL_STATE.joining);
    this.#deps.connection.request({ ...frame, join_ref: joinRef }).then(
      (reply) => this.#joinAnswered(joinRef, reply),
      (error: RealtimeTimeoutError) => this.#joinMissed(joinRef, error),
    );
  }

  #joinAnswered(joinRef: string, reply: ReplyPayload) {
    if (joinRef !== this.#joinRef) return;
    if (reply.status !== REALTIME_REPLY_STATUS.ok)
      return this.#joinRefused(socketRefusalOf(reply.response));
    if (!this.#changes.bind(reply.response)) {
      const leave = this.#frame(REALTIME_CLIENT_EVENT.leave, {}, joinRef);
      this.#deps.connection.request(leave).catch(() => undefined);
      return this.#joinRefused(changesMismatch());
    }
    this.#attempts = 0;
    this.#setState(REALTIME_CHANNEL_STATE.joined);
  }

  #joinRefused(refusal: RealtimeApiError) {
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.warn,
      message: "join refused",
      topic: this.topic,
      code: refusal.code,
    });
    this.#joinRef = null;
    this.#wantsJoin = JOIN_AGAIN_AFTER.has(refusal.code);
    const isExpired = refusal.code === REALTIME_ERROR_CODE.tokenExpired;
    this.#expired = isExpired ? { refusal, token: this.#joinToken } : null;
    this.#setState(REALTIME_CHANNEL_STATE.errored, refusal);
    this.#rejoinLater();
  }

  #joinMissed(joinRef: string, error: RealtimeTimeoutError) {
    if (joinRef !== this.#joinRef) return;
    this.#joinRef = null;
    this.#setState(REALTIME_CHANNEL_STATE.errored, error);
    this.#rejoinLater();
  }

  #rejoinLater() {
    if (!this.#wantsJoin) return;
    this.#attempts += 1;
    const delayMs = retryDelayOf(
      this.#deps.timings,
      this.#attempts,
      this.#deps.random,
    );
    this.#rejoinTimer = setTimeout(() => void this.#rejoin(), delayMs);
  }

  /** Joins again; after an expired token only with a fresh one, giving up with the refusal once the backoff has reached its last step. */
  async #rejoin() {
    const expired = this.#expired;
    if (expired === null) return this.#join();
    const isRead = await this.#deps.readAccessToken();
    if (!this.#wantsJoin) return;
    const isStale = !isRead || this.#deps.joinToken() === expired.token;
    if (!isStale) return this.#join();
    const hasBackedOff = this.#attempts >= this.#deps.timings.delaysMs.length;
    if (!hasBackedOff) return this.#rejoinLater();
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.warn,
      message: "no fresh access token; the channel stopped joining",
      topic: this.topic,
      code: expired.refusal.code,
    });
    this.#wantsJoin = false;
    this.#setState(REALTIME_CHANNEL_STATE.errored, expired.refusal);
  }

  /** The socket opened: a channel still wanted joins again. */
  socketOpened() {
    if (this.#wantsJoin) this.#join();
  }

  /** The socket dropped: the channel is no longer joined. */
  socketDown() {
    clearTimeout(this.#rejoinTimer);
    this.#joinRef = null;
    this.#presence.clear();
    if (LIVE_STATES.has(this.#state))
      this.#setState(REALTIME_CHANNEL_STATE.errored);
  }

  /** Sends the token to the joined channel; a refusal ends the join with it, so nothing more arrives under the earlier token. A channel the server closed for now joins again by itself with the token, so that is no refusal. */
  async refreshToken(token: string): Promise<void> {
    if (this.#state !== REALTIME_CHANNEL_STATE.joined) return;
    const payload = { access_token: token };
    const joinRef = this.#joinRef;
    const frame = this.#frame(
      REALTIME_CLIENT_EVENT.accessToken,
      payload,
      joinRef,
    );
    await this.#expectOk(frame).catch((error: unknown) => {
      if (this.#joinRef === joinRef) this.#refreshRefused(error);
    });
    if (this.#closedFor !== null) throw this.#closedFor;
  }

  #refreshRefused(error: unknown): never {
    const failure = isRealtimeError(error) ? error : new RealtimeTimeoutError();
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.warn,
      message: "access token refused; the channel left",
      topic: this.topic,
      code: isRealtimeError(failure) ? failure.code : undefined,
    });
    this.#joinRef = null;
    this.#presence.clear();
    this.#setState(REALTIME_CHANNEL_STATE.errored, failure);
    throw failure;
  }

  receive(frame: RealtimeFrame) {
    const isEarlierJoin =
      frame.join_ref !== null && frame.join_ref !== this.#joinRef;
    if (isEarlierJoin) return;
    const handle = this.#handlers[frame.event];
    if (handle !== undefined) handle(frame.payload);
  }

  readonly #handlers: Readonly<
    Record<string, (payload: FramePayload) => void>
  > = {
    [REALTIME_SERVER_EVENT.broadcast]: (payload) =>
      this.#broadcastReceived(payload),
    [REALTIME_SERVER_EVENT.postgresChanges]: (payload) =>
      this.#changes.receive(payload),
    [REALTIME_SERVER_EVENT.system]: (payload) => this.#systemReceived(payload),
    [REALTIME_SERVER_EVENT.presenceState]: (payload) =>
      this.#presence.replace(payload),
    [REALTIME_SERVER_EVENT.presenceDiff]: (payload) =>
      this.#presence.apply(payload),
    [REALTIME_SERVER_EVENT.close]: (payload) => this.#closedByServer(payload),
    [REALTIME_SERVER_EVENT.reply]: (payload) => this.#lateReply(payload),
  };

  #broadcastReceived(payload: FramePayload) {
    if (!isBroadcastBody(payload)) return;
    const message: BroadcastMessage = {
      type: REALTIME_MESSAGE_EXTENSION.broadcast,
      event: payload.event,
      payload: payload.payload,
    };
    this.#dispatch(message);
  }

  #systemReceived(payload: FramePayload) {
    const notice = systemMessageOf(payload);
    if (notice !== null) this.#dispatch(notice);
  }

  #closedByServer(payload: FramePayload) {
    const refusal = socketRefusalOf(payload);
    this.#presence.clear();
    if (JOIN_AGAIN_AFTER.has(refusal.code)) return this.#joinRefused(refusal);
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.warn,
      message: "channel closed by the server",
      topic: this.topic,
      code: refusal.code,
    });
    this.#wantsJoin = false;
    this.#joinRef = null;
    this.#closedFor = refusal;
    this.#setState(REALTIME_CHANNEL_STATE.closed, refusal);
  }

  #lateReply(payload: FramePayload) {
    const isRefusal = payload.status === REALTIME_REPLY_STATUS.error;
    if (!isRefusal) return;
    const refusal = socketRefusalOf(payload.response);
    this.#deps.log({
      level: REALTIME_LOG_LEVEL.warn,
      message: "message refused",
      topic: this.topic,
      code: refusal.code,
    });
  }

  #dispatch(event: ChannelEvent) {
    for (const deliver of this.#bindings) deliver(event);
  }

  #setState(
    next: RealtimeChannelState,
    error?: RealtimeApiError | RealtimeTimeoutError,
  ) {
    this.#state = next;
    for (const listener of this.#subscribers) listener(next, error);
  }
}
