import {
  API_KEY_HEADER,
  API_KEY_SUBPROTOCOL_PREFIX,
  REALTIME_API_KEY_CARRIER,
  REALTIME_CHANNEL_STATE,
  REALTIME_PROTOCOL_VERSION,
  REALTIME_SUBPROTOCOL,
  REALTIME_TOPIC_PREFIX,
  REALTIME_VERSION_PARAMETER,
  REALTIME_WEBSOCKET_PATH,
  type RealtimeApiKeyCarrier,
  type RealtimeConnectionState,
  REALTIME_LOG_LEVEL,
} from "./constants.js";
import { ChannelSession } from "./channel.js";
import type { RealtimeChannel, RealtimeChannelOptions } from "./channel-api.js";
import { LIVE_STATES } from "./channel-events.js";
import { RealtimeConnection } from "./connection.js";
import { isRealtimeError } from "./errors.js";
import { type HttpSendDeps, sendOverHttp } from "./http-send.js";
import {
  type RealtimeTimingOptions,
  type RealtimeTimings,
  realtimeTimingsOf,
} from "./timings.js";
import {
  type RealtimeLogger,
  type RealtimeSocketInit,
  type RealtimeWebSocketFactory,
  runtimeWebSocket,
  SILENT_LOGGER,
} from "./transport.js";

export interface RealtimeClientOptions extends RealtimeTimingOptions {
  /** The server's URL, such as `https://realtime.example.com`. */
  readonly url: string;
  /** A publishable key in an app; a secret key on a server only. */
  readonly apiKey: string;
  /** The signed-in user's access token, read before each connection and by `setAuth()`; channels are then joined as that user. Default: none. */
  readonly accessToken?: () => Promise<string | null>;
  /** Where the key travels when the socket opens. Default `subprotocol`, the only way a browser can send it; `header` needs a `webSocket` that sends headers. */
  readonly apiKeyIn?: RealtimeApiKeyCarrier;
  /** Opens the WebSocket. Default: the runtime's own `WebSocket`. */
  readonly webSocket?: RealtimeWebSocketFactory;
  readonly fetch?: (request: Request) => Promise<Response>;
  /** Told what the client does, at `debug`, `info`, `warn` and `error`; never a payload or a token. Default: silent. */
  readonly logger?: RealtimeLogger;
  /** Aborting it disconnects the client for good; one already aborted never connects. */
  readonly signal?: AbortSignal;
}

const SOCKET_SCHEMES: Readonly<Record<string, string>> = {
  "http:": "ws:",
  "https:": "wss:",
};

function socketUrlOf(origin: string): string {
  const url = new URL(REALTIME_WEBSOCKET_PATH, origin);
  url.protocol = SOCKET_SCHEMES[url.protocol] ?? url.protocol;
  url.searchParams.set(REALTIME_VERSION_PARAMETER, REALTIME_PROTOCOL_VERSION);
  return url.href;
}

/** A server runtime's own factory sends the key's header; the runtime's `WebSocket` cannot. */
function socketFactoryOf(
  options: RealtimeClientOptions,
  carrier: RealtimeApiKeyCarrier,
): RealtimeWebSocketFactory {
  if (options.webSocket !== undefined) return options.webSocket;
  if (carrier === REALTIME_API_KEY_CARRIER.header) {
    throw new TypeError(
      'apiKeyIn "header" needs a `webSocket` that sends headers.',
    );
  }
  return runtimeWebSocket();
}

function isRejected(
  result: PromiseSettledResult<void>,
): result is PromiseRejectedResult {
  return result.status === "rejected";
}

function socketInitOf(
  apiKey: string,
  carrier: RealtimeApiKeyCarrier,
): RealtimeSocketInit {
  const inits: Readonly<Record<RealtimeApiKeyCarrier, RealtimeSocketInit>> = {
    subprotocol: {
      protocols: [
        REALTIME_SUBPROTOCOL,
        `${API_KEY_SUBPROTOCOL_PREFIX}${apiKey}`,
      ],
      headers: {},
    },
    header: {
      protocols: [REALTIME_SUBPROTOCOL],
      headers: { [API_KEY_HEADER]: apiKey },
    },
  };
  return inits[carrier];
}

function isJoined(channel: RealtimeChannel): boolean {
  return channel.state() === REALTIME_CHANNEL_STATE.joined;
}

function isLive(channel: RealtimeChannel): boolean {
  return LIVE_STATES.has(channel.state());
}

/** One server's client: one socket shared by every channel, kept open and its channels joined again after each drop. */
export class RealtimeClient {
  readonly #options: RealtimeClientOptions;
  readonly #timings: RealtimeTimings;
  readonly #log: RealtimeLogger;
  readonly #held = new Map<string, ChannelSession>();
  readonly #connection: RealtimeConnection;
  readonly #httpDeps: HttpSendDeps;
  #token: string | null = null;
  /** Set by `setAuth(token)`: the token given is kept, never read again from `accessToken`. */
  #isTokenGiven = false;
  /** The token the open socket was last given; the server then keeps its user for the socket's life. */
  #socketToken: string | null = null;

  constructor(options: RealtimeClientOptions) {
    const origin = new URL(options.url).origin;
    const carrier = options.apiKeyIn ?? REALTIME_API_KEY_CARRIER.subprotocol;
    this.#options = options;
    this.#timings = realtimeTimingsOf(options);
    this.#log = options.logger ?? SILENT_LOGGER;
    this.#connection = new RealtimeConnection({
      url: socketUrlOf(origin),
      init: socketInitOf(options.apiKey, carrier),
      webSocket: socketFactoryOf(options, carrier),
      timings: this.#timings,
      log: this.#log,
      random: Math.random,
      now: Date.now,
      beforeDial: async () => {
        await this.#readToken();
      },
      onOpen: () => this.#eachChannel((held) => held.socketOpened()),
      onDown: () => {
        this.#socketToken = null;
        this.#eachChannel((held) => held.socketDown());
      },
      onFrame: (frame) => this.#held.get(frame.topic)?.receive(frame),
    });
    this.#httpDeps = {
      origin,
      apiKey: options.apiKey,
      accessToken: async () => {
        await this.#readToken();
        return this.#token;
      },
      fetch: options.fetch ?? ((request: Request) => fetch(request)),
    };
    this.#stopOnAbort(options.signal);
  }

  #stopOnAbort(signal: AbortSignal | undefined) {
    if (signal === undefined) return;
    if (signal.aborted) return void this.#connection.terminate();
    const stop = () => void this.#connection.terminate();
    signal.addEventListener("abort", stop, { once: true });
  }

  /** The channel called `name`: the one this client already holds, or a new one. */
  channel(name: string, options: RealtimeChannelOptions = {}): RealtimeChannel {
    const existing = this.#held.get(`${REALTIME_TOPIC_PREFIX}${name}`);
    if (existing !== undefined) return existing;
    const made = new ChannelSession(name, options, {
      connection: this.#connection,
      timings: this.#timings,
      log: this.#log,
      random: Math.random,
      joinToken: () => this.#tokenForJoin(),
      readAccessToken: () => this.#readToken(),
      sendOverHttp: (message, sendOptions) =>
        sendOverHttp(this.#httpDeps, message, sendOptions),
    });
    this.#held.set(made.topic, made);
    return made;
  }

  getChannels(): RealtimeChannel[] {
    return [...this.#held.values()];
  }

  /** Leaves the channel and forgets it; the socket closes with the last one. */
  async removeChannel(removed: RealtimeChannel): Promise<void> {
    await removed.unsubscribe();
    this.#held.delete(removed.topic);
    if (!this.#held.size) await this.disconnect();
  }

  async removeAllChannels(): Promise<void> {
    const removals = this.getChannels().map((held) => this.removeChannel(held));
    await Promise.all(removals);
  }

  /** Opens the socket; `subscribe` does it too. */
  connect(): void {
    this.#connection.connect();
  }

  /** Closes the socket and stops dialling; channels still subscribed join again on the next `connect`. */
  disconnect(): Promise<void> {
    return this.#connection.disconnect();
  }

  connectionState(): RealtimeConnectionState {
    return this.#connection.state();
  }

  /** Told each connection state; answers the call that stops it. */
  onConnectionStateChange(
    listener: (state: RealtimeConnectionState) => void,
  ): () => void {
    return this.#connection.onStateChange(listener);
  }

  /** Uses `token`, or reads `accessToken` again when none is given, for every later join, and sends it to every joined channel. The server keeps one user per connection, so any other token, or none after one (a sign-out), reconnects and joins every channel again as the new identity unless every channel took it; a refusal ends that channel's join, reaches its `subscribe` listener and rejects this call. A channel the server could not check in time joins again by itself. */
  async setAuth(token?: string | null): Promise<void> {
    this.#isTokenGiven = token !== undefined;
    if (token === undefined) await this.#readToken();
    else this.#token = token;
    const fresh = this.#token;
    const held = this.#socketToken;
    if (fresh === held) return;
    if (fresh === null) return this.#reconnectAs("the user signed out");
    const channels = [...this.#held.values()];
    const joined = channels.filter(isJoined);
    const isEveryLiveJoined = joined.length === channels.filter(isLive).length;
    const refreshes = joined.map((entry) => entry.refreshToken(fresh));
    const refused = (await Promise.allSettled(refreshes)).find(isRejected);
    if (refused !== undefined) return this.#refused(refused.reason);
    const isTaken = held === null || (joined.length > 0 && isEveryLiveJoined);
    if (!isTaken) return this.#reconnectAs("the access token changed");
    if (joined.length) this.#socketToken = fresh;
  }

  #refused(reason: unknown): never {
    const code = isRealtimeError(reason) ? reason.code : undefined;
    const message = "a channel refused the access token; reconnecting";
    this.#log({ level: REALTIME_LOG_LEVEL.warn, message, code });
    this.#connection.reopen();
    throw reason;
  }

  #reconnectAs(message: string) {
    this.#log({ level: REALTIME_LOG_LEVEL.info, message });
    this.#connection.reopen();
  }

  #tokenForJoin(): string | null {
    if (this.#token !== null) this.#socketToken = this.#token;
    return this.#token;
  }

  /** Reads the token again; `false` when `accessToken` threw, the last token kept. */
  async #readToken(): Promise<boolean> {
    const read = this.#options.accessToken;
    if (read === undefined || this.#isTokenGiven) return true;
    try {
      this.#token = await read();
      return true;
    } catch {
      const message =
        "the access token could not be read; the last one is kept";
      this.#log({ level: REALTIME_LOG_LEVEL.warn, message });
      return false;
    }
  }

  #eachChannel(call: (held: ChannelSession) => void) {
    for (const held of this.#held.values()) call(held);
  }
}

/** A realtime client; nothing connects until a channel subscribes or `connect()` is called. */
export function createRealtimeClient(
  options: RealtimeClientOptions,
): RealtimeClient {
  return new RealtimeClient(options);
}
