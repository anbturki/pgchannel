/** The wire's closed sets and names, the same as the server's (PROTOCOL.md). */
export const REALTIME_WEBSOCKET_PATH = "/realtime/v1/websocket";
export const REALTIME_BROADCAST_PATH = "/realtime/v1/broadcast";
export const REALTIME_VERSION_PARAMETER = "vsn";
export const REALTIME_PROTOCOL_VERSION = "1.0.0";
export const REALTIME_SUBPROTOCOL = "pgchannel.v1";
export const API_KEY_SUBPROTOCOL_PREFIX = "apikey.";
export const API_KEY_HEADER = "apikey";
export const IDEMPOTENCY_KEY_HEADER = "idempotency-key";
export const REALTIME_TOPIC_PREFIX = "realtime:";
export const REALTIME_CONNECTION_TOPIC = "phoenix";

export const REALTIME_CONNECTION_STATES = [
  "initialized",
  "connecting",
  "connected",
  "disconnected",
  "suspended",
  "closing",
  "closed",
  "failed",
] as const;
export type RealtimeConnectionState =
  (typeof REALTIME_CONNECTION_STATES)[number];
export const REALTIME_CONNECTION_STATE = {
  initialized: "initialized",
  connecting: "connecting",
  connected: "connected",
  disconnected: "disconnected",
  suspended: "suspended",
  closing: "closing",
  closed: "closed",
  failed: "failed",
} as const satisfies {
  readonly [State in RealtimeConnectionState]: State;
};

export const REALTIME_CHANNEL_STATES = [
  "closed",
  "joining",
  "joined",
  "leaving",
  "errored",
] as const;
export type RealtimeChannelState = (typeof REALTIME_CHANNEL_STATES)[number];
export const REALTIME_CHANNEL_STATE = {
  closed: "closed",
  joining: "joining",
  joined: "joined",
  leaving: "leaving",
  errored: "errored",
} as const satisfies { readonly [State in RealtimeChannelState]: State };

/** What a private channel's policies decide, and what a message frame is. */
export const REALTIME_MESSAGE_EXTENSION = {
  broadcast: "broadcast",
  presence: "presence",
} as const;
export type RealtimeMessageExtension =
  (typeof REALTIME_MESSAGE_EXTENSION)[keyof typeof REALTIME_MESSAGE_EXTENSION];

export const REALTIME_CHANGES = "postgres_changes";

export const REALTIME_CLIENT_EVENT = {
  join: "phx_join",
  leave: "phx_leave",
  heartbeat: "heartbeat",
  accessToken: "access_token",
  broadcast: REALTIME_MESSAGE_EXTENSION.broadcast,
  presence: REALTIME_MESSAGE_EXTENSION.presence,
} as const;

export const REALTIME_SERVER_EVENT = {
  reply: "phx_reply",
  close: "phx_close",
  system: "system",
  presenceState: "presence_state",
  presenceDiff: "presence_diff",
  broadcast: REALTIME_MESSAGE_EXTENSION.broadcast,
  postgresChanges: REALTIME_CHANGES,
} as const;

export const REALTIME_REPLY_STATUSES = ["ok", "error"] as const;
export type RealtimeReplyStatus = (typeof REALTIME_REPLY_STATUSES)[number];
export const REALTIME_REPLY_STATUS = {
  ok: "ok",
  error: "error",
} as const satisfies { readonly [Status in RealtimeReplyStatus]: Status };

export const REALTIME_CLOSE_REASONS = [
  "draining",
  "heartbeat_timeout",
  "frame_invalid",
  "token_expired",
  "binary_unsupported",
  "send_queue_full",
] as const;
export type RealtimeCloseReason = (typeof REALTIME_CLOSE_REASONS)[number];

export const REALTIME_PRESENCE_OPERATION = {
  track: "track",
  untrack: "untrack",
} as const;

export const REALTIME_PRESENCE_EVENTS = ["sync", "join", "leave"] as const;
export type RealtimePresenceEvent = (typeof REALTIME_PRESENCE_EVENTS)[number];
export const REALTIME_PRESENCE_EVENT = {
  sync: "sync",
  join: "join",
  leave: "leave",
} as const satisfies { readonly [Event in RealtimePresenceEvent]: Event };

export const REALTIME_CHANGE_EVENTS = ["INSERT", "UPDATE", "DELETE"] as const;
export type RealtimeChangeEvent = (typeof REALTIME_CHANGE_EVENTS)[number];
export const REALTIME_CHANGE_WILDCARD = "*";
export type RealtimeChangeEventFilter =
  | RealtimeChangeEvent
  | typeof REALTIME_CHANGE_WILDCARD;

export const REALTIME_FILTER_OPERATORS = [
  "eq",
  "neq",
  "lt",
  "lte",
  "gt",
  "gte",
  "in",
  "like",
  "ilike",
  "match",
  "imatch",
  "is",
  "isdistinct",
] as const;
export type RealtimeFilterOperator = (typeof REALTIME_FILTER_OPERATORS)[number];
export const REALTIME_FILTER_NEGATION_PREFIX = "not.";

/** Where the API key travels when the socket opens: as a WebSocket subprotocol (the only way for a browser) or in the `apikey` header. */
export const REALTIME_API_KEY_CARRIERS = ["subprotocol", "header"] as const;
export type RealtimeApiKeyCarrier = (typeof REALTIME_API_KEY_CARRIERS)[number];
export const REALTIME_API_KEY_CARRIER = {
  subprotocol: "subprotocol",
  header: "header",
} as const satisfies {
  readonly [Carrier in RealtimeApiKeyCarrier]: Carrier;
};

export const REALTIME_LOG_LEVELS = ["debug", "info", "warn", "error"] as const;
export type RealtimeLogLevel = (typeof REALTIME_LOG_LEVELS)[number];
export const REALTIME_LOG_LEVEL = {
  debug: "debug",
  info: "info",
  warn: "warn",
  error: "error",
} as const satisfies { readonly [Level in RealtimeLogLevel]: Level };

/** Refusal codes the client itself acts on; the server may send others. */
export const REALTIME_ERROR_CODE = {
  tokenExpired: "realtime_token_expired",
  tooManyJoins: "realtime_too_many_joins",
  unavailable: "unavailable",
  filterInvalid: "realtime_filter_invalid",
} as const;

export const DEFAULT_REALTIME_CLIENT_SETTINGS = {
  heartbeatIntervalMs: 25_000,
  replyTimeoutMs: 10_000,
  reconnectDelaysMs: [1_000, 2_000, 5_000, 10_000],
  suspendAfterMs: 120_000,
  suspendedRetryMs: 30_000,
} as const;
