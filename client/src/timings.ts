import { DEFAULT_REALTIME_CLIENT_SETTINGS } from "./constants.js";

/** How a dropped connection, or a channel whose join got no answer, is tried again. */
export interface RealtimeReconnectOptions {
  /** The wait before each try in turn, the last one repeated, each with equal jitter. Default 1, 2, 5 and 10 seconds. */
  readonly delaysMs?: readonly number[];
  /** Without a connection this long, the client is `suspended` and tries every `suspendedRetryMs`. Default 2 minutes. */
  readonly suspendAfterMs?: number;
  /** Default 30 seconds. */
  readonly suspendedRetryMs?: number;
}

export interface RealtimeTimingOptions {
  /** Default 25 seconds; the server closes a socket that sends nothing for longer than its own timeout. */
  readonly heartbeatIntervalMs?: number;
  /** How long a join, an acknowledged send, a presence call or a token refresh waits for its answer. Default 10 seconds. */
  readonly replyTimeoutMs?: number;
  readonly reconnect?: RealtimeReconnectOptions;
}

export interface RealtimeTimings {
  readonly heartbeatIntervalMs: number;
  readonly replyTimeoutMs: number;
  readonly delaysMs: readonly number[];
  readonly suspendAfterMs: number;
  readonly suspendedRetryMs: number;
}

function wholeMs(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${name} must be a whole number of 0 or more`);
  }
  return value;
}

/** The timings with their defaults filled in; refuses a value that is not a whole number of milliseconds. */
export function realtimeTimingsOf(
  options: RealtimeTimingOptions,
): RealtimeTimings {
  const defaults = DEFAULT_REALTIME_CLIENT_SETTINGS;
  const reconnect = options.reconnect ?? {};
  const delaysMs = reconnect.delaysMs ?? defaults.reconnectDelaysMs;
  if (!delaysMs.length)
    throw new RangeError("reconnect.delaysMs needs one delay or more");
  return {
    heartbeatIntervalMs: wholeMs(
      "heartbeatIntervalMs",
      options.heartbeatIntervalMs ?? defaults.heartbeatIntervalMs,
    ),
    replyTimeoutMs: wholeMs(
      "replyTimeoutMs",
      options.replyTimeoutMs ?? defaults.replyTimeoutMs,
    ),
    delaysMs: delaysMs.map((delay) => wholeMs("reconnect.delaysMs", delay)),
    suspendAfterMs: wholeMs(
      "reconnect.suspendAfterMs",
      reconnect.suspendAfterMs ?? defaults.suspendAfterMs,
    ),
    suspendedRetryMs: wholeMs(
      "reconnect.suspendedRetryMs",
      reconnect.suspendedRetryMs ?? defaults.suspendedRetryMs,
    ),
  };
}

/** The wait before try number `attempt` (from 1): half the step fixed, half random ("equal jitter"), so clients dropped together do not return together. */
export function retryDelayOf(
  timings: RealtimeTimings,
  attempt: number,
  random: () => number,
): number {
  const step = Math.min(attempt, timings.delaysMs.length) - 1;
  const ceiling = timings.delaysMs[Math.max(step, 0)] ?? 0;
  return ceiling / 2 + (random() * ceiling) / 2;
}
