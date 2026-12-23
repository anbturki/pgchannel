import {
  REALTIME_REPLY_STATUSES,
  type RealtimeReplyStatus,
} from "./constants.js";

export type FramePayload = Readonly<Record<string, unknown>>;

/** One protocol v1 message, both ways: a JSON object on a text frame. */
export interface RealtimeFrame {
  readonly topic: string;
  readonly event: string;
  readonly payload: FramePayload;
  readonly ref: string | null;
  readonly join_ref: string | null;
}

export interface ReplyPayload {
  readonly status: RealtimeReplyStatus;
  readonly response: unknown;
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isRefField(value: unknown): value is string | null | undefined {
  return value === undefined || value === null || typeof value === "string";
}

function isReplyStatus(value: unknown): value is RealtimeReplyStatus {
  return REALTIME_REPLY_STATUSES.some((status) => status === value);
}

/** The frame a text message carries, or `null` for one that is not a protocol frame. */
export function frameOf(text: unknown): RealtimeFrame | null {
  if (typeof text !== "string") return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return null;
  }
  if (!isRecord(parsed)) return null;
  const { topic, event, payload, ref, join_ref } = parsed;
  const isFrame =
    typeof topic === "string" &&
    typeof event === "string" &&
    isRecord(payload) &&
    isRefField(ref) &&
    isRefField(join_ref);
  if (!isFrame) return null;
  return {
    topic,
    event,
    payload,
    ref: ref ?? null,
    join_ref: join_ref ?? null,
  };
}

/** A `phx_reply` payload, or `null` for any other shape. */
export function replyOf(payload: FramePayload): ReplyPayload | null {
  const { status, response } = payload;
  return isReplyStatus(status) ? { status, response } : null;
}
