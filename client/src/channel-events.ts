import {
  REALTIME_CHANGE_WILDCARD,
  REALTIME_CHANGES,
  REALTIME_CHANNEL_STATE,
  REALTIME_SERVER_EVENT,
  type RealtimeChannelState,
} from "./constants.js";
import type {
  BroadcastMessage,
  ChannelChange,
  ChannelListenType,
  PostgresChange,
  PostgresChangesFilter,
  SystemMessage,
} from "./channel-api.js";
import { type FramePayload, isRecord } from "./frame.js";
import type { PresenceChange } from "./presence.js";

export type ChannelEvent =
  | BroadcastMessage
  | PresenceChange
  | PostgresChange
  | SystemMessage;

export const CHANGES = REALTIME_CHANGES;

/** A channel joined, or on its way there. */
export const LIVE_STATES: ReadonlySet<RealtimeChannelState> = new Set([
  REALTIME_CHANNEL_STATE.joining,
  REALTIME_CHANNEL_STATE.joined,
]);

export function eventOf(filter: unknown): string | undefined {
  const event = isRecord(filter) ? filter.event : undefined;
  return typeof event === "string" ? event : undefined;
}

/** Whether a listener of `type` asking for `event` takes this change. */
export function isChangeOf<
  Type extends ChannelListenType,
  Event extends string,
>(
  change: ChannelEvent,
  type: Type,
  event: string | undefined,
): change is ChannelChange<Type, Event> & ChannelEvent {
  if (change.type !== type) return false;
  if (change.type === REALTIME_SERVER_EVENT.system) return true;
  if (change.type === CHANGES)
    return event === REALTIME_CHANGE_WILDCARD || change.eventType === event;
  return change.event === event;
}

export function isChangesFilter(
  type: ChannelListenType,
  filter: unknown,
): filter is PostgresChangesFilter {
  const isFilter = isRecord(filter) && typeof filter.schema === "string";
  return type === CHANGES && isFilter;
}

export function isBroadcastBody(
  payload: FramePayload,
): payload is FramePayload & { readonly event: string } {
  return typeof payload.event === "string";
}
