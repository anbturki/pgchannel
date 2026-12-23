import {
  REALTIME_CHANGE_EVENTS,
  REALTIME_CHANGES,
  REALTIME_SERVER_EVENT,
  REALTIME_REPLY_STATUSES,
  type RealtimeChangeEvent,
  type RealtimeReplyStatus,
} from "./constants.js";
import type {
  ChangeRecord,
  PostgresChange,
  PostgresChangesFilter,
  SystemMessage,
} from "./channel-api.js";
import { type FramePayload, isRecord } from "./frame.js";

type Deliver = (change: PostgresChange) => void;

interface ChangeBinding {
  readonly filter: PostgresChangesFilter;
  readonly deliver: Deliver;
  serverId: number | null;
}

const CHANGES = REALTIME_CHANGES;

function isChangeEvent(value: unknown): value is RealtimeChangeEvent {
  return REALTIME_CHANGE_EVENTS.some((event) => event === value);
}

function isSystemStatus(value: unknown): value is RealtimeReplyStatus {
  return REALTIME_REPLY_STATUSES.some((status) => status === value);
}

function isIdList(value: unknown): value is readonly number[] {
  return Array.isArray(value) && value.every((id) => typeof id === "number");
}

function errorsOf(value: unknown): readonly string[] | null {
  const isList =
    Array.isArray(value) && value.every((code) => typeof code === "string");
  return isList ? value : null;
}

function recordOf(value: unknown): ChangeRecord {
  return isRecord(value) ? value : {};
}

/** The reply's entry answers the subscription asked at the same place: same event, schema, table and filter, plus its id. */
function serverIdOf(
  entry: unknown,
  asked: PostgresChangesFilter,
): number | null {
  if (!isRecord(entry) || typeof entry.id !== "number") return null;
  const isSameTable =
    entry.schema === asked.schema && entry.table === asked.table;
  const isSame =
    entry.event === asked.event && isSameTable && entry.filter === asked.filter;
  return isSame ? entry.id : null;
}

/** A `postgres_changes` frame's ids and the change as a listener receives it, or `null` for another shape. */
function deliveryOf(payload: FramePayload) {
  const { ids, data } = payload;
  if (!isIdList(ids) || !isRecord(data)) return null;
  const { schema, table, commit_timestamp, type } = data;
  const isChange =
    typeof schema === "string" &&
    typeof table === "string" &&
    typeof commit_timestamp === "string" &&
    isChangeEvent(type);
  if (!isChange) return null;
  const change: PostgresChange = {
    type: CHANGES,
    schema,
    table,
    commit_timestamp,
    eventType: type,
    new: recordOf(data.record),
    old: recordOf(data.old_record),
    errors: errorsOf(data.errors),
  };
  return { ids, change };
}

/** A `system` frame's notice, or `null` for one about something else. */
export function systemMessageOf(payload: FramePayload): SystemMessage | null {
  const { status, extension, channel, message } = payload;
  const isNotice =
    isSystemStatus(status) &&
    extension === CHANGES &&
    typeof channel === "string" &&
    typeof message === "string";
  if (!isNotice) return null;
  const type = REALTIME_SERVER_EVENT.system;
  return { type, status, extension, channel, message };
}

/** A channel's change subscriptions: asked for at each join, bound to the ids the join's reply gives them, and each change handed to the subscriptions its frame names. */
export class ChangeBindings {
  readonly #bindings: ChangeBinding[] = [];

  add(filter: PostgresChangesFilter, deliver: Deliver) {
    this.#bindings.push({ filter, deliver, serverId: null });
  }

  /** The join config's `postgres_changes`, in the order the subscriptions were added. */
  joinEntries() {
    return this.#bindings.map(({ filter }) => ({
      event: filter.event,
      schema: filter.schema,
      table: filter.table,
      filter: filter.filter,
      select: filter.select,
    }));
  }

  /** Binds each subscription to its id in the join's reply; `false` when the reply does not answer every subscription, in order. */
  bind(response: unknown): boolean {
    const answered = isRecord(response) ? response[CHANGES] : undefined;
    const entries: readonly unknown[] = Array.isArray(answered) ? answered : [];
    if (entries.length !== this.#bindings.length) return false;
    const ids = this.#bindings.map((binding, at) =>
      serverIdOf(entries[at], binding.filter),
    );
    if (ids.some((id) => id === null)) return false;
    this.#bindings.forEach((binding, at) => {
      binding.serverId = ids[at] ?? null;
    });
    return true;
  }

  receive(payload: FramePayload) {
    const delivery = deliveryOf(payload);
    if (delivery === null) return;
    for (const binding of this.#bindings) {
      const isNamed =
        binding.serverId !== null && delivery.ids.includes(binding.serverId);
      if (isNamed) binding.deliver(delivery.change);
    }
  }
}
