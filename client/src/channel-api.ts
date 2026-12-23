import type {
  REALTIME_CHANGES,
  REALTIME_FILTER_NEGATION_PREFIX,
  REALTIME_MESSAGE_EXTENSION,
  REALTIME_SERVER_EVENT,
  RealtimeChangeEvent,
  RealtimeChangeEventFilter,
  RealtimeChannelState,
  RealtimeFilterOperator,
  RealtimeMessageExtension,
  RealtimePresenceEvent,
  RealtimeReplyStatus,
} from "./constants.js";
import type { RealtimeApiError, RealtimeTimeoutError } from "./errors.js";
import type { HttpSendOptions } from "./http-send.js";
import type { PresenceChange, PresenceState } from "./presence.js";

export interface RealtimeChannelConfig {
  /** `self`: this client gets its own broadcasts too; `ack`: `send` settles once the server took the message. */
  readonly broadcast?: { readonly self?: boolean; readonly ack?: boolean };
  /** `key`: this client's presence key (default: one the server makes); `enabled`: receive presence without listening for it. */
  readonly presence?: { readonly key?: string; readonly enabled?: boolean };
  /** Joined only where the channel policies let the caller read it. Default `false`. */
  readonly private?: boolean;
}

export interface RealtimeChannelOptions {
  readonly config?: RealtimeChannelConfig;
}

export interface BroadcastMessage {
  readonly type: typeof REALTIME_MESSAGE_EXTENSION.broadcast;
  readonly event: string;
  readonly payload: unknown;
}

type BroadcastType = typeof REALTIME_MESSAGE_EXTENSION.broadcast;
type PresenceType = typeof REALTIME_MESSAGE_EXTENSION.presence;
type ChangesType = typeof REALTIME_CHANGES;
type SystemType = typeof REALTIME_SERVER_EVENT.system;

/** What `on` listens for: broadcasts, presence, database changes, or the channel's system notices. */
export type ChannelListenType =
  | RealtimeMessageExtension
  | ChangesType
  | SystemType;

type ChangeFilterOperator =
  | RealtimeFilterOperator
  | `${typeof REALTIME_FILTER_NEGATION_PREFIX}${RealtimeFilterOperator}`;

/** A row filter: `column=operator.value` conditions joined by commas, all of which must hold (`done=eq.false`, `id=in.(1,2,3)`, `title=not.is.null`). `match` and `imatch` need a secret key. */
export type RealtimeChangeFilter =
  `${string}=${ChangeFilterOperator}.${string}`;

/** Which changes one subscription receives. A `table` left out is every table of `schema`; `filter` and `select` need a named table. */
export interface PostgresChangesFilter<
  Event extends RealtimeChangeEventFilter = RealtimeChangeEventFilter,
> {
  readonly event: Event;
  readonly schema: string;
  readonly table?: string;
  readonly filter?: RealtimeChangeFilter;
  /** The columns each change carries, the primary key always among them. Default: every column the caller may read. */
  readonly select?: readonly string[];
}

/** One row as a change carries it: column name to value. */
export type ChangeRecord = Readonly<Record<string, unknown>>;

/** One committed insert, update or delete of a subscribed table. */
export interface PostgresChange<
  Event extends RealtimeChangeEventFilter = RealtimeChangeEventFilter,
> {
  readonly type: ChangesType;
  readonly schema: string;
  readonly table: string;
  /** When the change committed: ISO 8601, UTC, to the millisecond. */
  readonly commit_timestamp: string;
  readonly eventType: Event extends RealtimeChangeEvent
    ? Event
    : RealtimeChangeEvent;
  /** The row after an insert or update; empty for a delete. */
  readonly new: ChangeRecord;
  /** The row before an update or delete: the primary key alone unless the table sends its old rows in full; empty for an insert. */
  readonly old: ChangeRecord;
  /** Error codes, such as `realtime_payload_too_large` when only the small fields were sent; `null` otherwise. */
  readonly errors: readonly string[] | null;
}

/** A notice about the channel's database changes: `ok` once its subscriptions are live; `error` with a stable code as `message`, `realtime_changes_missed` when changes were lost, so fetch the rows again; `realtime_changes_unavailable` when no changes come for now: `realtime_changes_missed` follows once they do. */
export interface SystemMessage {
  readonly type: SystemType;
  readonly status: RealtimeReplyStatus;
  readonly extension: ChangesType;
  /** The channel's name. */
  readonly channel: string;
  readonly message: string;
}

/** System notices take no filter: pass `{}`. */
export interface SystemFilter {
  readonly event?: never;
}

/** What `on` takes as the event: any broadcast event name, a presence event, or a change event. */
export type ChannelEventName<Type extends ChannelListenType> =
  Type extends BroadcastType
    ? string
    : Type extends PresenceType
      ? RealtimePresenceEvent
      : Type extends ChangesType
        ? RealtimeChangeEventFilter
        : never;

/** What `on` takes as its filter for that type and event. */
export type ChannelFilter<
  Type extends ChannelListenType,
  Event extends string,
> = Type extends ChangesType
  ? PostgresChangesFilter<Extract<Event, RealtimeChangeEventFilter>>
  : Type extends SystemType
    ? SystemFilter
    : { readonly event: Event };

/** What an `on` listener is given for that type and event. */
export type ChannelChange<
  Type extends ChannelListenType,
  Event extends string,
> = Type extends BroadcastType
  ? BroadcastMessage
  : Type extends PresenceType
    ? Extract<PresenceChange, { readonly event: Event }>
    : Type extends ChangesType
      ? PostgresChange<Extract<Event, RealtimeChangeEventFilter>>
      : SystemMessage;

/** Told each state the channel reaches, with the refusal or the missed answer that put it there. */
export type SubscribeListener = (
  state: RealtimeChannelState,
  error?: RealtimeApiError | RealtimeTimeoutError,
) => void;

/** One channel of a realtime client: broadcast, presence and database changes on one topic, joined again after every reconnect. */
export interface RealtimeChannel {
  /** The channel's name, as the channel policies see it. */
  readonly name: string;
  readonly topic: string;
  state(): RealtimeChannelState;
  /** Every key's tracked states, as the last sync left them. */
  presenceState(): PresenceState;
  /** Listens for broadcasts of one event, presence `sync`, `join` or `leave`, a table's row changes (`postgres_changes`, asked for at each join), or the channel's `system` notices. A change subscription added to a joined channel joins it again. */
  on<Type extends ChannelListenType, Event extends ChannelEventName<Type>>(
    type: Type,
    filter: ChannelFilter<Type, Event>,
    callback: (change: ChannelChange<Type, Event>) => void,
  ): this;
  /** Joins the channel, connecting first when needed, and again after each reconnect until `unsubscribe`. */
  subscribe(listener?: SubscribeListener): this;
  /** Leaves the channel; it is not joined again until `subscribe`. */
  unsubscribe(): Promise<void>;
  /** Sends a broadcast on the joined channel; with `ack` it settles once the server took it. Not joined, it is sent over HTTP. */
  send(message: BroadcastMessage): Promise<void>;
  /** Sends a broadcast over HTTP with the same key and token, no socket needed (servers, functions). */
  httpSend(
    event: string,
    payload: unknown,
    options?: HttpSendOptions,
  ): Promise<void>;
  /** Shows this client's state to the channel's members under its presence key, replacing what it tracked before. */
  track(state?: Readonly<Record<string, unknown>>): Promise<void>;
  untrack(): Promise<void>;
}
