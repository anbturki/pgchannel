import {
  REALTIME_MESSAGE_EXTENSION,
  REALTIME_PRESENCE_EVENT,
} from "./constants.js";
import { type FramePayload, isRecord } from "./frame.js";

/** One tracked state as members see it: what `track` sent, and the server's id for that one track. */
export type PresenceMeta = Readonly<Record<string, unknown>> & {
  readonly presence_ref: string;
};

/** Every presence key on the channel and its tracked states. */
export type PresenceState = Readonly<Record<string, readonly PresenceMeta[]>>;

export interface PresenceSync {
  readonly type: typeof REALTIME_MESSAGE_EXTENSION.presence;
  readonly event: typeof REALTIME_PRESENCE_EVENT.sync;
}

export interface PresenceJoin {
  readonly type: typeof REALTIME_MESSAGE_EXTENSION.presence;
  readonly event: typeof REALTIME_PRESENCE_EVENT.join;
  readonly key: string;
  readonly currentPresences: readonly PresenceMeta[];
  readonly newPresences: readonly PresenceMeta[];
}

export interface PresenceLeave {
  readonly type: typeof REALTIME_MESSAGE_EXTENSION.presence;
  readonly event: typeof REALTIME_PRESENCE_EVENT.leave;
  readonly key: string;
  readonly currentPresences: readonly PresenceMeta[];
  readonly leftPresences: readonly PresenceMeta[];
}

export type PresenceChange = PresenceSync | PresenceJoin | PresenceLeave;

const PRESENCE_TYPE = REALTIME_MESSAGE_EXTENSION.presence;
const SYNC: PresenceSync = {
  type: PRESENCE_TYPE,
  event: REALTIME_PRESENCE_EVENT.sync,
};

function metaOf(raw: unknown): PresenceMeta | null {
  if (!isRecord(raw)) return null;
  const { phx_ref: ref, ...tracked } = raw;
  return typeof ref === "string" ? { ...tracked, presence_ref: ref } : null;
}

function metasOf(entry: unknown): PresenceMeta[] {
  const listed = isRecord(entry) ? entry.metas : null;
  if (!Array.isArray(listed)) return [];
  const metas: PresenceMeta[] = [];
  for (const raw of listed) {
    const meta = metaOf(raw);
    if (meta !== null) metas.push(meta);
  }
  return metas;
}

function entriesOf(value: unknown): Map<string, PresenceMeta[]> {
  const entries = new Map<string, PresenceMeta[]>();
  if (!isRecord(value)) return entries;
  for (const [key, entry] of Object.entries(value))
    entries.set(key, metasOf(entry));
  return entries;
}

function refsOf(metas: readonly PresenceMeta[]): Set<string> {
  return new Set(metas.map((meta) => meta.presence_ref));
}

function withoutRefs(metas: readonly PresenceMeta[], refs: Set<string>) {
  return metas.filter((meta) => !refs.has(meta.presence_ref));
}

/** A channel's presence, kept from `presence_state` and each `presence_diff`; every change emitted as join and leave per key, then one sync. */
export class PresenceStore {
  readonly #emit: (change: PresenceChange) => void;
  #current = new Map<string, PresenceMeta[]>();

  constructor(emit: (change: PresenceChange) => void) {
    this.#emit = emit;
  }

  state(): PresenceState {
    return Object.fromEntries(this.#current);
  }

  /** The whole state, as sent after a join: keys gone leave, keys new or changed join. */
  replace(payload: FramePayload) {
    const next = entriesOf(payload);
    for (const [key, metas] of this.#current) {
      const stay = refsOf(next.get(key) ?? []);
      this.#leave(
        key,
        metas.filter((meta) => !stay.has(meta.presence_ref)),
      );
    }
    for (const [key, metas] of next) {
      this.#join(key, withoutRefs(metas, refsOf(this.#current.get(key) ?? [])));
    }
    this.#emit(SYNC);
  }

  apply(payload: FramePayload) {
    const joins = entriesOf(payload.joins);
    const leaves = entriesOf(payload.leaves);
    for (const [key, metas] of joins) this.#join(key, metas);
    for (const [key, metas] of leaves) this.#leave(key, metas);
    this.#emit(SYNC);
  }

  clear() {
    this.#current = new Map();
  }

  #join(key: string, metas: readonly PresenceMeta[]) {
    if (!metas.length) return;
    const kept = withoutRefs(this.#current.get(key) ?? [], refsOf(metas));
    const next = [...kept, ...metas];
    this.#current.set(key, next);
    const event = REALTIME_PRESENCE_EVENT.join;
    this.#emit({
      type: PRESENCE_TYPE,
      event,
      key,
      currentPresences: next,
      newPresences: metas,
    });
  }

  #leave(key: string, metas: readonly PresenceMeta[]) {
    const held = this.#current.get(key);
    if (held === undefined || !metas.length) return;
    const next = withoutRefs(held, refsOf(metas));
    if (next.length) this.#current.set(key, next);
    else this.#current.delete(key);
    const event = REALTIME_PRESENCE_EVENT.leave;
    this.#emit({
      type: PRESENCE_TYPE,
      event,
      key,
      currentPresences: next,
      leftPresences: metas,
    });
  }
}
