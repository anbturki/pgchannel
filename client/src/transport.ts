import type { RealtimeLogLevel } from "./constants.js";

/** The events of a WebSocket the client listens to (WHATWG WebSockets standard). */
export interface RealtimeSocketEvents {
  readonly open: unknown;
  readonly message: { readonly data: unknown };
  readonly close: { readonly code: number; readonly reason: string };
  readonly error: unknown;
}

/** The part of a WebSocket the client uses, as the WHATWG standard shapes it, so any runtime's standard `WebSocket` fits as it is. */
export interface RealtimeWebSocket {
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener<Name extends keyof RealtimeSocketEvents>(
    type: Name,
    listener: (event: RealtimeSocketEvents[Name]) => void,
  ): void;
}

export interface RealtimeSocketInit {
  /** The subprotocols to offer, the realtime protocol's first. */
  readonly protocols: readonly string[];
  /** Headers for the upgrade: the `apikey` header when the key travels there. A browser cannot send any. */
  readonly headers: Readonly<Record<string, string>>;
}

/** Opens a WebSocket. Default: the runtime's own `WebSocket`, given the subprotocols only. */
export type RealtimeWebSocketFactory = (
  url: string,
  init: RealtimeSocketInit,
) => RealtimeWebSocket;

/** One line the client logs: what happened, never a payload or a token. */
export interface RealtimeLogEntry {
  readonly level: RealtimeLogLevel;
  readonly message: string;
  readonly topic?: string;
  readonly event?: string;
  /** A refusal's code, or a close frame's. */
  readonly code?: string | number;
  /** The wait before the next try. */
  readonly delayMs?: number;
  /** The name of an error the runtime threw, never its message. */
  readonly errorName?: string;
}

export type RealtimeLogger = (entry: RealtimeLogEntry) => void;

export const SILENT_LOGGER: RealtimeLogger = () => {};

/** The runtime's own global `WebSocket`. */
export function runtimeWebSocket(): RealtimeWebSocketFactory {
  return (url, init) => {
    const NativeWebSocket = globalThis.WebSocket;
    if (typeof NativeWebSocket !== "function") {
      throw new TypeError(
        "This runtime has no WebSocket; pass one as `webSocket`.",
      );
    }
    return new NativeWebSocket(url, [...init.protocols]);
  };
}
