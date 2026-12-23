import {
  API_KEY_HEADER,
  IDEMPOTENCY_KEY_HEADER,
  REALTIME_BROADCAST_PATH,
} from "./constants.js";
import { httpRefusalOf } from "./errors.js";

export interface HttpSendOptions {
  /** Sent as `Idempotency-Key`: the same key with the same body is sent once. Default: a new key per call. */
  readonly idempotencyKey?: string;
  readonly signal?: AbortSignal;
}

export interface HttpSendDeps {
  readonly origin: string;
  readonly apiKey: string;
  readonly accessToken: () => Promise<string | null>;
  readonly fetch: (request: Request) => Promise<Response>;
}

export interface HttpMessage {
  /** The channel's name, without the topic prefix. */
  readonly topic: string;
  readonly event: string;
  readonly payload: unknown;
  readonly private: boolean;
}

const JSON_TYPE = "application/json";

/** Sends one broadcast over HTTP, no socket needed: settles once the server took it, throws its refusal as `RealtimeApiError`. */
export async function sendOverHttp(
  deps: HttpSendDeps,
  message: HttpMessage,
  options: HttpSendOptions,
): Promise<void> {
  const url = new URL(REALTIME_BROADCAST_PATH, deps.origin);
  const accessToken = await deps.accessToken();
  const headers = new Headers({
    "content-type": JSON_TYPE,
    [API_KEY_HEADER]: deps.apiKey,
    [IDEMPOTENCY_KEY_HEADER]: options.idempotencyKey ?? crypto.randomUUID(),
  });
  if (accessToken !== null)
    headers.set("authorization", `Bearer ${accessToken}`);
  const request = new Request(url.href, {
    method: "POST",
    headers,
    body: JSON.stringify({ messages: [message] }),
    signal: options.signal,
  });
  const response = await deps.fetch(request);
  if (!response.ok) throw await httpRefusalOf(response);
}
