import { REALTIME_ERROR_CODE } from "./constants.js";
import { isRecord } from "./frame.js";

const UNKNOWN_CODE = "unknown";
const REQUEST_ID_HEADER = "x-request-id";

/** A refusal's RFC 9457 problem document. */
export interface RealtimeProblem {
  readonly status: number;
  readonly code: string;
  readonly detail: string;
}

/** A request, join or message the server refused. `code` is stable: act on it, never on the message. */
export class RealtimeApiError extends Error {
  readonly code: string;
  readonly status: number;
  /** Quote it when you look for the call in the server's log; `null` for a refusal on the socket. */
  readonly requestId: string | null;

  constructor(problem: RealtimeProblem, requestId: string | null = null) {
    super(problem.detail);
    this.name = "RealtimeApiError";
    this.code = problem.code;
    this.status = problem.status;
    this.requestId = requestId;
  }
}

/** No answer came within `replyTimeoutMs`, or the connection dropped before one did. */
export class RealtimeTimeoutError extends Error {
  constructor() {
    super("No answer came from the realtime server in time.");
    this.name = "RealtimeTimeoutError";
  }
}

function problemOf(body: unknown, status: number): RealtimeProblem {
  const fields = isRecord(body) ? body : {};
  const { code, detail } = fields;
  return {
    status: typeof fields.status === "number" ? fields.status : status,
    code: typeof code === "string" ? code : UNKNOWN_CODE,
    detail: typeof detail === "string" ? detail : "The server refused this.",
  };
}

const BAD_REQUEST = 400;

/** A refusal the server sent on the socket. */
export function socketRefusalOf(response: unknown): RealtimeApiError {
  return new RealtimeApiError(problemOf(response, BAD_REQUEST));
}

/** A refusal the server sent over HTTP. */
export async function httpRefusalOf(
  response: Response,
): Promise<RealtimeApiError> {
  const body: unknown = await response.json().catch(() => null);
  const requestId = response.headers.get(REQUEST_ID_HEADER);
  return new RealtimeApiError(problemOf(body, response.status), requestId);
}

/** The join's reply did not answer every change subscription as asked, so no change could reach its listener. */
export function changesMismatch(): RealtimeApiError {
  return new RealtimeApiError({
    status: 422,
    code: REALTIME_ERROR_CODE.filterInvalid,
    detail:
      "The server did not accept this channel's change subscriptions as they were asked. Check each subscription's table and filter.",
  });
}

/** Whether `error` is a refusal the server answered and, with `code` given, that refusal. */
export function isRealtimeError(
  error: unknown,
  code?: string,
): error is RealtimeApiError {
  if (!(error instanceof RealtimeApiError)) return false;
  return code === undefined || error.code === code;
}
