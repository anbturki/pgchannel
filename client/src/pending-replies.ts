import { RealtimeTimeoutError } from "./errors.js";
import type { ReplyPayload } from "./frame.js";

interface Waiting {
  readonly resolve: (reply: ReplyPayload) => void;
  readonly reject: (error: Error) => void;
  readonly timer: ReturnType<typeof setTimeout>;
}

/** Frames waiting for their `phx_reply`, by `ref`, each for at most the reply timeout. */
export class PendingReplies {
  readonly #timeoutMs: number;
  readonly #waiting = new Map<string, Waiting>();

  constructor(timeoutMs: number) {
    this.#timeoutMs = timeoutMs;
  }

  wait(ref: string): Promise<ReplyPayload> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#waiting.delete(ref);
        reject(new RealtimeTimeoutError());
      }, this.#timeoutMs);
      this.#waiting.set(ref, { resolve, reject, timer });
    });
  }

  /** Settles the frame `ref` names; `false` when nothing waits for it, or the reply is not one. */
  settle(ref: string, reply: ReplyPayload | null): boolean {
    const waiting = this.#waiting.get(ref);
    if (waiting === undefined || reply === null) return false;
    this.#waiting.delete(ref);
    clearTimeout(waiting.timer);
    waiting.resolve(reply);
    return true;
  }

  /** The socket dropped: no reply is coming. */
  failAll() {
    for (const waiting of this.#waiting.values()) {
      clearTimeout(waiting.timer);
      waiting.reject(new RealtimeTimeoutError());
    }
    this.#waiting.clear();
  }
}
