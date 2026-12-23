import { createRealtimeClient } from "../client/src/index.js";

const { ROWWIRE_URL, ROWWIRE_KEY } = process.env;
if (!ROWWIRE_URL || !ROWWIRE_KEY)
  throw new Error("Set ROWWIRE_URL and ROWWIRE_KEY.");

const client = createRealtimeClient({ url: ROWWIRE_URL, apiKey: ROWWIRE_KEY });
const room = client.channel("room:demo", {
  config: { private: true, broadcast: { self: true } },
});

room
  .on("broadcast", { event: "hello" }, ({ payload }) =>
    console.log("broadcast", payload),
  )
  .on("presence", { event: "sync" }, () =>
    console.log("present", Object.keys(room.presenceState()).length),
  )
  .on(
    "postgres_changes",
    { event: "*", schema: "public", table: "notes" },
    (change) => console.log("change", change.eventType, change.new),
  )
  .subscribe(async (state, error) => {
    console.log("channel", state, error?.message ?? "");
    if (state !== "joined") return;
    await room.track({ since: new Date().toISOString() });
    await room.send({
      type: "broadcast",
      event: "hello",
      payload: { text: "Hello from the demo" },
    });
  });

process.on("SIGINT", () => void client.disconnect().then(() => process.exit()));
