# rowwire client

TypeScript client for a rowwire server: channels, broadcast, presence and Postgres changes. No dependencies; browsers, Node.js 22 or later, Bun and Deno.

```ts
import { createRealtimeClient } from "rowwire";

const client = createRealtimeClient({ url: "https://realtime.example.com", apiKey: "publishable_..." });
client
  .channel("room:1", { config: { private: true } })
  .on("broadcast", { event: "say" }, ({ payload }) => console.log(payload))
  .subscribe();
```

It reconnects and joins its channels again on its own. The server's README holds the full guide.
