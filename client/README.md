# rowwire client

TypeScript client for a [rowwire](https://github.com/anbturki/rowwire) server: channels, broadcast, presence and Postgres changes. No dependencies; browsers, Node.js 22 or later, Bun and Deno.

```sh
npm install @aliturki/rowwire@next
```

```ts
import { createRealtimeClient } from "@aliturki/rowwire";

const client = createRealtimeClient({ url: "https://realtime.example.com", apiKey: "publishable_..." });
client
  .channel("room:1", { config: { private: true } })
  .on("broadcast", { event: "say" }, ({ payload }) => console.log(payload))
  .subscribe();
```

It reconnects and joins its channels again on its own. The [server's README](https://github.com/anbturki/rowwire#readme) holds the full guide.

Alpha: anything may change between versions.
