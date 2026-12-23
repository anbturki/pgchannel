# pgchannel client

TypeScript client for a [pgchannel](https://github.com/anbturki/pgchannel) server: channels, broadcast, presence and Postgres changes. No dependencies; browsers, Node.js 22 or later, Bun and Deno.

```sh
npm install pgchannel@next
```

```ts
import { createRealtimeClient } from "pgchannel";

const client = createRealtimeClient({ url: "https://realtime.example.com", apiKey: "publishable_..." });
client
  .channel("room:1", { config: { private: true } })
  .on("broadcast", { event: "say" }, ({ payload }) => console.log(payload))
  .subscribe();
```

It reconnects and joins its channels again on its own. The [server's README](https://github.com/anbturki/pgchannel#readme) holds the full guide.

Alpha: anything may change between versions.
