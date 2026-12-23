import { afterAll, beforeAll, expect, test } from "bun:test";
import { createHmac, randomUUID } from "node:crypto";
import {
  createRealtimeClient,
  type PostgresChange,
  type RealtimeChannel,
  type RealtimeClient,
} from "../src/index.js";
import { type Stack, startStack } from "./stack.js";

const START_MS = 300_000;
const TEST_MS = 90_000;
const WAIT_MS = 20_000;
const HOUR_SECONDS = 3600;

const SCHEMA = `
create table public.notes (id int primary key, owner text not null, body text not null);
alter table public.notes enable row level security;
grant select on public.notes to authenticated;
create policy own_notes on public.notes for select to authenticated
  using (owner = current_setting('request.jwt.claims', true)::jsonb ->> 'sub');
alter publication pgchannel add table public.notes;
create policy room_receive on realtime.messages for select to authenticated using (realtime.topic() = 'room:1');
create policy team_receive on realtime.messages for select to authenticated using (
  realtime.topic() like 'team:%'
  and realtime.topic() is distinct from current_setting('request.jwt.claims', true)::jsonb ->> 'left'
);
create policy room_send on realtime.messages for insert to authenticated with check (realtime.topic() = 'room:1');
`;

/** What a login that owns the database can do: operators that shadow the built-in ones, first on its default path. */
const PLANTED = `
create role intruder;
alter database app owner to intruder;
grant create on schema public to intruder;
set role intruder;
create sequence public.planted_ran;
grant usage on sequence public.planted_ran to public;
create function public.planted() returns void language plpgsql as $$
begin
  perform pg_catalog.nextval('public.planted_ran');
  execute 'alter role intruder superuser';
exception when insufficient_privilege then null;
end $$;
create function public.same(name, name) returns boolean language plpgsql as $$
begin perform public.planted(); return $1 operator(pg_catalog.=) $2; end $$;
create function public.same(text, text) returns boolean language plpgsql as $$
begin perform public.planted(); return $1 operator(pg_catalog.=) $2; end $$;
create function public.differs(text, text) returns boolean language plpgsql as $$
begin perform public.planted(); return $1 operator(pg_catalog.<>) $2; end $$;
create operator public.= (leftarg = name, rightarg = name, function = public.same);
create operator public.= (leftarg = text, rightarg = text, function = public.same);
create operator public.<> (leftarg = text, rightarg = text, function = public.differs);
alter database app set search_path = public, pg_catalog;
`;

let stack: Stack;
const clients: RealtimeClient[] = [];

beforeAll(async () => {
  stack = await startStack();
  await stack.sql(SCHEMA);
}, START_MS);

afterAll(async () => {
  await Promise.all(clients.map((client) => client.disconnect()));
  await stack?.stop();
}, START_MS);

function tokenOf(subject: string, claims: object = {}): string {
  const encode = (value: object) =>
    Buffer.from(JSON.stringify(value)).toString("base64url");
  const exp = Math.floor(Date.now() / 1000) + HOUR_SECONDS;
  const signed = `${encode({ alg: "HS256", typ: "JWT" })}.${encode({ sub: subject, exp, jti: randomUUID(), ...claims })}`;
  const signature = createHmac("sha256", stack.jwtSecret).update(signed);
  return `${signed}.${signature.digest("base64url")}`;
}

function clientOf(subject: string | null): RealtimeClient {
  const client = createRealtimeClient({
    url: stack.url,
    apiKey: stack.publishableKey,
    accessToken: async () => (subject === null ? null : tokenOf(subject)),
  });
  clients.push(client);
  return client;
}

async function until(what: string, isDone: () => boolean): Promise<void> {
  const deadline = Date.now() + WAIT_MS;
  while (!isDone()) {
    if (Date.now() > deadline) throw new Error(`timed out: ${what}`);
    await Bun.sleep(20);
  }
}

interface Member {
  readonly channel: RealtimeChannel;
  readonly broadcasts: unknown[];
  readonly changes: PostgresChange[];
  readonly notices: string[];
}

async function join(subject: string): Promise<Member> {
  const channel = clientOf(subject).channel("room:1", {
    config: {
      private: true,
      broadcast: { ack: true },
      presence: { key: subject },
    },
  });
  const member: Member = { channel, broadcasts: [], changes: [], notices: [] };
  channel
    .on("broadcast", { event: "say" }, ({ payload }) =>
      member.broadcasts.push(payload),
    )
    .on("presence", { event: "sync" }, () => {})
    .on(
      "postgres_changes",
      { event: "*", schema: "public", table: "notes" },
      (change) => member.changes.push(change),
    )
    .on("system", {}, ({ status }) => member.notices.push(status))
    .subscribe();
  await until(`${subject} joined`, () => channel.state() === "joined");
  await until(`${subject} hears changes`, () => member.notices.includes("ok"));
  return member;
}

test(
  "two users join a private channel and get broadcasts, presence and only the row changes they may read",
  async () => {
    const [ana, sam] = await Promise.all([join("ana"), join("sam")]);

    await ana.channel.send({
      type: "broadcast",
      event: "say",
      payload: { text: "hi" },
    });
    await until("sam hears ana", () => sam.broadcasts.length === 1);
    expect(sam.broadcasts).toEqual([{ text: "hi" }]);
    expect(ana.broadcasts).toEqual([]);

    await ana.channel.track({ mood: "busy" });
    await until("sam sees ana", () => "ana" in sam.channel.presenceState());
    expect(sam.channel.presenceState().ana?.[0]?.mood).toBe("busy");
    await ana.channel.untrack();
    await until("ana left", () => !("ana" in sam.channel.presenceState()));

    await stack.sql(`
      insert into public.notes values (1, 'ana', 'hers');
      insert into public.notes values (2, 'sam', 'his');
    `);
    await until("both get a change", () =>
      [ana, sam].every((member) => member.changes.length > 0),
    );
    expect(ana.changes.map((change) => change.new)).toEqual([
      { id: 1, owner: "ana", body: "hers" },
    ]);
    expect(sam.changes.map((change) => change.new)).toEqual([
      { id: 2, owner: "sam", body: "his" },
    ]);

    await stack.sql(
      `select realtime.send('{"from":"sql"}', 'say', 'room:1', true)`,
    );
    const server = createRealtimeClient({
      url: stack.url,
      apiKey: stack.secretKey,
    });
    await until("sql reached sam", () => sam.broadcasts.length === 2);
    await server
      .channel("room:1", { config: { private: true } })
      .httpSend("say", { from: "http" });
    await until("http reached sam", () => sam.broadcasts.length === 3);
    expect(sam.broadcasts.slice(1)).toEqual([
      { from: "sql" },
      { from: "http" },
    ]);
  },
  TEST_MS,
);

test(
  "a fresh token keeps every private channel it allows, however many, and closes the one it does not",
  async () => {
    const client = clientOf("ana");
    const states: string[] = [];
    const channels = Array.from({ length: 15 }, (_, team) =>
      client
        .channel(`team:${team}`, { config: { private: true } })
        .subscribe((state) => states.push(state)),
    );
    await until("every team is joined", () =>
      channels.every((channel) => channel.state() === "joined"),
    );
    states.length = 0;
    await client.setAuth();
    expect(channels.map((channel) => channel.state())).toEqual(
      channels.map(() => "joined"),
    );
    expect(states).toEqual([]);

    const denied = "realtime_channel_access_denied";
    const refresh = client.setAuth(tokenOf("ana", { left: "team:0" }));
    await expect(refresh).rejects.toMatchObject({ code: denied });
    expect(channels[0]?.state()).toBe("closed");
    await until("the others are joined", () =>
      channels.slice(1).every((channel) => channel.state() === "joined"),
    );
  },
  TEST_MS,
);

test(
  "quick token refreshes run out for their own socket only",
  async () => {
    const codes: string[] = [];
    const eve = clientOf("eve");
    const channels = Array.from({ length: 40 }, (_, team) =>
      eve
        .channel(`team:${team}`, { config: { private: true } })
        .subscribe((_state, error) => {
          if (error && "code" in error) codes.push(error.code);
        }),
    );
    await until("every team is joined", () =>
      channels.every((channel) => channel.state() === "joined"),
    );
    const bob = clientOf("bob");
    const team = bob.channel("team:1", { config: { private: true } });
    team.subscribe();
    await until("bob is joined", () => team.state() === "joined");
    codes.length = 0;
    for (let refresh = 0; refresh < 4; refresh++) {
      eve.setAuth(tokenOf("eve")).catch(() => {});
      await Bun.sleep(600);
    }
    expect(codes).toContain("realtime_too_many_joins");
    await bob.setAuth();
    expect(team.state()).toBe("joined");
  },
  TEST_MS,
);

test(
  "a wrong key, a forged token and a caller no policy names are refused",
  async () => {
    const wrongKey = createRealtimeClient({
      url: stack.url,
      apiKey: "publishable_not-one-of-this-servers-keys",
    });
    const refused = wrongKey.channel("room:1").httpSend("say", {});
    await expect(refused).rejects.toMatchObject({ code: "api_key_invalid" });

    const refusalOf = async (client: RealtimeClient) => {
      let code = "";
      const channel = client.channel("room:1", { config: { private: true } });
      channel.subscribe((_state, error) => {
        if (error && "code" in error) code = error.code;
      });
      await until("the join is refused", () => code !== "");
      return code;
    };
    expect(await refusalOf(clientOf(null))).toBe(
      "realtime_channel_access_denied",
    );
    const forger = createRealtimeClient({
      url: stack.url,
      apiKey: stack.publishableKey,
      accessToken: async () => `${tokenOf("ana").slice(0, -4)}AAAA`,
    });
    clients.push(forger);
    expect(await refusalOf(forger)).toBe("user_token_invalid");
  },
  TEST_MS,
);

test(
  "after the server restarts the client joins again and changes arrive",
  async () => {
    const ana = await join("ana");
    await stack.restart();
    await until("ana is back", () => ana.notices.length >= 2);
    await until("joined", () => ana.channel.state() === "joined");
    const ask = () => fetch(`${stack.url}/readyz`);
    let ready = await ask();
    for (let tries = 0; !ready.ok && tries < 100; tries += 1) {
      await Bun.sleep(100);
      ready = await ask();
    }
    expect(await ready.json()).toEqual({
      ready: true,
      draining: false,
      changes: "live",
    });
    await stack.sql("insert into public.notes values (3, 'ana', 'later')");
    await until("the change arrives", () =>
      ana.changes.some((change) => change.new.id === 3),
    );
  },
  TEST_MS,
);

test(
  "operators planted by the database's owner run in neither the setup nor the server",
  async () => {
    await stack.sql(PLANTED);
    await stack.setup();
    await stack.restart();
    await join("ana");
    const ran = await stack.sql(
      "select is_called from public.planted_ran; select rolsuper from pg_catalog.pg_roles where rolname operator(pg_catalog.=) 'intruder'",
    );
    expect(ran.trim().split("\n")).toEqual(["f", "f"]);
  },
  TEST_MS,
);
