import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ROOT = join(import.meta.dir, "../..");
const PORT = process.env.PGCHANNEL_E2E_PORT ?? "3948";
const IMAGE = "pgchannel:local";

async function run(command: readonly string[], input = ""): Promise<string> {
  const child = Bun.spawn([...command], {
    cwd: ROOT,
    stdin: new Blob([input]),
    stdout: "pipe",
    stderr: "pipe",
    env: { ...process.env, PGCHANNEL_PORT: PORT },
  });
  const [out, err, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (code !== 0) throw new Error(`${command.join(" ")} failed:\n${err}`);
  return out;
}

export interface Stack {
  readonly url: string;
  readonly publishableKey: string;
  readonly secretKey: string;
  readonly jwtSecret: string;
  sql(statements: string): Promise<string>;
  /** Runs the database setup again. */
  setup(): Promise<void>;
  /** Restarts the server alone; settles once it is healthy again. */
  restart(): Promise<void>;
  stop(): Promise<void>;
}

/** Builds the image and starts the quickstart's own compose file under its own project name, port and volume. */
export async function startStack(): Promise<Stack> {
  const folder = await mkdtemp(join(tmpdir(), "pgchannel-e2e-"));
  const envFile = join(folder, ".env");
  await run(["docker", "build", "-q", "-t", IMAGE, "."]);
  const generated = await run(["docker", "run", "--rm", IMAGE, "keys"]);
  await Bun.write(envFile, generated);
  const values = new Map(
    generated
      .trim()
      .split("\n")
      .map((line) => {
        const at = line.indexOf("=");
        return [line.slice(0, at), line.slice(at + 1)] as const;
      }),
  );
  const valueOf = (name: string) => {
    const value = values.get(name);
    if (value === undefined) throw new Error(`keys did not print ${name}`);
    return value;
  };
  const project = `pgchannel-e2e-${randomUUID().slice(0, 8)}`;
  const compose = ["docker", "compose", "-p", project, "--env-file", envFile];
  const psql = ["psql", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres"];
  const stop = async () => {
    await run([...compose, "down", "-v"]);
    await rm(folder, { recursive: true });
  };
  try {
    await run([...compose, "up", "-d", "--wait", "pgchannel"]);
  } catch (error) {
    const logs = await run([...compose, "logs", "--no-color"]);
    await stop();
    throw new Error(`the stack did not start:\n${logs}`, { cause: error });
  }
  return {
    url: `http://127.0.0.1:${PORT}`,
    publishableKey: valueOf("PGCHANNEL_PUBLISHABLE_KEYS"),
    secretKey: valueOf("PGCHANNEL_SECRET_KEYS"),
    jwtSecret: valueOf("PGCHANNEL_JWT_SECRET"),
    sql: (statements) =>
      run([...compose, "exec", "-T", "postgres", ...psql, "app"], statements),
    setup: async () => {
      await run([...compose, "run", "--rm", "setup"]);
    },
    restart: async () => {
      await run([...compose, "restart", "pgchannel"]);
      await run([...compose, "up", "-d", "--wait", "pgchannel"]);
    },
    stop,
  };
}
