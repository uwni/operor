// The page's shared state: the gateway's info, the connection to operord,
// and the list of runs, which operord keeps up to date (`runs.subscribe`).
import { fetchInfo, forgetToken, readToken, rpcUrl, type GatewayInfo } from "./gateway";
import type { RunInfo } from "./protocol.gen";
import { Rpc, RpcFailure, type ConnectionState } from "./rpc";

/** Why the page cannot talk to operord at all. */
export type Problem = "no-token" | "wrong-token" | "no-gateway";

export const app = $state({
  info: null as GatewayInfo | null,
  problem: null as Problem | null,
  connection: { status: "connecting" } as ConnectionState,
  /** Oldest first, as operord lists them. */
  runs: [] as RunInfo[],
  /** Why operord did not list the runs. */
  runsProblem: null as string | null,
});

let connection: Rpc | null = null;

/** The connection to operord; there is one once `start` got the gateway's info. */
export function rpc(): Rpc {
  if (connection === null) throw new Error("not started");
  return connection;
}

/** Reads the token, asks the gateway for its info and connects to operord. */
export async function start(): Promise<void> {
  const token = readToken();
  if (token === null) {
    app.problem = "no-token";
    return;
  }
  let info: GatewayInfo | "unauthorized";
  try {
    info = await fetchInfo(token);
  } catch {
    app.problem = "no-gateway";
    return;
  }
  if (info === "unauthorized") {
    forgetToken();
    app.problem = "wrong-token";
    return;
  }
  app.info = info;

  connection = new Rpc(rpcUrl(token), `operor web ${info.version}`);
  connection.onState = (state) => {
    app.connection = state;
  };
  connection.onOpen(() => void followRuns());
  connection.on("run.updated", ({ run }) => {
    const index = app.runs.findIndex((known) => known.id === run.id);
    if (index >= 0) app.runs[index] = run;
    else app.runs.push(run);
  });
  connection.on("run.removed", ({ run }) => {
    app.runs = app.runs.filter((known) => known.id !== run);
  });
  connection.connect();
}

async function followRuns(): Promise<void> {
  try {
    app.runs = (await rpc().call("runs.subscribe", {})).runs;
    app.runsProblem = null;
  } catch (error) {
    // A lost connection subscribes anew when it is back.
    if (error instanceof RpcFailure) app.runsProblem = error.message;
  }
}

/** Whether the run has ended, so that it can be removed but not stopped. */
export function hasEnded(run: RunInfo): boolean {
  return run.status === "finished" || run.status === "failed" || run.status === "cancelled";
}
