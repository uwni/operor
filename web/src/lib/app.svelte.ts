// The page's shared state: the gateway's info, the connection to operord,
// and the list of runs, which operord keeps up to date (`runs.subscribe`).
import { fetchInfo, forgetToken, readToken, rpcUrl, type GatewayInfo } from "./gateway";
import { tokenFragment } from "./gateway.gen";
import { finalStatuses, type RunInfo } from "./protocol.gen";
import { Rpc, RpcFailure, type ConnectionState } from "./rpc";

/** Why the page cannot talk to operord at all. */
type Problem = "no-token" | "wrong-token" | "no-gateway";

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
let gatewayToken: string | null = null;

/** The connection to operord; there is one once `start` got the gateway's info. */
export function rpc(): Rpc {
  if (connection === null) throw new Error("not started");
  return connection;
}

/** The token, for the gateway's file requests; there is one once `start` got the gateway's info. */
export function token(): string {
  if (gatewayToken === null) throw new Error("not started");
  return gatewayToken;
}

/** The gateway's info; present once `start` fetched `/api/info`. */
export function info(): GatewayInfo {
  if (app.info === null) throw new Error("not started");
  return app.info;
}

/** Reads the token, asks the gateway for its info and connects to operord. */
export async function start(): Promise<void> {
  // Opening a newer address of `operor web` in this tab, e.g. after it
  // restarted with a new token, changes only the fragment, which does not
  // load the page again; reloading it takes the new token.
  addEventListener("hashchange", () => {
    if (location.hash.startsWith(tokenFragment)) location.reload();
  });
  const found = readToken();
  let fetched: GatewayInfo | "unauthorized";
  try {
    fetched = await fetchInfo(found);
  } catch {
    app.problem = "no-gateway";
    return;
  }
  if (fetched === "unauthorized") {
    if (found === null) {
      app.problem = "no-token";
    } else {
      forgetToken();
      app.problem = "wrong-token";
    }
    return;
  }
  const effectiveToken = found ?? "";
  app.info = fetched;
  gatewayToken = effectiveToken;

  connection = new Rpc(rpcUrl(effectiveToken), fetched.client_name, {
    exeName: fetched.exe_name,
    daemonExeName: fetched.daemon_exe_name,
  });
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

/** Whether the run has ended, so that it can be archived or removed but not stopped. */
export function hasEnded(run: Pick<RunInfo, "status">): boolean {
  return finalStatuses.includes(run.status);
}

/** Asks operord to stop the run. */
export async function stopRun(id: string): Promise<void> {
  await rpc().call("run.cancel", { run: id });
}

/** Marks an ended run as archived or unarchived. */
export async function setRunArchived(id: string, archived: boolean): Promise<void> {
  await rpc().call("run.archive", { run: id, archived });
}

/** Permanently deletes an ended run record from operord. */
export async function removeRun(id: string): Promise<void> {
  await rpc().call("run.remove", { run: id });
}
