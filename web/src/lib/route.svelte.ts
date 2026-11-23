// The page's routes live in the address's fragment: `#/` for the list of
// runs, `#/runs/<id>` for one run.

export type Route = { name: "runs" } | { name: "run"; id: string };

function parse(hash: string): Route {
  const run = /^#\/runs\/([^/]+)$/.exec(hash);
  if (run?.[1]) return { name: "run", id: decodeURIComponent(run[1]) };
  return { name: "runs" };
}

export const route = $state({ current: parse(location.hash) });

addEventListener("hashchange", () => {
  route.current = parse(location.hash);
});

export function href(target: Route): string {
  return target.name === "run" ? `#/runs/${encodeURIComponent(target.id)}` : "#/";
}
