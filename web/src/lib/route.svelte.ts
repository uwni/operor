// The page's routes live in the address's fragment: `#/` for the list of
// runs, `#/runs/<id>` for one run, `#/recipes?dir=<dir>` for choosing a
// recipe and `#/recipe?path=<path>&adapters=<dir>` for editing one.

export type Route =
  | { name: "runs" }
  | { name: "run"; id: string }
  | { name: "recipes"; dir: string | null }
  | { name: "recipe"; path: string; adapters: string | null };

function parse(hash: string): Route {
  const run = /^#\/runs\/([^/]+)$/.exec(hash);
  if (run?.[1]) return { name: "run", id: decodeURIComponent(run[1]) };
  const question = hash.indexOf("?");
  const page = question < 0 ? hash : hash.slice(0, question);
  const params = new URLSearchParams(question < 0 ? "" : hash.slice(question + 1));
  if (page === "#/recipes") return { name: "recipes", dir: params.get("dir") };
  const path = params.get("path");
  if (page === "#/recipe" && path) return { name: "recipe", path, adapters: params.get("adapters") };
  return { name: "runs" };
}

export const route = $state({ current: parse(location.hash) });

addEventListener("hashchange", () => {
  route.current = parse(location.hash);
});

export function href(target: Route): string {
  switch (target.name) {
    case "runs":
      return "#/";
    case "run":
      return `#/runs/${encodeURIComponent(target.id)}`;
    case "recipes":
      return target.dir ? `#/recipes?${new URLSearchParams({ dir: target.dir })}` : "#/recipes";
    case "recipe": {
      const params = new URLSearchParams({ path: target.path });
      if (target.adapters) params.set("adapters", target.adapters);
      return `#/recipe?${params}`;
    }
  }
}
