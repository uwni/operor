// How the editor's components reach the editor: the page sets it once, the
// nodes Svelte Flow renders and the side panels get it.
import { getContext, setContext } from "svelte";
import type { RecipeEditor } from "./editor.svelte";

const key = Symbol("recipe editor");

export function setEditor(editor: RecipeEditor): void {
  setContext(key, editor);
}

export function getEditor(): RecipeEditor {
  return getContext<RecipeEditor>(key);
}

/** The drag data type of a step dragged from the node library; the data is a `NewStep` as JSON. */
export const stepDragType = "application/x-operor-step";

/** The `<datalist>` of the variables expressions can use. */
export const variablesList = "recipe-variables";

/** The `<datalist>` of declared scalar variables (bare names for `cross_join` axes). */
export const scalarVarsList = "recipe-scalar-vars";
