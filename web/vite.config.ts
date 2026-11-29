/// <reference types="vitest/config" />
import { fileURLToPath } from "node:url";
import { svelte } from "@sveltejs/vite-plugin-svelte";
import tailwindcss from "@tailwindcss/vite";
import { defineConfig } from "vite";

// `operor web` serves the page from inside the executable. build.zig embeds
// exactly the files listed in `web_files` there, so their names stay fixed:
// no hashes and no code splitting.
//
// `npm run dev` serves the page itself and passes the API and the WebSockets
// on to an `operor web --port <port> --no-browser` running next to it; open
// the dev server with the token that one printed, e.g.
// http://127.0.0.1:5173/#token=...
const gateway = `127.0.0.1:${process.env.OPEROR_WEB_PORT ?? "7070"}`;
// An http target, because `rewriteWsOrigin` makes the target the Origin,
// and the gateway takes WebSockets only from its own page.
const webSocket = { target: `http://${gateway}`, ws: true, changeOrigin: true, rewriteWsOrigin: true };

export default defineConfig({
  plugins: [tailwindcss(), svelte()],
  resolve: {
    alias: {
      $lib: fileURLToPath(new URL("./src/lib", import.meta.url)),
    },
  },
  build: {
    target: "es2022",
    cssCodeSplit: false,
    modulePreload: { polyfill: false },
    // Everything the page needs is in the three files, so the script is
    // large; most of it is ECharts' gauge and ghostty-web, the REPL's terminal.
    assetsInlineLimit: () => true,
    chunkSizeWarningLimit: 2600,
    rolldownOptions: {
      output: {
        entryFileNames: "assets/index.js",
        assetFileNames: "assets/index[extname]",
        codeSplitting: false,
      },
    },
  },
  server: {
    host: "127.0.0.1",
    proxy: {
      "/api": { target: `http://${gateway}`, changeOrigin: true },
      "/rpc": webSocket,
      "/repl": webSocket,
    },
  },
  test: {
    include: ["src/**/*.test.ts"],
  },
});
