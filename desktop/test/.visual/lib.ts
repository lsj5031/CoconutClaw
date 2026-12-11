// The README's screenshots, taken by the app itself.
//
// This folder's name starts with a dot on purpose: `nsh test .` walks the app's
// test files and never enters a hidden folder, so the everyday suite stays
// headless and needs no window. `scripts/visual.sh` drives each file on the real
// Windows window with `nsh test test/.visual/<flow>.test.tsx --target windows`.
//
// Every picture is the full window at 1440 x 900 points: 2880 x 1800 pixels at
// this machine's 2x scale, the size of the README's hand shots.
import { open } from "nsh/test";

export type App = Awaited<ReturnType<typeof open>>;

/** Where the README reads them from; the working directory is `desktop`. */
export const SHOTS = "../docs/screenshots";

export const WIDTH = 1440;
export const HEIGHT = 900;

/** The card the review flow shows: a fixture, not an enrolled node. */
export const CARD = {
  version: 1,
  role: "coordinator",
  id: "ab".repeat(32),
  address: "[2001:db8::10]:49731",
  revision: "cd".repeat(20),
};

/** The card as the picker hands it over: its bytes, not a file on this machine. */
export function cardFile() {
  return [{ name: "public-card.json", data: Uint8Array.from(JSON.stringify(CARD), (char) => char.charCodeAt(0)) }];
}

/**
 * The window the README shows: the synthetic demo, on Nodes, nothing left open.
 * The dark appearance comes from `App.dark.tsx`, the entry that sets it.
 */
export async function openApp(
  entry: "../../App.tsx" | "../../App.dark.tsx" = "../../App.tsx",
  scheme: "light" | "dark" = "light",
): Promise<App> {
  const app = await open(entry, { width: WIDTH, height: HEIGHT, colorScheme: scheme });
  await app.setViewport(WIDTH, HEIGHT);
  await home(app);
  return app;
}

/** Nodes with the demo data: every flow starts here and ends on its own page. */
export async function home(app: App) {
  if (app.shows("label:Close card")) await app.press("label:Close card");
  await app.press("label:Nodes");
  await app.waitFor("text:Synthetic demo", { timeout: 60_000 });
}

/** One picture, at the README's path, once the window has stopped moving. */
export async function shot(app: App, name: string) {
  await app.wait(600);
  const path = `${SHOTS}/${name}.png`;
  await app.screenshot(path);
  console.log(`[visual] ${path}`);
}
