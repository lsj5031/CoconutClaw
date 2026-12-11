// The same page in the dark appearance the Apple theme already has.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Nodes, dark appearance", async () => {
  const app = await openApp("../../App.dark.tsx", "dark");
  expect(app.texts()).toContain("Synthetic demo");
  expect(app.texts()).toContain("Runner · 51c2a740");
  await shot(app, "apple-dark");
}, 180_000);
