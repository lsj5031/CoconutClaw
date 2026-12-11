// Routing: where new Telegram text tasks go in the demo, and what happens to
// jobs that already have an assignment.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Routing", async () => {
  const app = await openApp();
  await app.press("label:Routing");
  await app.waitFor("text:New Telegram text tasks", { timeout: 30_000 });
  expect(app.texts()).toContain("Existing jobs keep their assignment.");
  await shot(app, "routing");
}, 180_000);
