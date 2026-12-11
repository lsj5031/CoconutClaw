// Schedules: a blocked weekly schedule with its timing policies, and a finished
// one-off.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Schedules, what is scheduled", async () => {
  const app = await openApp();
  await app.press("label:Schedules");
  await app.waitFor("text:Schedule #21", { timeout: 30_000 });
  expect(app.texts()).toContain("Blocked by a prior run");
  expect(app.texts()).toContain("Schedule #22");
  await shot(app, "05-schedules");
}, 180_000);
