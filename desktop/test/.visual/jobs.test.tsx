// Jobs: the two demo runs, one Unknown with no verified evidence, one Completed
// with verified evidence and a pending delivery.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Jobs", async () => {
  const app = await openApp();
  await app.press("label:Jobs");
  await app.waitFor("text:All · 2 jobs", { timeout: 30_000 });
  await app.waitFor("text:Run #1042", { timeout: 30_000 });
  expect(app.texts()).toContain("Unknown");
  await shot(app, "jobs");
}, 180_000);
