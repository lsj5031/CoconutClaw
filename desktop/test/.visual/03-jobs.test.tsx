// Jobs: the two demo runs, one Unknown with no verified evidence, one Completed
// with verified evidence and a pending delivery.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Jobs, running and finished", async () => {
  const app = await openApp();
  await app.press("label:Jobs");
  await app.waitFor("text:All · 2 jobs", { timeout: 30_000 });
  await app.waitFor("text:Run #1042", { timeout: 30_000 });
  const shown = app.texts().join("\n");
  expect(shown).toContain("Run #1041");
  expect(shown).toContain("Unknown");
  expect(shown).toContain("Completed");
  await shot(app, "03-jobs");
}, 180_000);
