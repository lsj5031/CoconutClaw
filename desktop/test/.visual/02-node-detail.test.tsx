// One runner in detail. The app has no separate node page, so this is the
// closest view it has: the attention filter leaves the one runner that needs
// attention, and its card carries every fact the window holds for a node — the
// saved check time, the last recorded contact and the full public ID.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("One node in detail", async () => {
  const app = await openApp();
  await app.press("label:Needs attention · 1 runner");
  await app.waitFor("text:Runner · c917df26", { timeout: 30_000 });
  await app.waitFor("text:Unreachable at last check", { timeout: 30_000 });
  const shown = app.texts().join("\n");
  expect(shown).not.toContain("Runner · 51c2a740");
  expect(shown).toContain("Checked\n2026-11-20 · 01:50:00 UTC");
  expect(shown).toContain("Last reached\n2026-11-20 · 01:14:00 UTC");
  expect(shown).toContain("Full public ID");
  await shot(app, "02-node-detail");
}, 180_000);
