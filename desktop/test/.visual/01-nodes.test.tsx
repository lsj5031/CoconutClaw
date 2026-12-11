// The hero picture: the fleet at a glance, in the light appearance and with no
// export open, which is also the first-run state. The sidebar rail is the app's
// page list.
import { expect, test } from "nsh/test";
import { openApp, shot } from "./lib";

test("Nodes, the fleet at a glance", async () => {
  const app = await openApp();
  expect(app.texts()).toContain("Synthetic demo");
  expect(app.texts()).toContain("Fabricated sample data. Not a coordinator export, and no live fleet is shown.");
  expect(app.texts()).toContain("All · 2 runners");
  expect(app.texts()).toContain("Reachable at last check");
  expect(app.texts()).toContain("Unreachable at last check");
  await shot(app, "01-nodes");
}, 180_000);
