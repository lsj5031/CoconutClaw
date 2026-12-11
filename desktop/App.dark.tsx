// The dark appearance of the same window, for the README's dark screenshot.
//
// The app starts in the light appearance (`nsh.json` `"appearance"`); this entry
// mounts the app and then sets the appearance the Apple theme already has, as
// the appearance switch in the window does at run time. `scripts/visual.sh`
// opens it for `test/.visual/nodes-dark.test.tsx`; nothing else uses it.
import { setColorScheme } from "nsh";

import "./App";

setColorScheme("dark");
