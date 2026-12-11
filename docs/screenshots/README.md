# Screenshots

The pictures in this folder are taken by the app's own tests, not by hand.

```sh
desktop/scripts/visual.sh            # the whole set
desktop/scripts/visual.sh jobs       # one flow
```

The script needs a graphical Windows desktop and nothing else. It runs the files
in `desktop/test/.visual/`, one window per flow, and writes each picture here. A
failed flow puts the previous pictures back, so this folder never holds half a
set. The folder name starts with a dot, so the normal `nsh test .` never enters
it and needs no window.

Each picture is the full window at 1440 x 900 points (2880 x 1800 pixels at 2x),
the size of the earlier hand shots. The data is `desktop/demo.ts`, the app's
synthetic demo. The window starts without an export, so no snapshot, runner,
model or network is involved, and every run has the same content.

| File | Flow | What it shows |
| --- | --- | --- |
| `apple-light.png` | `nodes-light` | **Nodes** in the light appearance, no export open: the first-run state, with the synthetic demo behind its fabricated-data notice. This is the picture the README shows first. |
| `apple-dark.png` | `nodes-dark` | The same page in the dark appearance. `desktop/App.dark.tsx` mounts the app and sets the appearance the Apple theme already has. This is the picture the README shows second. |
| `jobs.png` | `jobs` | **Jobs**: one Unknown run without verified evidence, one Completed run with it and a pending delivery. |
| `routing.png` | `routing` | **Routing**: where new Telegram text tasks go, and that existing jobs keep their assignment. |
| `schedules.png` | `schedules` | **Schedules**: a blocked weekly schedule with its timing policies, and a finished one-off. |

The page list on the left is the app's sidebar; it is in every picture.

## What is not automated

The app is a fleet companion, not a chat client, so it has no conversation,
session list or settings view to photograph. The views it does have are the
pages above, the review panel and the local runner controls.

These still need a person:

- **The review panel and any opened export.** Both start at the native file
  picker, and a test can answer a pick only in a headless run, which draws no
  window. So the panel that shows a public card, and any page filled from a
  coordinator export, are hand-shot. The rows above come from the demo instead.
- **The local runner controls and pairing confirmation.** Start, stop and
  confirm need a runner launched by the host
  (`coconutclaw desktop-host --companion ...`). A test window has no host.
- **Short-lived states.** Every step waits until the window is quiet, including
  its self-ending animations, so the busy spinner while the window waits for the
  host cannot be caught. A picture shows the state it lands in.
