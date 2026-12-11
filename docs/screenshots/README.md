# Screenshots

The pictures in this folder are taken by the app's own tests, not by hand. They
read in order, as a short tour: is the fleet healthy, what is running and on
which runner, what is scheduled, and how does it look at night.

```sh
desktop/scripts/visual.sh            # the whole set, in order
desktop/scripts/visual.sh 02-jobs    # one flow
```

The script needs a graphical Windows desktop and nothing else. It runs the files
in `desktop/test/.visual/`, one window per flow, and writes each picture here. A
flow's file name is its picture's name, so every file can be taken alone. A
failed flow puts the previous pictures back, so this folder never holds half a
set. The folder name starts with a dot, so the normal `nsh test .` never enters
it and needs no window.

Each picture is the full window at 1440 x 900 points (2880 x 1800 pixels at 2x),
so the set has one size and one scale. The data is `desktop/demo.ts`, the app's
synthetic demo. The window starts without an export, so no snapshot, runner,
model or network is involved, and every run has the same content.

| File | Flow | What it shows |
| --- | --- | --- |
| `01-nodes.png` | `01-nodes` | **The fleet at a glance.** **Nodes** in the light appearance, no export open: the first-run state, with the synthetic demo behind its fabricated-data notice, one reachable runner and one that needs attention. This is the hero picture. |
| `02-jobs.png` | `02-jobs` | **Jobs**: one Unknown run without verified evidence, and one Completed run with it and a pending delivery. Each run names the runner that owns it, so the page reads as one runner's work. |
| `03-schedules.png` | `03-schedules` | **Schedules**: a blocked weekly schedule with its timing policies, and a finished one-off. |
| `04-nodes-dark.png` | `04-nodes-dark` | **The same fleet view at night.** `desktop/App.dark.tsx` mounts the app and sets the appearance the Apple theme already has. |

The page list on the left is the app's sidebar; it is in every picture.

## What is not in the set

Two views of the app are left out on purpose, because they leave most of the
window blank and read as an unfinished page in a tour:

- **Routing.** The page holds one card of three lines in the demo, so 69% of the
  frame below it is empty. Where work goes is still visible in `02-jobs.png`:
  every run names the runner that owns it.
- **One runner alone.** The app has no node page and no filter by runner, so the
  only view of a single runner is its row on **Nodes** and the runner named on
  its jobs. A close-up of one runner leaves more of the window blank than the
  Routing page does.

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
