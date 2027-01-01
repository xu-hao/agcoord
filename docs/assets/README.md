# Asset sources

[`agcoord-gourd-mascot.png`](agcoord-gourd-mascot.png) is the selected 1254 × 1254 transparent
RGBA gourd mascot used by the root README. It depicts a double-lobed golden bottle gourd with
a curled green stem and one leaf in a restrained naturalist botanical style. Keep
that canonical path stable so README and package-description URLs do not change.

## Generation record

- Date: 2026-08-30
- Tool: OpenAI built-in image generation, edit mode
- Reference: the preceding mascot at the same canonical path
- SHA-256: `290b63a00c6e291741700f193a8b8fece2cf6654a8d74fdad2f7ffd18c44e6fd`
- Prompt (verbatim):

```text
Use case: logo-brand
Asset type: open-source developer tool mascot/emblem, transparent PNG
Primary request: Redesign the referenced yellow gourd as a sophisticated naturalist botanical mark with absolutely no face or anthropomorphic features.
Input image: identity reference; preserve the recognizable double-lobed bottle-gourd silhouette, curled green stem, single leaf, and warm golden-yellow body.
Style/medium: refined vintage botanical plate meets contemporary screen print; restrained etched contour and subtle stippled texture, crisp enough for a software README.
Composition: centered upright full gourd, leaf balanced to the upper right, generous transparent margin, square canvas.
Palette: ochre gold, muted amber, deep forest and olive green, dark umber linework.
Constraints: no eyes, mouth, facial marks, arms, hands, legs, feet, pose, blush, text, letters, badge border, scene, drop shadow, watermark, or extra objects; genuinely transparent background; legible at 240 pixels.
```

Any later replacement must retain its editable source or generation record,
license/provenance, and accessible description here rather than silently overwriting the
published identity.

## Terminal UI screenshots

[`agcoord-tui.svg`](agcoord-tui.svg) is the jobs view of `agc tui`, which the root README and the
Terminal UI section of the [coordinator guide](../coordinator.md#terminal-ui) show, and
[`agcoord-tui-utilization.svg`](agcoord-tui-utilization.svg) is its utilization view (`u`), which
the [utilization view](../coordinator.md#utilization-view) section shows. Each is an SVG that
Textual exported from the real application, so the text is selectable and it renders at any
size. Keep the canonical paths stable so the README URL does not change.

[`tui-snapshot.json`](tui-snapshot.json) is the kept generating snapshot: a synthetic,
credential-free answer in the broker's snapshot shape with neutral repository, agent, label, and
branch names and fixed timestamps. Regenerate both images from the current `agc tui` with one
command, from a checkout with the package installed:

```bash
env -u NO_COLOR python docs/assets/export_tui_screenshots.py
```

[`export_tui_screenshots.py`](export_tui_screenshots.py) starts the application against that
snapshot and a separate synthetic broker history (no broker, credentials, or network), drives
it through Textual's test pilot, and
overwrites the two SVGs next to it; `--output-dir` writes them elsewhere and `--snapshot` reads
another snapshot. `--width` and `--height` set the terminal size. The history fixture in the
exporter supplies two-second observations over five minutes with rises, falls, and observed
zero; the final observation matches the current snapshot. The export command clears `NO_COLOR`
so the canonical assets retain the application palette. Rerun it whenever the layout of either view changes, update the record below,
and edit the snapshot rather than the SVG to change their content. Rerunning on the same
Textual release writes identical files.

### Generation record

- Date: 2027-01-01
- Tool: Textual 8.2.8, `App.save_screenshot` inside `App.run_test(size=(100, 24))`, driving
  `agcoord.tui.build_app` from AGCoord 0.23 with `tui-snapshot.json` served by an in-memory
  client; the jobs image presses `down` once to select the second row, and the utilization
  image then presses `u` and `down` to select local CPU and its recorded allocation graph
- Command: `env -u NO_COLOR python docs/assets/export_tui_screenshots.py`
- Content: repositories `github.com/acme/api` and `github.com/acme/web`; agents `claude-a`,
  `claude-c`, and `codex-b`; rows `land-8c1f2a9d4e07` (gating, `local`), `check-5d2e77b1c3a9`
  (running, `local`), `check-3c9e8d7f6a51` (running, `gcp-batch`), `full-0a3b6c9d2e5f` and
  `check-e4f5a6b7c8d9` (queued, `—`), and four terminal rows including `check-7f4c90a1b2e3`
  (`gcp-batch` overflow) and a `stale-main` handback; local capacities `jobs=4`, `cpu=8`,
  `memory=24 GiB`, `tmpfs=8 GiB` plus configured overflow pool `gcp-batch` (`jobs=4`, `cpu=32`,
  `120` CPU-hours/day budget at `$0.04`/CPU-hour, `41.5` used and `10.0` reserved); rows placed
  on `gcp-batch` may run on any runtime that fits and the others are local only; the snapshot
  was captured at `2026-09-05T09:41:12Z`
- SHA-256 of `agcoord-tui.svg`: `a0e21e789284093df63624720257f92c905d21589bd48467de222f2bc8be15fa`
- SHA-256 of `agcoord-tui-utilization.svg`:
  `b7a74653c14db3acce434e7bcde1c66281847649981167712fb4e8472acbdc98`

Any later replacement must retain its editable source or generation record,
license/provenance, and accessible description here rather than silently overwriting the
published identity.
