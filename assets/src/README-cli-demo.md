# CLI guide animations

These GIFs illustrate operator workflows using fictional data passed
through the production Go templates and interactive `commands.WatchModel`:

- `cli-plan-apply.gif`: inspect an index plan, confirm with yes, and follow an apply to completion
- `cli-ops.gif`: list databases, pull a live schema with lint findings, show the running changes above the latest finished ones, then follow engine logs through completion
- `cli-cutover.gif`: finish copying, wait for the swap, and press Enter to run the cutover
- `cli-mysql-throttle.gif`: see a commit-latency throttle pause the copy, read the labeled docs link, and watch the copy resume
- `cli-rollback.gif`: review the DDL to restore an index, confirm with yes, then follow the new apply to completion
- `cli-stop.gif`: press s through the real handler, await Stopped, then start and follow the resumed change to completion
- `cli-vitess.gif`: create a deploy request, deploy with Enter, follow four shards, and close the revert window
- `cli-multi-target.gif`: apply an index to an environment with four targets, follow their parallel copies, and watch each run its cutover as its copy finishes
- `cli-target.gif`: apply the same index to one target with `--target` and follow it to completion
- `cli-multi-target-stop.gif`: press **s** to stop the four-target rollout part-way, then run `start` and follow every stopped target from its checkpoint to completion
- `cli-freeze.gif`: freeze production, confirm an apply that the freeze refuses with nothing started, then lift the freeze

They are template-based illustrations, not recordings of a live database.
Commands are typed by the renderer, long operations are compressed, and the
frames show selected output views. The guide also includes text examples so
readers can copy commands and read output without watching an animation.

## Regenerate

From the repository root, generate the output with the current templates:

```sh
go test ./pkg/cmd/docdemo -run TestCLIDemos -count=1 -args -docdemo.out "$PWD/assets/src/cli-demo.json"
```

The throttle scenario enables the production terminal hyperlink helper, matching
the labeled links in `list-plans` and `status`. Plain output prints the full URL.

The test writes a JSON array of scenarios to that file. It uses a
loopback-only HTTP fixture to feed typed progress responses through
the real API client and interactive model. It does not connect to a database
or an external service. The fixture verifies the Enter, Esc, and stop handlers,
including the target of control requests and disabled controls during cutover.
The apply confirmation text comes from the command source. Without
`-docdemo.out`, the unit tests run the same scenarios and check them.

With Playwright, its Chromium browser (or local Chrome), and ImageMagick
available, render the GIFs:

```sh
node scripts/render-cli-demo.cjs
```

The renderer reports the duration, byte size, and temporary frame directory
for each GIF. It rejects frames with overflowing output. Set `CHROME` to a
browser executable if needed; `NODE_PATH` can point to an existing Playwright
installation. The HTML, JSON, and generator are all kept here so the output
can be refreshed when CLI templates change. OSC 8 terminal links render blue
and underlined in the recording so their labels remain recognizable as links.

Review a plan frame, the fleet table, the throttle reason and ETA, the waiting
state, and the completed state after rendering. Check the GIFs at README
width as well as their native size (1100 × 670, 1100 × 740 for the plan, shard, rollback, and single-target views, 1100 × 820 for the multi-target and freeze views, or 1100 × 960 for the fleet view). Keep the rendering method and timing choices documented here.

Pass a scenario name, such as `cli-vitess`, as the renderer’s first argument
to refresh only that GIF. The PlanetScale fixture checks Enter against start
and skip-revert requests, and checks that **c** sends the cancel request for
the apply.

The operations animation runs `LogsCmd` against a loopback logs response, including its real follow prompt and colored formatter. The fixture ends the tail on its first poll, once the initial window has printed; no external logs are fetched. Log messages match the queue event, Spirit runner output, and replica throttler. Selected batches arrive at compressed intervals, with the most recent 14 terminal lines kept in view as the tail scrolls.

The inventory uses the real databases command against a loopback fixture. The status fixture totals 500 changes and renders the default 20 rows, shown together in a stationary view.

The fleet pull view enables the production interactive color setting and shows the entire result in one frame. Each fleet command finishes typing, then pauses briefly before output appears.

All animations render at 12 frames per second. Chrome can antialias an edge, such as the terminal's rounded corner, slightly differently from one screenshot to the next, so the encoder compares frames with a 2% color fuzz; without it, that invisible difference turns unchanged frames into full ones and multiplies the GIF's size. The cutover copy advances in five-point steps, with brief holds for interactive controls.

The rollback illustration restores a removed index, which can require a row copy; the index drop in the text-only declined example can finish through native MySQL DDL. The rollback scenario runs `RollbackCmd` with both no and yes against a loopback fixture. It checks the source apply, target environment, request order, lock target, reviewed plan ID, and that the safe rollback carries no unsafe consent. Declining must issue no lock or apply request. The accepted command runs with `Watch: true`, opens its watcher automatically, and polls the new apply ID through 25%, 100%, and completion. Production watcher views provide the selected animation frames. No database is contacted. The preview and submitted output are separate selected terminal views, with input echo added for the animation.

The rollback command runs in a child process whose input and output are a terminal supplied by `scripts/cli-demo-tty.py` (Python 3 standard library), since the watcher follows progress as log lines unless both are a terminal. This exercises the actual automatic Bubble Tea startup after confirmation, including its completion exit. The fixture rejects a wrong apply ID, unexpected requests, or polling after completion. The helper has a bounded runtime and never opens the user's terminal.

Rollback previews use the production boxed context and dialect-aware SQL formatting. A canonical comparison preserves identifiers and literal values when a display transformation would change them. All remaining scenarios use production SQL highlighting; the operations pull view retains the multiline schema supplied by the engine.

The multi-target scenarios run `ApplyCmd` in the same child process as the rollback, once for the whole environment and once with `--target shop-002`, against a loopback fixture for a deployment that lists four targets. The fixture checks the request order, that the plan and apply both carry the client's rollout capability, that the narrowed apply names the member its plan was made for, and that no apply defers cutover. It scripts the automatic watcher's polls through completion. The selected watcher frames render the production view with each target at its own progress under the default `parallel` cutover policy, including a target cutting over while the others still copy. Both scenarios label the terminal `shop · production`. The stop scenario presses **s** in the real watcher against a fixture that checks exactly one `POST /api/stop` for the apply and environment, and renders the stopped rollout the fixture then reports. It runs `StartCmd` in a child process against a fixture that returns the stopped rollout, checks `POST /api/start`, and polls the resumed copies through completion. The PTY helper sends no input to that child, since the watcher would read it as key presses.
