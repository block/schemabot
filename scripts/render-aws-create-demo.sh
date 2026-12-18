#!/usr/bin/env bash
# Render assets/aws-create-demo.gif, the aws create animation in docs/aws.md,
# and assets/aws-create-steps.png, its still of the step list.
#
# It builds TestAWSCreateDemo (pkg/cmd/commands/aws_demo_test.go) into a
# binary that draws the production wizard, plan and step list from
# fictional data, and records it with vhs (https://github.com/charmbracelet/vhs)
# in the terminal colors of assets/src/terminal-theme.js.
# scripts/render-aws-create-demo.cjs then draws each frame inside
# assets/src/aws-create-demo.html, so the animation looks like every other
# CLI GIF. Nothing reaches AWS.
#
# Requires vhs, node with Playwright (NODE_PATH can point to an install),
# and ImageMagick.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"
command -v vhs >/dev/null || { echo "install vhs: brew install vhs" >&2; exit 1; }
command -v node >/dev/null || { echo "install node, which reads the shared terminal colors and draws the page" >&2; exit 1; }
command -v magick >/dev/null || { echo "install ImageMagick: brew install imagemagick" >&2; exit 1; }

# vhs takes a theme as JSON: the sixteen ANSI colors by name, and the
# background, foreground, selection and cursor.
theme=$(node -e '
const fs = require("fs"), vm = require("vm");
const page = { window: {}, document: { documentElement: { style: { setProperty() {} } } } };
vm.runInNewContext(fs.readFileSync(process.argv[1], "utf8"), page);
const t = page.window.terminalTheme;
const names = ["black", "red", "green", "yellow", "blue", "magenta", "cyan", "white"];
const theme = { name: "SchemaBot", background: t.background, foreground: t.foreground, selection: t.selection, cursor: t.accent };
names.forEach((name, i) => {
  theme[name] = t.ansi[30 + i];
  theme["bright" + name[0].toUpperCase() + name.slice(1)] = t.ansi[90 + i];
});
console.log(JSON.stringify(theme));
' assets/src/terminal-theme.js)

# vhs reads only files named .tape, and writes each frame as a PNG into a
# directory whose name ends in a slash.
work=$(mktemp -d "${TMPDIR:-/tmp}/aws-create-demo.XXXXXX")
trap 'rm -rf "$work" bin/aws-create-demo' EXIT
{
  echo "Output \"$work/frames/\""
  echo "Set Theme $theme"
  cat assets/src/aws-create-demo.tape
} > "$work/aws-create-demo.tape"

go test -c -tags awsdemo -o bin/aws-create-demo ./pkg/cmd/commands
vhs "$work/aws-create-demo.tape"
node scripts/render-aws-create-demo.cjs "$work/frames" bin/aws-create-steps.png
