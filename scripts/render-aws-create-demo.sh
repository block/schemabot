#!/usr/bin/env bash
# Render assets/aws-create-demo.gif, the aws create animation in docs/aws.md.
#
# It builds TestAWSCreateDemo (pkg/cmd/commands/aws_demo_test.go) into a
# binary that draws the production wizard, plan and step list from
# fictional data, then records it with vhs (https://github.com/charmbracelet/vhs).
# Nothing reaches AWS.
set -euo pipefail

root=$(git rev-parse --show-toplevel)
cd "$root"
command -v vhs >/dev/null || { echo "install vhs: brew install vhs" >&2; exit 1; }
go test -c -tags awsdemo -o bin/aws-create-demo ./pkg/cmd/commands
vhs assets/src/aws-create-demo.tape
rm -f bin/aws-create-demo
ls -l assets/aws-create-demo.gif
