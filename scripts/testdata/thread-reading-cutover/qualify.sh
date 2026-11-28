#!/usr/bin/env bash
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
work=$(mktemp -d "${TMPDIR:?}/reading-cutover.XXXXXX")
trap 'rm -rf -- "$work"' EXIT
export GOWORK=off
mkdir "$work/consumer" "$work/live"
cd "$work/consumer"
go mod init example.com/reading-cutover
cp "$repo/scripts/testdata/thread-reading-cutover/writer.go" main.go
go get github.com/floegence/floret/v7@v7.135.1
go mod tidy
test "$(go list -m -f '{{.Version}}' github.com/floegence/floret/v7)" = v7.135.1
test -z "$(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all)"
live="$work/live/threads.sqlite"
thread=$(go run -mod=readonly . "$live")
cd "$repo"
go build -tags floret_layout_cutover -o "$work/operator" ./scripts/testdata/thread-member-cutover
python3 scripts/testdata/thread-member-cutover/snapshot.py "$live" "$work/source"
"$work/operator" prepare-nodes "$work/source/threads.sqlite" "$work/stage"
"$work/operator" install "$live" "$work/stage"
"$work/operator" verify-window "$live" "$thread"
cd "$work/consumer"
cp "$repo/scripts/testdata/thread-catalog-fence/member-writer.go" main.go
go run -mod=readonly . "$work/control.sqlite" "$live"
