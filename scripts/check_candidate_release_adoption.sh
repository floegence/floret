#!/usr/bin/env bash
set -euo pipefail

readonly module_path="github.com/floegence/floret/v7"
readonly repository_root=$(git rev-parse --show-toplevel)

[[ $# == 0 || ( $# == 1 && $1 == --working-tree ) ]] || { echo 'usage: check_candidate_release_adoption.sh [--working-tree]' >&2; exit 2; }
if [[ $# == 0 && -n $(git status --porcelain --untracked-files=all) ]]; then
  printf 'candidate release adoption: worktree must be clean; the gate packages committed HEAD only\n' >&2
  exit 1
fi

readonly adoption_root=$(mktemp -d "${TMPDIR:-/tmp}/floret-v7-candidate.XXXXXX")
cleanup() {
  chmod -R u+w "${adoption_root}" 2>/dev/null || true
  rm -rf -- "${adoption_root}"
}
trap cleanup EXIT

tree=$(git rev-parse 'HEAD^{tree}')
if [[ ${1:-} == --working-tree ]]; then
  tree=$(export GIT_INDEX_FILE="$adoption_root/source.index"; git read-tree HEAD; git add -A -- .; git write-tree)
fi
printf 'candidate release adoption: base=%s packaged tree=%s\n' "$(git rev-parse HEAD)" "$tree"
readonly version="v7.159.3-candidate.${tree:0:16}"

readonly proxy_root="${adoption_root}/proxy"
readonly version_dir="${proxy_root}/${module_path}/@v"
mkdir -p "${version_dir}" "${adoption_root}/consumer"
git archive --format=zip --prefix="${module_path}@${version}/" "$tree" -o "${adoption_root}/archive.zip"
# IMPORTANT: Module zip hashes include file names. Raw git archives also contain
# directory entries, making their HashZip differ from the extracted HashDir.
# Keep committed file bytes unchanged and omit only those directory entries.
python3 - "${adoption_root}/archive.zip" "${version_dir}/${version}.zip" <<'PYZIP'
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1]) as source, zipfile.ZipFile(sys.argv[2], "w") as target:
    for entry in source.infolist():
        if not entry.is_dir():
            target.writestr(entry, source.read(entry))
PYZIP
cp "${repository_root}/go.mod" "${version_dir}/${version}.mod"
printf '{"Version":"%s","Time":"1970-01-01T00:00:00Z"}\n' "${version}" >"${version_dir}/${version}.info"
printf '%s\n' "${version}" >"${version_dir}/list"
if [[ -n ${FLOEGENCE_TEST_ARTIFACTS:-} ]]; then
  export_dir="$FLOEGENCE_TEST_ARTIFACTS/floret-candidate"
  mkdir "$export_dir"
  cp "$version_dir/$version".{info,mod,zip} "$version_dir/list" "$export_dir/"
  printf 'base=%s\ntree=%s\n' "$(git rev-parse HEAD)" "$tree" > "$export_dir/source.txt"
  (cd "$export_dir" && shasum -a 256 "$version".{info,mod,zip} list source.txt > SHA256SUMS)
fi

# Resolve go.mod's exact toolchain before isolating module and build caches.
readonly toolchain_root=$(go env GOROOT)
export PATH="${toolchain_root}/bin:${PATH}"
export GOTOOLCHAIN=local
export GOWORK=off
export GO111MODULE=on
readonly upstream_proxy=$(go env GOPROXY)
if [[ -z ${upstream_proxy} || ${upstream_proxy} == "off" || ${upstream_proxy} == "direct" ]]; then
  printf 'candidate release adoption: GOPROXY must contain an upstream proxy for transitive dependencies\n' >&2
  exit 1
fi
export GOPROXY="file://${proxy_root},${upstream_proxy}"
export GOSUMDB=off
export GOPATH="${adoption_root}/gopath"
export GOMODCACHE="${adoption_root}/modcache"
export GOCACHE="${adoption_root}/buildcache"
mkdir -p "${GOPATH}" "${GOMODCACHE}" "${GOCACHE}"

cd "${adoption_root}/consumer"
go mod init example.com/floret-v7-candidate-adoption
cp "${repository_root}/scripts/testdata/v7_adoption_test.go" adoption_test.go
cp "${repository_root}/scripts/testdata/v7_google_interactions_adoption_test.go" google_interactions_adoption_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/compact_ask_user_external_test.go" > compact_ask_user_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/user_input_policy_external_test.go" > user_input_policy_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_message_edit_external_test.go" > thread_message_edit_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_steering_commands_external_test.go" > thread_steering_commands_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_summary_page_external_test.go" > thread_summary_page_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_steering_tools_external_test.go" > thread_steering_tools_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_turn_failure_external_test.go" > thread_turn_failure_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_turn_request_external_test.go" > thread_turn_request_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/stream_stop_external_test.go" > stream_stop_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/thread_output_external_test.go" > thread_output_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/goal_argument_validation_external_test.go" > goal_argument_validation_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/openai_model_metadata_test.go" > openai_model_metadata_test.go
sed 's/package tools_test/package adoption_test/' "${repository_root}/tools/preparation_error_external_test.go" > preparation_error_test.go
mkdir -p testdata
cp -R "${repository_root}/runtime/testdata/retained-prefix" testdata/
cp "${repository_root}/scripts/testdata/historical_retained_prefix_test.go" historical_retained_prefix_test.go
cp -R "${repository_root}/provider/testdata/responses-history-v7.98.0" testdata/
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/responses_history_test.go" > responses_history_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/responses_output_test.go" > responses_output_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/anthropic_protocol_test.go" > anthropic_protocol_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/moonshot_test.go" > moonshot_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/current_models_test.go" > current_models_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/model_image_test.go" > model_image_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/media_capacity_test.go" > media_capacity_test.go
sed 's/package provider_test/package adoption_test/' "${repository_root}/provider/failure_details_test.go" > failure_details_test.go
cp "${repository_root}/scripts/testdata/historical_compaction_test.go" historical_compaction_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_host_work_test.go" > historical_host_work_test.go
cp -R "${repository_root}/internal/sessiontree/testdata/host-work-v7.102.0" historical-host-work
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_late_retry_test.go" > historical_late_retry_test.go
cp -R "${repository_root}/runtime/testdata/late-work-v7.129.1" testdata/
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_pending_activity_test.go" > historical_pending_activity_test.go
cp -R "${repository_root}/internal/sessiontree/testdata/pending-activity-v7.107.4" historical-pending-activity
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_tool_names_test.go" > historical_tool_names_test.go
cp -R "${repository_root}/internal/sessiontree/testdata/tool-names-v7.107.9" historical-tool-names
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_correction_test.go" > historical_correction_test.go
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/deepseek_argument_correction_test.go" > deepseek_argument_correction_test.go
cp -R "${repository_root}/internal/sessiontree/testdata/tool-correction-v7.69.1" historical-correction
sed 's/package runtime_test/package adoption_test/' "${repository_root}/runtime/historical_deepseek_retry_test.go" > historical_deepseek_retry_test.go
cp -R "${repository_root}/internal/sessiontree/testdata/deepseek-retry-v7.107.2" historical-deepseek-retry
mkdir historical-compaction
for fixture in "${repository_root}"/internal/sessiontree/testdata/compaction-v*; do
  cp -R "${fixture}" historical-compaction/
done
go get "${module_path}@${version}"
go mod tidy
go mod verify
GOFLAGS=-mod=readonly go test ./...
"${repository_root}/scripts/check_logical_storage_fence.sh" "${version}"

if [[ -n $(go list -m -f '{{if .Replace}}{{.Path}}{{end}}' all) ]]; then
  printf 'candidate release adoption: consumer resolved a replacement module\n' >&2
  exit 1
fi
readonly resolved_version=$(go list -m -f '{{.Version}}' "${module_path}")
if [[ ${resolved_version} != "${version}" ]]; then
  printf 'candidate release adoption: resolved %s, want %s\n' "${resolved_version}" "${version}" >&2
  exit 1
fi

printf 'candidate release adoption: blank module passed against %s tree %s without workspace, replace, or sibling wiring\n' "${version}" "$tree"
