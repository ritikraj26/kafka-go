#!/usr/bin/env bash
# Broker demo commands and focused tests.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
PROJECT_ROOT="$SCRIPT_DIR"
GO_CMD="${GO_BIN:-go}"
cd "$PROJECT_ROOT"

usage() {
  cat <<'HELP'
Usage: ./demo.sh COMMAND

Commands:
  check         Check Go and the demo's ports (19092-19094).
  demo          Build and run the existing automatic three-broker demo.
  recovery      Test fresh-process recovery and TCP Produce/Fetch recovery.
  replication   Check durable follower progress and a failed follower write.

Additional checks:
  storage       Segment rolling, index lookup/failure, directory Sync, corruption.
  acks          Minimum ISR, current ISR, timeouts and retained appends.
  tests         Run all four focused test groups above; not the whole repo suite.
  flow          Run demo, recovery and replication with pauses between commands.
  help          Show this list. No command also shows help.

Run from any directory using the script's absolute path if needed.
GO_BIN=/path/to/go can select a particular Go executable.

The existing demo runs ALL its stages, including consumer groups and failover.
It deletes its own broker-data directory on exit. This runner retains a transcript.
It does not use run.sh, seed existing data, or stop other processes.
HELP
}

heading() { printf '\n=== %s ===\n\n' "$1"; }

run() {
  printf '$'
  printf ' %q' "$@"
  printf '\n'
  "$@"
}

require_go() {
  if ! command -v "$GO_CMD" >/dev/null 2>&1; then
    printf 'Go was not found: %s\n' "$GO_CMD" >&2
    printf 'Enable Go in this terminal, or set GO_BIN=/path/to/go. go.mod requires Go 1.26.0.\n' >&2
    return 127
  fi
}

check_demo_ports() {
  local port busy=0
  if ! command -v lsof >/dev/null 2>&1; then
    printf 'lsof is unavailable; the demo itself will report any port-bind failure.\n'
    return 0
  fi
  for port in 19092 19093 19094; do
    if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
      printf 'Demo port %s is already in use:\n' "$port" >&2
      lsof -nP -iTCP:"$port" -sTCP:LISTEN >&2 || true
      busy=1
    fi
  done
  if [[ "$busy" -ne 0 ]]; then
    printf 'Stop the old demo/listener yourself before running demo. Tests use isolated ports.\n' >&2
    return 1
  fi
}

check() {
  heading 'Preflight'
  printf 'Project: %s\n' "$PROJECT_ROOT"
  run "$GO_CMD" version
  printf 'Module toolchain requirement: Go 1.26.0.\n'
  check_demo_ports
  printf '\nPreflight completed. First build/test runs may download dependencies.\n'
}

demo() {
  local run_dir binary transcript broker_id
  heading 'Existing automatic TCP broker demo'
  check_demo_ports
  run_dir="$(mktemp -d "${TMPDIR:-/tmp}/kafka-demo.XXXXXX")"
  binary="$run_dir/broker-demo"
  transcript="$run_dir/demo-output.log"
  printf 'Fresh build and transcript directory: %s\n' "$run_dir"
  printf 'This harness also runs consumer groups and simulated listener failover.\n'
  printf 'Its broker-data directory is temporary and deleted when it exits.\n\n'
  run "$GO_CMD" build -o "$binary" ./cmd/demo
  if "$binary" 2>&1 | tee "$transcript"; then
    :
  else
    printf '\nDemo exited unsuccessfully. Transcript: %s\n' "$transcript" >&2
    return 1
  fi

  # The existing harness can report failures and still exit with status zero.
  if grep -Fq '✘' "$transcript"; then
    printf '\nThe demo reported a failed step. Review: %s\n' "$transcript" >&2
    return 1
  fi
  if ! grep -Fq 'DEMO COMPLETE' "$transcript"; then
    printf '\nThe demo did not reach its completion marker. Review: %s\n' "$transcript" >&2
    return 1
  fi
  # Its current scenario writes two initial records. Check every replica,
  # rather than treating an advanced HW alone as proof all three caught up.
  for broker_id in 1 2 3; do
    if ! grep -Eq "Broker ${broker_id} LEO:[[:space:]]+2([[:space:]]|$)" "$transcript"; then
      printf '\nExpected initial Broker %s LEO=2 was not reported. Review: %s\n' "$broker_id" "$transcript" >&2
      return 1
    fi
  done
  if ! grep -Eq 'High Watermark:[[:space:]]+2([[:space:]]|$)' "$transcript"; then
    printf '\nExpected initial HW=2 was not reported. Review: %s\n' "$transcript" >&2
    return 1
  fi
  if ! grep -Fq 'New leader elected:' "$transcript" || ! grep -Fq 'Produce to new leader' "$transcript"; then
    printf '\nThe automatic harness did not confirm its failover stage. Review: %s\n' "$transcript" >&2
    return 1
  fi
  printf '\nDemo completed without reported failed steps. Transcript: %s\n' "$transcript"
}

recovery() {
  heading 'Recovery in a fresh process'
  printf 'Separate write/read subprocesses share a temporary directory; recover topic identity, three values and LEO=3.\n'
  run "$GO_CMD" test ./internal/metadata \
    -run '^TestPersistentTopicSurvivesProcessRestart$' -v -count=1 -timeout=90s
  heading 'TCP Produce, reload stored state, then TCP Fetch'
  printf 'This second test recreates the metadata manager within the test process.\n'
  run "$GO_CMD" test ./internal/network \
    -run '^TestIntegration_ProduceRestartFetch$' -v -count=1 -timeout=90s
}

replication() {
  heading 'Follower persistence, progress and write failure'
  printf 'First Fetch persists data; a subsequent Fetch advances HW. A failed write retains LEO/HW and fences further replica writes.\n'
  run "$GO_CMD" test ./internal/replication \
    -run '^(TestFollowerFetchPersistsBeforeAdvancingProgress|TestFollowerWriteFailureDoesNotAdvancePosition)$' \
    -v -count=1 -timeout=90s
}

storage() {
  heading 'Segment rolling, index lookup and storage failures'
  printf 'Controlled tests cover rolling, locating offsets, directory-Sync fencing, index-write failures and preserved damaged logs.\n'
  run "$GO_CMD" test ./internal/metadata \
    -run '^(TestSegmentRolling|TestSeekToOffset|TestRolledSegmentDirectoryFailureFencesLeader|TestIndexRecoveryWriteFailuresPreserveAcknowledgedLog|TestRecoveryPreservesDamagedLogs)$' \
    -v -count=1 -timeout=90s
}

acks() {
  heading 'Acknowledgements and ISR requirements'
  printf 'Check admission, waiting for the current ISR, ISR changes, timeout-after-append and follower disk failure.\n'
  run "$GO_CMD" test ./internal/metadata \
    -run '^(TestProduceMinimumISRBeforeAppend|TestProduceWaitsForAllCurrentISRNotJustMinimum|TestProduceISRChangeWakesWaiters|TestProduceTimeoutKeepsAppendedRecords|TestFollowerDiskFailureFailsPendingAcknowledgement)$' \
    -v -count=1 -timeout=90s
}

flow() {
  local answer
  if [[ ! -t 0 ]]; then
    printf 'flow requires an interactive terminal. Run individual commands or tests instead.\n' >&2
    return 2
  fi
  printf 'Press Enter to run the existing automatic broker demo: '
  read -r answer
  demo
  printf '\nPress Enter to run recovery checks: '
  read -r answer
  recovery
  printf '\nPress Enter to run replication checks: '
  read -r answer
  replication
  printf '\nFlow complete. Additional checks: storage, acks, tests.\n'
}

if [[ $# -gt 1 ]]; then usage >&2; exit 2; fi
mode="${1:-help}"
case "$mode" in
  help|-h|--help) usage; exit 0 ;;
  check|demo|recovery|replication|storage|acks|tests|flow) require_go ;;
  *) printf 'Unknown command: %s\n\n' "$mode" >&2; usage >&2; exit 2 ;;
esac
case "$mode" in
  check) check ;;
  demo) demo ;;
  recovery) recovery ;;
  replication) replication ;;
  storage) storage ;;
  acks) acks ;;
  tests) recovery; replication; storage; acks ;;
  flow) flow ;;
esac
