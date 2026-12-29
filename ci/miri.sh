#!/bin/bash
# Run the tests under Miri, an interpreter that finds undefined behaviour in
# unsafe code: use of pointers that something made invalid, data races, memory
# that is not initialised or never freed. It also lets loads return the older
# values that the memory model allows, so it finds lost wake-ups that hardly
# ever happen on x86.
#
# Miri has no io_uring, and only some of the other system calls (see `raw6`
# in src/sys/linux.rs). These tests need no more than that. It is slow, so
# they run in groups at the same time, and repeat things less often.
#
# Needs: rustup toolchain install nightly --component miri,rust-src
set -u
cd "$(dirname "$0")/.."
export MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-permissive-provenance ${MIRIFLAGS:-}"

groups=(
  "--lib"
  "--test coordination --test task_refs"
  "--test runtime --test sync"
  "--test no_panic --test stress --test balanced"
)
cargo +nightly miri test ${groups[*]} --no-run || exit 1

logs=$(mktemp -d)
pids=()
for i in "${!groups[@]}"; do
  # Not quoted: each group is several arguments.
  cargo +nightly miri test ${groups[$i]} >"$logs/$i" 2>&1 &
  pids+=($!)
done
failed=0
for i in "${!groups[@]}"; do
  wait "${pids[$i]}" || failed=1
  cat "$logs/$i"
done
rm -r "$logs"
exit $failed
