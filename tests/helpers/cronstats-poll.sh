#!/bin/sh
# Copyright (c) Valkey Contributors
# SPDX-License-Identifier: BSD-3-Clause
#
# Run on Linux with GDB, an unoptimized server (make OPTIMIZATION=-O0),
# valkey-cli and the test modules (make -C tests/modules). From the repo root:
#   tests/helpers/cronstats-poll.sh [path/to/debug/src]
# The optional src directory must contain the binary and matching cronstats.c.
set -eu
root=$(pwd)
src=$(cd "${1:-src}" && pwd)
export cli="$root/src/valkey-cli"
reduce=$(awk '/for .*first -= s->hist/ {print NR}' "$src/cronstats.c")
: "${reduce:?cannot locate the first-bucket reduction}"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"

cat > schedule.gdb <<'GDB'
set pagination off
set confirm off
set breakpoint pending on
tbreak stagedMain
run
shell ("$cli" -s server.sock --raw do_bg_rm_call info.get_after_reset cronstats cron_sl_poll > row && "$cli" -s server.sock shutdown nosave) &
tbreak do_bg_rm_call
continue

# Catch the first poll after the reader is created, and the first instruction
# of its reduction. Either thread may arrive first after beforeSleep unlocks.
tbreak pollerGetNextBatch thread 1
eval "tbreak cronstats.c:%d if j == CRON_JOB_SL_POLL && $_thread != 1", $reduce
continue
set scheduler-locking on
if $_thread == 1
    # do_bg_rm_call started the newest thread. Let it reset and render while
    # main is parked inside the timed poll, before it can publish this turn.
    set $reader = 0
    thread apply all -q set $reader = $_thread > $reader ? $_thread : $reader
    eval "thread %d", $reader
    continue
else
    set $reader = $_thread
    thread 1
    continue
    eval "thread %d", $reader
end
printf "GIL-owning reader at sl_poll reduction: first=%llu\n", first
if j != CRON_JOB_SL_POLL || first != 0
    quit 1
end
thread 1
# Advance the real poll clock past bin zero, even for a nonblocking poll.
shell sleep 0.01
# The old publisher records before relocking and the fixed one after. Capture
# this poll at the actual recorder in either order, without changing the data.
set $poll_us = 0
tbreak cronStatsRecord thread 1 if job == CRON_JOB_SL_POLL
commands
    silent
    set $poll_us = us
    continue
end
tbreak moduleAcquireGIL thread 1
continue
printf "Poll completed; main is about to acquire the GIL. Published calls=%llu\n", cron_calls[CRON_JOB_SL_POLL]
set scheduler-locking off
continue
printf "Measured staged poll: %llu us\n", $poll_us
if $poll_us < 2
    quit 1
end
GDB

"$src/valkey-server" --version
timeout 60 "${GDB:-gdb}" -q -nx -batch --return-child-result -ex "set \$reduce = $reduce" -x schedule.gdb \
    --args "$src/valkey-server" --port 0 --unixsocket server.sock --save '' \
    --io-threads 2 --io-threads-fast-path yes --io-threads-strict-offload yes --io-threads-epoll-thread no \
    --loadmodule "$root/tests/modules/blockedclient.so" --loadmodule "$root/tests/modules/infotest.so"
actual=$(cat row)
echo "cron_sl_poll:$actual"
expected=$(awk 'BEGIN {printf "calls=0,usec=0,max_usec=0,hist=0"; for (i=1; i<25; i++) printf "/0"}')
if [ "$actual" != "$expected" ]; then
    echo "Expected cron_sl_poll:$expected" >&2
    exit 1
fi
echo 'Complete zero row matched.'
