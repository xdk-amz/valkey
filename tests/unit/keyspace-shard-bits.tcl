# keyspace-shard-bits resolves to an effective value at startup: auto (the default) gives 8 on every
# standalone server whatever io-threads is, cluster mode gives 0, and an explicit value is used as given.
# CONFIG GET reports the configured value and CONFIG REWRITE keeps auto as auto; INFO reports the
# effective value.

proc effective_shard_bits {} {
    return [getInfoProperty [r info fastpath] keyspace_shard_bits]
}

proc configured_shard_bits {} {
    return [lindex [r config get keyspace-shard-bits] 1]
}

start_server {tags {"keyspace-shard-bits" "external:skip"} overrides {io-threads 1}} {
    test {auto with one io-thread resolves to 8} {
        assert_equal {-1} [configured_shard_bits]
        assert_equal {8} [effective_shard_bits]
    }
}

start_server {tags {"keyspace-shard-bits" "external:skip" "tls:skip"} overrides {io-threads 1 io-threads-parallel-writes-min 1}} {
    test {a server started with one io-thread runs writes on the lanes after io-threads is raised} {
        r config set notify-keyspace-events ""
        r config set io-threads 4
        set fd [socket [srv 0 host] [srv 0 port]]
        fconfigure $fd -translation {crlf binary} -blocking 1 -buffering full
        puts -nonewline $fd "*1\r\n\$4\r\nping\r\n"
        flush $fd
        assert_equal {+PONG} [gets $fd]
        wait_for_condition 200 20 {
            [getInfoProperty [r info fastpath] fastpath_clients] >= 1
        } else {
            fail "socket never joined the fast path: [r info fastpath]"
        }
        set before [getInfoProperty [r info fastpath] fastpath_write_lane_entries]
        set buf ""
        for {set i 0} {$i < 400} {incr i} {
            append buf "*3\r\n\$3\r\nset\r\n\$[string length ksb:$i]\r\nksb:$i\r\n\$1\r\nv\r\n"
        }
        puts -nonewline $fd $buf
        flush $fd
        for {set i 0} {$i < 400} {incr i} { assert_equal {+OK} [gets $fd] }
        close $fd
        assert_morethan [getInfoProperty [r info fastpath] fastpath_write_lane_entries] $before
        r select 0
        assert_equal 400 [r dbsize]
    }
}

start_server {tags {"keyspace-shard-bits" "external:skip"} overrides {io-threads 4}} {
    test {auto with several io-threads resolves to 8} {
        assert_equal {-1} [configured_shard_bits]
        assert_equal {8} [effective_shard_bits]
    }

    test {CONFIG REWRITE keeps auto as auto} {
        r config rewrite
        restart_server 0 true false
        assert_equal {-1} [configured_shard_bits]
        assert_equal {8} [effective_shard_bits]
    }
}

start_server {tags {"keyspace-shard-bits" "external:skip"} overrides {io-threads 4 keyspace-shard-bits 0}} {
    test {explicit 0 is honored with several io-threads} {
        assert_equal {0} [configured_shard_bits]
        assert_equal {0} [effective_shard_bits]
    }
}

start_server {tags {"keyspace-shard-bits" "external:skip"} overrides {io-threads 4 keyspace-shard-bits 6}} {
    test {explicit 6 is honored with several io-threads} {
        assert_equal {6} [configured_shard_bits]
        assert_equal {6} [effective_shard_bits]
    }
}

# The commented example in the shipped valkey.conf must be a value the server accepts.
set shipped {}
set fh [open valkey.conf r]
foreach line [split [read $fh] "\n"] {
    if {[regexp {^# keyspace-shard-bits (\S+)$} $line -> v]} { set shipped $v }
}
close $fh
test {the shipped valkey.conf shows a keyspace-shard-bits value that parses} {
    assert_not_equal {} $shipped
    assert {[string is integer -strict $shipped]}
}
start_server [list tags {"keyspace-shard-bits" "external:skip"} overrides [list keyspace-shard-bits $shipped]] {
    test {the shipped valkey.conf keyspace-shard-bits example is the default} {
        assert_equal {-1} [configured_shard_bits]
        assert_equal {8} [effective_shard_bits]
    }
}

# The key-to-table mapping is observable: it decides which keys share a write lane, and so whether a
# multi-key write is split and propagated as MULTI/EXEC, and the order active expiry visits keys. These
# pin both for fixed keys at the default width.

# Main and one IO thread as the two write lanes. staged-main-lane yes keeps main in the lanes even
# when the process has one CPU, where auto would leave the phases to the single IO thread.
proc ksb_lanes {} {
    set info [r info fastpath]
    list [getInfoProperty $info fastpath_workers_open] [getInfoProperty $info staged_main_lane]
}

# The staged event loop uses epoll. Other platforms keep the serial executor and have no write lanes.
if {$::tcl_platform(os) eq "Linux"} {
start_server {tags {"keyspace-shard-bits" "external:skip" "tls:skip" "needs:repl"} overrides {io-threads 2 io-threads-parallel-writes-min 1 staged-main-lane yes repl-ping-replica-period 3600}} {
    test {two-key MSETs on the write lanes keep their replication framing} {
        r config set notify-keyspace-events ""
        # Without two lanes every MSET runs whole on main: that is a missing executor, not a framing result.
        wait_for_condition 250 20 {[ksb_lanes] eq {1 1}} else {
            fail "staged executor unavailable: {IO threads enrolled, main works a lane} is [ksb_lanes], expected {1 1}"
        }
        set repl [attach_to_replication_stream]
        # A named client stays off the fast path, so this observer and the replication tap leave a
        # baseline of zero fast-path clients.
        r client setname ksb-observer
        wait_for_condition 250 20 {
            [getInfoProperty [r info fastpath] fastpath_clients] == 0
        } else {
            fail "no zero fast-path client baseline: [r info fastpath]"
        }
        set fd [socket [srv 0 host] [srv 0 port]]
        fconfigure $fd -translation {crlf binary} -blocking 1 -buffering full
        # The test socket is the only fast-path client: the count goes from 0 to exactly 1.
        puts -nonewline $fd "*1\r\n\$4\r\nping\r\n"
        flush $fd
        assert_equal {+PONG} [gets $fd]
        wait_for_condition 500 20 {
            [getInfoProperty [r info fastpath] fastpath_clients] == 1
        } else {
            fail "socket never joined the fast path: [r info fastpath]"
        }
        # A first write selects DB 0 in the replication stream, so the measured batch starts on a
        # stream that has already selected its database.
        puts -nonewline $fd [format_command set ksb:seed 1]
        flush $fd
        assert_equal {+OK} [gets $fd]
        set before [getInfoProperty [r info fastpath] fastpath_write_lane_entries]
        # Pairs whose two keys share a lane run whole; the others are split into one part per lane.
        set whole {6 10 12 16 24 36 38 40 42 44 46 50 56 62}
        set buf ""
        set expected {{select 0} {set ksb:seed 1}}
        set entries 0
        for {set i 0} {$i < 32} {incr i} {
            set a [expr {2 * $i}]
            set b [expr {2 * $i + 1}]
            append buf [format_command mset key:$a left key:$b right]
            if {$a in $whole} {
                lappend expected "mset key:$a left key:$b right"
                incr entries
            } else {
                lappend expected {multi} "mset key:$a left" "mset key:$b right" {exec}
                incr entries 2
            }
        }
        puts -nonewline $fd $buf
        flush $fd
        for {set i 0} {$i < 32} {incr i} { assert_equal {+OK} [gets $fd] }
        close $fd
        assert_equal {1 1} [ksb_lanes]
        assert_equal $entries [expr {[getInfoProperty [r info fastpath] fastpath_write_lane_entries] - $before}]
        assert_replication_stream $repl $expected
        close_replication_stream $repl
    }
}
}

# Server time in milliseconds.
proc ksb_server_ms {} {
    lassign [r time] sec usec
    expr {$sec * 1000 + $usec / 1000}
}

start_server {tags {"keyspace-shard-bits" "external:skip" "needs:debug" "needs:repl"} overrides {io-threads 1 lazyfree-lazy-expire yes}} {
    test {active expiry visits keys in table order} {
        r config set notify-keyspace-events Ex
        r debug set-active-expire 0
        set rd [valkey_deferring_client]
        $rd psubscribe __keyevent@*__:expired
        $rd read
        set repl [attach_to_replication_stream]
        # One deadline for all eight keys, taken from the server's clock with room for the installs.
        set deadline [expr {[ksb_server_ms] + 2000}]
        set patterns {{select *}}
        for {set i 0} {$i < 8} {incr i} {
            assert_equal {OK} [r set key:$i v PXAT $deadline]
            lappend patterns "set key:$i v PXAT $deadline"
        }
        # Every key was stored before the deadline: a SET PXAT already past returns OK and stores nothing.
        set installed [ksb_server_ms]
        assert {$installed < $deadline}
        assert_equal 8 [r dbsize]
        wait_for_condition 100 50 {[ksb_server_ms] > $deadline} else {
            fail "server clock never passed the deadline $deadline"
        }
        r debug set-active-expire 1
        # Once the database is empty every expired event has been published, so the reads below never wait.
        wait_for_condition 200 50 {[r dbsize] == 0} else {
            fail "active expiry left [r dbsize] keys"
        }
        set order {key:2 key:6 key:4 key:5 key:0 key:1 key:3 key:7}
        set got {}
        foreach k $order {
            lappend got [lindex [$rd read] 3]
            lappend patterns "unlink $k"
        }
        assert_equal $order $got
        assert_replication_stream $repl $patterns
        close_replication_stream $repl
        $rd close
    }
}

# Writes, reads and set operations queued on one connection while io-threads moves 1, 2, 8, 32, 8, 2, 1:
# each step sends a pipeline, changes io-threads before reading any of its replies, then sends a second
# pipeline that reads back the first one and the previous step's keys.
start_server {tags {"keyspace-shard-bits" "external:skip"} overrides {io-threads 1 io-threads-parallel-writes-min 1 staged-main-lane yes}} {
    test {queued commands keep their results while io-threads goes 1 2 8 32 8 2 1} {
        r config set notify-keyspace-events ""
        set rd [valkey_deferring_client]
        set before [getInfoProperty [r info fastpath] fastpath_write_lane_entries]
        set step 0
        foreach threads {2 8 32 8 2 1} {
            set prev $step
            incr step
            set expect {}
            for {set i 0} {$i < 64} {incr i} {
                $rd mset rz:$step:a$i a$step.$i rz:$step:b$i b$step.$i
                $rd sadd rz:$step:s$i m$i m[expr {$i + 1}]
                lappend expect OK 2
            }
            $rd flush
            r config set io-threads $threads
            for {set i 0} {$i < 64} {incr i} {
                $rd mget rz:$step:a$i rz:$step:b$i
                lappend expect [list a$step.$i b$step.$i]
                if {$i < 63} {
                    $rd sinter rz:$step:s$i rz:$step:s[expr {$i + 1}]
                    lappend expect [list m[expr {$i + 1}]]
                }
                if {$prev > 0} {
                    $rd mget rz:$prev:b$i rz:$prev:a$i
                    lappend expect [list b$prev.$i a$prev.$i]
                    $rd scard rz:$prev:s$i
                    lappend expect 2
                }
            }
            $rd flush
            set got {}
            foreach e $expect { lappend got [$rd read] }
            assert_equal $expect $got
            assert_equal $threads [lindex [r config get io-threads] 1]
        }
        $rd close
        assert_equal [expr {6 * 64 * 3}] [r dbsize]
        if {$::tcl_platform(os) eq "Linux"} {
            assert_morethan [getInfoProperty [r info fastpath] fastpath_write_lane_entries] $before
        }
    }
}

