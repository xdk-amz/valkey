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
start_server {tags {"keyspace-shard-bits" "external:skip" "tls:skip" "needs:repl"} overrides {io-threads 2 io-threads-parallel-writes-min 1 repl-ping-replica-period 3600}} {
    test {two-key MSETs on the write lanes keep their replication framing} {
        r config set notify-keyspace-events ""
        set repl [attach_to_replication_stream]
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
        # Pairs whose two keys share a lane run whole; the others are split into one part per lane.
        set whole {6 10 12 16 24 36 38 40 42 44 46 50 56 62}
        set buf ""
        set expected {{select *}}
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
        assert_equal $entries [expr {[getInfoProperty [r info fastpath] fastpath_write_lane_entries] - $before}]
        assert_replication_stream $repl $expected
        close_replication_stream $repl
    }
}

start_server {tags {"keyspace-shard-bits" "external:skip" "needs:debug" "needs:repl"} overrides {io-threads 1}} {
    test {active expiry visits keys in table order} {
        r config set notify-keyspace-events Ex
        r debug set-active-expire 0
        set rd [valkey_deferring_client]
        $rd psubscribe __keyevent@*__:expired
        $rd read
        set repl [attach_to_replication_stream]
        set deadline [expr {[clock milliseconds] + 300}]
        set patterns {{select *}}
        for {set i 0} {$i < 8} {incr i} {
            assert_equal {OK} [r set key:$i v PXAT $deadline]
            lappend patterns "set key:$i v *"
        }
        after [expr {max(0, $deadline - [clock milliseconds]) + 100}]
        r debug set-active-expire 1
        set order {key:2 key:6 key:4 key:5 key:0 key:1 key:3 key:7}
        set got {}
        foreach k $order {
            lappend got [lindex [$rd read] 3]
            lappend patterns "* $k"
        }
        assert_equal $order $got
        assert_equal 0 [r dbsize]
        assert_replication_stream $repl $patterns
        close_replication_stream $repl
        $rd close
    }
}
