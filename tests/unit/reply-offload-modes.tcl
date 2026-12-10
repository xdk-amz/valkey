# Tests for the adaptive reply copy-avoidance gate (avoid-copy-reply-mode).
# DEBUG COPY-AVOID pins adaptive state without load generation.

proc mkbig {nbytes} {
    set unit "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!@#$"
    set s [string repeat $unit [expr {$nbytes / [string length $unit] + 1}]]
    return [string range $s 0 [expr {$nbytes - 1}]]
}

start_server {tags {"reply-offload external:skip needs:debug logreqres:skip"} overrides {io-threads 6 enable-debug-command yes save ""}} {
    assert_equal {io-threads 6} [r config get io-threads]
    r client setname reply-offload-modes ;# a named client stays on the main path, where replies avoid copies

    test {avoid-copy-reply-mode off: large GET byte-exact and zero offload} {
        r config set avoid-copy-reply-mode off
        foreach nbytes {65536 1048576} {
            set v [mkbig $nbytes]
            r set k $v
            set before [s reply_copy_avoided]
            set got [r get k]
            assert_equal $v $got
            assert_equal $before [s reply_copy_avoided]
        }
    }

    test {avoid-copy-reply-mode adaptive: engaged low floor offloads large GET} {
        r config set avoid-copy-reply-mode adaptive
        r debug copy-avoid engage 1024
        set v [mkbig 65536]
        r set k $v
        set before [s reply_copy_avoided]
        assert_equal $v [r get k]
        assert_morethan [s reply_copy_avoided] $before
    }

    test {avoid-copy-reply-mode adaptive: released high floor keeps copy inline} {
        r config set avoid-copy-reply-mode adaptive
        r debug copy-avoid release 2147483647
        set v [mkbig 65536]
        r set k $v
        set before [s reply_copy_avoided]
        assert_equal $v [r get k]
        # Floor above the value size: value is copied inline, not offloaded.
        assert_equal $before [s reply_copy_avoided]
    }

    # -------- adaptive floor boundary: >= floor offloads, < floor inline -----
    test {avoid-copy-reply-mode adaptive: floor is the exact offload boundary} {
        r config set avoid-copy-reply-mode adaptive
        r debug copy-avoid engage 32768
        # Below floor: byte-exact but inline.
        set small [mkbig 16384]
        r set sk $small
        set before [s reply_copy_avoided]
        assert_equal $small [r get sk]
        assert_equal $before [s reply_copy_avoided]
        # At/above floor: byte-exact and offloaded.
        set big [mkbig 65536]
        r set bk $big
        set before [s reply_copy_avoided]
        assert_equal $big [r get bk]
        assert_morethan [s reply_copy_avoided] $before
    }

    # -------- INFO surface for the final bench to verify --------------------
    test {INFO exposes copy_avoid_mode, current_floor, main_thread_busy_pct} {
        r config set avoid-copy-reply-mode adaptive
        r debug copy-avoid engage 4096
        assert_equal "adaptive" [s copy_avoid_mode]
        assert_equal 4096 [s copy_avoid_current_floor]
        # busy pct is present and in range.
        set pct [s main_thread_busy_pct]
        assert {$pct >= 0 && $pct <= 100}
        r config set avoid-copy-reply-mode off
        assert_equal "off" [s copy_avoid_mode]
        r config set avoid-copy-reply-mode static
        assert_equal "static" [s copy_avoid_mode]
    }

    # -------- runtime mode flip under concurrent large-GET load -------------
    test {Mode flips at runtime under load stay byte-exact on the wire} {
        set v [mkbig 200000]
        r set bk $v
        r config set avoid-copy-reply-mode static

        # Several deferring clients hammering large GETs while we flip the mode
        # (and, in adaptive, flip engagement) underneath the in-flight traffic.
        set clients {}
        for {set i 0} {$i < 4} {incr i} {
            lappend clients [valkey_deferring_client]
        }

        set modes {static adaptive off adaptive static off}
        for {set round 0} {$round < 24} {incr round} {
            set m [lindex $modes [expr {$round % [llength $modes]}]]
            r config set avoid-copy-reply-mode $m
            if {$m eq "adaptive"} {
                if {$round % 2 == 0} {
                    r debug copy-avoid engage 1024
                } else {
                    r debug copy-avoid release 2147483647
                }
            }
            # Queue a GET on every client, then drain and verify byte-exact.
            foreach rd $clients { $rd get bk }
            foreach rd $clients { $rd flush }
            foreach rd $clients { assert_equal $v [$rd read] }
        }

        foreach rd $clients { $rd close }
        r config set avoid-copy-reply-mode static
        assert_equal PONG [r ping]
    }
}

# io-threads 1: the copy-avoidance answer comes from the mode, thread count and size, and the client; every
# reply stays byte-exact and the counter moves exactly when a reference is queued.

# The counter read from the stats section alone: a full INFO reply can itself pass the size threshold.
proc roi1_avoided {} {
    return [getInfoProperty [r info stats] reply_copy_avoided]
}

start_server {tags {"reply-offload external:skip needs:debug logreqres:skip"} overrides {io-threads 1 enable-debug-command yes save ""}} {
    assert_equal {io-threads 1} [r config get io-threads]
    r client setname reply-offload-iot1

    test {io-threads 1, static mode: the size threshold is the exact boundary} {
        r config set avoid-copy-reply-mode static
        assert_equal {min-string-size-avoid-copy-reply 16384} [r config get min-string-size-avoid-copy-reply]
        foreach {nbytes moves} {16383 0 16384 1 16385 1} {
            set v [mkbig $nbytes]
            r set k$nbytes $v
            set before [roi1_avoided]
            assert_equal $v [r get k$nbytes]
            if {$moves} {
                assert_morethan [roi1_avoided] $before
            } else {
                assert_equal $before [roi1_avoided]
            }
        }
        r config set min-string-size-avoid-copy-reply 1000
        foreach {nbytes moves} {999 0 1000 1} {
            set v [mkbig $nbytes]
            r set s$nbytes $v
            set before [roi1_avoided]
            assert_equal $v [r get s$nbytes]
            if {$moves} {
                assert_morethan [roi1_avoided] $before
            } else {
                assert_equal $before [roi1_avoided]
            }
        }
        r config set min-string-size-avoid-copy-reply 16384
    }

    test {io-threads 1, static mode: shared status and integer replies are never referenced} {
        r config set avoid-copy-reply-mode static
        r del st
        r sadd st m1
        set before [roi1_avoided]
        assert_equal OK [r set plain v]
        assert_equal 1 [r sismember st m1]
        assert_equal 0 [r sismember st missing]
        assert_equal 1 [r exists plain]
        assert_equal $before [roi1_avoided]
        # Shared replies are embedded strings, so even a floor of one byte copies them; a raw value of a
        # few bytes is referenced at that floor.
        r config set min-string-size-avoid-copy-reply 1
        set before [roi1_avoided]
        assert_equal OK [r set plain v]
        assert_equal 0 [r sismember st missing]
        assert_equal 1 [r exists plain]
        assert_equal $before [roi1_avoided]
        r set raw [mkbig 2]
        r append raw [string index [mkbig 3] 2] ;# APPEND leaves a raw-encoded value
        set before [roi1_avoided]
        assert_equal [mkbig 3] [r get raw]
        assert_morethan [roi1_avoided] $before
        r config set min-string-size-avoid-copy-reply 16384
        set before [roi1_avoided]
        assert_equal OK [r set plain v]
        assert_equal $before [roi1_avoided]
    }

    test {io-threads 1: min-io-threads-avoid-copy-reply 1 takes every size, byte-exact} {
        r config set avoid-copy-reply-mode static
        r config set min-io-threads-avoid-copy-reply 1
        foreach nbytes {200 1000 4096 70000} {
            set v [mkbig $nbytes]
            r set m$nbytes $v
            set before [roi1_avoided]
            assert_equal $v [r get m$nbytes]
            assert_morethan [roi1_avoided] $before
        }
        r config set min-io-threads-avoid-copy-reply 7
        set v [mkbig 200]
        set before [roi1_avoided]
        assert_equal $v [r get m200]
        assert_equal $before [roi1_avoided]
    }

    test {io-threads 1, adaptive mode: engaged and released floors give the same boundary} {
        r config set avoid-copy-reply-mode adaptive
        r set a2047 [mkbig 2047]
        r set a2048 [mkbig 2048]
        # The sampler can move the floor between round trips, so each sampled state and its boundary are
        # read inside one EXEC, which runs before the sampler can run again.
        r multi
        r debug copy-avoid engage 2048
        r info stats
        r get a2047
        r info stats
        r get a2048
        r info stats
        lassign [r exec] ok i0 v2047 i1 v2048 i2
        assert_equal OK $ok
        assert_equal [mkbig 2047] $v2047
        assert_equal [mkbig 2048] $v2048
        set c0 [getInfoProperty $i0 reply_copy_avoided]
        set c1 [getInfoProperty $i1 reply_copy_avoided]
        set c2 [getInfoProperty $i2 reply_copy_avoided]
        assert_equal $c0 $c1
        assert_morethan $c2 $c1
        foreach i [list $i0 $i1 $i2] { assert_equal 2048 [getInfoProperty $i copy_avoid_current_floor] }

        r multi
        r debug copy-avoid release 2147483647
        r info stats
        r get a2048
        r info stats
        lassign [r exec] ok i0 v2048 i1
        assert_equal OK $ok
        assert_equal [mkbig 2048] $v2048
        assert_equal [getInfoProperty $i0 reply_copy_avoided] [getInfoProperty $i1 reply_copy_avoided]
        foreach i [list $i0 $i1] { assert_equal 2147483647 [getInfoProperty $i copy_avoid_current_floor] }
        r config set avoid-copy-reply-mode static
    }

    test {io-threads 1: RESP3 replies stay exact around the threshold} {
        r hello 3
        foreach nbytes {16383 16384} {
            set v [mkbig $nbytes]
            r set r3$nbytes $v
            assert_equal $v [r get r3$nbytes]
        }
        r hset r3h f [mkbig 16384]
        assert_equal [mkbig 16384] [r hget r3h f]
        r hello 2
    }

    test {io-threads 1: arguments are freed after each command and stored values keep their bytes} {
        # Values installed from argv outlive the command's argv; rewritten argv (SET EX becomes PXAT on
        # propagation) and MULTI/EXEC free their own argv arrays.
        r flushall
        for {set i 0} {$i < 2000} {incr i} {
            r set fk$i [mkbig [expr {16 + $i % 200}]] ex 1000
        }
        r multi
        for {set i 0} {$i < 50} {incr i} { r get fk$i }
        set res [r exec]
        for {set i 0} {$i < 50} {incr i} { assert_equal [mkbig [expr {16 + $i % 200}]] [lindex $res $i] }
        for {set i 0} {$i < 2000} {incr i 97} {
            assert_equal [mkbig [expr {16 + $i % 200}]] [r get fk$i]
            assert_range [r ttl fk$i] 900 1000
        }
        assert_equal 2000 [r dbsize]
        assert_equal [r eval {return redis.call('get', KEYS[1])} 1 fk7] [mkbig 23]
    }

    test {io-threads 1 -> 4 -> 1: replies stay exact across the thread-count change} {
        set v [mkbig 20000]
        r set flip $v
        set rd [valkey_deferring_client]
        foreach n {4 1 4 1} {
            assert_equal OK [r config set io-threads $n]
            for {set i 0} {$i < 20} {incr i} { $rd get flip }
            $rd flush
            for {set i 0} {$i < 20} {incr i} { assert_equal $v [$rd read] }
            assert_equal 0 [r sismember nosuch m]
        }
        $rd close
        assert_equal {io-threads 1} [r config get io-threads]
    }
}

# Thread-count changes with work outstanding on the server: an output backlog that holds references to a
# value replaced in the database before the backlog drains, copied replies, and a partly received command.
# Each change of 1 -> 2 -> 8 -> 32 -> 8 -> 2 -> 1 happens with that work in place, then a mixed pipeline of
# reads and writes runs and every reply is checked in order. Steps that keep the count (at 1 and at 8) are
# the controls.

proc roif_resp {args} {
    set cmd "*[llength $args]\r\n"
    foreach a $args { append cmd "$[string length $a]\r\n$a\r\n" }
    return $cmd
}

# One RESP2 reply: a bulk string, a status/error/integer line, or a nested list. Every line must end in
# CRLF and every bulk must be exactly its declared length followed by CRLF.
proc roif_read {fd} {
    if {[gets $fd line] < 0} { fail "connection closed before a reply" }
    if {[string index $line end] ne "\r"} { fail "reply line not CRLF-terminated: $line" }
    set line [string range $line 0 end-1]
    switch -- [string index $line 0] {
        {$} {
            set n [string range $line 1 end]
            if {$n < 0} { return {(nil)} }
            set v [read $fd [expr {$n + 2}]]
            if {[string length $v] != $n + 2} { fail "bulk of $n bytes cut short at [string length $v]" }
            if {[string range $v end-1 end] ne "\r\n"} { fail "bulk of $n bytes not CRLF-terminated" }
            return [string range $v 0 end-2]
        }
        {*} {
            set n [string range $line 1 end]
            if {$n < 0} { return {(nil)} }
            set out {}
            for {set i 0} {$i < $n} {incr i} { lappend out [roif_read $fd] }
            return $out
        }
        default { return $line }
    }
}

# A field of this client's CLIENT INFO line.
proc roif_field {c name field} {
    foreach line [split [$c client list] "\n"] {
        if {[string match "*name=$name *" $line] && [regexp " $field=(\[0-9\]+)" $line -> v]} { return $v }
    }
    return -1
}

# One step: queue the backlog and the partial command, replace the referenced value, set io-threads to n,
# then finish the command and run the mixed pipeline. Returns the next counter value.
proc roif_step {fd n step ctr} {
    set old [string repeat "o$step" [expr {4 * 1024 * 1024}]]
    set new [string repeat "n$step" [expr {4 * 1024 * 1024}]]
    r set roif:big $old
    set buf ""
    for {set i 0} {$i < 4} {incr i} { append buf [roif_resp get roif:big] }
    append buf [roif_resp get roif:small] [roif_resp get roif:raw]
    # The partial SET: its value is declared as four bytes, the first two ("v<step>") arrive now.
    append buf "*3\r\n\$3\r\nSET\r\n\$9\r\nroif:part\r\n\$4\r\nv$step"
    puts -nonewline $fd $buf
    flush $fd
    wait_for_condition 200 10 {
        [roif_field r roif-flipper omem] > 0 && [roif_field r roif-flipper qbuf] > 0
    } else {
        fail "no backlog or partial command at step $step: [r client list]"
    }
    r set roif:big $new
    assert_equal OK [r config set io-threads $n]

    set m "m$step"
    set buf "_$step\r\n"
    append buf [roif_resp get roif:part]
    append buf [roif_resp set roif:ex $m ex 1000]
    append buf [roif_resp incr roif:ctr]
    append buf [roif_resp mget roif:small roif:part roif:missing]
    append buf [roif_resp hget roif:h f]
    append buf [roif_resp sismember roif:s a] [roif_resp sismember roif:s zz]
    append buf [roif_resp zrange roif:z 0 -1 withscores]
    append buf [roif_resp lrange roif:l 0 -1]
    append buf [roif_resp eval {return redis.call('get', KEYS[1])} 1 roif:ex]
    append buf [roif_resp multi] [roif_resp set roif:m $m] [roif_resp get roif:m] [roif_resp exec]
    append buf [roif_resp lpush roif:small x]
    append buf [roif_resp get roif:big]
    append buf [roif_resp get roif:raw]
    puts -nonewline $fd $buf
    flush $fd

    for {set i 0} {$i < 4} {incr i} {
        set got [roif_read $fd]
        if {$got ne $old} { fail "step $step: backlog reply $i is not the replaced value ([string length $got] bytes)" }
    }
    assert_equal small [roif_read $fd]
    assert_equal [string repeat r 300] [roif_read $fd]
    assert_equal +OK [roif_read $fd]
    assert_equal v${step}_$step [roif_read $fd]
    assert_equal +OK [roif_read $fd]
    incr ctr
    assert_equal :$ctr [roif_read $fd]
    assert_equal [list small v${step}_$step (nil)] [roif_read $fd]
    assert_equal hv [roif_read $fd]
    assert_equal :1 [roif_read $fd]
    assert_equal :0 [roif_read $fd]
    assert_equal {z1 1 z2 2} [roif_read $fd]
    assert_equal {l1 l2 l3} [roif_read $fd]
    assert_equal $m [roif_read $fd]
    assert_equal +OK [roif_read $fd]
    assert_equal +QUEUED [roif_read $fd]
    assert_equal +QUEUED [roif_read $fd]
    assert_equal [list +OK $m] [roif_read $fd]
    assert_match {-WRONGTYPE*} [roif_read $fd]
    set got [roif_read $fd]
    if {$got ne $new} { fail "step $step: GET after the backlog is not the new value" }
    assert_equal [string repeat r 300] [roif_read $fd]
    return $ctr
}

foreach always {yes no} {
    start_server [list tags {"reply-offload external:skip logreqres:skip"} overrides [list io-threads 1 io-threads-always-active $always save ""]] {
        test "io-threads 1 -> 2 -> 8 -> 32 -> 8 -> 2 -> 1 with replies and a command outstanding (always-active $always)" {
            r client setname roif-control
            r select 0 ;# the raw socket's db
            r set roif:small small
            r set roif:raw [string repeat r 300]
            r hset roif:h f hv
            r sadd roif:s a b
            r zadd roif:z 1 z1 2 z2
            r rpush roif:l l1 l2 l3
            # The transport the harness runs (srv 0 port is the TLS listener under --tls).
            if {$::tls} {
                set fd [::tls::socket [srv 0 host] [srv 0 port]]
            } else {
                set fd [socket [srv 0 host] [srv 0 port]]
            }
            fconfigure $fd -translation binary -blocking 1 -buffering full
            puts -nonewline $fd [roif_resp client setname roif-flipper]
            flush $fd
            assert_equal +OK [roif_read $fd]
            set ctr 0
            set step 0
            foreach n {1 2 8 8 32 8 2 1 1} {
                set ctr [roif_step $fd $n [incr step] $ctr]
                assert_equal [list io-threads $n] [r config get io-threads]
            }
            assert_equal $ctr [r get roif:ctr]
            close $fd
            assert_equal PONG [r ping]
        }
    }
}

# argv references at io-threads 1 and above: after a command, the client holds none of its arguments. A
# value installed from an argument has one reference (the database's) once the command's argv is gone; a
# reference the client kept would show as a second one.
start_server {tags {"reply-offload external:skip logreqres:skip"} overrides {io-threads 1 io-threads-always-active yes save ""}} {
    test {argv references are released after each command at io-threads 1, 8 and back to 1} {
        r client setname roif-ownership
        foreach n {1 8 1} {
            assert_equal OK [r config set io-threads $n]
            set v [string repeat "a$n" 150]
            # SET installs its value argument; SET EX is rewritten for propagation (owned rewrite).
            r set own:plain $v
            r set own:ex $v ex 1000
            r multi
            r set own:multi $v
            r exec
            r eval {return redis.call('set', KEYS[1], ARGV[1])} 1 own:script $v
            r hset own:h f [string repeat "h$n" 150]
            foreach k {own:plain own:ex own:multi own:script} {
                wait_for_condition 100 10 {
                    [r object refcount $k] == 1
                } else {
                    fail "$k holds [r object refcount $k] references at io-threads $n"
                }
                assert_equal $v [r get $k]
            }
            assert_equal raw [r object encoding own:plain]
            assert_range [r ttl own:ex] 900 1000
            assert_equal [string repeat "h$n" 150] [r hget own:h f]
        }
    }
}
