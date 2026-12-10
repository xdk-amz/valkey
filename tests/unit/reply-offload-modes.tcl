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
        r debug copy-avoid engage 2048
        foreach {nbytes moves} {2047 0 2048 1} {
            set v [mkbig $nbytes]
            r set a$nbytes $v
            set before [roi1_avoided]
            assert_equal $v [r get a$nbytes]
            if {$moves} {
                assert_morethan [roi1_avoided] $before
            } else {
                assert_equal $before [roi1_avoided]
            }
        }
        r debug copy-avoid release 2147483647
        set v [mkbig 2048]
        set before [roi1_avoided]
        assert_equal $v [r get a2048]
        assert_equal $before [roi1_avoided]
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
