source tests/support/benchmark.tcl

# Fast GET read correctness: GETs executed on IO threads must return complete,
# current values while writes, expiry churn and rehashing run on main.

proc fastget_speculated {r} {
    set payload [$r info fastget]
    if {![regexp {fastget_speculated_commands:(\d+)} $payload -> value]} {
        fail "missing fastget_speculated_commands in INFO fastget"
    }
    return $value
}

# A deferring client that sends nothing before its first command: a SELECT would move
# it off the fast path, and only fast-path clients execute reads on their IO thread.
proc fastget_client {} {
    return [valkey_deferring_client_by_addr [srv 0 host] [srv 0 port]]
}

# Pump pipelined GETs until the IO-thread read path demonstrably engages for this client.
proc ensure_engaged {r rd key} {
    set before [fastget_speculated $r]
    for {set round 0} {$round < 20} {incr round} {
        for {set i 0} {$i < 10} {incr i} { $rd get $key }
        for {set i 0} {$i < 10} {incr i} { $rd read }
        if {[fastget_speculated $r] > $before} return
    }
    fail "IO-thread read path never engaged for test client"
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0 ;# the same db as the fast-path clients

    test {T-RACE-SET-COHERENCE: reads racing writes always return complete values} {
        set big1 [string repeat A 64]
        set big2 [string repeat B 64]
        r set race:a $big1
        set rd [fastget_client]
        ensure_engaged r $rd race:a
        for {set round 0} {$round < 200} {incr round} {
            for {set i 0} {$i < 8} {incr i} { $rd get race:a }
            if {$round % 2} { r set race:a $big1 } else { r set race:a $big2 }
            for {set i 0} {$i < 8} {incr i} {
                set got [$rd read]
                assert {$got eq $big1 || $got eq $big2}
            }
        }
        $rd close
    }

    test {T-RACE-EXPIRE-SAFETY: reads racing first-time expiry churn never crash or tear} {
        set rd [fastget_client]
        r set race:e keepme
        ensure_engaged r $rd race:e
        for {set round 0} {$round < 100} {incr round} {
            for {set i 0} {$i < 8} {incr i} { $rd get race:e }
            r expire race:e 1000
            r persist race:e         ;# next round's expire is first-time again
            for {set i 0} {$i < 8} {incr i} { assert_equal "keepme" [$rd read] }
        }
        assert_equal "PONG" [r ping]
        $rd close
    }

    test {T-MIXED-LOAD: reads still engage and stay correct after mixed writes} {
        for {set i 0} {$i < 500} {incr i} {
            r set p:$i v$i
            r expire p:$i 1000
            r incr ctr
            r append astr xx
            r setrange astr 0 yy
            r del p:$i
        }
        r set final fval
        set before [fastget_speculated r]
        set rd [fastget_client]
        for {set i 0} {$i < 50} {incr i} { $rd get final }
        for {set i 0} {$i < 50} {incr i} { assert_equal "fval" [$rd read] }
        $rd get astr
        assert_equal 1000 [string length [$rd read]]
        $rd close
        wait_for_condition 100 50 {
            [fastget_speculated r] > $before
        } else {
            fail "IO-thread reads did not engage after mixed load"
        }
    }

    test {T-REHASH-WINDOW: reads racing active rehash serve current values, never crash} {
        r flushall
        for {set i 0} {$i < 20000} {incr i} { r set rh:$i v$i }
        set rd [fastget_client]
        for {set round 0} {$round < 20} {incr round} {
            set base [expr {$round * 200}]
            for {set i 0} {$i < 200} {incr i} { $rd get rh:[expr {$base + $i}] }
            for {set i 0} {$i < 200} {incr i} {
                set k [expr {$base + $i}]
                set got [$rd read]
                # Keys below round*500 were deleted by earlier rounds.
                if {$k < $round * 500} { assert_equal {} $got } else { assert_equal v$k $got }
            }
            for {set i 0} {$i < 500} {incr i} { r del rh:[expr {$round * 500 + $i}] }
        }
        $rd close
        assert_equal "PONG" [r ping]
    }
}

# SISMEMBER and HGET answered on the reading thread match main's replies in both protocols, and engage only
# with io-threads-speculate-reads.
start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    proc spec_reads_round {rd} {
        set out {}
        foreach cmd {
            {sismember s:small a} {sismember s:small zz} {sismember s:small 3} {sismember s:big m7}
            {sismember s:big none} {sismember s:none a}
        } { $rd {*}$cmd }
        for {set i 0} {$i < 6} {incr i} { lappend out [$rd read] }
        foreach cmd {
            {hget h:small f} {hget h:small n} {hget h:small none} {hget h:big f9} {hget h:none f}
        } { $rd {*}$cmd }
        for {set i 0} {$i < 5} {incr i} { lappend out [$rd read] }
        $rd hget s:small x
        lappend out [catch {$rd read} e] [string range $e 0 8]
        return $out
    }

    test {SISMEMBER and HGET on the reading thread match main in RESP2 and RESP3} {
        r sadd s:small a b 3
        for {set i 0} {$i < 300} {incr i} { r sadd s:big m$i; r hset h:big f$i v$i }
        r hset h:small f v n 42
        set want {1 0 1 1 0 0 v 42 {} v9 {} 1 WRONGTYPE}
        foreach proto {2 3} {
            foreach mode {no yes} {
                r config set io-threads-speculate-reads $mode
                set rd [fastget_client]
                $rd hello $proto
                $rd read
                set before [fastget_speculated r]
                for {set round 0} {$round < 20} {incr round} { assert_equal $want [spec_reads_round $rd] }
                set moved [expr {[fastget_speculated r] > $before}]
                assert_equal [expr {$mode eq "yes"}] $moved
                $rd close
            }
        }
        assert_match {*calls=*} [cmdrstat sismember r]
    }

    test {HGET on a hash with expiring fields goes to main and stays correct} {
        r config set io-threads-speculate-reads yes
        r del h:ttl
        r hset h:ttl f v g w
        r hexpire h:ttl 100000 FIELDS 1 g
        set rd [fastget_client]
        set before [fastget_speculated r]
        for {set round 0} {$round < 20} {incr round} {
            for {set i 0} {$i < 8} {incr i} { $rd hget h:ttl f }
            for {set i 0} {$i < 8} {incr i} { assert_equal v [$rd read] }
        }
        assert_equal $before [fastget_speculated r]
        $rd close
    }
}

# MGET answered on the reading thread matches main's replies, including keys that send it to main.
start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    test {MGET on the reading thread matches main in RESP2 and RESP3} {
        for {set i 0} {$i < 20} {incr i} { r set mg:$i v$i }
        r set mg:int 12345
        r set mg:big [string repeat x 2000]
        r rpush mg:list a
        set cmds {
            {mget mg:0 mg:1 mg:2} {mget mg:3 mg:int mg:4} {mget mg:5 mg:none mg:6} {mget mg:7 mg:list}
            {mget mg:8 mg:big} {mget mg:0 mg:1 mg:2 mg:3 mg:4 mg:5 mg:6 mg:7 mg:8 mg:9 mg:10 mg:11 mg:12 mg:13 mg:14 mg:15 mg:16}
            {mget mg:9}
        }
        foreach proto {2 3} {
            set ref {}
            foreach mode {no yes} {
                r config set io-threads-speculate-reads $mode
                set rd [fastget_client]
                $rd hello $proto
                $rd read
                set before [fastget_speculated r]
                set out {}
                for {set round 0} {$round < 20} {incr round} {
                    foreach c $cmds { $rd {*}$c }
                    foreach c $cmds { lappend out [$rd read] }
                    for {set i 0} {$i < 8} {incr i} { $rd mget mg:$i mg:[expr {$i + 1}] }
                    for {set i 0} {$i < 8} {incr i} { lappend out [$rd read] }
                }
                if {$mode eq "no"} { set ref $out } else { assert_equal $ref $out }
                assert_equal [expr {$mode eq "yes"}] [expr {[fastget_speculated r] > $before}]
                $rd close
            }
        }
        assert_equal {v0 v1 {}} [r mget mg:0 mg:1 mg:none]
    }
}

# Keys answered on the reading thread are touched as main touches them: LRU idle time and LFU frequency
# follow the reads, so eviction keeps a key that is only ever read there. Hot-key detection on sends
# reads to main, which counts them.
proc fastget_fill {prefix n} {
    set val [string repeat c 1000]
    for {set i 0} {$i < $n} {incr i} { r set $prefix:$i $val }
}

# Write new keys until at least min_evicted keys are evicted; returns the count.
proc fastget_evict {min_evicted} {
    set val [string repeat n 1000]
    set base [s evicted_keys]
    for {set i 0} {$i < 20000} {incr i} {
        r set new:$i $val
        if {$i % 100 == 99 && [s evicted_keys] - $base >= $min_evicted} break
    }
    return [expr {[s evicted_keys] - $base}]
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {} maxmemory-policy allkeys-lfu lfu-log-factor 0 lfu-decay-time 0}} {
    r select 0
    r config set io-threads-speculate-reads yes

    test {LFU: GET, SISMEMBER, HGET and MGET on the reading thread raise the key's frequency} {
        r set lfu:hot v
        r set lfu:cold v
        r sadd lfu:set a b
        r hset lfu:hash f v
        r set lfu:m1 v
        r set lfu:m2 v
        r set lfu:warm v
        set rd [fastget_client]
        ensure_engaged r $rd lfu:warm
        set before [fastget_speculated r]
        foreach cmd {{get lfu:hot} {sismember lfu:set a} {hget lfu:hash f} {mget lfu:m1 lfu:m2}} {
            for {set round 0} {$round < 10} {incr round} {
                for {set i 0} {$i < 20} {incr i} { $rd {*}$cmd }
                for {set i 0} {$i < 20} {incr i} { $rd read }
            }
        }
        $rd close
        # Every command of the reads above ran on the reading thread.
        assert_equal 800 [expr {[fastget_speculated r] - $before}]
        # lfu-log-factor 0: each touch adds one, from the initial 5.
        foreach key {lfu:hot lfu:set lfu:hash lfu:m1 lfu:m2} { assert_equal 205 [r object freq $key] }
        assert_equal 5 [r object freq lfu:cold]
    }

    test {LFU: a key read only on the reading thread survives allkeys-lfu eviction} {
        fastget_fill lfuc 2000
        r config set maxmemory [expr {[s used_memory] + 100000}]
        set evicted [fastget_evict 1000]
        r config set maxmemory 0
        assert_range $evicted 1000 1999
        assert_equal 1 [r exists lfu:hot]
        assert_equal 1 [r exists lfu:set]
        assert_equal 1 [r exists lfu:hash]
    }

    test {LFU: concurrent reads of one key on several reading threads lose no increment} {
        # lfu-log-factor 0 makes every touch an increment, so a serial server ends at exactly 5 + reads.
        r set lfu:warm v
        set clients {}
        for {set j 0} {$j < 8} {incr j} {
            set rd [fastget_client]
            ensure_engaged r $rd lfu:warm
            lappend clients $rd
        }
        set short {}
        for {set round 0} {$round < 200} {incr round} {
            r del lfu:contend
            r set lfu:contend v
            for {set i 0} {$i < 30} {incr i} { foreach rd $clients { $rd get lfu:contend } }
            foreach rd $clients { for {set i 0} {$i < 30} {incr i} { $rd read } }
            set freq [r object freq lfu:contend]
            if {$freq != 245} { lappend short $freq }
        }
        foreach rd $clients { $rd close }
        assert_equal {} $short
    }

    test {CLIENT NO-TOUCH reads leave the frequency alone} {
        r set lfu:nt v
        set rd [fastget_client]
        $rd client no-touch on
        $rd read
        for {set i 0} {$i < 50} {incr i} { $rd get lfu:nt }
        for {set i 0} {$i < 50} {incr i} { $rd read }
        $rd close
        assert_equal 5 [r object freq lfu:nt]
    }
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {} maxmemory-policy allkeys-lru}} {
    r select 0
    r config set io-threads-speculate-reads yes

    test {LRU: reads on the reading thread reset idle time, and the key survives allkeys-lru eviction} {
        r set lru:hot v
        r sadd lru:set a
        fastget_fill lruc 2000
        r set lru:warm v
        set rd [fastget_client]
        ensure_engaged r $rd lru:warm
        after 2100
        set before [fastget_speculated r]
        foreach cmd {{get lru:hot} {sismember lru:set a}} {
            for {set i 0} {$i < 50} {incr i} { $rd {*}$cmd }
            for {set i 0} {$i < 50} {incr i} { $rd read }
        }
        $rd close
        assert_equal 100 [expr {[fastget_speculated r] - $before}]
        assert_range [r object idletime lru:hot] 0 1
        assert_range [r object idletime lru:set] 0 1
        assert {[r object idletime lruc:0] >= 2}
        r config set maxmemory [expr {[s used_memory] + 100000}]
        set evicted [fastget_evict 1000]
        r config set maxmemory 0
        assert_range $evicted 1000 1999
        assert_equal 1 [r exists lru:hot]
        assert_equal 1 [r exists lru:set]
    }
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    test {With hot-key detection on, reads go to main and the hot key is reported} {
        r config set hotkeys-top-k 16
        r config set hotkeys-sampling-percentage 100
        r config set hotkeys-window-seconds 1
        r hotkeys reset
        r set hk:hot v
        set rd [fastget_client]
        set before [fastget_speculated r]
        for {set round 0} {$round < 10} {incr round} {
            for {set i 0} {$i < 30} {incr i} { $rd get hk:hot }
            for {set i 0} {$i < 30} {incr i} { assert_equal v [$rd read] }
        }
        assert_equal $before [fastget_speculated r]
        wait_for_condition 50 100 {
            [string match {*hk:hot*} [r hotkeys get]]
        } else {
            fail "hk:hot was not reported by HOTKEYS GET"
        }
        # Detection off: the same client's reads run on the reading thread again.
        r config set hotkeys-top-k 0
        ensure_engaged r $rd hk:hot
        $rd close
    }
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    test {CLIENT PAUSE ALL postpones reads the reading thread would answer} {
        r set pa:s v
        r hset pa:h f hv
        r sadd pa:set m
        set rd [fastget_client]
        foreach {cmd expect} {
            {get pa:s} v
            {mget pa:s pa:s} {v v}
            {hget pa:h f} hv
            {sismember pa:set m} 1
        } {
            ensure_engaged r $rd pa:s
            r client pause 400 ALL
            set start [clock milliseconds]
            $rd {*}$cmd
            assert_equal $expect [$rd read]
            # As on main, the read waits for the pause to end.
            assert_morethan [expr {[clock milliseconds] - $start}] 250
        }
        $rd close
    }
}

proc fastget_get_calls {} {
    if {[regexp {cmdstat_get:calls=(\d+)} [r info commandstats] -> calls]} { return $calls }
    return 0
}

start_server {tags {"fastget-correctness external:skip tls:skip logreqres:skip needs:debug"} overrides {io-threads 1 io-threads-epoll-thread no save {}}} {
    # Pause vetoes fast-path admission, so queued reads here cannot isolate the gate.
    # Keep FastpathStagedTest.FirstReadAfterScaleUpSeesSingleThreadedPause for the already-admitted reader.
    test {CLIENT PAUSE ALL holds queued reads across an io-threads scale-up} {
        r select 0
        r set pa:resize value
        set ctl [valkey_client]
        # Allow for both one-second log waits and the socket check before expiry.
        set pause_ms 5000
        foreach pause_first {1 0} {
            r config set io-threads 1
            set rd [fastget_client]
            $rd ping
            assert_equal PONG [$rd read]
            set lines [count_log_lines 0]

            $ctl multi
            if {$pause_first} { $ctl client pause $pause_ms all }
            $ctl config set io-threads 2
            if {!$pause_first} { $ctl client pause $pause_ms all }
            # Keep main in EXEC while the reader queues GETs for the first read phase.
            $ctl debug sleep 0.2
            $ctl deferred 1
            $ctl exec
            wait_for_log_messages 0 {"*Changing number of IO threads from 1 to 2*"} $lines 100 10
            $rd write [string repeat [formatCommand get pa:resize] 8]
            $rd flush
            assert_equal {OK OK OK} [$ctl read]
            $ctl deferred 0

            # PAUSE ALL also postpones INFO. Check the reader's socket directly
            # after the staged loop has had time to service the pending batch.
            wait_for_log_messages 0 {"*Staged event loop started*"} $lines 100 10
            after 100
            fconfigure [$rd channel] -blocking 0
            assert_equal {} [$rd rawread]
            fconfigure [$rd channel] -blocking 1
            assert_equal OK [r client unpause]
            for {set i 0} {$i < 8} {incr i} { assert_equal value [$rd read] }
            ensure_engaged r $rd pa:resize
            $rd close
        }
        $ctl close
    }
}

start_server {tags {"fastget-correctness external:skip tls:skip logreqres:skip"} overrides {io-threads 1 io-threads-epoll-thread no save {}}} {
    test {Read accounting matches on a fresh single thread and after retiring 31 readers} {
        r select 0
        r mset fg:a a fg:b b
        r hset fg:hash f v
        r sadd fg:set m
        set rd [fastget_client]
        foreach n {1 32} {
            if {$n > 1} {
                r config set io-threads $n
                ensure_engaged r $rd fg:a
            }
            r config resetstat
            set before [fastget_speculated r]
            foreach {cmd reply} {
                {get fg:a} a {get fg:absent} {}
                {hget fg:hash f} v {sismember fg:set m} 1 {mget fg:a fg:b} {a b}
            } {
                for {set i 0} {$i < 16} {incr i} { $rd {*}$cmd }
                for {set i 0} {$i < 16} {incr i} { assert_equal $reply [$rd read] }
            }
            if {$n > 1} { r config set io-threads 1 }
            assert_equal [expr {$n > 1}] [expr {[fastget_speculated r] > $before}]
            set stats [r info stats]
            assert_equal 80 [getInfoProperty $stats keyspace_hits]
            assert_equal 16 [getInfoProperty $stats keyspace_misses]
            foreach {cmd calls} {get 32 hget 16 sismember 16 mget 16} {
                assert_match "calls=$calls,*" [cmdrstat $cmd r]
            }
        }
        $rd close
    }
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    test {Lowering io-threads under read load leaves no count of the retired threads for later} {
        r set lo:k v
        for {set attempt 0} {$attempt < 5} {incr attempt} {
            r config set io-threads 4
            set before [fastget_speculated r]
            exec {*}[valkeybenchmark [srv 0 host] [srv 0 port] {-c 32 -P 16 -n 1000000 -q GET lo:k}] > /dev/null 2>@1 &
            wait_for_condition 100 20 {
                [fastget_speculated r] > $before + 10000
            } else {
                fail "the benchmark's reads did not run on the reading threads"
            }
            r config set io-threads 2
            wait_for_condition 500 20 {
                [s connected_clients] == 1
            } else {
                fail "the benchmark did not finish"
            }
            # Every GET above was sent before the reset, so the reset clears all of them.
            r config resetstat
            r config set io-threads 4
            r ping
            after 100
            assert_equal 0 [fastget_get_calls]
        }
    }
}

start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {}}} {
    r select 0

    test {Reads answered on the reading thread reach the slow commandlog, and a threshold of 0 keeps them there} {
        r set sl:k v
        r set sl:m v
        r config set io-threads-speculate-reads yes
        set rd [fastget_client]
        ensure_engaged r $rd sl:k
        r config set slowlog-max-len 1000
        r config set slowlog-log-slower-than 0
        r slowlog reset
        set before [fastget_speculated r]
        for {set i 0} {$i < 20} {incr i} { $rd get sl:k }
        for {set i 0} {$i < 20} {incr i} { assert_equal v [$rd read] }
        for {set i 0} {$i < 10} {incr i} { $rd mget sl:k sl:m }
        for {set i 0} {$i < 10} {incr i} { assert_equal {v v} [$rd read] }
        # A threshold of 0 still leaves the reads on the reading thread.
        assert_equal 30 [expr {[fastget_speculated r] - $before}]
        set gets 0
        set mgets 0
        wait_for_condition 50 20 {
            [llength [r slowlog get -1]] >= 32
        } else {
            fail "the reads were not slow-logged"
        }
        foreach e [r slowlog get -1] {
            set args [lindex $e 3]
            if {$args eq {get sl:k}} {
                incr gets
                assert_match {127.0.0.1:*} [lindex $e 4]
            } elseif {$args eq {mget sl:k sl:m}} {
                incr mgets
            }
        }
        assert_equal 20 $gets
        assert_equal 10 $mgets

        # A threshold no read reaches logs none of them.
        r config set slowlog-log-slower-than 10000000
        r slowlog reset
        set before [fastget_speculated r]
        for {set i 0} {$i < 20} {incr i} { $rd get sl:k }
        for {set i 0} {$i < 20} {incr i} { assert_equal v [$rd read] }
        assert_equal 20 [expr {[fastget_speculated r] - $before}]
        r ping
        assert_equal 0 [r slowlog len]
        $rd close
        r config set slowlog-log-slower-than 10000
        r config set io-threads-speculate-reads no
    }
}

# A forkless save reads each key's LFU frequency while reading threads touch it. (Run under TSan for the
# race; without it this checks the snapshot loads.)
start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {} forkless-infrastructure-enabled yes forkless-policy prefer-forkless maxmemory-policy allkeys-lfu}} {
    r select 0

    test {A forkless save runs beside reads that touch the keys it saves} {
        exec {*}[valkeybenchmark [srv 0 host] [srv 0 port] {-c 16 -P 16 -n 200000 -r 200000 --sequential -d 100 -q SET fs:__rand_int__ __data__}] > /dev/null 2>@1
        assert_equal 200000 [r dbsize]
        set before [fastget_speculated r]
        exec {*}[valkeybenchmark [srv 0 host] [srv 0 port] {-c 16 -P 16 -n 4000000 -r 200000 -q GET fs:__rand_int__}] > /dev/null 2>@1 &
        wait_for_condition 100 20 {
            [fastget_speculated r] > $before + 10000
        } else {
            fail "the benchmark's reads did not run on the reading threads"
        }
        for {set i 0} {$i < 3} {incr i} {
            r bgsave
            wait_for_condition 500 20 {
                [s rdb_bgsave_in_progress] == 0
            } else {
                fail "the forkless save did not finish"
            }
            assert_equal ok [s rdb_last_bgsave_status]
        }
        wait_for_condition 1000 20 {
            [s connected_clients] == 1
        } else {
            fail "the benchmark did not finish"
        }
        r debug reload nosave
        assert_equal 200000 [r dbsize]
    }
}

# A forkless save's thread reads the header word a touch writes, so reads leave the LRU/LFU field alone
# until the save ends, on the reading thread and on main alike, as they do while a child runs.
start_server {tags {"fastget-correctness"} overrides {io-threads 4 save {} forkless-infrastructure-enabled yes forkless-policy prefer-forkless maxmemory-policy allkeys-lfu lfu-log-factor 0 lfu-decay-time 0}} {
    r select 0
    r config set io-threads-speculate-reads yes

    test {Reads during a forkless save leave the frequency alone until the save ends} {
        for {set i 0} {$i < 10} {incr i} { r set fln:$i v }
        r set fln:io v
        r set fln:main v
        set rd [fastget_client]
        ensure_engaged r $rd fln:0
        # Each key takes 500 ms to save, so the save stays open for the reads below.
        r config set rdb-key-save-delay 500000
        r bgsave
        assert_equal forkless [s rdb_current_bgsave_type]
        set before [fastget_speculated r]
        for {set i 0} {$i < 50} {incr i} { $rd get fln:io }
        for {set i 0} {$i < 50} {incr i} { $rd read }
        # The SELECT took this client off the fast path, so main runs its GETs through lookupKey.
        for {set i 0} {$i < 50} {incr i} { r get fln:main }
        assert_equal 50 [expr {[fastget_speculated r] - $before}]
        assert_equal 1 [s rdb_bgsave_in_progress]
        assert_equal 5 [r object freq fln:io]
        assert_equal 5 [r object freq fln:main]
        r config set rdb-key-save-delay 0
        wait_for_condition 500 20 {
            [s rdb_bgsave_in_progress] == 0
        } else {
            fail "the forkless save did not finish"
        }
        assert_equal ok [s rdb_last_bgsave_status]
        for {set i 0} {$i < 10} {incr i} { $rd get fln:io }
        for {set i 0} {$i < 10} {incr i} { $rd read }
        for {set i 0} {$i < 10} {incr i} { r get fln:main }
        $rd close
        assert_equal 15 [r object freq fln:io]
        assert_equal 15 [r object freq fln:main]
    }
}
