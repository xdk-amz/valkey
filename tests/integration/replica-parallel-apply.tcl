# Replica parallel apply: with keyspace-shard-bits set on the replica, eligible replicated SETs
# are applied on the staged threads by shard. The replica must stay identical to the primary, and
# any feature that observes individual writes must see them.

proc parallel_applied {r} {
    return [getInfoProperty [$r info stats] repl_parallel_applied]
}

proc assert_in_sync {primary replica} {
    wait_for_ofs_sync $primary $replica
    assert_equal [$primary debug digest] [$replica debug digest]
    assert_equal [$primary dbsize] [$replica dbsize]
}

start_server {tags {"repl external:skip"} overrides {io-threads 4 io-threads-fast-path yes}} {
    start_server {overrides {io-threads 4 io-threads-fast-path yes keyspace-shard-bits 8}} {
        set primary [srv -1 client]
        set primary_host [srv -1 host]
        set primary_port [srv -1 port]
        set replica [srv 0 client]
        # The test default turns on keyspace events, which keep every write serial.
        $replica config set notify-keyspace-events ""

        $replica replicaof $primary_host $primary_port
        wait_for_sync $replica
        wait_for_ofs_sync $primary $replica

        test {Parallel apply: pipelined SETs converge and run in APPLY phases} {
            set before [parallel_applied $replica]
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 20000} {incr i} {
                $rd set key:[expr {$i % 3000}] v$i
            }
            for {set i 0} {$i < 20000} {incr i} { $rd read }
            $rd close
            assert_in_sync $primary $replica
            assert_morethan [expr {[parallel_applied $replica] - $before}] 0
        }

        test {Parallel apply: TTLs, serial commands and other dbs keep stream order} {
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 3000} {incr i} {
                $rd set k:$i a$i px 100000
                $rd incr ctr
                $rd set k:$i b$i
                $rd select [expr {$i % 3}]
                $rd set k:$i c$i ex 1000
                $rd del k:[expr {$i - 1}]
                $rd select 9
            }
            for {set i 0} {$i < 21000} {incr i} { $rd read }
            $rd close
            assert_in_sync $primary $replica
            $replica select 1
            assert_equal [$replica get k:1] c1
            assert_range [$replica ttl k:1] 900 1000
            $replica select 9
            assert_equal [$replica get k:2999] b2999
            assert_equal [$replica ttl k:2999] -1
        }

        test {Parallel apply: MULTI/EXEC from the primary stays atomic} {
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 500} {incr i} {
                $rd set m:$i x
                $rd multi
                $rd set m:$i y
                $rd set n:$i y
                $rd exec
                $rd set n:$i z
            }
            for {set i 0} {$i < 3000} {incr i} { $rd read }
            $rd close
            assert_in_sync $primary $replica
            assert_equal [$replica get m:499] y
            assert_equal [$replica get n:499] z
        }

        test {Parallel apply: WATCH on the replica sees a replicated SET} {
            set rr [valkey_client]
            $rr readonly
            $rr watch w:1
            $primary set w:1 changed
            wait_for_ofs_sync $primary $replica
            $rr multi
            $rr get w:1
            assert_equal [$rr exec] {}
            $rr close
        }

        test {Parallel apply: MONITOR on the replica sees every replicated SET} {
            set before [parallel_applied $replica]
            set mon [valkey_deferring_client]
            $mon monitor
            assert_equal [$mon read] OK
            $primary set mon:1 a
            $primary set mon:2 b
            wait_for_ofs_sync $primary $replica
            assert_match {*"set"*"mon:1"*} [$mon read]
            assert_match {*"set"*"mon:2"*} [$mon read]
            $mon close
            assert_equal [parallel_applied $replica] $before
        }

        test {Parallel apply: keyspace notifications on the replica fire for replicated SETs} {
            $replica config set notify-keyspace-events KEA
            set sub [valkey_deferring_client]
            $sub psubscribe __keyspace@9__:note
            $sub read
            $primary set note v
            assert_equal [$sub read] {pmessage __keyspace@9__:note __keyspace@9__:note set}
            $sub close
            $replica config set notify-keyspace-events ""
            assert_in_sync $primary $replica
            set before [parallel_applied $replica]
            # Pipelined, so the stream carries them together.
            set pc [valkey_deferring_client -1]
            for {set i 0} {$i < 200} {incr i} { $pc set note:$i w }
            for {set i 0} {$i < 200} {incr i} { assert_equal OK [$pc read] }
            $pc close
            assert_in_sync $primary $replica
            # A read too small for a lane phase runs on main, so only check that parallel apply resumed.
            assert_morethan [parallel_applied $replica] $before
        }

        test {Parallel apply: off by config} {
            $replica config set replica-parallel-apply no
            set before [parallel_applied $replica]
            for {set i 0} {$i < 100} {incr i} { $primary set off:$i v }
            assert_in_sync $primary $replica
            assert_equal [parallel_applied $replica] $before
            $replica config set replica-parallel-apply yes
        }

        test {Parallel apply: held SETs reach the latency histogram and the commandlog} {
            # One client without pipelining: the primary's reads are too small for a planned phase,
            # so every SET is held.
            $replica config resetstat
            $replica config set slowlog-log-slower-than 0
            $replica config set slowlog-max-len 10000
            $replica slowlog reset
            set before [parallel_applied $replica]
            for {set i 0} {$i < 200} {incr i} { $primary set held:$i v }
            assert_in_sync $primary $replica
            assert_morethan [expr {[parallel_applied $replica] - $before}] 0
            set calls [getInfoProperty [$replica info commandstats] cmdstat_set]
            assert_match {calls=200,*} $calls
            assert_match {*p50=*} [getInfoProperty [$replica info latencystats] latency_percentiles_usec_set]
            set logged 0
            foreach e [$replica slowlog get -1] {
                if {[string match -nocase {set held:*} [lindex $e 3]]} { incr logged }
            }
            assert_equal 200 $logged
            $replica config set slowlog-log-slower-than 10000
            $replica slowlog reset
        }

        test {Parallel apply: held SETs stop under every state that stops planned lanes} {
            # maxmemory-clients keeps planned lanes off; held SETs must stay off too.
            $replica config set maxmemory-clients 100mb
            set before [parallel_applied $replica]
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 2000} {incr i} { $rd set mmc:$i v }
            for {set i 0} {$i < 2000} {incr i} { $rd read }
            $rd close
            assert_in_sync $primary $replica
            assert_equal [parallel_applied $replica] $before
            $replica config set maxmemory-clients 0
        }

        test {Parallel apply: sharded replica survives a full resync and SCAN sees every key} {
            $replica replicaof no one
            $primary set post-resync 1
            $replica replicaof $primary_host $primary_port
            wait_for_sync $replica
            assert_in_sync $primary $replica
            $replica select 9
            set cursor 0
            set keys {}
            while 1 {
                set res [$replica scan $cursor count 500]
                set cursor [lindex $res 0]
                lappend keys {*}[lindex $res 1]
                if {$cursor == 0} break
            }
            assert_equal [llength [lsort -unique $keys]] [$replica dbsize]
        }
    }
}

# With every local client in a priority subnet, replies to many subscribers queue ahead of the
# primary's planned read, which then completes after main-path commands of the same iteration ran.
# A WATCH among them was not seen when the read was classified.
start_server {tags {"repl external:skip"} overrides {io-threads 4 io-threads-fast-path yes}} {
    start_server {overrides {io-threads 4 io-threads-fast-path yes keyspace-shard-bits 8 priority-subnets 127.0.0.0/8 enable-debug-assert yes}} {
        set primary [srv -1 client]
        set replica [srv 0 client]
        $replica config set notify-keyspace-events ""
        $replica replicaof [srv -1 host] [srv -1 port]
        wait_for_sync $replica
        wait_for_ofs_sync $primary $replica

        test {Parallel apply: WATCHes racing planned lane reads leave the watch state intact} {
            set lane_reads [getInfoProperty [$replica info stats] repl_lane_reads]
            set subs {}
            for {set j 0} {$j < 200} {incr j} {
                set s [valkey_deferring_client]
                $s subscribe ch
                $s read
                lappend subs $s
            }
            set watched {}
            for {set k 0} {$k < 16} {incr k} { lappend watched w:$k }
            set w [valkey_client]
            set rd [valkey_deferring_client -1]
            set pending 0
            for {set round 0} {$round < 2000} {incr round} {
                $rd publish ch x
                for {set k 0} {$k < 40} {incr k} { $rd set w:[expr {$k % 16}] $round }
                $rd flush
                incr pending 41
                $w watch {*}$watched
                $w unwatch
                if {$pending >= 4100} {
                    for {set i 0} {$i < $pending} {incr i} { $rd read }
                    set pending 0
                }
            }
            for {set i 0} {$i < $pending} {incr i} { $rd read }
            $rd close
            $w close
            foreach s $subs { $s close }
            wait_for_ofs_sync $primary $replica
            assert_equal [$primary debug digest] [$replica debug digest]
            assert_morethan [getInfoProperty [$replica info stats] repl_lane_reads] $lane_reads
            assert_equal 0 [getInfoProperty [$replica info clients] watching_clients]
            set rr [valkey_client]
            $rr watch w:0
            $primary set w:0 changed
            wait_for_ofs_sync $primary $replica
            $rr multi
            $rr get w:0
            assert_equal [$rr exec] {}
            $rr close
            assert_equal 0 [getInfoProperty [$replica info clients] watching_clients]
        }
    }
}

foreach binding {ordinary reassigned disabled} {
    switch $binding {
        ordinary { set renames {} }
        reassigned { set renames {rename-command {SET putvalue} rename-command {SADD SET}} }
        disabled { set renames {rename-command {SET ""}} }
    }
    start_server [list tags {repl external:skip} config_lines $renames] {
        # A segment below the planned-lane threshold can only increment the counter via deferred SET.
        start_server [list config_lines $renames overrides {
            io-threads 4 keyspace-shard-bits 8 io-threads-parallel-writes-min 2147483647
        }] {
            test "Deferred replica SET with binding $binding" {
                set primary [srv -1 client]
                set replica [srv 0 client]
                $replica config set notify-keyspace-events ""
                $replica replicaof [srv -1 host] [srv -1 port]
                wait_for_sync $replica
                set before [parallel_applied $replica]
                switch $binding {
                    ordinary {
                        set expiry [expr {[clock milliseconds] + 600000}]
                        assert_equal OK [$primary set first a]
                        assert_equal OK [$primary set second b pxat $expiry]
                        assert_in_sync $primary $replica
                        assert_equal {a b} [$replica mget first second]
                        assert_equal $expiry [$replica pexpiretime second]
                        assert_equal [expr {$before + 2}] [parallel_applied $replica]
                    }
                    reassigned {
                        assert_equal OK [$primary putvalue first a]
                        assert_equal 1 [$primary set members a]
                        assert_equal 1 [$primary set members b]
                        assert_in_sync $primary $replica
                        assert_equal a [$replica get first]
                        assert_equal {a b} [lsort [$replica smembers members]]
                        assert_equal $before [parallel_applied $replica]
                    }
                    disabled {
                        assert_error {ERR unknown command *} {$primary set first a}
                        assert_error {ERR unknown command *} {$replica set first a}
                        assert_equal 1 [$primary sadd members a]
                        assert_in_sync $primary $replica
                        assert_equal {a} [$replica smembers members]
                        assert_equal $before [parallel_applied $replica]
                    }
                }
            }
        }
    }
}

set control_renames {rename-command {DISCARD cancel-transaction} rename-command {LPUSH DISCARD}}
start_server [list tags {repl external:skip} config_lines $control_renames] {
    start_server [list config_lines $control_renames overrides {
        io-threads 4 keyspace-shard-bits 8 io-threads-parallel-writes-min 1
    }] {
        test {Replica planning tracks transactions by the parsed barrier's implementation} {
            set primary [srv -1 client]
            set replica [srv 0 client]
            $replica config set notify-keyspace-events ""
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $replica

            # Emit the primary's initial SELECT before MULTI. A SELECT inside the
            # transaction would stop planning for that read and mask the lane count.
            assert_equal OK [$primary set prime ready]
            assert_in_sync $primary $replica
            set before [parallel_applied $replica]
            assert_equal OK [$primary multi]
            assert_equal QUEUED [$primary discard items head]
            for {set i 0} {$i < 1024} {incr i} {
                assert_equal QUEUED [$primary rpush items $i]
            }
            set replies [$primary exec]
            assert_equal 1025 [llength $replies]
            assert_equal 1025 [lindex $replies end]
            assert_in_sync $primary $replica
            assert_equal {head 0 1} [$replica lrange items 0 2]
            assert_equal $before [parallel_applied $replica]

            # Outside MULTI an ordinary write still runs on the planned lanes.
            assert_equal 1026 [$primary rpush items tail]
            assert_in_sync $primary $replica
            assert_equal tail [$replica lindex items -1]
            assert_equal [expr {$before + 1}] [parallel_applied $replica]
        }
    }
}

source tests/support/replication-fragments.tcl

start_server {tags {repl external:skip}
    overrides {io-threads 4 keyspace-shard-bits 8 io-threads-parallel-writes-min 1}
    config_lines {rename-command {MULTI begin-transaction} rename-command {DISCARD ""}}} {
    test {Replica planning recognizes a renamed transaction opener and a disabled control} {
        set replica [srv 0 client]
        $replica select 0
        $replica config set notify-keyspace-events ""
        assert_error {ERR unknown command *} {$replica discard}
        test_defer [list $replica replicaof no one]
        set upstream [attach_to_replica $replica]
        set offset [status $replica slave_repl_offset]
        set before [parallel_applied $replica]

        # Control the stream spellings. A real primary synthesizes the literal MULTI wrapper.
        set bytes [format_command BeGiN-TrAnSaCtIoN]
        append bytes [format_command RPUSH list first] [format_command RPUSH list second]
        append bytes [format_command EXEC] [format_command RPUSH list last]
        send_replication_fragment $replica $upstream $bytes offset [expr {$offset + [string length $bytes]}] transaction
        assert_equal {first second last} [$replica lrange list 0 -1]
        assert_equal [expr {$before + 1}] [parallel_applied $replica]
    }
}

set set_renames {rename-command {SET replace-value} rename-command {APPEND SET}}
start_server [list tags {repl external:skip} overrides {appendonly yes appendfsync always} config_lines $set_renames] {
    start_server [list config_lines $set_renames overrides {
        io-threads 4 keyspace-shard-bits 8 io-threads-parallel-writes-min 2147483647
    }] {
        test {Generated SET and client APPEND keep their identities on the same key} {
            set primary [srv -1 client]
            set replica [srv 0 client]
            $replica config set notify-keyspace-events ""
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $replica
            assert_equal OK [$primary replace-value k old]
            wait_for_ofs_sync $primary $replica
            set before [parallel_applied $replica]
            assert_equal old [$primary getset k new]
            wait_for_ofs_sync $primary $replica
            assert_equal new [$replica get k]
            assert_equal 4 [$primary SeT k !]
            assert_equal OK [$primary setex n 600 10]
            set expiry [$primary pexpiretime n]
            assert_equal 10.5 [$primary incrbyfloat n 0.5]
            assert_in_sync $primary $replica
            assert_equal {new! 10.5} [$replica mget k n]
            assert_equal $expiry [$replica pexpiretime n]
            assert_equal {11.5 1} [$primary increx n byfloat 1 persist]
            assert_in_sync $primary $replica
            assert_equal -1 [$replica pexpiretime n]
            assert_equal $before [parallel_applied $replica]
            assert_equal OK [$primary debug loadaof]
            assert_equal {new! 11.5} [$primary mget k n]
            assert_equal [$replica debug digest] [$primary debug digest]
        }
    }
}

set frame_renames {rename-command {SELECT use-db} rename-command {ECHO SELECT}
                   rename-command {MULTI begin-tx} rename-command {TIME MULTI}
                   rename-command {EXEC end-tx} rename-command {LASTSAVE EXEC}}
start_server [list tags {repl external:skip singledb:skip} overrides {appendonly yes appendfsync always} config_lines $frame_renames] {
    start_server [list config_lines $frame_renames overrides {
        io-threads 4 keyspace-shard-bits 8 io-threads-parallel-writes-min 1
    }] {
        test {Generated transaction frames select both databases on replication and AOF replay} {
            set primary [srv -1 client]
            set replica [srv 0 client]
            $replica config set notify-keyspace-events ""
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $replica
            assert_equal payload [$primary select payload]
            assert_equal 2 [llength [$primary multi]]
            assert_morethan [$primary exec] 0

            $primary use-db 3
            assert_equal OK [$primary begin-tx]
            assert_equal QUEUED [$primary rpush items first]
            assert_equal QUEUED [$primary use-db 14]
            set value [string repeat v 256]
            for {set i 0} {$i < 1024} {incr i} { $primary rpush items $value }
            set replies [$primary end-tx]
            assert_equal {1 OK} [lrange $replies 0 1]
            assert_equal 1024 [lindex $replies end]
            wait_for_ofs_sync $primary $replica
            set digest [$primary debug digest]
            foreach {db n} {0 0 3 1 14 1024} {
                $replica use-db $db
                assert_equal $n [$replica llen items]
            }
            assert_equal $digest [$replica debug digest]
            assert_equal OK [$primary debug loadaof]
            assert_equal $digest [$primary debug digest]

            # Feed the primary's actual persisted frames to a fresh replication link.
            # Cut inside SELECT and just before EXEC completes. No queued list is visible.
            set fd [open [get_last_incr_aof_path $primary] rb]
            set bytes [read $fd]
            close $fd
            set opener [format_command begin-tx]
            set selector [format_command use-db 3]
            assert_equal 0 [string first "$opener$selector" $bytes]
            assert_morethan [string first [format_command use-db 14] $bytes] 0
            set closer [format_command end-tx]
            assert_equal $closer [string range $bytes end-[expr {[string length $closer] - 1}] end]
            $replica replicaof no one
            $replica flushall
            $replica use-db 0
            test_defer [list $replica replicaof no one]
            set upstream [attach_to_replica $replica]
            set offset [status $replica slave_repl_offset]
            set initial $offset
            set before [parallel_applied $replica]
            set cut [expr {[string length "$opener$selector"] - 2}]
            send_replication_fragment $replica $upstream [string range $bytes 0 $cut] offset $initial select
            send_replication_fragment $replica $upstream [string range $bytes $cut+1 end-1] offset $initial exec
            foreach db {3 14} {
                $replica use-db $db
                assert_equal 0 [$replica exists items]
            }
            assert_equal $before [parallel_applied $replica]
            send_replication_fragment $replica $upstream [string index $bytes end] offset [expr {$offset + 1}] commit
            assert_equal $digest [$replica debug digest]
            assert_equal $before [parallel_applied $replica]
        }
    }
}
