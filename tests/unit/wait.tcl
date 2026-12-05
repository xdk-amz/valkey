source tests/support/cli.tcl

start_server {tags {"wait network external:skip tls:skip"} overrides {io-threads 1 repl-diskless-sync no}} {
    test {WAIT resumes its pipeline in the event-loop turn that receives the write offset} {
        set replica [attach_to_replication_stream]
        set rd [valkey_deferring_client]
        # Replica ACKs use the priority poll. Observe that same poll even if the
        # ordinary poll is interrupted when the process is stopped and resumed.
        r config set priority-subnets [lindex [fconfigure [$rd channel] -sockname] 0]
        set observer [valkey_deferring_client]
        $rd set wait:turn value
        assert_equal OK [$rd read]
        set offset [status r master_repl_offset]
        $rd write "wait 1 5000\r\ninfo stats\r\n"
        $rd flush
        wait_for_blocked_clients_count 1

        # Make the observer and the replica readable in the same poll. The
        # command behind WAIT must run before that turn's cycle is counted.
        pause_process [srv 0 pid]
        puts -nonewline $replica "REPLCONF ACK $offset\r\n"
        flush $replica
        $observer info stats
        resume_process [srv 0 pid]
        set ack_turn [getInfoProperty [$observer read] eventloop_cycles]
        assert_equal 1 [$rd read]
        assert_equal $ack_turn [getInfoProperty [$rd read] eventloop_cycles]
        $observer close
        $rd close
        close_replication_stream $replica
    }
}

start_server {tags {"wait network external:skip"}} {
start_server {} {
    set slave [srv 0 client]
    set slave_host [srv 0 host]
    set slave_port [srv 0 port]
    set slave_pid [srv 0 pid]
    set master [srv -1 client]
    set master_host [srv -1 host]
    set master_port [srv -1 port]

    test {Setup slave} {
        $slave slaveof $master_host $master_port
        wait_for_condition 50 100 {
            [s 0 master_link_status] eq {up}
        } else {
            fail "Replication not started."
        }
    }

    test {WAIT out of range numreplicas} {
        # numreplicas is stored in blockingState as int, so it must be
        # validated to fit within [0, INT_MAX] to prevent overflow.
        assert_error "*out of range*" {$master wait -1 0}
        assert_error "*out of range*" {$master wait 2147483648 0}
        assert_error "*out of range*" {$master wait 9223372036854775808 0}
    }

    test {WAIT out of range timeout (milliseconds)} {
        # Timeout is parsed as milliseconds by getLongLongFromObjectOrReply().
        # Verify we get out of range message if value is behind LLONG_MAX
        # (decimal value equals 0x8000000000000000)
         assert_error "*or out of range*" {$master wait 2 9223372036854775808}

         # expected to fail by later overflow condition after addition
         # of mstime(). (decimal value equals 0x7FFFFFFFFFFFFFFF)
         assert_error "*timeout is out of range*" {$master wait 2 9223372036854775807}

         assert_error "*timeout is negative*" {$master wait 2 -1}
    }

    test {WAIT should acknowledge 1 additional copy of the data} {
        $master set foo 0
        $master incr foo
        $master incr foo
        $master incr foo
        assert {[$master wait 1 5000] == 1}
        assert {[$slave get foo] == 3}
    }

    test {WAIT should not acknowledge 2 additional copies of the data} {
        $master incr foo
        assert {[$master wait 2 1000] <= 1}
    }

    test {WAIT should not acknowledge 1 additional copy if slave is blocked} {
        pause_process $slave_pid
        $master set foo 0
        $master incr foo
        $master incr foo
        $master incr foo
        assert {[$master wait 1 1000] == 0}
        resume_process $slave_pid
        assert {[$master wait 1 1000] == 1}
    }

    test {WAIT implicitly blocks on client pause since ACKs aren't sent} {
        pause_process $slave_pid
        $master multi
        $master incr foo
        $master client pause 10000 write
        $master exec
        assert {[$master wait 1 1000] == 0}
        $master client unpause
        resume_process $slave_pid
        assert {[$master wait 1 1000] == 1}
    }

    test {WAIT replica multiple clients unblock - reuse last result} {
        set rd [valkey_deferring_client -1]
        set rd2 [valkey_deferring_client -1]

        pause_process $slave_pid

        $rd incr foo
        $rd read

        $rd2 incr foo
        $rd2 read

        $rd wait 1 0
        $rd2 wait 1 0
        wait_for_blocked_clients_count 2 100 10 -1

        resume_process $slave_pid

        assert_equal [$rd read] {1}
        assert_equal [$rd2 read] {1}

        $rd ping
        assert_equal [$rd read] {PONG}
        $rd2 ping
        assert_equal [$rd2 read] {PONG}

        $rd close
        $rd2 close
    }

    start_server {} {
        test {Set up a new replica} {
            r replicaof $master_host $master_port
            wait_for_ofs_sync $master r
            wait_for_ofs_sync $master $slave
        }

        test {WAIT in script will work} {
            # Pause the old replica so it cannot catch up the offset.
            pause_process $slave_pid

            # Primary set a new key and wait the new replica catch up the offset.
            $master set foo bar
            wait_for_ofs_sync $master r

            # Wait for the new replica to report the acked offset to the primary.
            # Because the old replica is paused, so the WAIT can only return 1.
            # In an earlier version it returned 2, because the fake client's woff
            # is always 0 so WAIT counted all the replicas.
            wait_for_condition 50 100 {
                [$master eval "return server.call('wait', '2', '0')" 0] eq 1
            } else {
                fail "WAIT in script does not work as expected."
            }

            resume_process $slave_pid
        }
    }
}}


tags {"wait aof network external:skip"} {
    start_server {overrides {appendonly {yes} auto-aof-rewrite-percentage {0}}} {
        set master [srv 0 client]

        test {WAITAOF out of range numlocal} {
            # numlocal must be 0 or 1.
            assert_error "*out of range*" {$master waitaof -1 0 0}
            assert_error "*out of range*" {$master waitaof 2 0 0}
        }

        test {WAITAOF out of range numreplicas} {
            # numreplicas is stored in blockingState as int, so it must be
            # validated to fit within [0, INT_MAX] to prevent overflow.
            assert_error "*out of range*" {$master waitaof 0 -1 0}
            assert_error "*out of range*" {$master waitaof 0 2147483648 0}
            assert_error "*out of range*" {$master waitaof 0 9223372036854775808 0}
        }

        test {WAITAOF out of range timeout (milliseconds)} {
            # Verify timeout validation for WAITAOF, similar to WAIT.
            assert_error "*out of range*" {$master waitaof 0 0 9223372036854775808}
            assert_error "*timeout is out of range*" {$master waitaof 0 0 9223372036854775807}
            assert_error "*timeout is negative*" {$master waitaof 0 0 -1}
        }

        test {WAITAOF local copy before fsync} {
            r config set appendfsync no
            $master incr foo
            assert_equal [$master waitaof 1 0 50] {0 0} ;# exits on timeout
            r config set appendfsync everysec
        }

        test {WAITAOF local copy everysec} {
            $master incr foo
            assert_equal [$master waitaof 1 0 0] {1 0}
        }

        test {WAITAOF everysec does not count a write whose fsync was not yet requested} {
            # The first write after more than a second without a fsync request
            # requests the once-a-second fsync; the next one, within that second,
            # is written but not fsynced.
            after 2200
            $master incr warm
            set start [clock milliseconds]
            $master incr foo
            set reply [$master waitaof 1 0 100]
            if {[clock milliseconds] - $start < 900} {
                assert_equal $reply {0 0}
            }
            assert_equal [$master waitaof 1 0 0] {1 0}
        }

        test {WAITAOF everysec does not count a write whose fsync is still running} {
            $master debug aof-bio-fsync-sleep 1000000
            after 2200
            $master incr foo
            assert_equal [$master waitaof 1 0 300] {0 0}
            assert_equal [$master waitaof 1 0 0] {1 0}
            $master debug aof-bio-fsync-sleep 0
        }

        test {WAITAOF everysec does not count a write whose old INCR file is still being fsynced} {
            $master debug aof-bio-fsync-sleep 1000000
            $master incr foo
            $master bgrewriteaof
            assert_equal [$master waitaof 1 0 300] {0 0}
            assert_equal [$master waitaof 1 0 0] {1 0}
            $master debug aof-bio-fsync-sleep 0
            waitForBgrewriteaof $master
        }

        test {WAITAOF everysec returns only after the write's fsync completed} {
            # The write's flush requests the fsync, which takes at least 500 ms.
            $master debug aof-bio-fsync-sleep 500000
            after 2200
            $master set x y
            set start [clock milliseconds]
            assert_equal [$master waitaof 1 0 0] {1 0}
            assert_morethan_equal [expr {[clock milliseconds] - $start}] 400
            $master debug aof-bio-fsync-sleep 0
        }

        test {WAITAOF local copy with appendfsync always} {
            r config set appendfsync always
            $master incr foo
            assert_equal [$master waitaof 1 0 0] {1 0}
        }

        test {WAITAOF always is not undone by a late fsync of an old INCR file} {
            # The first rewrite's fsync-and-close job sleeps 2 seconds. A later
            # write is fsynced inline, then a second rewrite queues another
            # close job, which sleeps after the first one lands.
            $master debug aof-bio-fsync-sleep 2000000
            set start [clock milliseconds]
            $master bgrewriteaof
            waitForBgrewriteaof $master
            $master incr foo
            assert_equal [$master waitaof 1 0 0] {1 0}
            $master bgrewriteaof
            waitForBgrewriteaof $master
            $master debug aof-bio-fsync-sleep 0
            set now [clock milliseconds]
            if {$now - $start < 2300} {after [expr {2300 - ($now - $start)}]}
            set reply [$master waitaof 1 0 100]
            if {[clock milliseconds] - $start < 3700} {
                assert_equal $reply {1 0}
            }
            after 2500
            assert_equal [$master waitaof 1 0 0] {1 0}
        }

        test {WAITAOF local wait and then stop aof} {
            r config set appendfsync no
            set rd [valkey_deferring_client]
            $rd incr foo
            $rd read
            $rd waitaof 1 0 0
            wait_for_blocked_client
            r config set appendonly no ;# this should release the blocked client as an error
            assert_error {ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.} {$rd read}
            $rd close
        }

        test {WAITAOF local on server with aof disabled} {
            $master incr foo
            assert_error {ERR WAITAOF cannot be used when numlocal is set but appendonly is disabled.} {$master waitaof 1 0 0}
        }

        test {WAITAOF local if AOFRW was postponed} {
            r config set appendfsync everysec

            # turn off AOF
            r config set appendonly no

            # create an RDB child that takes a lot of time to run
            r set x y
            r config set rdb-key-save-delay 100000000  ;# 100 seconds
            r bgsave
            assert_equal [s rdb_bgsave_in_progress] 1

            # turn on AOF
            r config set appendonly yes
            assert_equal [s aof_rewrite_scheduled] 1

            # create a write command (to increment master_repl_offset)
            r set x y

            # reset save_delay and kill RDB child
            r config set rdb-key-save-delay 0
            catch {exec kill -9 [get_child_pid 0]}

            # wait for AOF (will unblock after AOFRW finishes)
            assert_equal [r waitaof 1 0 10000] {1 0}

            # make sure AOFRW finished
            assert_equal [s aof_rewrite_in_progress] 0
            assert_equal [s aof_rewrite_scheduled] 0
        }

        $master config set appendonly yes
        waitForBgrewriteaof $master

        start_server {overrides {appendonly {yes} auto-aof-rewrite-percentage {0}}} {
            set master_host [srv -1 host]
            set master_port [srv -1 port]
            set replica [srv 0 client]
            set replica_host [srv 0 host]
            set replica_port [srv 0 port]
            set replica_pid [srv 0 pid]

            # make sure the master always fsyncs first (easier to test)
            $master config set appendfsync always
            $replica config set appendfsync no

            test {WAITAOF on demoted master gets unblocked with an error} {
                set rd [valkey_deferring_client]
                $rd incr foo
                $rd read
                $rd waitaof 0 1 0
                wait_for_blocked_client
                $replica replicaof $master_host $master_port
                assert_error {UNBLOCKED force unblock from blocking operation,*} {$rd read}
                $rd close
            }

            wait_for_ofs_sync $master $replica

            test {WAITAOF replica copy before fsync} {
                $master incr foo
                assert_equal [$master waitaof 0 1 50] {1 0} ;# exits on timeout
            }
            $replica config set appendfsync everysec

            test {WAITAOF replica copy everysec} {
                $replica config set appendfsync everysec
                waitForBgrewriteaof $replica ;# Make sure there is no AOFRW

                $master incr foo
                assert_equal [$master waitaof 0 1 0] {1 1}
            }

            test {WAITAOF replica copy everysec with AOFRW} {
                $replica config set appendfsync everysec

                # When we trigger an AOFRW, a fsync is triggered when closing the old INCR file,
                # so with the everysec, we will skip that second of fsync, and in the next second
                # after that, we will eventually do the fsync.
                $replica bgrewriteaof
                waitForBgrewriteaof $replica

                $master incr foo
                assert_equal [$master waitaof 0 1 0] {1 1}
            }

            test {WAITAOF replica copy everysec with slow AOFRW} {
                $replica config set appendfsync everysec
                $replica config set rdb-key-save-delay 1000000 ;# 1 sec

                $replica bgrewriteaof

                $master incr foo
                assert_equal [$master waitaof 0 1 0] {1 1}

                $replica config set rdb-key-save-delay 0
                waitForBgrewriteaof $replica
            }

            test {WAITAOF replica copy everysec->always with AOFRW} {
                $replica config set appendfsync everysec

                # Try to fit all of them in the same round second, although there's no way to guarantee
                # that, it can be done on fast machine. In any case, the test shouldn't fail either.
                $replica bgrewriteaof
                $master incr foo
                waitForBgrewriteaof $replica
                $replica config set appendfsync always

                assert_equal [$master waitaof 0 1 0] {1 1}
            }

            test {WAITAOF replica copy appendfsync always} {
                $replica config set appendfsync always
                $master incr foo
                assert_equal [$master waitaof 0 1 0] {1 1}
                $replica config set appendfsync everysec
            }

            test {WAITAOF replica copy if replica is blocked} {
                pause_process $replica_pid
                $master incr foo
                assert_equal [$master waitaof 0 1 50] {1 0} ;# exits on timeout
                resume_process $replica_pid
                assert_equal [$master waitaof 0 1 0] {1 1}
            }

            test {WAITAOF replica multiple clients unblock - reuse last result} {
                set rd [valkey_deferring_client -1]
                set rd2 [valkey_deferring_client -1]

                pause_process $replica_pid

                $rd incr foo
                $rd read

                $rd2 incr foo
                $rd2 read

                $rd waitaof 0 1 0
                $rd2 waitaof 0 1 0
                wait_for_blocked_clients_count 2 100 10 -1

                resume_process $replica_pid

                assert_equal [$rd read] {1 1}
                assert_equal [$rd2 read] {1 1}

                $rd ping
                assert_equal [$rd read] {PONG}
                $rd2 ping
                assert_equal [$rd2 read] {PONG}

                $rd close
                $rd2 close
            }

            test {WAITAOF on promoted replica} {
                $replica replicaof no one
                $replica incr foo
                assert_equal [$replica waitaof 1 0 0] {1 0}
            }

            test {WAITAOF master that loses a replica and backlog is dropped} {
                $master config set repl-backlog-ttl 1
                after 2000 ;# wait for backlog to expire
                $master incr foo
                assert_equal [$master waitaof 1 0 0] {1 0}
            }

            test {WAITAOF master without backlog, wait is released when the replica finishes full-sync} {
                set rd [valkey_deferring_client -1]
                $rd incr foo
                $rd read
                $rd waitaof 0 1 10000
                wait_for_blocked_client -1
                $replica replicaof $master_host $master_port
                assert_equal [$rd read] {1 1}
                $rd close
            }

            test {WAITAOF master isn't configured to do AOF} {
                $master config set appendonly no
                $master incr foo
                assert_equal [$master waitaof 0 1 0] {0 1}
            }

            test {WAITAOF replica isn't configured to do AOF} {
                $master config set appendonly yes
                waitForBgrewriteaof $master
                $replica config set appendonly no
                $master incr foo
                assert_equal [$master waitaof 1 0 0] {1 0}
            }

            test {WAITAOF both local and replica got AOF enabled at runtime} {
                $replica config set appendonly yes
                waitForBgrewriteaof $replica
                $master incr foo
                assert_equal [$master waitaof 1 1 0] {1 1}
            }

            test {WAITAOF master sends PING after last write} {
                $master config set repl-ping-replica-period 1
                $master incr foo
                after 1200 ;# wait for PING
                $master get foo
                assert_equal [$master waitaof 1 1 0] {1 1}
                $master config set repl-ping-replica-period 10
            }

            test {WAITAOF master client didn't send any write command} {
                $master config set repl-ping-replica-period 1
                set client [valkey_client -1]
                after 1200 ;# wait for PING
                assert_equal [$master waitaof 1 1 0] {1 1}
                $client close
                $master config set repl-ping-replica-period 10
            }

            test {WAITAOF master client didn't send any command} {
                $master config set repl-ping-replica-period 1
                set client [valkey [srv -1 "host"] [srv -1 "port"] 0 $::tls]
                after 1200 ;# wait for PING
                assert_equal [$master waitaof 1 1 0] {1 1}
                $client close
                $master config set repl-ping-replica-period 10
            }

            foreach fsync {no everysec always} {
                test "WAITAOF when replica switches between masters, fsync: $fsync" {
                    # test a case where a replica is moved from one master to the other
                    # between two replication streams with different offsets that should
                    # not be mixed. done to smoke-test race conditions with bio thread.
                    start_server {overrides {appendonly {yes} auto-aof-rewrite-percentage {0}}} {
                        start_server {overrides {appendonly {yes} auto-aof-rewrite-percentage {0}}} {
                            set master2 [srv -1 client]
                            set master2_host [srv -1 host]
                            set master2_port [srv -1 port]
                            set replica2 [srv 0 client]
                            set replica2_host [srv 0 host]
                            set replica2_port [srv 0 port]
                            set replica2_pid [srv 0 pid]

                            $replica2 replicaof $master2_host $master2_port
                            wait_for_ofs_sync $master2 $replica2

                            $master config set appendfsync $fsync
                            $master2 config set appendfsync $fsync
                            $replica config set appendfsync $fsync
                            $replica2 config set appendfsync $fsync
                            if {$fsync eq "no"} {
                                after 2000 ;# wait for any previous fsync to finish
                                # can't afford "no" on the masters
                                $master config set appendfsync always
                                $master2 config set appendfsync always
                            } elseif {$fsync eq "everysec"} {
                                after 990 ;# hoping to hit a race
                            }

                            # add some writes and block a client on each master
                            set rd [valkey_deferring_client -3]
                            set rd2 [valkey_deferring_client -1]
                            $rd set boo 11
                            $rd2 set boo 22
                            $rd read
                            $rd2 read
                            $rd waitaof 1 1 0
                            $rd2 waitaof 1 1 0

                            if {$fsync eq "no"} {
                                # since appendfsync is disabled in the replicas, the client
                                # will get released only with full sync
                                wait_for_blocked_client -1
                                wait_for_blocked_client -3
                            }
                            # switch between the two replicas
                            $replica2 replicaof $master_host $master_port
                            $replica replicaof $master2_host $master2_port
                            assert_equal [$rd read] {1 1}
                            assert_equal [$rd2 read] {1 1}
                            $rd close
                            $rd2 close

                            assert_equal [$replica get boo] 22
                            assert_equal [$replica2 get boo] 11
                        }
                    }
                }
            }
        }
    }
}

start_server {tags {"failover external:skip"}} {
start_server {} {
start_server {} {
    set master [srv 0 client]
    set master_host [srv 0 host]
    set master_port [srv 0 port]

    set replica1 [srv -1 client]
    set replica1_pid [srv -1 pid]

    set replica2 [srv -2 client]

    test {setup replication for following tests} {
        $replica1 replicaof $master_host $master_port
        $replica2 replicaof $master_host $master_port
        wait_for_sync $replica1
        wait_for_sync $replica2
    }

    test {WAIT and WAITAOF replica multiple clients unblock - reuse last result} {
        set rd [valkey_deferring_client]
        set rd2 [valkey_deferring_client]

        $master config set appendonly yes
        $replica1 config set appendonly yes
        $replica2 config set appendonly yes

        $master config set appendfsync always
        $replica1 config set appendfsync no
        $replica2 config set appendfsync no

        waitForBgrewriteaof $master
        waitForBgrewriteaof $replica1
        waitForBgrewriteaof $replica2

        pause_process $replica1_pid

        $rd incr foo
        $rd read
        $rd waitaof 0 1 0

        # rd2 has a newer repl_offset
        $rd2 incr foo
        $rd2 read
        $rd2 wait 2 0

        wait_for_blocked_clients_count 2

        resume_process $replica1_pid

        # WAIT will unblock the client first.
        assert_equal [$rd2 read] {2}

        # Make $replica1 catch up the repl_aof_off, then WAITAOF will unblock the client.
        $replica1 config set appendfsync always
        $master incr foo
        assert_equal [$rd read] {1 1}

        $rd ping
        assert_equal [$rd read] {PONG}
        $rd2 ping
        assert_equal [$rd2 read] {PONG}

        $rd close
        $rd2 close
    }
}
}
}

start_server {tags {"wait network external:skip"}} {
start_server {} {
start_server {} {
    set master1 [srv -2 client]
    set master1_host [srv -2 host]
    set master1_port [srv -2 port]

    set master2 [srv -1 client]
    set master2_host [srv -1 host]
    set master2_port [srv -1 port]

    set replica [srv 0 client]

    test {Repoint replica with deferred freeClient does not double-connect} {
        $replica replicaof $master1_host $master1_port
        wait_for_condition 50 100 {
            [s 0 master_link_status] eq {up}
        } else {
            fail "Replication to master1 not established"
        }

        $replica debug force-free-primary-async 1

        set log_lines [count_log_lines 0]
        $replica replicaof $master2_host $master2_port
        wait_for_condition 50 200 {
            [s 0 master_link_status] eq {up}
        } else {
            fail "Replication to master2 not established after repoint"
        }
        after 2000

        set logfile [srv 0 stdout]
        set lines [split [exec tail -n +[expr {$log_lines + 1}] < $logfile] "\n"]
        set sync_count 0
        foreach line $lines {
            if {[string match "*Connecting to PRIMARY $master2_host:$master2_port*" $line]} {
                incr sync_count
            }
        }
        assert_equal 1 $sync_count
    }
}
}
}

tags {"wait aof network external:skip"} {
    start_server {overrides {appendonly {yes} appendfsync {no} auto-aof-rewrite-percentage {0}}} {
        set replica [srv 0 client]

        start_server {} {
            set primary [srv 0 client]
            set primary_host [srv 0 host]
            set primary_port [srv 0 port]

            test {A late fsync of the old AOF does not raise the fsynced offset after a full sync} {
                # Give the replica-to-be a replication offset well above the new primary's.
                set rd [valkey_deferring_client -1]
                for {set i 0} {$i < 3000} {incr i} {
                    $rd incr k
                }
                for {set i 0} {$i < 3000} {incr i} {
                    $rd read
                }
                $rd close
                set old_offset [status $replica master_repl_offset]
                assert_morethan_equal $old_offset 3000

                # The close job of the old INCR file stores that large offset
                # 3 seconds from now, after the full sync has restarted the AOF.
                $replica debug aof-bio-fsync-sleep 3000000
                set start [clock milliseconds]
                $replica bgrewriteaof
                waitForBgrewriteaof $replica
                $replica debug aof-bio-fsync-sleep 0
                $replica replicaof $primary_host $primary_port
                wait_for_condition 100 100 {
                    [status $replica master_link_status] eq {up} &&
                    [status $replica aof_rewrite_in_progress] == 0 &&
                    [status $replica aof_rewrite_scheduled] == 0
                } else {
                    fail "replica did not sync"
                }
                wait_replica_online $primary

                # Let the close job land and the replica send its next FACK.
                set elapsed [expr {[clock milliseconds] - $start}]
                if {$elapsed < 4500} {after [expr {4500 - $elapsed}]}

                # Under appendfsync no the replica has not fsynced this write.
                $primary set x 1
                assert_lessthan [status $primary master_repl_offset] $old_offset
                assert_equal [$primary waitaof 0 1 200] {0 0}
            }
        }
    }
}
