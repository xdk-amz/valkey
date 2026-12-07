# Tests for multi-command parsing on the replication stream.
# Verifies that pipelined commands replicated to a replica are parsed in
# batches into c->cmd_queue while keeping per-command qb_applied tracking
# (advanced by parsedCommand.input_bytes), so the replication offset stays
# exact and chained replication converges.

source tests/support/replication-fragments.tcl

# Assert primary and replica converge: same digest, dbsize, reploff.
proc assert_primary_replica_consistent {primary replica} {
    wait_for_ofs_sync $primary $replica
    assert_equal [$primary debug digest] [$replica debug digest]
    assert_equal [$primary dbsize] [$replica dbsize]
}

# Pipeline correctness on a single primary/replica pair.
start_server {tags {"repl external:skip"}} {
    start_server {} {
        set primary [srv -1 client]
        set primary_host [srv -1 host]
        set primary_port [srv -1 port]
        set replica [srv 0 client]

        $replica replicaof $primary_host $primary_port
        wait_for_sync $replica
        wait_for_ofs_sync $primary $replica

        test {Multi-command parsing: large SET pipeline keeps reploff exact} {
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 500} {incr i} {
                $rd set key1 value1
                $rd set key2 value2
            }
            for {set i 0} {$i < 1000} {incr i} {
                $rd read
            }
            assert_primary_replica_consistent $primary $replica
            $rd close
        }

        test {Multi-command parsing: MULTI/EXEC across pipelined batch} {
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 200} {incr i} {
                $rd multi
                $rd set key1 value1
                $rd set key2 value2
                $rd set key3 value3
                $rd exec
            }
            for {set i 0} {$i < 1000} {incr i} {
                $rd read
            }
            assert_primary_replica_consistent $primary $replica
            $rd close
        }

        test {Multi-command parsing: PROTO_MBULK_BIG_ARG in pipeline} {
            set rd [valkey_deferring_client -1]
            set big_string [string repeat X 100000]
            for {set i 0} {$i < 50} {incr i} {
                $rd set key1 $big_string
                $rd set key2 $big_string
            }
            for {set i 0} {$i < 100} {incr i} {
                $rd read
            }
            assert_primary_replica_consistent $primary $replica
            $rd close
        }

        test {Multi-command parsing: pipeline survives PSYNC reconnect} {
            set rd [valkey_deferring_client -1]
            for {set i 0} {$i < 200} {incr i} {
                $rd set kx$i vx$i
            }
            for {set i 0} {$i < 200} {incr i} {
                $rd read
            }

            # Force replica to drop the primary connection.
            $replica client kill type primary
            wait_for_sync $replica

            # Push another batch of pipelined writes after the reconnect.
            for {set i 0} {$i < 200} {incr i} {
                $rd set ky$i vy$i
            }
            for {set i 0} {$i < 200} {incr i} {
                $rd read
            }

            assert_primary_replica_consistent $primary $replica
            $rd close
        }
    }
}

# Chained replication (subreplica -> replica -> primary).
# Verifies the replica forwards the exact byte stream to its own replicas.
foreach policy {require-fork prefer-forkless} {
start_server {tags {"repl external:skip"}} {
    start_server [list overrides [list forkless-infrastructure-enabled yes forkless-policy $policy \
                                       repl-diskless-sync yes repl-diskless-sync-delay 0]] {
        start_server {} {
            set primary [srv -2 client]
            set primary_host [srv -2 host]
            set primary_port [srv -2 port]
            set replica [srv -1 client]
            set replica_host [srv -1 host]
            set replica_port [srv -1 port]
            set subreplica [srv 0 client]

            $replica replicaof $primary_host $primary_port
            $subreplica replicaof $replica_host $replica_port
            wait_for_sync $replica
            wait_for_sync $subreplica
            wait_for_ofs_sync $primary $replica
            wait_for_ofs_sync $replica $subreplica

            test "Chained replication ($policy): pipelined SETs converge on all 3 nodes" {
                set rd [valkey_deferring_client -2]
                for {set i 0} {$i < 500} {incr i} {
                    $rd set key1 value1
                    $rd set key2 value2
                }
                for {set i 0} {$i < 1000} {incr i} {
                    $rd read
                }
                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                $rd close
            }

            test "Chained replication ($policy): MULTI/EXEC propagates correctly" {
                set rd [valkey_deferring_client -2]
                for {set i 0} {$i < 200} {incr i} {
                    $rd multi
                    $rd set key1 value1
                    $rd set key2 value2
                    $rd set key3 value3
                    $rd exec
                }
                for {set i 0} {$i < 1000} {incr i} {
                    $rd read
                }
                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                $rd close
            }

            test "Chained replication ($policy): fragmented binary transaction forwards exact bytes" {
                set rd [valkey_client -2]
                test_config_set $primary repl-ping-replica-period 3600
                $rd set warmup 1
                assert_primary_replica_consistent $primary $subreplica
                set stream [attach_to_replication_stream]
                set start [status $primary master_repl_offset]
                # Resume the primary's actual stream at the middle replica's offset.
                # Relay it ourselves so each fragment is observable on the receiver.
                set source [valkey_client -2]
                test_defer [list $source close]
                $source write [format_command PSYNC [status $primary master_replid] [expr {$start + 1}]]
                $source flush
                set primary_stream [$source channel]
                set reply "+CONTINUE\r\n"
                assert_equal $reply [read_wire_bytes $primary_stream [string length $reply] "$policy PSYNC"]
                test_defer [list wait_for_sync $replica]
                test_defer [list $replica replicaof $primary_host $primary_port]
                set upstream [attach_to_replica $replica]
                set offset $start
                set before [format_command SET before 1]
                assert_equal OK [$rd SET before 1]
                set bytes [read_wire_bytes $primary_stream [string length $before] $policy]
                incr start [string length $before]
                send_replication_fragment $replica $upstream $bytes offset $start "$policy before MULTI"

                set small [format_command SET binary "a\x00b\r\nc\xff"]
                set large [format_command SET large [string repeat "\x00\xff\r\n" 16384]]
                set multi [format_command MULTI]
                set exec [format_command EXEC]

                # End two writes inside headers and one between the final CR and LF.
                set cut [string first "\$65536" $large]
                $rd write "$multi[string range $small 0 5]"
                $rd flush
                assert_equal OK [$rd read]
                $rd write "[string range $small 6 end][string range $large 0 $cut+2]"
                $rd flush
                assert_equal QUEUED [$rd read]
                $rd write "[string range $large $cut+3 end][string range $exec 0 end-1]"
                $rd flush
                assert_equal QUEUED [$rd read]
                assert_equal $start [status $primary master_repl_offset]
                $rd write "\n"
                $rd flush
                assert_equal {OK OK} [$rd read]

                set expected "$multi$small$large$exec"
                foreach fragment [list $multi $small [string range $large 0 $cut+2] \
                                       [string range $large $cut+3 end] [string range $exec 0 end-1]] {
                    set bytes [read_wire_bytes $primary_stream [string length $fragment] $policy]
                    send_replication_fragment $replica $upstream $bytes offset $start "$policy before EXEC LF"
                }
                set lf [read_wire_bytes $primary_stream 1 $policy]
                set end [expr {$start + [string length $expected]}]
                send_replication_fragment $replica $upstream $lf offset $end "$policy EXEC LF"
                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                assert_equal $end [status $subreplica slave_repl_offset]
                set expected "$before$expected"
                assert_equal $expected [read_wire_bytes $stream [string length $expected] $policy]
                close_replication_stream $stream
                $rd close
            }

            test "Chained replication ($policy): PROTO_MBULK_BIG_ARG in pipeline" {
                set rd [valkey_deferring_client -2]
                set big_string [string repeat X 100000]
                for {set i 0} {$i < 50} {incr i} {
                    $rd set key1 $big_string
                    $rd set key2 $big_string
                }
                for {set i 0} {$i < 100} {incr i} {
                    $rd read
                }
                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                $rd close
            }

            test "Chained replication ($policy): pipeline survives PSYNC reconnect" {
                set rd [valkey_deferring_client -2]
                for {set i 0} {$i < 200} {incr i} {
                    $rd set kx$i vx$i
                }
                for {set i 0} {$i < 200} {incr i} {
                    $rd read
                }

                # Force replica to drop the primary connection.
                $replica client kill type primary
                wait_for_sync $replica

                # Push another batch of pipelined writes after the reconnect.
                for {set i 0} {$i < 200} {incr i} {
                    $rd set ky$i vy$i
                }
                for {set i 0} {$i < 200} {incr i} {
                    $rd read
                }

                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                $rd close
            }

            test "Chained replication ($policy): pipeline survives subreplica<-replica reconnect" {
                set rd [valkey_deferring_client -2]
                for {set i 0} {$i < 200} {incr i} {
                    $rd set kp$i vp$i
                }
                for {set i 0} {$i < 200} {incr i} {
                    $rd read
                }

                # Force replica to drop the primary connection.
                $subreplica client kill type primary
                wait_for_sync $subreplica

                # Push another batch of pipelined writes after the reconnect.
                for {set i 0} {$i < 200} {incr i} {
                    $rd set kq$i vq$i
                }
                for {set i 0} {$i < 200} {incr i} {
                    $rd read
                }

                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                $rd close
            }

            test "Chained replication ($policy): subreplica full sync under write load loses no writes" {
                populate 20000 fill: 10 -2
                wait_for_ofs_sync $primary $replica
                
                # force the subreplica to do a fresh full sync.
                $subreplica replicaof no one
                $subreplica flushall

                set loglines [count_log_lines -1]
                $subreplica replicaof $replica_host $replica_port
                for {set i 0} {$i < 20000} {incr i} { $primary set load:$i $i }
                wait_for_sync $subreplica 500 100

                if {$policy eq "prefer-forkless"} {
                    wait_for_log_messages -1 {"*target: replicas sockets*method: forkless*"} $loglines 1 1
                }
                assert_primary_replica_consistent $primary $replica
                assert_primary_replica_consistent $replica $subreplica
                for {set i 0} {$i < 20000} {incr i} {
                    assert_equal $i [$subreplica get load:$i]
                }
            }
        }
    }
}
}
