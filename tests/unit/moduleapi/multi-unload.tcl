# A transaction's queued commands are examined twice before EXEC runs them, by the cluster slot check
# and by the background-iteration key scan, and both pass over an entry whose command the command
# table has lost. These tests keep that narrow: a transaction whose own commands are untouched by an
# unload is examined exactly as it would be without one.

set ::slo_module [file normalize tests/modules/zset.so]

start_cluster 2 0 [list tags {modules external:skip cluster} config_lines [list loadmodule $::slo_module]] {
    test {Cluster: a transaction open across an unrelated module unload is still redirected on a migrating slot} {
        # A key of node 0, present when the SET is queued -- so the queue-time check allows it -- and
        # deleted before EXEC, which leaves the slot migrating with the key missing: EXEC must ask.
        set key {}
        for {set i 0} {$i < 200} {incr i} {
            if {[R 0 cluster keyslot slo:tx:$i] < 8192} {
                set key slo:tx:$i
                break
            }
        }
        assert {$key ne {}}
        set slot [R 0 cluster keyslot $key]
        set target [R 1 cluster myid]
        R 0 set $key v0
        assert_equal OK [R 0 cluster setslot $slot migrating $target]

        set tx [valkey_client 0]
        assert_equal OK [$tx multi]
        assert_equal QUEUED [$tx set $key v1]
        R 0 del $key
        R 0 module unload zset
        catch {$tx exec} err
        assert_match "ASK $slot *" $err
        $tx close

        # Put the node back as it was for anything that follows.
        R 0 cluster setslot $slot stable
        R 0 module load $::slo_module
    }
}

start_server {tags {"modules external:skip"} overrides {forkless-infrastructure-enabled yes save {} appendonly no}} {
    r module load $::slo_module

    test {A transaction open across an unrelated module unload still waits for a background iteration} {
        # A forkless save iterates the keyspace in a background thread, and a write to a key it has
        # not passed yet blocks the client until the key is expedited past the iterator. The unload
        # takes no command this transaction queued, so its keys must still be expedited: the client
        # blocks, as it does without an unload at all.
        #
        # The unload comes before the save because a loaded module that has not declared
        # VALKEYMODULE_OPTIONS_HANDLE_FORKLESS makes the save fall back to fork (resolveBgsaveType),
        # and a fork-based save runs no iteration. The transaction is open across both.
        r config set forkless-policy prefer-forkless
        r config set rdb-key-save-delay 0
        r flushall
        r debug populate 200

        set rd [valkey_deferring_client]
        $rd multi
        assert_equal OK [$rd read]
        for {set i 100} {$i < 120} {incr i} {
            $rd set key:$i expedited
            assert_equal QUEUED [$rd read]
        }
        r module unload zset

        r config set rdb-key-save-delay 100000 ;# 100 ms per key, so the iteration is far from done
        r bgsave
        assert_equal 1 [s rdb_bgsave_in_progress]
        assert_equal forkless [s rdb_current_bgsave_type]
        assert_equal 0 [s blocked_clients]

        $rd exec
        wait_for_condition 100 10 {
            [s blocked_clients] >= 1
        } else {
            fail "EXEC did not wait for the background iteration: [s blocked_clients] blocked"
        }

        r config set rdb-key-save-delay 0
        set replies [$rd read]
        assert_equal 20 [llength $replies]
        foreach reply $replies { assert_equal OK $reply }
        assert_equal expedited [r get key:119]
        $rd close

        waitForBgsave r
        assert_equal ok [s rdb_last_bgsave_status]
        r module load $::slo_module
    }

    test {Commands following MODULE UNLOAD in a pipeline use the current table} {
        r set unload-string v
        set batch [format_command ZSET.ADD unload-key 1 first]
        append batch [format_command GET unload-string] [format_command MODULE UNLOAD zset]
        append batch [format_command GET unload-string] [format_command GET]
        append batch [format_command ZSET.ADD unload-key 2 second]
        append batch [format_command ZCARD unload-key]
        r write $batch
        r flush
        assert_equal OK [r read]
        assert_equal v [r read]
        assert_equal OK [r read]
        assert_equal v [r read]
        assert_error {ERR wrong number of arguments for 'get' command} {r read}
        assert_error {ERR unknown command 'ZSET.ADD'*} {r read}
        assert_equal 1 [r read]
    }
}
