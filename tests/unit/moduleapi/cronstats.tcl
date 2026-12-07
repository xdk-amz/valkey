start_server {tags {"maint modules external:skip tls:skip"} overrides {
    io-threads 2
    io-threads-fast-path yes
    io-threads-strict-offload yes
    io-threads-epoll-thread no
}} {
    r module load [file normalize tests/modules/blockedclient.so]
    r module load [file normalize tests/modules/infotest.so]

    if {[s multiplexing_api] eq "epoll"} {
        test "Staged sleep samples are visible to AFTER_SLEEP before its RESETSTAT" {
            wait_for_io_workers 1
            r multi
            r config resetstat
            r info.arm_sleep_counts
            assert_equal {OK OK} [r exec]
            wait_for_condition 50 20 {
                [set counts [r info.sleep_counts]] ne "pending"
            } else {
                fail "Sleep callbacks did not complete"
            }
            # (before_sleep, poll) in AFTER_SLEEP and in the following BEFORE_SLEEP.
            assert_equal {1 1 0 0} $counts
        }
    }

    # tests/helpers/cronstats-poll.sh also holds this reader inside the histogram reduction.
    test "A module thread reads cleared cronstats while main completes a staged poll" {
        set empty "calls=0,usec=0,max_usec=0,hist=0[string repeat /0 24]"
        foreach threads {2 1} {
            r config set io-threads $threads
            wait_for_io_workers [expr {$threads - 1}]
            r config resetstat
            r ping
            set poll [r info.gets cronstats cron_sl_poll]
            assert {[regexp {^calls=(\d+),} $poll -> calls]}
            assert_equal [expr {$threads > 1 && [s multiplexing_api] eq "epoll"}] [expr {$calls > 0}]
            foreach field {cron_sl_poll cron_sl_before_sleep} {
                # The module keeps the GIL between RESETSTAT and GetServerInfo.
                set row [r do_bg_rm_call info.get_after_reset cronstats $field]
                assert_equal $empty $row $field
            }
        }
    }
}
