set testmodule [file normalize tests/modules/eventloop.so]

# Both servers load the module at startup: with IO threads a MODULE LOAD can run after the event loop's
# before-sleep event, so the new listener's first event is an unmatched after-sleep, which this module counts.
start_server [list tags {"modules"} overrides [list loadmodule $testmodule]] {
    test "Module eventloop sendbytes" {
        assert_match "OK" [r test.sendbytes 5000000]
        assert_match "OK" [r test.sendbytes 2000000]
    }

    test "Module eventloop iteration" {
        set iteration [r test.iteration]
        set next_iteration [r test.iteration]
        assert {$next_iteration > $iteration}
    }

    test "Module eventloop sanity" {
        r test.sanity
    }

    test "Module eventloop oneshot" {
        r test.oneshot
    }

    test "Unload the module - eventloop" {
        assert_equal {OK} [r module unload eventloop]
    }
}

start_server [list tags {"modules external:skip tls:skip"} overrides [list io-threads 2 loadmodule $testmodule]] {
    r client setname control ;# named clients stay on the main path

    test "Module eventloop iteration for a client read by IO threads" {
        set rr [valkey [srv 0 host] [srv 0 port] 0 $::tls]
        wait_for_condition 100 20 {
            [getInfoProperty [r info fastpath] fastpath_clients] == 1
        } else {
            fail "a fresh client did not join the fast path"
        }
        # Each call asserts that no command runs between the loop's before-sleep and after-sleep events.
        for {set i 0} {$i < 200} {incr i} {
            $rr test.iteration
        }
        $rr close
    }
}

start_server [list tags {"modules external:skip"} overrides [list io-threads 1 loadmodule $testmodule]] {
    test "An unblocked client's queued command runs in the turn that made its key ready" {
        set rd [valkey_deferring_client]
        $rd write "blpop eventloop:list 0\r\ntest.iteration\r\n"
        $rd flush
        wait_for_blocked_clients_count 1

        r multi
        r lpush eventloop:list item
        r test.iteration
        lassign [r exec] length turn
        assert_equal 1 $length
        assert_equal {eventloop:list item} [$rd read]
        assert_equal $turn [$rd read]
        $rd close
    }
}
