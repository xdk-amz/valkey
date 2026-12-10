# A client that a command sends to main rejoins the fast path once nothing keeps it there: a
# server-wide gate that lifted, session state that ended, or replies its socket could not take at
# the time. Each client is a raw db-0 socket: the test framework's client sends SELECT first.

proc fprm_fastpath_clients {} {
    return [getInfoProperty [r info fastpath] fastpath_clients]
}

proc fprm_resp {args} {
    set cmd "*[llength $args]\r\n"
    foreach a $args { append cmd "$[string length $a]\r\n$a\r\n" }
    return $cmd
}

proc fprm_socket {} {
    set fd [socket [srv 0 host] [srv 0 port]]
    fconfigure $fd -translation binary -blocking 1 -buffering full
    return $fd
}

# One command and its one-line reply.
proc fprm_cmd {fd args} {
    puts -nonewline $fd [fprm_resp {*}$args]
    flush $fd
    return [string trim [gets $fd]]
}

proc fprm_wait_fastpath_clients {n} {
    wait_for_condition 100 20 {
        [fprm_fastpath_clients] == $n
    } else {
        fail "expected $n fast-path clients: [r info fastpath]"
    }
}

# The client stays off the fast path: main runs its commands and it does not join.
proc fprm_assert_stays_on_main {fd} {
    assert_equal PONG [string trimleft [fprm_cmd $fd ping] +]
    after 100
    assert_equal 0 [fprm_fastpath_clients]
}

start_server {tags {"fastpath readmit external:skip tls:skip"} overrides {io-threads 4}} {
    assert_equal {io-threads-fast-path yes} [r config get io-threads-fast-path]
    r client setname fprm-control
    r select 0 ;# the db of the raw sockets

    test {Fast path readmit: a client sent to main by a pause rejoins once the pause lifts} {
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        r client pause 30000 write
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 0
        fprm_assert_stays_on_main $a
        r client unpause
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
    }

    test {Fast path readmit: a client accepted during a pause joins once the pause lifts} {
        r client pause 30000 write
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        assert_equal 0 [fprm_fastpath_clients]
        r client unpause
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
    }

    test {Fast path readmit: a client rejoins once its name is cleared} {
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        assert_equal +OK [fprm_cmd $a client setname named]
        fprm_wait_fastpath_clients 0
        fprm_assert_stays_on_main $a
        assert_equal +OK [fprm_cmd $a client setname ""]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
    }

    test {Fast path readmit: a client rejoins after EXEC and after UNWATCH, not while they last} {
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        assert_equal +OK [fprm_cmd $a multi]
        fprm_wait_fastpath_clients 0
        assert_equal +QUEUED [fprm_cmd $a set fprm:k 1]
        after 100
        assert_equal 0 [fprm_fastpath_clients]
        assert_equal *1 [fprm_cmd $a exec]
        assert_equal +OK [string trim [gets $a]]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1

        assert_equal +OK [fprm_cmd $a watch fprm:k]
        fprm_wait_fastpath_clients 0
        fprm_assert_stays_on_main $a
        assert_equal +OK [fprm_cmd $a unwatch]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
    }

    test {Fast path readmit: a client whose socket could not take its replies rejoins later} {
        r set fprm:big [string repeat x 20000000]
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        # The GET reply fills the socket, and ECHO sends the client to main with most of it unwritten.
        puts -nonewline $a "[fprm_resp get fprm:big][fprm_resp echo hi]"
        flush $a
        fprm_wait_fastpath_clients 0
        after 200
        assert_equal 0 [fprm_fastpath_clients]
        assert_equal {$20000000} [string trim [gets $a]]
        assert_equal 20000002 [string length [read $a 20000002]]
        assert_equal {$2} [string trim [gets $a]]
        assert_equal hi [string trim [gets $a]]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
        r del fprm:big
    }

    test {Fast path readmit: a client that subscribed stays on main until it unsubscribes} {
        set a [fprm_socket]
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        puts -nonewline $a [fprm_resp subscribe fprm:ch]
        flush $a
        assert_equal *3 [string trim [gets $a]]
        for {set i 0} {$i < 5} {incr i} { gets $a }
        fprm_wait_fastpath_clients 0
        puts -nonewline $a [fprm_resp unsubscribe fprm:ch]
        flush $a
        assert_equal *3 [string trim [gets $a]]
        for {set i 0} {$i < 5} {incr i} { gets $a }
        assert_equal +PONG [fprm_cmd $a ping]
        fprm_wait_fastpath_clients 1
        close $a
        fprm_wait_fastpath_clients 0
    }
}

# A client that connects while io-threads is 1 is turned away (no staged mode) and keeps its readmit flag;
# it joins once the thread count rises and a command of its own runs, and leaves again when it falls.
start_server {tags {"fastpath readmit external:skip tls:skip"} overrides {io-threads 1 io-threads-always-active yes}} {
    r client setname fprm-control
    r select 0

    proc fprm_ping_until_fastpath {fd n} {
        wait_for_condition 100 50 {
            [fprm_cmd $fd ping] eq {+PONG} && [fprm_fastpath_clients] == $n
        } else {
            fail "expected $n fast-path clients: [r info fastpath]"
        }
    }

    test {Fast path readmit: a client connected at io-threads 1 joins after io-threads rises, and leaves when it falls} {
        set a [fprm_socket]
        for {set i 0} {$i < 20} {incr i} { assert_equal +PONG [fprm_cmd $a ping] }
        assert_equal 0 [fprm_fastpath_clients]
        assert_equal +OK [fprm_cmd $a set fprm:iot1 v1]
        foreach n {4 1 4 1} {
            assert_equal OK [r config set io-threads $n]
            fprm_ping_until_fastpath $a [expr {$n > 1 ? 1 : 0}]
            assert_equal +OK [fprm_cmd $a set fprm:iot1 v$n]
            assert_equal {$2} [fprm_cmd $a get fprm:iot1]
            assert_equal v$n [string trim [gets $a]]
        }
        close $a
        fprm_wait_fastpath_clients 0
        assert_equal {io-threads 1} [r config get io-threads]
    }
}

# A disqualifying role seen while staged mode is off cancels the client's retry, as when staged mode is
# on: a connection that marks itself an import source at io-threads 1 does not join the fast path after a
# raise when it later clears the role. Clients whose retry is legitimate (MULTI, WATCH, a subscription)
# still join once their session state ends; an ordinary client is adopted; a marked import source stays.
start_server {tags {"fastpath readmit external:skip tls:skip"} overrides {io-threads 1 io-threads-always-active yes import-mode yes}} {
    r client setname fprm-control
    r select 0

    proc fprm_expect_fastpath_after_pings {fds n} {
        wait_for_condition 100 50 {
            [fprm_ping_all $fds] && [fprm_fastpath_clients] == $n
        } else {
            fail "expected $n fast-path clients: [r info fastpath]"
        }
    }

    proc fprm_ping_all {fds} {
        foreach fd $fds { if {[fprm_cmd $fd ping] ne {+PONG}} { return 0 } }
        return 1
    }

    # Reads the three-element (un)subscribe confirmation of one channel.
    proc fprm_read_sub {fd} {
        assert_equal *3 [string trim [gets $fd]]
        for {set i 0} {$i < 5} {incr i} { gets $fd }
    }

    test {Fast path readmit: a role cleared after a raise does not bring back a retry cancelled at io-threads 1} {
        set plain [fprm_socket]
        set cleared [fprm_socket]
        set marked [fprm_socket]
        set multi [fprm_socket]
        set watch [fprm_socket]
        set sub [fprm_socket]
        assert_equal +PONG [fprm_cmd $plain ping]
        assert_equal +OK [fprm_cmd $cleared client import-source on]
        assert_equal +PONG [fprm_cmd $cleared ping]
        assert_equal +OK [fprm_cmd $marked client import-source on]
        assert_equal +OK [fprm_cmd $multi multi]
        assert_equal +OK [fprm_cmd $watch watch fprm:w]
        puts -nonewline $sub [fprm_resp subscribe fprm:ch]
        flush $sub
        fprm_read_sub $sub
        assert_equal 0 [fprm_fastpath_clients]

        assert_equal OK [r config set io-threads 4]
        # Only the ordinary client joins. The import sources send nothing until the role is cleared: a
        # command while staged mode runs would cancel the retry anyway, and hide the one at io-threads 1.
        fprm_expect_fastpath_after_pings [list $plain] 1

        # The cleared import source stays on main: its retry was cancelled when it set the role.
        assert_equal +OK [fprm_cmd $cleared client import-source off]
        for {set i 0} {$i < 10} {incr i} {
            assert_equal +PONG [fprm_cmd $cleared ping]
            assert_equal +PONG [fprm_cmd $marked ping]
        }
        after 200
        fprm_expect_fastpath_after_pings [list $cleared $marked] 1

        # The session-state clients kept their retry and join once the state ends.
        assert_equal *0 [fprm_cmd $multi exec]
        assert_equal +OK [fprm_cmd $watch unwatch]
        puts -nonewline $sub [fprm_resp unsubscribe fprm:ch]
        flush $sub
        fprm_read_sub $sub
        fprm_expect_fastpath_after_pings [list $multi $watch $sub] 4
        for {set i 0} {$i < 10} {incr i} { assert_equal +PONG [fprm_cmd $cleared ping] }
        assert_equal 4 [fprm_fastpath_clients]

        assert_equal OK [r config set io-threads 1]
        fprm_expect_fastpath_after_pings [list $plain $cleared $marked $multi $watch $sub] 0
        foreach fd [list $plain $cleared $marked $multi $watch $sub] { close $fd }
        fprm_wait_fastpath_clients 0
    }
}
