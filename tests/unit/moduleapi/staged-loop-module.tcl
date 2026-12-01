# Staged event loop: MODULE LOAD and UNLOAD while fast-path clients pipeline the module command.
proc slo_fastpath_clients {} {
    return [getInfoProperty [r info fastpath] fastpath_clients]
}

proc slo_wait_fastpath_clients {n} {
    wait_for_condition 200 25 {
        [slo_fastpath_clients] == $n
    } else {
        fail "expected $n fast-path clients: [r info fastpath]"
    }
}

proc slo_socket {{host {}} {port {}}} {
    if {$host eq {}} { set host [srv 0 host] }
    if {$port eq {}} { set port [srv 0 port] }
    set fd [socket $host $port]
    fconfigure $fd -translation binary -blocking 1 -buffering full
    return $fd
}

proc slo_resp {args} {
    set cmd "*[llength $args]\r\n"
    foreach a $args { append cmd "$[string length $a]\r\n$a\r\n" }
    return $cmd
}

# One reply of a simple type, a bulk string, a null, or an array of those. Raises on EOF.
proc slo_read_reply {fd} {
    if {[gets $fd line] < 0} { error "EOF" }
    set line [string trimright $line "\r"]
    switch -- [string index $line 0] {
        {$} {
            if {$line eq {$-1}} { return {(nil)} }
            set n [string range $line 1 end]
            set v [read $fd [expr {$n + 2}]]
            if {[string length $v] != $n + 2} { error "EOF" }
            return [string range $v 0 end-2]
        }
        {*} {
            if {$line eq {*-1}} { return {(nil)} }
            set out {}
            for {set i 0} {$i < [string range $line 1 end]} {incr i} { lappend out [slo_read_reply $fd] }
            return $out
        }
        default { return $line }
    }
}

proc slo_read_replies {fd n} {
    set out {}
    for {set i 0} {$i < $n} {incr i} { lappend out [slo_read_reply $fd] }
    return $out
}

# A raw socket that authenticated (optionally), ran one command and sits on the fast path.
proc slo_fp_client {{auth {}}} {
    set before [slo_fastpath_clients]
    set fd [slo_socket]
    if {$auth ne {}} {
        puts -nonewline $fd [slo_resp auth {*}$auth]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
    }
    puts -nonewline $fd [slo_resp set slo:probe 1]
    flush $fd
    assert_equal {+OK} [slo_read_reply $fd]
    wait_for_condition 200 25 {
        [slo_fastpath_clients] >= $before + 1
    } else {
        fail "the socket did not join the fast path: [r info fastpath]"
    }
    return $fd
}

proc slo_open {n {auth {}}} {
    set fds {}
    for {set i 0} {$i < $n} {incr i} { lappend fds [slo_fp_client $auth] }
    return $fds
}

# Writes payload in random-sized pieces with a flush after each, so commands straddle reads.
proc slo_send_chunked {fd payload} {
    set len [string length $payload]
    set pos 0
    while {$pos < $len} {
        set n [expr {1 + int(rand() * 700)}]
        puts -nonewline $fd [string range $payload $pos [expr {$pos + $n - 1}]]
        flush $fd
        incr pos $n
        if {rand() < 0.05} { after 1 }
    }
}

# The value stored under version ver of a large key: a version prefix then one repeated byte.
proc slo_big_value {ver size} {
    set prefix "V$ver:"
    set ch [string index "abcdefghijklmnop" [expr {$ver % 16}]]
    return "$prefix[string repeat $ch [expr {$size - [string length $prefix]}]]"
}

# A reply to GET of the large key is valid if it is null or exactly one of the states a single
# version passes through: as set, after APPEND, after APPEND and SETRANGE.
proc slo_check_big_reply {reply size} {
    if {$reply eq {(nil)}} return
    if {![regexp {^V(\d+):} $reply -> ver]} {
        fail "large reply has no version prefix: [string range $reply 0 40]... ([string length $reply] bytes)"
    }
    set s0 [slo_big_value $ver $size]
    set s1 "$s0!!!!"
    set mid [expr {$size / 2}]
    set s2 [string replace $s1 $mid [expr {$mid + 3}] ZZZZ]
    if {$reply ne $s0 && $reply ne $s1 && $reply ne $s2} {
        set first -1
        for {set i 0} {$i < [string length $reply]} {incr i} {
            if {[string index $reply $i] ne [string index $s0 $i]} { set first $i; break }
        }
        fail "large reply corrupted: version $ver, [string length $reply] bytes, first difference at $first"
    }
}

# Loads the module fresh and refills the sorted set the module command reads.
proc slo_reload_module {path} {
    catch {r module unload zset}
    r module load $path
    r del slo:mz
    r zadd slo:mz 0 a 0 b 0 c
}

# A socket that ran one command, with nothing said about which loop serves it.
proc slo_client {} {
    set fd [slo_socket]
    puts -nonewline $fd [slo_resp set slo:probe 1]
    flush $fd
    assert_equal {+OK} [slo_read_reply $fd]
    return $fd
}

start_server {tags {"modules staged-loop external:skip tls:skip"} overrides {io-threads 3 enable-debug-command yes}} {
    r client setname slo-control
    r select 0

    test {Staged overlap: MODULE LOAD and UNLOAD while clients pipeline its command and core commands} {
        set module [file normalize tests/modules/zset.so]
        r del slo:mz
        r zadd slo:mz 0 a 0 b 0 c
        # Module clients mix the module command with core commands; core clients send only core
        # commands and stay on the fast path while the command table changes.
        set fds [slo_open 3]
        set core [slo_open 3]
        set ctl [valkey_deferring_client]
        $ctl select 0
        $ctl read
        set loaded 0
        set counts {0 0 0}
        set core_counts {0 0 0}
        for {set round 0} {$round < 30} {incr round} {
            set i 0
            foreach fd $fds {
                set p ""
                for {set k 0} {$k < 100} {incr k} {
                    append p [slo_resp zset.rangebylex slo:mz - +] [slo_resp incr slo:mc:$i] [slo_resp get slo:mc:$i]
                }
                puts -nonewline $fd $p
                flush $fd
                incr i
            }
            set i 0
            foreach fd $core {
                set p ""
                for {set k 0} {$k < 200} {incr k} { append p [slo_resp incr slo:mk:$i] [slo_resp get slo:mk:$i] }
                puts -nonewline $fd $p
                flush $fd
                incr i
            }
            if {$loaded} { $ctl module unload zset } else { $ctl module load $module }
            set i 0
            foreach fd $fds {
                set c [lindex $counts $i]
                for {set k 0} {$k < 100} {incr k} {
                    set got [slo_read_replies $fd 3]
                    set z [lindex $got 0]
                    if {$z ne {a b c} && ![string match {-ERR unknown command*} $z]} {
                        fail "unexpected module command reply: $z"
                    }
                    incr c
                    assert_equal [list ":$c" $c] [lrange $got 1 2]
                }
                lset counts $i $c
                incr i
            }
            set i 0
            foreach fd $core {
                set c [lindex $core_counts $i]
                for {set k 0} {$k < 200} {incr k} {
                    incr c
                    assert_equal [list ":$c" $c] [slo_read_replies $fd 2]
                }
                lset core_counts $i $c
                incr i
            }
            assert_equal OK [$ctl read]
            set loaded [expr {!$loaded}]
            # A command sent after the acknowledgement sees the new command table.
            foreach fd $fds {
                puts -nonewline $fd [slo_resp zset.rangebylex slo:mz - +]
                flush $fd
                set z [slo_read_reply $fd]
                if {$loaded} {
                    assert_equal {a b c} $z
                } else {
                    assert_match {-ERR unknown command*} $z
                }
            }
        }
        if {$loaded} { r module unload zset }
        $ctl close
        assert {[slo_fastpath_clients] >= [llength $core]}
        foreach fd [concat $fds $core] { close $fd }
        slo_wait_fastpath_clients 0
    }

    # A module command is never run on the fast path, so an IO thread looks it up during the read
    # phase and main runs it later. These tests put a MODULE UNLOAD in between, on one connection, so
    # the command main runs is one the unload freed: no second client and no timing needed.
    test {Staged handoff: a module command pipelined behind MODULE UNLOAD is looked up again} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_fp_client]
        # One write, so the IO thread parses and looks up all three commands before main runs any of
        # them. The handoff then runs the unload and the module command in that order.
        puts -nonewline $fd [slo_resp module unload zset][slo_resp zset.rangebylex slo:mz - +][slo_resp get slo:probe]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_match {-ERR unknown command*} [slo_read_reply $fd]
        assert_equal {1} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {Staged handoff: a module command pipelined behind a reload runs the new command} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_fp_client]
        # The queued command was looked up against the entry the unload frees; the reload gives the
        # name a new entry, which is the one it has to run.
        puts -nonewline $fd [slo_resp module unload zset][slo_resp module load $module][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {a b c} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {Staged handoff: a module command queued behind a blocking one is looked up when it runs} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        r del slo:bl
        set fd [slo_fp_client]
        # BLPOP is main's too, so both commands go back to main together. BLPOP blocks and leaves the
        # module command in the queue, promoted only once the list is pushed: by then the unload has
        # run and the entry it was looked up against is gone.
        puts -nonewline $fd [slo_resp blpop slo:bl 0][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        wait_for_blocked_client
        r module unload zset
        r lpush slo:bl v
        assert_equal {slo:bl v} [slo_read_reply $fd]
        assert_match {-ERR unknown command*} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {Staged handoff: a module command looked up again is checked against the ACL as it stands} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        r del slo:az
        r zadd slo:az 0 a 0 b 0 c
        # The rules grant by category and by key pattern, never by command name: MODULE UNLOAD
        # refuses to run while an ACL rule names a command of the module.
        r acl setuser slo_u on >slopw ~slo:probe ~slo:az +@all
        set fd [slo_fp_client {slo_u slopw}]
        # A key the user may not touch: the verdict belongs to the command as it is looked up when it
        # runs, so it is refused on its keys rather than run under the freed entry's verdicts.
        puts -nonewline $fd [slo_resp module unload zset][slo_resp module load $module][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+OK} [slo_read_reply $fd]
        assert_match {-NOPERM*} [slo_read_reply $fd]
        # A key it may: the same path runs the reloaded command.
        puts -nonewline $fd [slo_resp module unload zset][slo_resp module load $module][slo_resp zset.rangebylex slo:az - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {a b c} [slo_read_reply $fd]
        close $fd
        r acl deluser slo_u
        catch {r module unload zset}
        assert_equal {PONG} [r ping]
    }
}

# The same hand-off between a looked-up command and the command table, with the fast path off: the
# read job on an IO thread looks every pipelined command up, and main runs them one after another.
start_server {tags {"modules staged-loop external:skip tls:skip"} overrides {io-threads 3 io-threads-fast-path no io-threads-always-active yes}} {
    r select 0 ;# the raw sockets below are on db 0, so the fixture keys have to be there too

    test {IO threads: a module command pipelined behind MODULE UNLOAD is looked up again} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_client]
        puts -nonewline $fd [slo_resp module unload zset][slo_resp zset.rangebylex slo:mz - +][slo_resp get slo:probe]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_match {-ERR unknown command*} [slo_read_reply $fd]
        assert_equal {1} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {IO threads: a module command pipelined behind a reload runs the new command} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_client]
        puts -nonewline $fd [slo_resp module unload zset][slo_resp module load $module][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {a b c} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {IO threads: module commands in flight while the module is loaded and unloaded} {
        # The unload runs on one connection while three others keep module commands in flight, so a
        # read job is parsing and looking commands up on its own IO thread while main deletes and
        # frees them. Every reply must be the module's or the unknown-command error, in order.
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fds {}
        for {set i 0} {$i < 3} {incr i} { lappend fds [slo_client] }
        set rounds 0
        set deadline [expr {[clock milliseconds] + 4000}]
        while {[clock milliseconds] < $deadline} {
            foreach fd $fds {
                set p ""
                for {set k 0} {$k < 20} {incr k} {
                    append p [slo_resp zset.rangebylex slo:mz - +] [slo_resp get slo:probe]
                }
                puts -nonewline $fd $p
                flush $fd
            }
            if {$rounds % 2} { r module load $module } else { r module unload zset }
            foreach fd $fds {
                for {set k 0} {$k < 20} {incr k} {
                    set z [slo_read_reply $fd]
                    if {$z ne {a b c} && ![string match {-ERR unknown command*} $z]} {
                        fail "unexpected module command reply: $z"
                    }
                    assert_equal {1} [slo_read_reply $fd]
                }
            }
            incr rounds
        }
        foreach fd $fds { close $fd }
        assert {$rounds >= 2}
        assert_equal {PONG} [r ping]
        catch {r module unload zset}
    }

    test {EXEC after the module was unloaded discards the transaction} {
        # The command a transaction queued is resolved when it is queued, and EXEC runs it later: the
        # unload in between frees that entry, so EXEC has to resolve it again. A name that has gone
        # leaves the transaction in the state an unknown command at queue time leaves it.
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_client]
        puts -nonewline $fd [slo_resp multi][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        r module unload zset
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        assert_match {-EXECABORT*} [slo_read_reply $fd]
        # Reloaded before EXEC, the entry the transaction queued is still gone: everything the entry
        # carried (its slot, and the command flags the whole EXEC was judged by) came from it, so the
        # transaction is discarded rather than run against the new registration.
        r module load $module
        puts -nonewline $fd [slo_resp multi][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        r module unload zset
        r module load $module
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        assert_match {-EXECABORT*} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {EXEC commits a core-only transaction opened across an unload} {
        # Nothing in this transaction is a module command, so the unload on the other connection
        # takes nothing it named: it commits.
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        r del slo:tx1
        set fd [slo_client]
        puts -nonewline $fd [slo_resp multi][slo_resp set slo:tx1 v1]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        r module unload zset
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        assert_equal [list {+OK}] [slo_read_reply $fd]
        close $fd
        assert_equal {v1} [r get slo:tx1]
    }

    test {EXEC runs a core command queued behind the transaction's own MODULE UNLOAD} {
        # The unload is the transaction's first step and the SET its second: the SET's own command is
        # untouched by it, so it runs.
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        r del slo:tx2
        set fd [slo_client]
        puts -nonewline $fd [slo_resp multi][slo_resp module unload zset][slo_resp set slo:tx2 v2]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        assert_equal [list {+OK} {+OK}] [slo_read_reply $fd]
        close $fd
        assert_equal {v2} [r get slo:tx2]
    }

    test {EXEC commits a module command queued across another module's unload} {
        # Two modules: the transaction holds a command of the first, the second is unloaded on the
        # other connection. The first module's registration is untouched, so the entry runs.
        set module [file normalize tests/modules/zset.so]
        set other [file normalize tests/modules/reply.so]
        slo_reload_module $module
        catch {r module unload replywith}
        r module load $other
        set fd [slo_client]
        puts -nonewline $fd [slo_resp multi][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        r module unload replywith
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        assert_equal [list {a b c}] [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {EXEC whose own MODULE UNLOAD frees a later command of the transaction} {
        # MODULE UNLOAD carries no CMD_NO_MULTI, so the transaction can queue it and run it as its
        # own first step: the entry its second step names is freed after EXEC has started replying.
        # One connection, no other client involved.
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_client]
        puts -nonewline $fd [slo_resp multi][slo_resp module unload zset][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        assert_equal {+QUEUED} [slo_read_reply $fd]
        puts -nonewline $fd [slo_resp exec]
        flush $fd
        set replies [slo_read_reply $fd]
        assert_equal 2 [llength $replies]
        assert_equal {+OK} [lindex $replies 0]
        assert_match {-ERR The command was unregistered*} [lindex $replies 1]
        # The connection still works and the module is gone.
        puts -nonewline $fd [slo_resp get slo:probe][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {1} [slo_read_reply $fd]
        assert_match {-ERR unknown command*} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {CLIENT LIST after an unload does not name the freed command} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        set fd [slo_client]
        puts -nonewline $fd [slo_resp client setname slo-last][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        assert_equal {+OK} [slo_read_reply $fd]
        assert_equal {a b c} [slo_read_reply $fd]
        r module unload zset
        set line {}
        foreach l [split [r client list] "\n"] {
            if {[string match {*name=slo-last *} $l]} { set line $l }
        }
        assert {$line ne {}}
        assert_match {*cmd=NULL*} $line
        close $fd
        assert_equal {PONG} [r ping]
    }

    test {IO threads: a module command queued behind a blocking one is looked up when it runs} {
        set module [file normalize tests/modules/zset.so]
        slo_reload_module $module
        r del slo:bl
        set fd [slo_client]
        puts -nonewline $fd [slo_resp blpop slo:bl 0][slo_resp zset.rangebylex slo:mz - +]
        flush $fd
        wait_for_blocked_client
        r module unload zset
        r lpush slo:bl v
        assert_equal {slo:bl v} [slo_read_reply $fd]
        assert_match {-ERR unknown command*} [slo_read_reply $fd]
        close $fd
        assert_equal {PONG} [r ping]
    }
}
