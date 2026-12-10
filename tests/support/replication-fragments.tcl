proc accept_fragment_replica {sock host port} {
    if {![info exists ::fragment_replica_socket] || $::fragment_replica_socket ne {}} {
        close $sock
        return
    }
    test_defer [list close $sock]
    set ::fragment_replica_socket $sock
}

# Take over the upstream side of a partial sync so the test can choose exactly
# which bytes reach the receiving parser before observing its applied offset.
proc attach_to_replica {replica} {
    set listen [list socket]
    if {$::tls} {
        set listen [list ::tls::socket -certfile $::tlsdir/server.crt -keyfile $::tlsdir/server.key]
    }
    set port [find_available_port $::baseport $::portcount]
    set listener [{*}$listen -server accept_fragment_replica -myaddr [srv host] $port]
    set ::fragment_replica_socket {}
    with_cleanup {
        $replica replicaof [srv host] $port
        set timer [after 5000 {set ::fragment_replica_socket timeout}]
        if {$::fragment_replica_socket eq {}} { vwait ::fragment_replica_socket }
        set sock $::fragment_replica_socket
    } {
        if {[info exists timer]} { after cancel $timer }
        unset ::fragment_replica_socket
        close $listener
    }
    if {$sock eq "timeout"} { fail "Timed out waiting for the replica to connect" }
    fconfigure $sock -translation binary -buffering none -blocking 0

    # The handshake commands are RESP arrays. Only the command-name lines
    # need a reply. CONTINUE preserves the replica's DB and replication history.
    set deadline [expr {[clock milliseconds] + 5000}]
    while {![eof $sock] && [clock milliseconds] < $deadline} {
        if {[gets $sock line] < 0} { after 1; continue }
        switch -- [string trimright $line "\r"] {
            PING { puts -nonewline $sock "+PONG\r\n" }
            REPLCONF { puts -nonewline $sock "+OK\r\n" }
            PSYNC {
                puts -nonewline $sock "+CONTINUE\r\n"
                wait_for_sync $replica
                return $sock
            }
        }
    }
    fail "Replica did not complete the partial sync handshake"
}

proc send_replication_fragment {replica sock bytes offset_var applied context} {
    upvar 1 $offset_var offset
    puts -nonewline $sock $bytes
    flush $sock
    incr offset [string length $bytes]
    wait_for_condition 500 10 {
        [getInfoProperty [set info [$replica info replication]] slave_read_repl_offset] == $offset
    } else { fail "$context: replica did not read through byte $offset" }
    assert_equal $applied [getInfoProperty $info slave_repl_offset] "$context after reading byte $offset"
}

# Read exactly count bytes, or through EOF if count is -1, across short reads.
proc read_wire_bytes {sock count context} {
    set blocking [fconfigure $sock -blocking]
    set data {}
    set deadline [expr {[clock milliseconds] + 5000}]
    with_cleanup {
        fconfigure $sock -blocking 0
        while {1} {
            set remaining [expr {$count < 0 ? 65536 : $count - [string length $data]}]
            append data [::valkey::valkey_safe_read $sock $remaining]
            if {[eof $sock] || [string length $data] == $count} break
            if {[clock milliseconds] >= $deadline} {
                fail "$context timed out after receiving [string length $data] bytes"
            }
            after 5
        }
    } {
        fconfigure $sock -blocking $blocking
    }
    if {$count >= 0 && [string length $data] < $count} {
        fail "$context reached EOF after receiving [string length $data] of $count bytes"
    }
    return $data
}
