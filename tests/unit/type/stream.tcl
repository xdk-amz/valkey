# return value is like strcmp() and similar.
proc streamCompareID {a b} {
    if {$a eq $b} {return 0}
    lassign [split $a -] a_ms a_seq
    lassign [split $b -] b_ms b_seq
    if {$a_ms > $b_ms} {return 1}
    if {$a_ms < $b_ms} {return -1}
    # Same ms case, compare seq.
    if {$a_seq > $b_seq} {return 1}
    if {$a_seq < $b_seq} {return -1}
}

# return the ID immediately greater than the specified one.
# Note that this function does not care to handle 'seq' overflow
# since it's a 64 bit value.
proc streamNextID {id} {
    lassign [split $id -] ms seq
    incr seq
    join [list $ms $seq] -
}

# Generate a random stream entry ID with the ms part between min and max
# and a low sequence number (0 - 999 range), in order to stress test
# XRANGE against a Tcl implementation implementing the same concept
# with Tcl-only code in a linear array.
proc streamRandomID {min_id max_id} {
    lassign [split $min_id -] min_ms min_seq
    lassign [split $max_id -] max_ms max_seq
    set delta [expr {$max_ms-$min_ms+1}]
    set ms [expr {$min_ms+[randomInt $delta]}]
    set seq [randomInt 1000]
    return $ms-$seq
}

# Tcl-side implementation of XRANGE to perform fuzz testing in the server
# XRANGE implementation.
proc streamSimulateXRANGE {items start end} {
    set res {}
    foreach i $items  {
        set this_id [lindex $i 0]
        if {[streamCompareID $this_id $start] >= 0} {
            if {[streamCompareID $this_id $end] <= 0} {
                lappend res $i
            }
        }
    }
    return $res
}

set content {} ;# Will be populated with Tcl side copy of the stream content.

start_server {
    tags {"stream"}
} {
    test "XADD wrong number of args" {
        assert_error {*wrong number of arguments for 'xadd' command} {r XADD mystream}
        assert_error {*wrong number of arguments for 'xadd' command} {r XADD mystream *}
        assert_error {*wrong number of arguments for 'xadd' command} {r XADD mystream * field}
    }

    test {XADD can add entries into a stream that XRANGE can fetch} {
        r XADD mystream * item 1 value a
        r XADD mystream * item 2 value b
        assert_equal 2 [r XLEN mystream]
        set items [r XRANGE mystream - +]
        assert_equal [lindex $items 0 1] {item 1 value a}
        assert_equal [lindex $items 1 1] {item 2 value b}
    }

    test {XADD preserves single-field entries across tombstones and node rollover} {
        set original [lindex [r config get stream-node-max-entries] 1]
        r config set stream-node-max-entries 3
        try {
            r XADD rollover 1-9999 f 0
            r XADD rollover 2-0 f 01
            r XDEL rollover 1-9999
            r XADD rollover 3-0 f "a\x00b"
            r XADD rollover 4-0 f -1
            assert_equal 2 [dict get [r XINFO STREAM rollover] radix-tree-keys]
            set expected [list {2-0 {f 01}} [list 3-0 [list f "a\x00b"]] {4-0 {f -1}}]
            assert_equal $expected [r XRANGE rollover - +]
            assert_equal [lreverse $expected] [r XREVRANGE rollover + -]
            assert_equal 2 [r XTRIM rollover MAXLEN ~ 1 LIMIT 2]
            assert_equal {{4-0 {f -1}}} [r XRANGE rollover - +]
            r DEL rollover
        } finally {
            assert_equal OK [r config set stream-node-max-entries $original]
        }
    }

    test {XADD IDs are incremental} {
        set id1 [r XADD mystream * item 1 value a]
        set id2 [r XADD mystream * item 2 value b]
        set id3 [r XADD mystream * item 3 value c]
        assert {[streamCompareID $id1 $id2] == -1}
        assert {[streamCompareID $id2 $id3] == -1}
    }

    test {XADD IDs are incremental when ms is the same as well} {
        r multi
        r XADD mystream * item 1 value a
        r XADD mystream * item 2 value b
        r XADD mystream * item 3 value c
        lassign [r exec] id1 id2 id3
        assert {[streamCompareID $id1 $id2] == -1}
        assert {[streamCompareID $id2 $id3] == -1}
    }

    test {XADD IDs correctly report an error when overflowing} {
        r DEL mystream
        r xadd mystream 18446744073709551615-18446744073709551615 a b
        assert_error ERR* {r xadd mystream * c d}
    }

    test {XADD auto-generated sequence is incremented for last ID} {
        r DEL mystream
        set id1 [r XADD mystream 123-456 item 1 value a]
        set id2 [r XADD mystream 123-* item 2 value b]
        lassign [split $id2 -] _ seq
        assert {$seq == 457}
        assert {[streamCompareID $id1 $id2] == -1}
    }

    test {XADD auto-generated sequence is zero for future timestamp ID} {
        r DEL mystream
        set id1 [r XADD mystream 123-456 item 1 value a]
        set id2 [r XADD mystream 789-* item 2 value b]
        lassign [split $id2 -] _ seq
        assert {$seq == 0}
        assert {[streamCompareID $id1 $id2] == -1}
    }

    test {XADD auto-generated sequence can't be smaller than last ID} {
        r DEL mystream
        r XADD mystream 123-456 item 1 value a
        assert_error ERR* {r XADD mystream 42-* item 2 value b}
    }

    test {XADD auto-generated sequence can't overflow} {
        r DEL mystream
        r xadd mystream 1-18446744073709551615 a b
        assert_error ERR* {r xadd mystream 1-* c d}
    }

    test {XADD 0-* should succeed} {
        r DEL mystream
        set id [r xadd mystream 0-* a b]
        lassign [split $id -] _ seq
        assert {$seq == 1}
    }

    test {XADD with MAXLEN option} {
        r DEL mystream
        for {set j 0} {$j < 1000} {incr j} {
            if {rand() < 0.9} {
                r XADD mystream MAXLEN 5 * xitem $j
            } else {
                r XADD mystream MAXLEN 5 * yitem $j
            }
        }
        assert {[r xlen mystream] == 5}
        set res [r xrange mystream - +]
        set expected 995
        foreach r $res {
            assert {[lindex $r 1 1] == $expected}
            incr expected
        }
    }

    test {XADD with MAXLEN option and the '=' argument} {
        r DEL mystream
        for {set j 0} {$j < 1000} {incr j} {
            if {rand() < 0.9} {
                r XADD mystream MAXLEN = 5 * xitem $j
            } else {
                r XADD mystream MAXLEN = 5 * yitem $j
            }
        }
        assert {[r XLEN mystream] == 5}
    }

    test {XADD with MAXLEN option and the '~' argument} {
        r DEL mystream
        r config set stream-node-max-entries 100
        for {set j 0} {$j < 1000} {incr j} {
            if {rand() < 0.9} {
                r XADD mystream MAXLEN ~ 555 * xitem $j
            } else {
                r XADD mystream MAXLEN ~ 555 * yitem $j
            }
        }
        assert {[r XLEN mystream] == 600}
    }

    test {XADD with NOMKSTREAM option} {
        r DEL mystream
        assert_equal "" [r XADD mystream NOMKSTREAM * item 1 value a]
        assert_equal 0 [r EXISTS mystream]
        r XADD mystream * item 1 value a
        r XADD mystream NOMKSTREAM * item 2 value b
        assert_equal 2 [r XLEN mystream]
        set items [r XRANGE mystream - +]
        assert_equal [lindex $items 0 1] {item 1 value a}
        assert_equal [lindex $items 1 1] {item 2 value b}
    }

    test {XADD with MINID option} {
        r DEL mystream
        for {set j 1} {$j < 1001} {incr j} {
            set minid 1000
            if {$j >= 5} {
                set minid [expr {$j-5}]
            }
            if {rand() < 0.9} {
                r XADD mystream MINID $minid $j xitem $j
            } else {
                r XADD mystream MINID $minid $j yitem $j
            }
        }
        assert {[r xlen mystream] == 6}
        set res [r xrange mystream - +]
        set expected 995
        foreach r $res {
            assert {[lindex $r 1 1] == $expected}
            incr expected
        }
    }

    test {XTRIM with MINID option} {
        r DEL mystream
        r XADD mystream 1-0 f v
        r XADD mystream 2-0 f v
        r XADD mystream 3-0 f v
        r XADD mystream 4-0 f v
        r XADD mystream 5-0 f v
        r XTRIM mystream MINID = 3-0
        assert_equal [r XRANGE mystream - +] {{3-0 {f v}} {4-0 {f v}} {5-0 {f v}}}
    }

    test {XTRIM with MINID option, big delta from master record} {
        r DEL mystream
        r XADD mystream 1-0 f v
        r XADD mystream 1641544570597-0 f v
        r XADD mystream 1641544570597-1 f v
        r XTRIM mystream MINID 1641544570597-0
        assert_equal [r XRANGE mystream - +] {{1641544570597-0 {f v}} {1641544570597-1 {f v}}}
    }

    proc insert_into_stream_key {key {count 10000}} {
        r multi
        for {set j 0} {$j < $count} {incr j} {
            # From time to time insert a field with a different set
            # of fields in order to stress the stream compression code.
            if {rand() < 0.9} {
                r XADD $key * item $j
            } else {
                r XADD $key * item $j otherfield foo
            }
        }
        r exec
    }

    test {XADD mass insertion and XLEN} {
        r DEL mystream
        insert_into_stream_key mystream

        set items [r XRANGE mystream - +]
        for {set j 0} {$j < 10000} {incr j} {
            assert {[lrange [lindex $items $j 1] 0 1] eq [list item $j]}
        }
        assert {[r xlen mystream] == $j}
    }

    test {XADD with ID 0-0} {
        r DEL otherstream
        catch {r XADD otherstream 0-0 k v} err
        assert {[r EXISTS otherstream] == 0}
    }

    test {XADD with LIMIT delete entries no more than limit} {
        r del yourstream
        for {set j 0} {$j < 3} {incr j} {
            r XADD yourstream * xitem v
        }
        r XADD yourstream MAXLEN ~ 0 limit 1 * xitem v
        assert {[r XLEN yourstream] == 4}
    }

    test {XRANGE COUNT works as expected} {
        assert {[llength [r xrange mystream - + COUNT 10]] == 10}
    }

    test {XREVRANGE COUNT works as expected} {
        assert {[llength [r xrevrange mystream + - COUNT 10]] == 10}
    }

    test {XRANGE can be used to iterate the whole stream} {
        set last_id "-"
        set j 0
        while 1 {
            set elements [r xrange mystream $last_id + COUNT 100]
            if {[llength $elements] == 0} break
            foreach e $elements {
                assert {[lrange [lindex $e 1] 0 1] eq [list item $j]}
                incr j;
            }
            set last_id [streamNextID [lindex $elements end 0]]
        }
        assert {$j == 10000}
    }

    test {XREVRANGE returns the reverse of XRANGE} {
        assert {[r xrange mystream - +] == [lreverse [r xrevrange mystream + -]]}
    }

    test {XRANGE exclusive ranges} {
        set ids {0-1 0-18446744073709551615 1-0 42-0 42-42
                 18446744073709551615-18446744073709551614
                 18446744073709551615-18446744073709551615}
        set total [llength $ids]
        r multi
        r DEL vipstream
        foreach id $ids {
            r XADD vipstream $id foo bar
        }
        r exec
        assert {[llength [r xrange vipstream - +]] == $total}
        assert {[llength [r xrange vipstream ([lindex $ids 0] +]] == $total-1}
        assert {[llength [r xrange vipstream - ([lindex $ids $total-1]]] == $total-1}
        assert {[llength [r xrange vipstream (0-1 (1-0]] == 1}
        assert {[llength [r xrange vipstream (1-0 (42-42]] == 1}
        catch {r xrange vipstream (- +} e
        assert_match {ERR*} $e
        catch {r xrange vipstream - (+} e
        assert_match {ERR*} $e
        catch {r xrange vipstream (18446744073709551615-18446744073709551615 +} e
        assert_match {ERR*} $e
        catch {r xrange vipstream - (0-0} e
        assert_match {ERR*} $e
    }

    test {XREAD with non empty stream} {
        set res [r XREAD COUNT 1 STREAMS mystream 0-0]
        assert {[lrange [lindex $res 0 1 0 1] 0 1] eq {item 0}}
    }

    test {Non blocking XREAD with empty streams} {
        set res [r XREAD STREAMS s1{t} s2{t} 0-0 0-0]
        assert {$res eq {}}
    }

    test {XREAD with non empty second stream} {
        insert_into_stream_key mystream{t}
        set res [r XREAD COUNT 1 STREAMS nostream{t} mystream{t} 0-0 0-0]
        assert {[lindex $res 0 0] eq {mystream{t}}}
        assert {[lrange [lindex $res 0 1 0 1] 0 1] eq {item 0}}
    }

    test {Blocking XREAD waiting new data} {
        r XADD s2{t} * old abcd1234
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 20000 STREAMS s1{t} s2{t} s3{t} $ $ $
        wait_for_blocked_client
        r XADD s2{t} * new abcd1234
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s2{t}}}
        assert {[lindex $res 0 1 0 1] eq {new abcd1234}}
        $rd close
    }

    test {Blocking XREAD waiting old data} {
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 20000 STREAMS s1{t} s2{t} s3{t} $ 0-0 $
        r XADD s2{t} * foo abcd1234
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s2{t}}}
        assert {[lindex $res 0 1 0 1] eq {old abcd1234}}
        $rd close
    }

    test {Blocking XREAD will not reply with an empty array} {
        r del s1
        r XADD s1 666 f v
        r XADD s1 667 f2 v2
        r XDEL s1 667
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 10 STREAMS s1 666
        after 20
        assert {[$rd read] == {}} ;# before the fix, client didn't even block, but was served synchronously with {s1 {}}
        $rd close
    }

    test "Blocking XREAD for stream that ran dry (issue #5299)" {
        set rd [valkey_deferring_client]

        # Add a entry then delete it, now stream's last_id is 666.
        r DEL mystream
        r XADD mystream 666 key value
        r XDEL mystream 666

        # Pass a ID smaller than stream's last_id, released on timeout.
        $rd XREAD BLOCK 10 STREAMS mystream 665
        assert_equal [$rd read] {}

        # Throw an error if the ID equal or smaller than the last_id.
        assert_error ERR*equal*smaller* {r XADD mystream 665 key value}
        assert_error ERR*equal*smaller* {r XADD mystream 666 key value}

        # Entered blocking state and then release because of the new entry.
        $rd XREAD BLOCK 0 STREAMS mystream 665
        wait_for_blocked_clients_count 1
        r XADD mystream 667 key value
        assert_equal [$rd read] {{mystream {{667-0 {key value}}}}}

        $rd close
    }

    test {XREAD last element from non-empty stream} {
        # should return last entry

        # add 3 entries to a stream
        r DEL lestream
        r XADD lestream 1-0 k1 v1
        r XADD lestream 2-0 k2 v2
        r XADD lestream 3-0 k3 v3

        # read the last entry
        set res [r XREAD STREAMS lestream +]

        # verify it's the last entry
        assert_equal $res {{lestream {{3-0 {k3 v3}}}}}

        # two more entries, with MAX_UINT64 for sequence number for the last one
        r XADD lestream 3-18446744073709551614 k4 v4
        r XADD lestream 3-18446744073709551615 k5 v5

        # read the new last entry
        set res [r XREAD STREAMS lestream +]

        # verify it's the last entry
        assert_equal $res {{lestream {{3-18446744073709551615 {k5 v5}}}}}
    }

    test {XREAD last element from empty stream} {
        # should return nil

        # make sure the stream is empty
        r DEL lestream

        # read last entry and verify nil is received
        assert_equal [r XREAD STREAMS lestream +] {}

        # add an element to the stream, than delete it
        r XADD lestream 1-0 k1 v1
        r XDEL lestream 1-0

        # verify nil is still received when reading last entry
        assert_equal [r XREAD STREAMS lestream +] {}
    }

    test {XREAD last element blocking from empty stream} {
        # should block until a new entry is available

        # make sure there is no stream
        r DEL lestream

        # read last entry from stream, blocking
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 20000 STREAMS lestream +
        wait_for_blocked_client

        # add an entry to the stream
        r XADD lestream 1-0 k1 v1

        # read and verify result
        set res [$rd read]
        assert_equal $res {{lestream {{1-0 {k1 v1}}}}}
        $rd close
    }

    test {XREAD last element blocking from non-empty stream} {
        # should return last element immediately, w/o blocking

        # add 3 entries to a stream
        r DEL lestream
        r XADD lestream 1-0 k1 v1
        r XADD lestream 2-0 k2 v2
        r XADD lestream 3-0 k3 v3

        # read the last entry
        set res [r XREAD BLOCK 1000000 STREAMS lestream +]

        # verify it's the last entry
        assert_equal $res {{lestream {{3-0 {k3 v3}}}}}
    }

    test {XREAD last element from multiple streams} {
        # should return last element only from non-empty streams

        # add 3 entries to one stream
        r DEL "\{lestream\}1"
        r XADD "\{lestream\}1" 1-0 k1 v1
        r XADD "\{lestream\}1" 2-0 k2 v2
        r XADD "\{lestream\}1" 3-0 k3 v3

        # add 3 entries to another stream
        r DEL "\{lestream\}2"
        r XADD "\{lestream\}2" 1-0 k1 v4
        r XADD "\{lestream\}2" 2-0 k2 v5
        r XADD "\{lestream\}2" 3-0 k3 v6

        # read last element from 3 streams (2 with entries, 1 nonexistent)
        # verify the last element from the two existing streams were returned
        set res [r XREAD STREAMS "\{lestream\}1" "\{lestream\}2" "\{lestream\}3" + + +]
        assert_equal $res {{{{lestream}1} {{3-0 {k3 v3}}}} {{{lestream}2} {{3-0 {k3 v6}}}}}
    }

    test {XREAD last element with count > 1} {
        # Should return only the last element - count has no affect here

        # add 3 entries to a stream
        r DEL lestream
        r XADD lestream 1-0 k1 v1
        r XADD lestream 2-0 k2 v2
        r XADD lestream 3-0 k3 v3

        # read the last entry
        set res [r XREAD COUNT 3 STREAMS lestream +]

        # verify only last entry was read, even though COUNT > 1
        assert_equal $res {{lestream {{3-0 {k3 v3}}}}}
    }

    test "XREAD: XADD + DEL should not awake client" {
        set rd [valkey_deferring_client]
        r del s1
        $rd XREAD BLOCK 20000 STREAMS s1 $
        wait_for_blocked_clients_count 1
        r multi
        r XADD s1 * old abcd1234
        r DEL s1
        r exec
        r XADD s1 * new abcd1234
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s1}}
        assert {[lindex $res 0 1 0 1] eq {new abcd1234}}
        $rd close
    }

    test "XREAD: XADD + DEL + LPUSH should not awake client" {
        set rd [valkey_deferring_client]
        r del s1
        $rd XREAD BLOCK 20000 STREAMS s1 $
        wait_for_blocked_clients_count 1
        r multi
        r XADD s1 * old abcd1234
        r DEL s1
        r LPUSH s1 foo bar
        r exec
        r DEL s1
        r XADD s1 * new abcd1234
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s1}}
        assert {[lindex $res 0 1 0 1] eq {new abcd1234}}
        $rd close
    }

    test {XREAD with same stream name multiple times should work} {
        r XADD s2 * old abcd1234
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 20000 STREAMS s2 s2 s2 $ $ $
        wait_for_blocked_clients_count 1
        r XADD s2 * new abcd1234
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s2}}
        assert {[lindex $res 0 1 0 1] eq {new abcd1234}}
        $rd close
    }

    test {XREAD + multiple XADD inside transaction} {
        r XADD s2 * old abcd1234
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 20000 STREAMS s2 s2 s2 $ $ $
        wait_for_blocked_clients_count 1
        r MULTI
        r XADD s2 * field one
        r XADD s2 * field two
        r XADD s2 * field three
        r EXEC
        set res [$rd read]
        assert {[lindex $res 0 0] eq {s2}}
        assert {[lindex $res 0 1 0 1] eq {field one}}
        assert {[lindex $res 0 1 1 1] eq {field two}}
        $rd close
    }

    test {XDEL basic test} {
        r del somestream
        r xadd somestream * foo value0
        set id [r xadd somestream * foo value1]
        r xadd somestream * foo value2
        r xdel somestream $id
        assert {[r xlen somestream] == 2}
        set result [r xrange somestream - +]
        assert {[lindex $result 0 1 1] eq {value0}}
        assert {[lindex $result 1 1 1] eq {value2}}
    }

    test {XDEL multiply id test} {
        r del somestream
        r xadd somestream 1-1 a 1
        r xadd somestream 1-2 b 2
        r xadd somestream 1-3 c 3
        r xadd somestream 1-4 d 4
        r xadd somestream 1-5 e 5
        assert {[r xlen somestream] == 5}
        assert {[r xdel somestream 1-1 1-4 1-5 2-1] == 3}
        assert {[r xlen somestream] == 2}
        set result [r xrange somestream - +]
        assert {[dict get [lindex $result 0 1] b] eq {2}}
        assert {[dict get [lindex $result 1 1] c] eq {3}}
    }
    # Here the idea is to check the consistency of the stream data structure
    # as we remove all the elements down to zero elements.
    test {XDEL fuzz test} {
        r del somestream
        set ids {}
        set x 0; # Length of the stream
        while 1 {
            lappend ids [r xadd somestream * item $x]
            incr x
            # Add enough elements to have a few radix tree nodes inside the stream.
            if {[dict get [r xinfo stream somestream] radix-tree-keys] > 20} break
        }

        # Now remove all the elements till we reach an empty stream
        # and after every deletion, check that the stream is sane enough
        # to report the right number of elements with XRANGE: this will also
        # force accessing the whole data structure to check sanity.
        assert {[r xlen somestream] == $x}

        # We want to remove elements in random order to really test the
        # implementation in a better way.
        set ids [lshuffle $ids]
        foreach id $ids {
            assert {[r xdel somestream $id] == 1}
            incr x -1
            assert {[r xlen somestream] == $x}
            # The test would be too slow calling XRANGE for every iteration.
            # Do it every 100 removal.
            if {$x % 100 == 0} {
                set res [r xrange somestream - +]
                assert {[llength $res] == $x}
            }
        }
    }

    test {XACKDEL returns syntax error when IDS token is missing after mode} {
        r DEL teststream
        r XADD teststream 1 msg hello
        r XGROUP CREATE teststream testgrp 0
        assert_error "*syntax error*" {r XACKDEL teststream testgrp KEEPREF NOIDS 1 1}
        assert_error "*syntax error*" {r XACKDEL teststream testgrp DELREF NOIDS 1 1}
        assert_error "*syntax error*" {r XACKDEL teststream testgrp ACKED NOIDS 1 1}
    }

    test {XACKDEL wrong number of args} {
        assert_error {*wrong number of arguments*} {r XACKDEL s}
        assert_error {*wrong number of arguments*} {r XACKDEL s grp}
    }

    test {XACKDEL w/ KEEPREF keeps refs in other consumer groups' PEL} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 KEEPREF IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]

        # Group 2 still has ref in PEL
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal 2-0 [lindex $pend 1]
    }

    test {XACKDEL uses KEEPREF by default} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]

        # Group 2 still has ref in PEL
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal 2-0 [lindex $pend 1]
    }

    test {XACKDEL w/ ACKED doesn't delete when 2nd consumer group has message in PEL} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1 w/ ACKED only ack's, doesn't delete b/c group2 still hasn't gotten there
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 2 [lindex $ids 0]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Group 2 w/ ACKED both ack's and deletes now that all groups have ACK'd
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp2 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]
    }

    # The claim checking logic uses `last_id`. So using XCLAIM to FORCE setting the LAST_ID
    # would naturally affect this.
    test {XACKDEL w/ ACKED doesn't delete when 2nd consumer group hasn't claimed message yet} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Group 1 w/ ACKED only ack's, doesn't delete b/c group2 still hasn't gotten there
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 2 [lindex $ids 0]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Group 2 w/ ACKED both ack's and deletes now that all groups have ACK'd
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >
        set ids [r XACKDEL testxadstream testxadgrp2 ACKED IDS 1 2-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]
    }

    test {XACKDEL w/ ACKED acks dangling PEL reference after plain XDEL} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XGROUP CREATE testxadstream testxadgrp2 0

        # Only group 1 delivers the message; group 2's last_id stays at 0-0.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1-0 [lindex $pend 1]

        # Plain XDEL removes the entry but leaves group 1's PEL reference dangling.
        assert_equal 1 [r XDEL testxadstream 1-0]

        # Acking the dangling reference replies 1 (acked, nothing left to
        # delete), not 2 (blocked by group 2): the entry no longer exists and
        # can never be delivered to group 2.
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # The dangling reference is gone from group 1's PEL and the stream is
        # still empty.
        assert_equal 0 [r XLEN testxadstream]
        assert_equal {} [lindex [r XPENDING testxadstream testxadgrp1] 1]
        assert_equal {} [lindex [r XPENDING testxadstream testxadgrp2] 1]
    }

    test {XACKDEL w/ ACKED doesn't delete when 2nd group has message pending after plain XDEL} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XGROUP CREATE testxadstream testxadgrp2 0

        # Both groups deliver the message, then plain XDEL removes the entry,
        # leaving both PEL references dangling.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >
        assert_equal 1 [r XDEL testxadstream 1-0]

        # Group 2 still has the message pending, so deletion stays blocked (2).
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 2 [lindex $ids 0]

        # Group 1 was acked, group 2's reference is untouched.
        assert_equal {} [lindex [r XPENDING testxadstream testxadgrp1] 1]
        assert_equal 1-0 [lindex [r XPENDING testxadstream testxadgrp2] 1]
    }

    test {XACKDEL w/ DELREF deletes from stream and 2nd consumer group's PEL even if not ACK'd} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1 w/ DELREF does ACK in group 1, removes from group 1's PEL, and deletes from stream
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 DELREF IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]

        # And Group 2 still has the message in it's PEL
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal {} [lindex $pend 1]
    }

    test {XACKDEL w/ DELREF skips deleting refs when target group never received message} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        # grp1 created first and reads the message; grp2 (target) never reads it.
        # "grp1" < "grp2" so grp1 is iterated first.
        r XGROUP CREATE testxadstream grp1 0
        r XGROUP CREATE testxadstream grp2 0
        r XREADGROUP GROUP grp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Target grp2 never had 1-0 pending -> must reply -1 and not change any state.
        set ids [r XACKDEL testxadstream grp2 DELREF IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]

        # Stream entry is still be present.
        assert_equal {{1-0 {msg hello}}} [r XRANGE testxadstream 1-0 1-0]

        # grp1's PEL entry is untouched.
        set pend [r XPENDING testxadstream grp1]
        assert_equal 1-0 [lindex $pend 1]
    }

    test {XACKDEL w/ ACKED is a no-op when target group already acked the message} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        r XGROUP CREATE testxadstream grp1 0
        r XGROUP CREATE testxadstream grp2 0
        r XREADGROUP GROUP grp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP grp2 testxadcnsmr COUNT 1 STREAMS testxadstream >
        # Target grp2 acks the message, dropping it from grp2's PEL.
        r XACK testxadstream grp2 1-0

        # grp2 no longer has 1-0 pending, so reply -1 and dont modify anything.
        set ids [r XACKDEL testxadstream grp2 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]
        assert_equal {{1-0 {msg hello}}} [r XRANGE testxadstream 1-0 1-0]

        # grp1 still holds its PEL entry.
        set pend [r XPENDING testxadstream grp1]
        assert_equal 1-0 [lindex $pend 1]
    }

    test {XACKDEL w/ mix of existing and non-existent messages} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 IDS 4 2 10 99 234]
        assert_equal 4 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal -1 [lindex $ids 1]
        assert_equal -1 [lindex $ids 2]
        assert_equal -1 [lindex $ids 3]
        assert_equal {} [r xrange testxadstream 2 2]

        # Group 2 still has ref in PEL
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal 2-0 [lindex $pend 1]
    }

    test {XACKDEL multiple IDs some acked some not} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 2-0 f v2
        r XADD testxadstream 3-0 f v3
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >

        # Delete 1-0 and 3-0; leave 2-0 in stream; 99-0 doesn't exist
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 3 1-0 3-0 99-0]
        assert_equal 3 [llength $ids]
        assert_equal 1 [lindex $ids 0]    ;# 1-0 deleted
        assert_equal 1 [lindex $ids 1]    ;# 3-0 deleted
        assert_equal -1 [lindex $ids 2]   ;# 99-0 not found
        assert_equal 1 [r XLEN testxadstream]
        assert_equal 2-0 [lindex [lindex [r XRANGE testxadstream - +] 0] 0]
    }

    test {XACKDEL w/ message not claimed does nothing} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Group 1
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 2 99 2]
        assert_equal 2 [llength $ids]
        assert_equal -1 [lindex $ids 0]
        assert_equal -1 [lindex $ids 1]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Group 2
        set ids [r XACKDEL testxadstream testxadgrp2 ACKED IDS 2 2 99]
        assert_equal 2 [llength $ids]
        assert_equal -1 [lindex $ids 0]
        assert_equal -1 [lindex $ids 1]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Check stream length
        assert_equal 2 [r xlen testxadstream]
    }

    test {XACKDEL run multiple times returns -1 after first time} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XGROUP CREATE testxadstream testxadgrp2 1
        r XADD testxadstream 2 msg2 hello2

        # Setup consumer groups w/ message in both groups PEL
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # Group 1 w/ ACKED only ack's, doesn't delete b/c group2 still hasn't gotten there
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 2 [lindex $ids 0]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Group 1 run again now returns -1
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]
        assert_equal {{2-0 {msg2 hello2}}} [r xrange testxadstream 2 2]

        # Group 2 w/ ACKED both ack's and deletes now that all groups have ACK'd
        set pend [r XPENDING testxadstream testxadgrp2]
        assert_equal 2-0 [lindex $pend 1]
        set ids [r XACKDEL testxadstream testxadgrp2 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 2 2]
    }

    test {XACKDEL with non-existent stream and group} {
        r DEL testxadstream

        # Missing stream and group
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]

        # Missing Group
        r XADD testxadstream 1 msg hello
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 2]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]
    }

    test {XACKDEL should fail if given an invalid stream ID} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >
        assert_error "*Invalid stream ID*" {r XACKDEL testxadstream testxadgrp1 IDS 1 not-a-valid-id}
    }

    test {XACKDEL should fail if called on a non-stream key} {
        r DEL testxadstream
        r SET testxadstream notastream
        assert_error "*WRONGTYPE*" {r XACKDEL testxadstream testxadgrp1 IDS 1 1-0}
        r DEL testxadstream
    }

    test {XACKDEL should fail if given an unrecognized mode} {
        r DEL testxadstream
        r XADD testxadstream 1 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 1
        assert_error "*" {r XACKDEL testxadstream testxadgrp1 BADMODE IDS 1 1-0}
    }

    test {XACKDEL IDS numids must be a positive integer} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        assert_error {*Number of IDs must be a positive integer*} {r XACKDEL testxadstream testxadgrp1 IDS abc 1-0}
        assert_error {*Number of IDs must be a positive integer*} {r XACKDEL testxadstream testxadgrp1 IDS 0 1-0}
        assert_error {*Number of IDs must be a positive integer*} {r XACKDEL testxadstream testxadgrp1 IDS -5 1-0}
    }

    test {XACKDEL IDS numids must match argument count} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        assert_error {*syntax error*} {r XACKDEL testxadstream testxadgrp1 IDS 3 1-0 2-0}
        assert_error {*syntax error*} {r XACKDEL testxadstream testxadgrp1 IDS 1 1-0 2-0}
    }

    test {XACKDEL with more than 8 IDs exercises dynamic allocation} {
        r DEL teststream
        # STREAMID_STATIC_VECTOR_LEN is 8, use 10 to force zmalloc path
        for {set i 1} {$i <= 10} {incr i} {
            r XADD teststream $i msg hello
        }
        r XGROUP CREATE teststream testgrp 0
        r XREADGROUP GROUP testgrp consumer1 COUNT 10 STREAMS teststream >
        set ids [r XACKDEL teststream testgrp IDS 10 1 2 3 4 5 6 7 8 9 10]
        assert_equal 10 [llength $ids]
        foreach id $ids {
            assert_equal 1 $id
        }
        assert_equal 0 [r XLEN teststream]
    }

    test {XACKDEL returns -1 for deleted entry not in group PEL} {
        r DEL teststream
        r XADD teststream 1-0 msg hello
        r XGROUP CREATE teststream testgrp 0
        # Message never claimed, so not in any PEL. Delete it from the stream.
        r XDEL teststream 1-0
        set res [r XACKDEL teststream testgrp IDS 1 1-0]
        assert_equal 1 [llength $res]
        assert_equal -1 [lindex $res 0]
    }

    test {XACKDEL updates first_id via streamGetEdgeID when first entry is deleted but stream is non-empty} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        r XADD testxadstream 2-0 msg2 hello2
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >

        # Delete 1-0 (the first entry) while 2-0 remains; triggers the streamGetEdgeID path
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # 2-0 must still be present and must now be the first entry (first_id updated)
        assert_equal 1 [r XLEN testxadstream]
        set entries [r XRANGE testxadstream - +]
        assert_equal 1 [llength $entries]
        assert_equal 2-0 [lindex [lindex $entries 0] 0]
    }

    test {XACKDEL DELREF deletes entry when non-target group has not yet claimed it} {
        r DEL testxadstream
        r XADD testxadstream 1-0 msg hello
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XGROUP CREATE testxadstream testxadgrp2 0

        # Only grp1 claims the message; grp2 has never read it (beyond grp2's last_id)
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        set ids [r XACKDEL testxadstream testxadgrp1 DELREF IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # Entry must be deleted from the stream even though grp2 never had a PEL entry for it
        assert_equal 0 [r XLEN testxadstream]
        assert_equal {} [r XRANGE testxadstream - +]
        set pend2 [r XPENDING testxadstream testxadgrp2]
        assert_equal 0 [lindex $pend2 0]
    }

    test {XACKDEL ACKED returns 1 when stream entry was already removed via XDEL} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # XDEL removes the stream entry but leaves the PEL entry intact
        r XDEL testxadstream 1-0
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1 [lindex $pend 0]

        # XACKDEL clears the PEL and still returns 1 even though already deleted
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # Check that XACKDEL ACKED removes the dangling PEL entry left after XDEL
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 0 [lindex $pend 0]
    }

    test {XACKDEL KEEPREF returns 1 when stream entry was already removed via XDEL} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # XDEL removes the stream entry but leaves the PEL entry intact
        r XDEL testxadstream 1-0
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1 [lindex $pend 0]

        # XACKDEL clears the PEL and still returns 1 even though already deleted
        set ids [r XACKDEL testxadstream testxadgrp1 KEEPREF IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # Check that XACKDEL KEEPREF removes the dangling PEL entry left after XDEL
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 0 [lindex $pend 0]
    }

    test {XACKDEL DELREF returns 1 when stream entry was already removed via XDEL} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        # XDEL removes the stream entry but leaves the PEL entry intact
        r XDEL testxadstream 1-0
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1 [lindex $pend 0]

        # XACKDEL clears the PEL and still returns 1 even though already deleted
        set ids [r XACKDEL testxadstream testxadgrp1 DELREF IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]

        # Check that XACKDEL DELREF removes the dangling PEL entry left after XDEL
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 0 [lindex $pend 0]
    }

    test {XACKDEL DELREF returns -1 when stream entry was deleted and was never pending in target group} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XGROUP CREATE testxadstream testxadgrp2 0
        r XREADGROUP GROUP testxadgrp2 testxadcnsmr COUNT 1 STREAMS testxadstream >
        assert_equal 1 [lindex [r XPENDING testxadstream testxadgrp2] 0]

        r XDEL testxadstream 1-0
        set ids [r XACKDEL testxadstream testxadgrp1 DELREF IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal -1 [lindex $ids 0]
        assert_equal 1 [lindex [r XPENDING testxadstream testxadgrp2] 0]
    }

    test {XACKDEL ACKED with a single consumer group deletes the entry} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 1 STREAMS testxadstream >

        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 1-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal 0 [r XLEN testxadstream]
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 0 [lindex $pend 0]
    }

    test {XACKDEL ACKED drains PEL despite XGROUP SETID moving last_id backward} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        r XGROUP CREATE testxadstream testxadgrp1 0

        # Claim both entries: last_id advances to 5-0 and both land in the PEL.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2 [lindex $pend 0]
        assert_equal 5-0 [lindex $pend 2]

        # Move last_id back before the latest claimed entry. 5-0 stays in the
        # PEL even though id > last_id now.
        r XGROUP SETID testxadstream testxadgrp1 1-0
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2 [lindex $pend 0]

        # ACKED must still drain the dangling 5-0 PEL entry and delete the msg.
        set ids [r XACKDEL testxadstream testxadgrp1 ACKED IDS 1 5-0]
        assert_equal 1 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal {} [r xrange testxadstream 5-0 5-0]

        # 5-0 should be gone from the PEL; 1-0 remains pending.
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1 [lindex $pend 0]
        assert_equal 1-0 [lindex $pend 1]
    }

    test {XDELEX deletes items} {
        r DEL teststream
        r XADD teststream 1 msg helllo
        r XADD teststream 2 msg helllo
        r XADD teststream 3 msg helllo
        set resp [ r XDELEX teststream IDS 1 1 ]
        assert_equal 1 [llength $resp]
        assert_equal 1 [lindex $resp 0]

        assert_equal 2 [ r XLEN teststream ]
    }

    test {XDELEX on non-existent key returns -1 for each ID} {
        r DEL nonexistent
        set resp [r XDELEX nonexistent IDS 2 1 2]
        assert_equal 2 [llength $resp]
        assert_equal -1 [lindex $resp 0]
        assert_equal -1 [lindex $resp 1]
    }

    test {XDELEX on wrong key type returns error} {
        r DEL testset
        r SADD testset a b c
        assert_error "*WRONGTYPE*" {r XDELEX testset IDS 1 1}
    }

    test {XDELEX w/ ACKED only deletes acked items} {
        r DEL teststream
        r XADD teststream 1 msg helllo
        r XADD teststream 2 msg helllo
        r XADD teststream 3 msg helllo

        r XGROUP CREATE teststream testgrp1 0
        r XREADGROUP GROUP testgrp1 testconsumer COUNT 1 STREAMS teststream >
        r XACK teststream testgrp1 1

        set ids [ r XDELEX teststream ACKED IDS 3 1 2 99 ]
        assert_equal 3 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal 2 [lindex $ids 1]
        assert_equal -1 [lindex $ids 2]

        assert_equal 2 [ r XLEN teststream ]
    }

    test {XDELEX ACKED blocks deletion for entries pending below a rewound last_id} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        r XGROUP CREATE testxadstream testxadgrp1 0

        # Claim both entries: last_id advances to 5-0 and both land in the PEL.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >

        # Move last_id back before 5-0, which stays in the PEL (id > last_id).
        r XGROUP SETID testxadstream testxadgrp1 1-0

        # 5-0 is still pending in the group, so ACKED must not delete it.
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal 2 [lindex $ids 0]
        assert_equal 2 [r XLEN testxadstream]
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2 [lindex $pend 0]

        # After XACK drains the PEL entry, deletion stays blocked because the
        # rewound delivery cursor means the group may still be served 5-0 by
        # XREADGROUP "" (same fallback as XACKDEL ACKED).
        r XACK testxadstream testxadgrp1 5-0
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal 2 [lindex $ids 0]
        assert_equal 2 [r XLEN testxadstream]

        # Catching the cursor back up unblocks deletion.
        r XGROUP SETID testxadstream testxadgrp1 5-0
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal 1 [lindex $ids 0]
        assert_equal 1 [r XLEN testxadstream]
    }

    test {XDELEX ACKED reports pending ref even when a clean group is iterated first} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        # agrp sorts before zgrp, so it is iterated first; it never claims 5-0.
        r XGROUP CREATE testxadstream agrp 0
        r XGROUP CREATE testxadstream zgrp 0
        r XREADGROUP GROUP zgrp zcnsmr COUNT 10 STREAMS testxadstream >

        # Remove the stream entry, leaving 5-0 dangling only in zgrp's PEL.
        r XDEL testxadstream 5-0

        # The dangling pending ref must block ACKED with 2; the reply cannot
        # depend on which consumer group the iteration reaches first.
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal 2 [lindex $ids 0]
        assert_equal 1 [r XLEN testxadstream]
        set pend [r XPENDING testxadstream zgrp]
        assert_equal 2 [lindex $pend 0]
    }

    test {XDELEX ACKED returns -1 for deleted entry not referenced by any group} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        r XGROUP CREATE testxadstream testxadgrp1 0
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >
        r XGROUP SETID testxadstream testxadgrp1 1-0
        r XACK testxadstream testxadgrp1 5-0

        # Remove the entry; nothing references it anymore. The rewound last_id
        # must not produce 2, since a deleted entry can never be re-delivered.
        r XDEL testxadstream 5-0
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal -1 [lindex $ids 0]
        assert_equal 1 [r XLEN testxadstream]
    }

    test {XDELEX ACKED reports pending ref, not -1, when entry is deleted below a rewound last_id} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        r XGROUP CREATE testxadstream testxadgrp1 0

        # Claim both entries, then rewind last_id below the still-pending 5-0.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >
        r XGROUP SETID testxadstream testxadgrp1 1-0

        # Remove the stream entry, leaving 5-0 dangling in the PEL.
        r XDEL testxadstream 5-0

        # The dangling pending ref must block ACKED (2), like when the group
        # cursor is ahead of the ID, instead of reporting -1 (not found).
        set ids [r XDELEX testxadstream ACKED IDS 1 5-0]
        assert_equal 2 [lindex $ids 0]
        assert_equal 1 [r XLEN testxadstream]
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 2 [lindex $pend 0]
    }

    test {XDELEX DELREF clears PEL ref even when last_id was rewound below it} {
        r DEL testxadstream
        r XADD testxadstream 1-0 f v1
        r XADD testxadstream 5-0 f v5
        r XGROUP CREATE testxadstream testxadgrp1 0

        # Claim both entries, then rewind last_id below the still-pending 5-0.
        r XREADGROUP GROUP testxadgrp1 testxadcnsmr COUNT 10 STREAMS testxadstream >
        r XGROUP SETID testxadstream testxadgrp1 1-0

        # DELREF must remove the pending ref even though 5-0 > last_id.
        set ids [r XDELEX testxadstream DELREF IDS 1 5-0]
        assert_equal 1 [lindex $ids 0]
        assert_equal 1 [r XLEN testxadstream]

        # Only 1-0 remains pending; the 5-0 ref must be gone.
        set pend [r XPENDING testxadstream testxadgrp1]
        assert_equal 1 [lindex $pend 0]
        assert_equal 1-0 [lindex $pend 1]
        assert_equal 1-0 [lindex $pend 2]
    }

    test {XDELEX w/ KEEPREF deletes all but keeps refs in consumer group PELs} {
        r DEL teststream
        r XADD teststream 1 msg helllo
        r XADD teststream 2 msg helllo
        r XADD teststream 3 msg helllo

        r XGROUP CREATE teststream testgrp1 0
        r XREADGROUP GROUP testgrp1 testconsumer COUNT 1 STREAMS teststream >

        set ids [ r XDELEX teststream KEEPREF IDS 3 1 2 99 ]
        assert_equal 3 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal 1 [lindex $ids 1]
        assert_equal -1 [lindex $ids 2]

        assert_equal {1 1-0 1-0 {{testconsumer 1}}} [r XPENDING teststream testgrp1]

        assert_equal 1 [ r XLEN teststream ]
    }

    test {XDELEX w/ DELREF deletes entries and clears consumer group PEL refs} {
        r DEL teststream
        r XADD teststream 1 msg helllo
        r XADD teststream 2 msg helllo
        r XADD teststream 3 msg helllo

        r XGROUP CREATE teststream testgrp1 0
        r XREADGROUP GROUP testgrp1 testconsumer COUNT 1 STREAMS teststream >

        set ids [ r XDELEX teststream DELREF IDS 3 1 2 99 ]
        assert_equal 3 [llength $ids]
        assert_equal 1 [lindex $ids 0]
        assert_equal 1 [lindex $ids 1]
        assert_equal -1 [lindex $ids 2]

        assert_equal {0 {} {} {}} [r XPENDING teststream testgrp1]

        assert_equal 1 [ r XLEN teststream ]
    }

    test {XDELEX DELREF signals WATCH when removing an orphaned PEL ref} {
        r DEL teststream
        r XADD teststream 1-0 msg hello
        r XGROUP CREATE teststream grp1 0
        r XREADGROUP GROUP grp1 consumer COUNT 1 STREAMS teststream >

        # Delete the entry but keep its (now orphaned) PEL reference.
        r XDELEX teststream KEEPREF IDS 1 1-0
        assert_equal 0 [r XLEN teststream]
        assert_equal {1 1-0 1-0 {{consumer 1}}} [r XPENDING teststream grp1]

        # DELREF clearing the orphaned NACK modifies the key even though no
        # stream entry is deleted, so the pending MULTI/EXEC must abort and
        # return the empty reply.
        r WATCH teststream
        r XDELEX teststream DELREF IDS 1 1-0
        r MULTI
        r ping
        assert_equal {} [r EXEC]

        assert_equal {0 {} {} {}} [r XPENDING teststream grp1]
    }

    test {XDELEX on already-deleted ID returns -1} {
        r DEL teststream
        r XADD teststream 1 msg hello
        r XADD teststream 2 msg hello

        # First delete succeeds
        set resp [r XDELEX teststream IDS 1 1]
        assert_equal 1 [lindex $resp 0]

        # Second delete on the same ID returns -1
        set resp [r XDELEX teststream IDS 1 1]
        assert_equal -1 [lindex $resp 0]
    }

    test {XDELEX should fail on invalid stream ID format} {
        r DEL teststream
        r XADD teststream 1 msg hello
        assert_error "*Invalid stream ID specified*" {r XDELEX teststream IDS 1 not-a-valid-id}
    }

    test {XDELEX w/ KEEPREF preserves second consumer group's PEL} {
        r DEL teststream
        r XADD teststream 1-0 msg hello
        r XADD teststream 2-0 msg hello
        r XGROUP CREATE teststream grp1 0
        r XGROUP CREATE teststream grp2 0
        r XREADGROUP GROUP grp1 consumer COUNT 1 STREAMS teststream >
        r XREADGROUP GROUP grp2 consumer COUNT 1 STREAMS teststream >

        # KEEPREF: delete from stream but leave grp2's PEL reference intact
        set ids [r XDELEX teststream KEEPREF IDS 1 1-0]
        assert_equal 1 [lindex $ids 0]

        assert_equal {1 1-0 1-0 {{consumer 1}}} [r XPENDING teststream grp2]
        assert_equal 1 [r XLEN teststream]
    }

    test {XDELEX w/ DELREF clears all consumer groups' PELs} {
        r DEL teststream
        r XADD teststream 1-0 msg hello
        r XADD teststream 2-0 msg hello
        r XGROUP CREATE teststream grp1 0
        r XGROUP CREATE teststream grp2 0
        r XREADGROUP GROUP grp1 consumer COUNT 1 STREAMS teststream >
        r XREADGROUP GROUP grp2 consumer COUNT 1 STREAMS teststream >

        # DELREF: delete from stream and wipe all groups' PEL references
        set ids [r XDELEX teststream DELREF IDS 1 1-0]
        assert_equal 1 [lindex $ids 0]

        assert_equal {0 {} {} {}} [r XPENDING teststream grp1]
        assert_equal {0 {} {} {}} [r XPENDING teststream grp2]
        assert_equal 1 [r XLEN teststream]
    }

    test {XDELEX w/ ACKED waits for all consumer groups before deleting} {
        r DEL teststream
        r XADD teststream 1-0 msg hello
        r XGROUP CREATE teststream grp1 0
        r XGROUP CREATE teststream grp2 0
        r XREADGROUP GROUP grp1 consumer COUNT 1 STREAMS teststream >
        r XREADGROUP GROUP grp2 consumer COUNT 1 STREAMS teststream >

        # grp1 acks but grp2 still has it in PEL → no deletion
        r XACK teststream grp1 1-0
        set ids [r XDELEX teststream ACKED IDS 1 1-0]
        assert_equal 2 [lindex $ids 0]
        assert_equal 1 [r XLEN teststream]

        # grp2 acks; all groups done → deletion occurs
        r XACK teststream grp2 1-0
        set ids [r XDELEX teststream ACKED IDS 1 1-0]
        assert_equal 1 [lindex $ids 0]
        assert_equal 0 [r XLEN teststream]
    }

    test {XDELEX returns syntax error when IDS token is missing after mode} {
        r DEL teststream
        r XADD teststream 1 msg hello
        assert_error "*syntax error*" {r XDELEX teststream KEEPREF NOIDS 1 1}
        assert_error "*syntax error*" {r XDELEX teststream DELREF NOIDS 1 1}
        assert_error "*syntax error*" {r XDELEX teststream ACKED NOIDS 1 1}
    }

    test {XDELEX returns error for unrecognized mode token} {
        r DEL teststream
        r XADD teststream 1 msg hello
        assert_error "*syntax error*" {r XDELEX teststream BADMODE IDS 1 1}
    }

    test {XDELEX returns error for invalid numids} {
        r DEL teststream
        r XADD teststream 1 msg hello
        assert_error "*positive integer*" {r XDELEX teststream IDS 0 1}
        assert_error "*positive integer*" {r XDELEX teststream IDS -1 1}
        assert_error "*positive integer*" {r XDELEX teststream IDS abc 1}
    }

    test {XDELEX returns error when numids does not match ID count} {
        r DEL teststream
        r XADD teststream 1 msg hello
        r XADD teststream 2 msg hello
        # Too few IDs provided for numids
        assert_error "*syntax error*" {r XDELEX teststream IDS 3 1 2}
        # Too many IDs provided for numids
        assert_error "*syntax error*" {r XDELEX teststream IDS 1 1 2}
    }

    test {XDELEX with more than 8 IDs exercises dynamic allocation} {
        r DEL teststream
        # STREAMID_STATIC_VECTOR_LEN is 8, use 10 to force zmalloc path
        for {set i 1} {$i <= 10} {incr i} {
            r XADD teststream $i msg hello
        }
        set ids [r XDELEX teststream IDS 10 1 2 3 4 5 6 7 8 9 10]
        assert_equal 10 [llength $ids]
        foreach id $ids {
            assert_equal 1 $id
        }
        assert_equal 0 [r XLEN teststream]
    }

    test {XDELEX with more than 8 IDs and ACKED mode exercises dynamic allocation} {
        r DEL teststream
        for {set i 1} {$i <= 10} {incr i} {
            r XADD teststream $i msg hello
        }
        r XGROUP CREATE teststream grp 0
        # Read all entries into the group's PEL
        r XREADGROUP GROUP grp consumer COUNT 10 STREAMS teststream >
        # Ack all so ACKED mode can delete them
        for {set i 1} {$i <= 10} {incr i} {
            r XACK teststream grp $i
        }
        set ids [r XDELEX teststream ACKED IDS 10 1 2 3 4 5 6 7 8 9 10]
        assert_equal 10 [llength $ids]
        foreach id $ids {
            assert_equal 1 $id
        }
        assert_equal 0 [r XLEN teststream]
    }

    test {XRANGE fuzzing} {
        set items [r XRANGE mystream{t} - +]
        set low_id [lindex $items 0 0]
        set high_id [lindex $items end 0]
        for {set j 0} {$j < 100} {incr j} {
            set start [streamRandomID $low_id $high_id]
            set end [streamRandomID $low_id $high_id]
            set range [r xrange mystream{t} $start $end]
            set tcl_range [streamSimulateXRANGE $items $start $end]
            if {$range ne $tcl_range} {
                puts "*** WARNING *** - XRANGE fuzzing mismatch: $start - $end"
                puts "---"
                puts "XRANGE: '$range'"
                puts "---"
                puts "TCL: '$tcl_range'"
                puts "---"
                fail "XRANGE fuzzing failed, check logs for details"
            }
        }
    }

    test {XREVRANGE regression test for issue #5006} {
        # Add non compressed entries
        r xadd teststream 1234567891230 key1 value1
        r xadd teststream 1234567891240 key2 value2
        r xadd teststream 1234567891250 key3 value3

        # Add SAMEFIELD compressed entries
        r xadd teststream2 1234567891230 key1 value1
        r xadd teststream2 1234567891240 key1 value2
        r xadd teststream2 1234567891250 key1 value3

        assert_equal [r xrevrange teststream 1234567891245 -] {{1234567891240-0 {key2 value2}} {1234567891230-0 {key1 value1}}}

        assert_equal [r xrevrange teststream2 1234567891245 -] {{1234567891240-0 {key1 value2}} {1234567891230-0 {key1 value1}}}
    }

    test {XREAD streamID edge (no-blocking)} {
        r del x
        r XADD x 1-1 f v
        r XADD x 1-18446744073709551615 f v
        r XADD x 2-1 f v
        set res [r XREAD BLOCK 0 STREAMS x 1-18446744073709551615]
        assert {[lindex $res 0 1 0] == {2-1 {f v}}}
    }

    test {XREAD streamID edge (blocking)} {
        r del x
        set rd [valkey_deferring_client]
        $rd XREAD BLOCK 0 STREAMS x 1-18446744073709551615
        wait_for_blocked_clients_count 1
        r XADD x 1-1 f v
        r XADD x 1-18446744073709551615 f v
        r XADD x 2-1 f v
        set res [$rd read]
        assert {[lindex $res 0 1 0] == {2-1 {f v}}}
        $rd close
    }

    test {XADD streamID edge} {
        r del x
        r XADD x 2577343934890-18446744073709551615 f v ;# we need the timestamp to be in the future
        r XADD x * f2 v2
        assert_equal [r XRANGE x - +] {{2577343934890-18446744073709551615 {f v}} {2577343934891-0 {f2 v2}}}
    }

    test {XTRIM with MAXLEN option basic test} {
        r DEL mystream
        for {set j 0} {$j < 1000} {incr j} {
            if {rand() < 0.9} {
                r XADD mystream * xitem $j
            } else {
                r XADD mystream * yitem $j
            }
        }
        r XTRIM mystream MAXLEN 666
        assert {[r XLEN mystream] == 666}
        r XTRIM mystream MAXLEN = 555
        assert {[r XLEN mystream] == 555}
        r XTRIM mystream MAXLEN ~ 444
        assert {[r XLEN mystream] == 500}
        r XTRIM mystream MAXLEN ~ 400
        assert {[r XLEN mystream] == 400}
    }

    test {XTRIM with MAXLEN 0 keeps an empty stream key} {
        r DEL mystream
        r XADD mystream 1-0 f v
        r XADD mystream 2-0 f v
        assert_equal 2 [r XTRIM mystream MAXLEN = 0]
        assert_equal 1 [r EXISTS mystream]
        set reply [r XINFO STREAM mystream]
        assert_equal 0 [dict get $reply length]
        assert_equal "2-0" [dict get $reply last-generated-id]
        assert_equal "0-0" [dict get $reply recorded-first-entry-id]
    }

    test {XADD with LIMIT consecutive calls} {
        r del mystream
        r config set stream-node-max-entries 10
        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        r XADD mystream MAXLEN ~ 55 LIMIT 30 * xitem v
        assert {[r xlen mystream] == 71}
        r XADD mystream MAXLEN ~ 55 LIMIT 30 * xitem v
        assert {[r xlen mystream] == 62}
        r config set stream-node-max-entries 100
    }

    test {XTRIM with ~ is limited} {
        r del mystream
        r config set stream-node-max-entries 1
        for {set j 0} {$j < 102} {incr j} {
            r XADD mystream * xitem v
        }
        r XTRIM mystream MAXLEN ~ 1
        assert {[r xlen mystream] == 2}
        r config set stream-node-max-entries 100
    }

    test {XTRIM without ~ is not limited} {
        r del mystream
        r config set stream-node-max-entries 1
        for {set j 0} {$j < 102} {incr j} {
            r XADD mystream * xitem v
        }
        r XTRIM mystream MAXLEN 1
        assert {[r xlen mystream] == 1}
        r config set stream-node-max-entries 100
    }

    test {XTRIM without ~ and with LIMIT} {
        r del mystream
        r config set stream-node-max-entries 1
        for {set j 0} {$j < 102} {incr j} {
            r XADD mystream * xitem v
        }
        assert_error ERR* {r XTRIM mystream MAXLEN 1 LIMIT 30}
    }

    test {XTRIM with LIMIT delete entries no more than limit} {
        r del mystream
        r config set stream-node-max-entries 2
        for {set j 0} {$j < 3} {incr j} {
            r XADD mystream * xitem v
        }
        assert {[r XTRIM mystream MAXLEN ~ 0 LIMIT 1] == 0}
        assert {[r XTRIM mystream MAXLEN ~ 0 LIMIT 2] == 2}
    }

    test {XTRIM MINID marking last entry in listpack as deleted} {
        # Regression test: when XTRIM marks the last entry in a listpack
        # node as deleted, the pointer past the lp-count field is NULL
        # (EOF). The delta recalculation after lpReplaceInteger must
        # handle this to avoid listpack corruption.
        r del mystream
        r config set stream-node-max-entries 3

        # Add 4 entries: first 3 go into node 1, 4th into node 2.
        r XADD mystream 1-0 f v
        r XADD mystream 2-0 f v
        r XADD mystream 3-0 f v
        r XADD mystream 4-0 f v

        # Exact MINID trim: marks entries 1-0 and 2-0 as deleted inside
        # node 1. Entry 3-0 is the last entry in that node, so after
        # skipping its lp-count the pointer hits EOF (NULL).
        r XTRIM mystream MINID = 4-0

        # Verify the stream is intact and XREAD works.
        assert_equal [r XLEN mystream] 1
        set result [r XRANGE mystream - +]
        assert_equal $result {{4-0 {f v}}}
        set result [r XREAD COUNT 10 STREAMS mystream 0-0]
        assert_equal $result {{mystream {{4-0 {f v}}}}}

        r config set stream-node-max-entries 100
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes}} {
    test {XADD with MAXLEN > xlen can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        r XADD mystream MAXLEN 200 * xitem v
        incr j
        assert {[r xlen mystream] == $j}
        r debug loadaof
        r XADD mystream * xitem v
        incr j
        assert {[r xlen mystream] == $j}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes}} {
    test {XADD with MINID > lastid can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            set id [expr {$j+1}]
            r XADD mystream $id xitem v
        }
        r XADD mystream MINID 1 * xitem v
        incr j
        assert {[r xlen mystream] == $j}
        r debug loadaof
        r XADD mystream * xitem v
        incr j
        assert {[r xlen mystream] == $j}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes stream-node-max-entries 100}} {
    test {XADD with ~ MAXLEN can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        r XADD mystream MAXLEN ~ $j * xitem v
        incr j
        assert {[r xlen mystream] == $j}
        r config set stream-node-max-entries 1
        r debug loadaof
        r XADD mystream * xitem v
        incr j
        assert {[r xlen mystream] == $j}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes stream-node-max-entries 10}} {
    test {XADD with ~ MAXLEN and LIMIT can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        r XADD mystream MAXLEN ~ 55 LIMIT 30 * xitem v
        assert {[r xlen mystream] == 71}
        r config set stream-node-max-entries 1
        r debug loadaof
        r XADD mystream * xitem v
        assert {[r xlen mystream] == 72}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes stream-node-max-entries 100}} {
    test {XADD with ~ MINID can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            set id [expr {$j+1}]
            r XADD mystream $id xitem v
        }
        r XADD mystream MINID ~ $j * xitem v
        incr j
        assert {[r xlen mystream] == $j}
        r config set stream-node-max-entries 1
        r debug loadaof
        r XADD mystream * xitem v
        incr j
        assert {[r xlen mystream] == $j}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes stream-node-max-entries 10}} {
    test {XADD with ~ MINID and LIMIT can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            set id [expr {$j+1}]
            r XADD mystream $id xitem v
        }
        r XADD mystream MINID ~ 55 LIMIT 30 * xitem v
        assert {[r xlen mystream] == 71}
        r config set stream-node-max-entries 1
        r debug loadaof
        r XADD mystream * xitem v
        assert {[r xlen mystream] == 72}
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes stream-node-max-entries 10}} {
    test {XTRIM with ~ MAXLEN can propagate correctly} {
        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        r XTRIM mystream MAXLEN ~ 85
        assert {[r xlen mystream] == 90}
        r config set stream-node-max-entries 1
        r debug loadaof
        r XADD mystream * xitem v
        incr j
        assert {[r xlen mystream] == 91}
        r flushall
    }

    test {XADD/XTRIM strip redundant LIMIT when rewriting for propagation} {
        set aof [get_last_incr_aof_path r]
        set aof_offset [file size $aof]
        r config set stream-node-max-entries 10

        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }
        assert_equal 100 [r xlen mystream]

        r XADD mystream MAXLEN ~ 55 LIMIT 30 * xitem v
        assert_equal 71 [r xlen mystream]

        set len_before_trim [r xlen mystream]
        set trimmed [r XTRIM mystream MAXLEN ~ 50 LIMIT 30]
        assert {$trimmed > 0 && $trimmed <= 30}
        assert_equal [expr {$len_before_trim - $trimmed}] [r xlen mystream]

        set fp [open $aof r]
        fconfigure $fp -translation binary
        seek $fp $aof_offset
        set blob [read $fp]
        close $fp
        assert_equal -1 [string first "LIMIT" $blob]

        r debug loadaof
        assert_equal [expr {$len_before_trim - $trimmed}] [r xlen mystream]
        r flushall
    }

    test {XADD/XTRIM strip every repeated LIMIT when rewriting for propagation} {
        set aof [get_last_incr_aof_path r]
        set aof_offset [file size $aof]
        r config set stream-node-max-entries 10

        for {set j 0} {$j < 100} {incr j} {
            r XADD mystream * xitem v
        }

        # The last LIMIT wins. A LIMIT below the node size (10) trims nothing.
        r XADD mystream MAXLEN ~ 55 LIMIT 5 LIMIT 30 * xitem v
        assert_equal 71 [r xlen mystream]
        r XADD mystream LIMIT 5 MAXLEN ~ 55 LIMIT 6 LIMIT 30 NOMKSTREAM * xitem v
        assert_equal 62 [r xlen mystream]
        assert_equal 10 [r XTRIM mystream MAXLEN ~ 50 LIMIT 5 LIMIT 30]
        assert_equal 52 [r xlen mystream]

        set fp [open $aof r]
        fconfigure $fp -translation binary
        seek $fp $aof_offset
        set blob [read $fp]
        close $fp
        assert_equal -1 [string first "LIMIT" $blob]

        r debug loadaof
        assert_equal 52 [r xlen mystream]
    }
}

start_server {tags {"stream"}} {
    test {XADD can CREATE an empty stream} {
        r XADD mystream MAXLEN 0 * a b
        assert {[dict get [r xinfo stream mystream] length] == 0}
    }

    test {XSETID can set a specific ID} {
        r XSETID mystream "200-0"
        set reply [r XINFO stream mystream]
        assert_equal [dict get $reply last-generated-id] "200-0"
        assert_equal [dict get $reply entries-added] 1
    }

    test {XSETID cannot SETID with smaller ID} {
        r XADD mystream * a b
        catch {r XSETID mystream "1-1"} err
        r XADD mystream MAXLEN 0 * a b
        set err
    } {ERR *smaller*}

    test {XSETID cannot SETID on nonexistent key} {
        catch {r XSETID stream 1-1} err
        set _ $err
    } {ERR no such key}

    test {XSETID cannot run with an offset but without a maximal tombstone} {
        catch {r XSETID stream 1-1 0} err
        set _ $err
    } {ERR syntax error}

    test {XSETID cannot run with a maximal tombstone but without an offset} {
        catch {r XSETID stream 1-1 0-0} err
        set _ $err
    } {ERR syntax error}

    test {XSETID errors on negative offset} {
        catch {r XSETID stream 1-1 ENTRIESADDED -1 MAXDELETEDID 0-0} err
        set _ $err
    } {ERR *must be positive}

    test {XSETID cannot set the maximal tombstone with larger ID} {
        r DEL x
        r XADD x 1-0 a b
        
        catch {r XSETID x "1-0" ENTRIESADDED 1 MAXDELETEDID "2-0" } err
        r XADD mystream MAXLEN 0 * a b
        set err
    } {ERR *smaller*}

    test {XSETID cannot set the offset to less than the length} {
        r DEL x
        r XADD x 1-0 a b
        
        catch {r XSETID x "1-0" ENTRIESADDED 0 MAXDELETEDID "0-0" } err
        r XADD mystream MAXLEN 0 * a b
        set err
    } {ERR *smaller*}

    test {XSETID cannot set smaller ID than current MAXDELETEDID} {
        r DEL x
        r XADD x 1-1 a 1
        r XADD x 1-2 b 2
        r XADD x 1-3 c 3
        r XDEL x 1-2
        r XDEL x 1-3
        set reply [r XINFO stream x]
        assert_equal [dict get $reply max-deleted-entry-id] "1-3"
        catch {r XSETID x "1-2" } err
        set err
    } {ERR *smaller*}
}

start_server {tags {"stream needs:debug external:skip"} overrides {appendonly yes stream-node-max-entries 1}} {
    test {XADD preserves generated IDs and approximate trims on AOF reload without replicas} {
        assert_equal 0 [s connected_slaves]
        assert_equal 0 [s repl_backlog_active]
        for {set i 0} {$i < 10} {incr i} {
            r XADD mylog MAXLEN ~ 5 LIMIT 100 * f $i
        }
        set ids [lmap entry [r XRANGE mylog - +] {lindex $entry 0}]
        set digest [r debug digest]
        assert_equal 5 [llength $ids]

        # Replaying the approximate trim with larger nodes would retain all ten entries.
        r config set stream-node-max-entries 100
        r debug loadaof
        assert_equal $ids [lmap entry [r XRANGE mylog - +] {lindex $entry 0}]
        assert_equal $digest [r debug digest]
    }
}

start_server {
    tags {"stream needs:debug needs:repl external:skip"}
    overrides {appendonly no repl-backlog-ttl 0 stream-node-max-entries 1}
} {
    start_server {overrides {stream-node-max-entries 100}} {
        test {XADD preserves generated IDs and approximate trims on partial resync from the backlog} {
            set primary [srv -1 client]
            set replica [srv 0 client]
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $replica
            wait_replica_online $primary
            set partial_syncs [s -1 sync_partial_ok]

            # Keep the replica from reconnecting until all the writes are in the backlog.
            pause_process [srv 0 pid]
            assert_equal 1 [$primary client kill type replica]
            assert_equal 0 [s -1 connected_slaves]
            assert_equal 1 [s -1 repl_backlog_active]
            for {set i 0} {$i < 10} {incr i} {
                $primary XADD mylog MAXLEN ~ 5 LIMIT 100 * f $i
            }
            resume_process [srv 0 pid]

            wait_replica_online $primary
            assert_equal [expr {$partial_syncs + 1}] [s -1 sync_partial_ok]
            wait_for_ofs_sync $primary $replica
            set ids [lmap entry [$primary XRANGE mylog - +] {lindex $entry 0}]
            assert_equal 5 [llength $ids]
            assert_equal $ids [lmap entry [$replica XRANGE mylog - +] {lindex $entry 0}]
            assert_equal [$primary debug digest] [$replica debug digest]
        }
    }
}

start_server {tags {"stream"}} {
    test {XADD rewrites generated IDs and approximate trims when a replica attaches} {
        set first [r XADD mylog MAXLEN ~ 100 * f a]
        set repl [attach_to_replication_stream]
        set second [r XADD mylog MAXLEN ~ 100 LIMIT 1 * f b]
        set ms [lindex [split $second -] 0]
        set third [r XADD mylog MINID ~ 0-0 $ms-* f c]

        assert_equal [list [list $first {f a}] [list $second {f b}] [list $third {f c}]] [r XRANGE mylog - +]
        assert_replication_stream $repl [list {select *} \
            [list xadd mylog MAXLEN = 2 $second f b] \
            [list xadd mylog MINID = $first $third f c]]
        close_replication_stream $repl
    } {} {needs:repl}

    test {XADD propagates an explicit ID and an exact trim as the client sent them} {
        r DEL mylog
        set repl [attach_to_replication_stream]
        r XADD mylog MAXLEN 3 5-5 f a
        r XADD mylog MINID 5-5 6-6 f b

        assert_equal [list [list 5-5 {f a}] [list 6-6 {f b}]] [r XRANGE mylog - +]
        # Nothing to make deterministic, so neither the ID nor the threshold is
        # rewritten and the request propagates verbatim.
        assert_replication_stream $repl [list {select *} \
            [list xadd mylog MAXLEN 3 5-5 f a] \
            [list xadd mylog MINID 5-5 6-6 f b]]
        close_replication_stream $repl
    } {} {needs:repl}

    test {XADD advances the entries-added counter and sets the recorded-first-entry-id} {
        r DEL x
        r XADD x 1-0 data a

        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply entries-added] 1
        assert_equal [dict get $reply recorded-first-entry-id] "1-0"

        r XADD x 2-0 data a
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply entries-added] 2
        assert_equal [dict get $reply recorded-first-entry-id] "1-0"
    }

    test {XDEL/TRIM are reflected by recorded first entry} {
        r DEL x
        r XADD x 1-0 data a
        r XADD x 2-0 data a
        r XADD x 3-0 data a
        r XADD x 4-0 data a
        r XADD x 5-0 data a

        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply entries-added] 5
        assert_equal [dict get $reply recorded-first-entry-id] "1-0"

        r XDEL x 2-0
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply recorded-first-entry-id] "1-0"

        r XDEL x 1-0
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply recorded-first-entry-id] "3-0"

        r XTRIM x MAXLEN = 2
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply recorded-first-entry-id] "4-0"
    }

    test {Maximum XDEL ID behaves correctly} {
        r DEL x
        r XADD x 1-0 data a
        r XADD x 2-0 data b
        r XADD x 3-0 data c

        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply max-deleted-entry-id] "0-0"

        r XDEL x 2-0
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply max-deleted-entry-id] "2-0"

        r XDEL x 1-0
        set reply [r XINFO STREAM x FULL]
        assert_equal [dict get $reply max-deleted-entry-id] "2-0"
    }

    test {XADD with partial ID with maximal seq} {
        r DEL x
        r XADD x 1-18446744073709551615 f1 v1
        assert_error {*The ID specified in XADD is equal or smaller*} {r XADD x 1-* f2 v2}
    }

    test {XADD across macro nodes persists every entry (stream-node-max-bytes)} {
        # Regression test for a use-after-free in streamAppendItem() when a new
        # macro node's listpack is reallocated to the address just freed by the
        # previous node's lpShrinkToFit(). The specific field payload sizes
        # below and the XADD sequence drive jemalloc into that address reuse;
        # without this exact shape the aliasing does not occur and the test
        # silently loses coverage. The bug is allocator-agnostic, but this
        # shape only reliably reproduces it under jemalloc.
        r DEL k
        set a100 [string repeat a 100]
        set a1200 [string repeat a 1200]
        set fields [list f1 $a100 f2 $a1200 f3 aaaa f4 a f5 $a1200 f6 $a1200]

        r XADD k 2-2 f1 gd f2 bmljhyqvch
        assert_equal {2-2} [lmap e [dict get [r XINFO STREAM k FULL] entries] {lindex $e 0}]

        set saved_max_bytes [config_get_set stream-node-max-bytes 1]
        r XADD k 2-3 {*}$fields
        assert_equal {2-2 2-3} [lmap e [dict get [r XINFO STREAM k FULL] entries] {lindex $e 0}]
        assert_equal {2-2 2-3} [lmap e [r XRANGE k - +] {lindex $e 0}]

        r CONFIG SET stream-node-max-bytes 4096
        r XADD k 2-4 {*}$fields
        assert_equal {2-2 2-3 2-4} [lmap e [dict get [r XINFO STREAM k FULL] entries] {lindex $e 0}]
        assert_equal {2-2 2-3 2-4} [lmap e [r XRANGE k - +] {lindex $e 0}]

        r XADD k 2-5 {*}$fields
        assert_equal {2-2 2-3 2-4 2-5} [lmap e [dict get [r XINFO STREAM k FULL] entries] {lindex $e 0}]
        assert_equal {2-2 2-3 2-4 2-5} [lmap e [r XRANGE k - +] {lindex $e 0}]
        assert_equal {2-5 2-4 2-3 2-2} [lmap e [r XREVRANGE k + -] {lindex $e 0}]

        assert_equal 4 [r XLEN k]

        assert_equal {f1 gd f2 bmljhyqvch} [lindex [lindex [r XRANGE k 2-2 2-2] 0] 1]
        assert_equal $fields [lindex [lindex [r XRANGE k 2-5 2-5] 0] 1]

        config_set stream-node-max-bytes $saved_max_bytes
    }
}

start_server {tags {"stream needs:debug"} overrides {appendonly yes aof-use-rdb-preamble no}} {
    test {Empty stream can be rewrite into AOF correctly} {
        r XADD mystream MAXLEN 0 * a b
        assert {[dict get [r xinfo stream mystream] length] == 0}
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        assert {[dict get [r xinfo stream mystream] length] == 0}
    }

    test {Stream can be rewrite into AOF correctly after XDEL lastid} {
        r XSETID mystream 0-0
        r XADD mystream 1-1 a b
        r XADD mystream 2-2 a b
        assert {[dict get [r xinfo stream mystream] length] == 2}
        r XDEL mystream 2-2
        r bgrewriteaof
        waitForBgrewriteaof r
        r debug loadaof
        assert {[dict get [r xinfo stream mystream] length] == 1}
        assert_equal [dict get [r xinfo stream mystream] last-generated-id] "2-2"
    }
}

start_server {tags {"stream"}} {
    test {XGROUP HELP should not have unexpected options} {
        catch {r XGROUP help xxx} e
        assert_match "*wrong number of arguments for 'xgroup|help' command" $e
    }

    test {XINFO HELP should not have unexpected options} {
        catch {r XINFO help xxx} e
        assert_match "*wrong number of arguments for 'xinfo|help' command" $e
    }
}

# Expected RESP bytes of stream entries ({id {field value ...}} each), with the
# outer array header unless outer is 0.
proc stream_resp_bulk {s} {
    return "\$[string length $s]\r\n$s\r\n"
}

proc stream_resp_entries {entries {outer 1}} {
    set out ""
    if {$outer} {append out "*[llength $entries]\r\n"}
    foreach e $entries {
        lassign $e id fields
        append out "*2\r\n" [stream_resp_bulk $id] "*[llength $fields]\r\n"
        foreach x $fields {append out [stream_resp_bulk $x]}
    }
    return $out
}

# A value of 'len' bytes whose content shifts with 'seed', so misplaced bytes show.
proc stream_test_value {len {seed 0}} {
    set pat "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    set pat "[string range $pat [expr {$seed % 62}] end][string range $pat 0 [expr {$seed % 62 - 1}]]"
    return [string range [string repeat $pat [expr {$len / 62 + 1}]] 0 [expr {$len - 1}]]
}

# Sends a command on deferring client rd and asserts the reply is exactly 'expected',
# then that nothing else follows it.
proc stream_assert_raw_reply {rd expected args} {
    # An ECHO as long as the expected reply follows the command, so a short
    # reply fails the first comparison instead of blocking the read, and a
    # surplus fails the second.
    set pad [string repeat . [string length $expected]]
    $rd {*}$args
    $rd echo $pad
    assert_equal $expected [$rd rawread [string length $expected]]
    set echo "\$[string length $pad]\r\n$pad\r\n"
    assert_equal $echo [$rd rawread [string length $echo]]
}

# The protocol the server speaks on deferring client rd.
proc stream_client_proto {rd} {
    $rd hello
    return [dict get [$rd read] proto]
}

start_server {tags {"stream"}} {
    test {XRANGE reply bytes are exact RESP} {
        r del rawstream
        set entries {}
        set ms 1
        # Bulk lengths around the digit, inline and reply buffer boundaries.
        foreach len {0 1 9 10 31 32 99 100 1023 1024 1025 4000 4095 4096 4097 5000} {
            set v [stream_test_value $len $ms]
            r xadd rawstream $ms-0 f $v
            lappend entries [list $ms-0 [list f $v]]
            incr ms
        }
        # Runs of inline values that fill the reply buffer at shifting offsets.
        for {set j 0} {$j < 12} {incr j} {
            set fields [list fa [stream_test_value [expr {1000 + $j}] $j] fb [stream_test_value [expr {17 * $j}] $ms]]
            r xadd rawstream $ms-$j {*}$fields
            lappend entries [list $ms-$j $fields]
            incr ms
        }
        # Integer encoded fields and values.
        foreach {f v} {0 -1 12345 4611686018427387904 -9223372036854775808 9223372036854775807 7 0} {
            r xadd rawstream $ms-0 $f $v
            lappend entries [list $ms-0 [list $f $v]]
            incr ms
        }
        # Field arrays of 15, 16, 17 and 40 pairs.
        foreach pairs {15 16 17 40} {
            set fields {}
            for {set i 0} {$i < $pairs} {incr i} {
                lappend fields "field$i" [stream_test_value [expr {$i * 7}] $i]
            }
            r xadd rawstream $ms-1 {*}$fields
            lappend entries [list $ms-1 $fields]
            incr ms
        }
        r xadd rawstream 18446744073709551615-18446744073709551615 big 1
        lappend entries [list 18446744073709551615-18446744073709551615 [list big 1]]

        set rd [valkey_deferring_client]
        foreach proto {2 3} {
            $rd hello $proto
            $rd read
            stream_assert_raw_reply $rd [stream_resp_entries $entries] xrange rawstream - +
            stream_assert_raw_reply $rd [stream_resp_entries [lreverse $entries]] xrevrange rawstream + -
            stream_assert_raw_reply $rd [stream_resp_entries [lrange $entries 0 6]] xrange rawstream - + COUNT 7
            stream_assert_raw_reply $rd [stream_resp_entries [lrange $entries 10 30]] xrange rawstream 11-0 + COUNT 21
            stream_assert_raw_reply $rd [stream_resp_entries [lreverse [lrange $entries end-4 end]]] xrevrange rawstream + - COUNT 5
            stream_assert_raw_reply $rd "*0\r\n" xrange rawstream 999999-0 999999-1
        }
        $rd close
    }

    test {XRANGE and XREVRANGE across many reply buffer flushes} {
        r del manystream
        set entries {}
        for {set j 1} {$j <= 500} {incr j} {
            set fields [list item $j payload [stream_test_value [expr {($j * 37) % 300}] $j]]
            r xadd manystream $j-0 {*}$fields
            lappend entries [list $j-0 $fields]
        }
        assert_equal $entries [r xrange manystream - +]
        assert_equal [lreverse $entries] [r xrevrange manystream + -]
        assert_equal [lrange $entries 99 298] [r xrange manystream 100 + COUNT 200]
        set rd [valkey_deferring_client]
        stream_assert_raw_reply $rd [stream_resp_entries $entries] xrange manystream - +
        $rd close
    }

    test {XREADGROUP new entries and history replies are exact RESP} {
        set rd [valkey_deferring_client]
        set seen {}
        foreach req {2 3} {
            # Under --force-resp3 the client turns HELLO 2 into HELLO 3, so the
            # framing follows the protocol the server reports.
            $rd hello $req
            $rd read
            set proto [stream_client_proto $rd]
            lappend seen $proto
            if {$proto == 2} {
                set outer "*1\r\n*2\r\n"
                set null "*-1\r\n"
            } else {
                set outer "%1\r\n"
                set null "_\r\n"
            }
            set name [stream_resp_bulk rawgroup]
            r del rawgroup
            set entries {}
            set j 1
            foreach len {5 1000 1024 1025 3000 0} {
                set fields [list k$j [stream_test_value $len $j] n $j]
                r xadd rawgroup $j-0 {*}$fields
                lappend entries [list $j-0 $fields]
                incr j
            }
            r xgroup create rawgroup g 0
            # New entries.
            stream_assert_raw_reply $rd "$outer$name[stream_resp_entries $entries]" \
                xreadgroup group g alice streams rawgroup >
            # History from the consumer PEL, one entry per call, with a deleted entry between.
            r xdel rawgroup 3-0
            set hist [stream_resp_entries [lrange $entries 0 1] 0]
            append hist "*2\r\n[stream_resp_bulk 3-0]$null"
            append hist [stream_resp_entries [lrange $entries 3 end] 0]
            stream_assert_raw_reply $rd "$outer$name*6\r\n$hist" \
                xreadgroup group g alice streams rawgroup 0
            # XREAD on the same stream.
            set live [concat [lrange $entries 0 1] [lrange $entries 3 end]]
            stream_assert_raw_reply $rd "$outer$name[stream_resp_entries $live]" \
                xread streams rawgroup 0
            # The PEL still holds every delivered entry, deliveries counted.
            assert_equal 6 [lindex [r xpending rawgroup g] 0]
            assert_equal 2 [lindex [r xpending rawgroup g - + 10 alice] 0 3]
        }
        $rd close
        if {$::force_resp3} {
            assert_equal {3 3} $seen
        } else {
            assert_equal {2 3} $seen
        }
    }

    test {XRANGE replies keep their order inside MULTI} {
        r del txstream
        set entries {}
        for {set j 1} {$j <= 40} {incr j} {
            set fields [list f $j v [stream_test_value [expr {$j * 50}] $j]]
            r xadd txstream $j-0 {*}$fields
            lappend entries [list $j-0 $fields]
        }
        set rd [valkey_deferring_client]
        $rd multi
        assert_equal "+OK\r\n" [$rd rawread 5]
        foreach cmd {{xrange txstream - +} {ping} {xrevrange txstream + - COUNT 3} {xrange txstream 5 9}} {
            $rd {*}$cmd
            assert_equal "+QUEUED\r\n" [$rd rawread 9]
        }
        set exp "*4\r\n[stream_resp_entries $entries]+PONG\r\n"
        append exp [stream_resp_entries [lreverse [lrange $entries end-2 end]]]
        append exp [stream_resp_entries [lrange $entries 4 8]]
        stream_assert_raw_reply $rd $exp exec
        $rd close
    }

    test {XRANGE under CLIENT REPLY SKIP sends nothing} {
        r del skipstream
        r xadd skipstream 1-0 f [stream_test_value 2000]
        r xadd skipstream 2-0 f v
        set rd [valkey_deferring_client]
        $rd client reply skip
        $rd xrange skipstream - +
        stream_assert_raw_reply $rd [stream_resp_entries [list {2-0 {f v}}]] xrange skipstream 2 +
        $rd close
    }

    test {XRANGE under CLIENT REPLY OFF sends nothing until ON} {
        r del offstream
        set entries {}
        # Small and bypassed (over 1 KB) values, several reply buffers long.
        for {set j 1} {$j <= 60} {incr j} {
            set fields [list f [stream_test_value [expr {$j % 7 == 0 ? 2000 : 300}] $j]]
            r xadd offstream $j-0 {*}$fields
            lappend entries [list $j-0 $fields]
        }
        set rd [valkey_deferring_client]
        $rd client reply off
        $rd xrange offstream - +
        $rd xrevrange offstream + -
        $rd xrange offstream 5 9
        $rd client reply on
        assert_equal "+OK\r\n" [$rd rawread 5]
        stream_assert_raw_reply $rd [stream_resp_entries [lrange $entries 9 19]] xrange offstream 10 20
        # SKIP still silences only the next command.
        $rd client reply skip
        $rd xrange offstream - +
        stream_assert_raw_reply $rd [stream_resp_entries [lrange $entries 0 1]] xrange offstream - + COUNT 2
        $rd close
    }

    test {XRANGE past the client output buffer hard limit closes the client} {
        r del obufstream
        for {set j 1} {$j <= 200} {incr j} {
            r xadd obufstream $j-0 f [stream_test_value 500 $j]
        }
        # The control connection restores the inherited limit however the test
        # ends, and keeps the low limit only while the reader runs.
        test_config_set r client-output-buffer-limit [lindex [r config get client-output-buffer-limit] 1]
        set rr [valkey_client]
        $rr client setname xrangeobuf
        r config set client-output-buffer-limit {normal 20000 0 0}
        catch {$rr xrange obufstream - +} e
        r config set client-output-buffer-limit {normal 0 0 0}
        assert_match "*I/O error*" $e
        catch {$rr close}
        wait_for_condition 50 20 {
            ![string match "*name=xrangeobuf*" [r client list]]
        } else {
            fail "limited XRANGE reader still connected"
        }
        set rr [valkey_client]
        assert_equal 200 [llength [$rr xrange obufstream - +]]
        $rr close
    }
}

# The reply paths a range can take on the server 'client' talks to: the real
# client always, the fast-path executor when it runs IO threads.
proc stream_reply_paths {client} {
    if {[lindex [{*}$client config get io-threads] 1] > 1} {return {main executor}}
    return {main}
}

proc stream_fastpath_clients {client} {
    return [getInfoProperty [{*}$client info fastpath] fastpath_clients]
}

# A new client, made by evaluating 'ctor' in the caller, whose commands take
# 'path': main (fast path off) or executor (fast path on, and the client is
# admitted to it). The control connection 'client' must carry a name, which
# keeps it off the fast path, so the fast-path client count is the reader's.
proc stream_path_client {client path ctor} {
    {*}$client config set io-threads-fast-path [expr {$path eq "executor" ? "yes" : "no"}]
    wait_for_condition 200 10 {[stream_fastpath_clients $client] == 0} else {
        fail "fast-path clients left over: [{*}$client info fastpath]"
    }
    set c [uplevel 1 $ctor]
    if {$path eq "executor"} {
        wait_for_condition 200 10 {[stream_fastpath_clients $client] == 1} else {
            fail "the reader was not admitted to the fast path: [{*}$client info fastpath]"
        }
    }
    return $c
}

# The reply size COMMANDLOG large-reply recorded for the newest XRANGE.
proc stream_logged_xrange_size {client} {
    foreach e [$client commandlog get -1 large-reply] {
        if {[string tolower [lindex $e 3 0]] eq "xrange"} {return [lindex $e 2]}
    }
    return {}
}

# Ends of the reply calls (one array header, or one whole bulk) made for
# 'entries', from the end of the outer array header, each as {end kind}, kind
# "value" for the bulk of a field's value and "other" for the rest.
proc stream_reply_call_ends {entries} {
    set ends {}
    set pos 0
    foreach e $entries {
        lassign $e id fields
        set calls [list [list "*2\r\n" other] [list [stream_resp_bulk $id] other] [list "*[llength $fields]\r\n" other]]
        foreach {f v} $fields {
            lappend calls [list [stream_resp_bulk $f] other] [list [stream_resp_bulk $v] value]
        }
        foreach call $calls {
            incr pos [string length [lindex $call 0]]
            lappend ends [list $pos [lindex $call 1]]
        }
    }
    return $ends
}

start_server {tags {"stream"}} {
    # A named control connection stays off the fast path (stream_path_client).
    r client setname stream-accounting-control

    test {XRANGE closed by the output buffer limit records the bytes added before the close} {
        test_config_set r commandlog-reply-larger-than 0
        test_config_set r commandlog-large-reply-max-len 128
        test_config_set r client-output-buffer-limit [lindex [r config get client-output-buffer-limit] 1]
        test_config_set r io-threads-fast-path [lindex [r config get io-threads-fast-path] 1]
        # Reference, on the real client: the first reply block a range
        # allocates is past this hard limit, so only that first append and the
        # outer length are counted. On the fast-path executor (IO threads
        # only) the reply is checked against the limit once it is built and is
        # counted whole.
        foreach path [stream_reply_paths r] {
          foreach {key value} [list closesmall [stream_test_value 500] closebig [stream_test_value 3000]] {
            r del $key
            r xadd $key 1-0 f $value
            r xadd $key 2-0 f $value
            set full [string length [stream_resp_entries [list [list 1-0 [list f $value]] [list 2-0 [list f $value]]]]]
            foreach {limit size} [list {normal 10000 0 0} [expr {$path eq "executor" ? $full : 8}] {normal 0 0 0} $full] {
                set rr [stream_path_client r $path [list valkey_client]]
                r commandlog reset large-reply
                r config set client-output-buffer-limit $limit
                catch {$rr xrange $key - +} res
                r config set client-output-buffer-limit {normal 0 0 0}
                catch {$rr close}
                assert_equal $size [stream_logged_xrange_size r]
                if {$limit ne {normal 0 0 0}} {
                    assert_match "*I/O error*" $res
                } else {
                    assert_equal 2 [llength $res]
                }
            }
          }
        }
    }

    test {XRANGE closed mid-reply records the bytes up to the reply call that hit the limit} {
        test_config_set r commandlog-reply-larger-than 0
        test_config_set r commandlog-large-reply-max-len 128
        test_config_set r client-output-buffer-limit [lindex [r config get client-output-buffer-limit] 1]
        test_config_set r io-threads-fast-path [lindex [r config get io-threads-fast-path] 1]
        # On the real client (the executor counts a closed reply whole, see
        # above), one reply block fits under this limit and two do not, so the close
        # comes from the reply call whose bytes allocate the second block, and
        # the recorded size ends where that call ended: a bulk is counted whole
        # once it starts. Values are most of each entry and three alignments of
        # the entries are tried, so at least two of the three closes come from
        # a value's bulk.
        set value_ends 0
        foreach shift {0 347 694} {
            set key "closemid$shift"
            r del $key
            set entries {}
            for {set j 1} {$j <= 60} {incr j} {
                if {$j == 1 && $shift} {
                    set fields [list pad [stream_test_value $shift] f [stream_test_value 990 $j]]
                } else {
                    set fields [list f [stream_test_value 990 $j]]
                }
                r xadd $key $j-0 {*}$fields
                lappend entries [list $j-0 $fields]
            }
            set rr [stream_path_client r main [list valkey_client]]
            r commandlog reset large-reply
            r config set client-output-buffer-limit {normal 30000 0 0}
            catch {$rr xrange $key - +} res
            r config set client-output-buffer-limit {normal 0 0 0}
            catch {$rr close}
            assert_match "*I/O error*" $res
            set size [stream_logged_xrange_size r]
            set counted [expr {$size - [string length "*60\r\n"]}]
            set kind {}
            foreach call [stream_reply_call_ends $entries] {
                if {[lindex $call 0] == $counted} {set kind [lindex $call 1]}
            }
            if {$kind eq {}} {fail "recorded size $size does not end at a reply call"}
            assert_morethan $counted 16384
            if {$kind eq "value"} {incr value_ends}
        }
        assert_morethan_equal $value_ends 2
    }
}

start_cluster 1 0 {tags {external:skip cluster stream}} {
    test {Slot network-bytes-out of a closed XRANGE counts the bytes added before the close} {
        # A named control connection stays off the fast path (stream_path_client).
        R 0 client setname stream-slot-control
        set key "{slotstream}s"
        set slot [R 0 cluster keyslot $key]
        set value [stream_test_value 500]
        R 0 xadd $key 1-0 f $value
        set full [string length [stream_resp_entries [list [list 1-0 [list f $value]]]]]
        set fastpath [lindex [R 0 config get io-threads-fast-path] 1]
        # The real client counts the first append and the outer length, the
        # fast-path executor (IO threads only) the whole reply (see above).
        foreach path [stream_reply_paths {R 0}] {
            foreach {limit expected} [list {normal 10000 0 0} [expr {$path eq "executor" ? $full : 8}] {normal 0 0 0} $full] {
                set rr [stream_path_client {R 0} $path [list valkey [srv 0 host] [srv 0 port] 0 $::tls]]
                R 0 config set client-output-buffer-limit $limit
                set before [dict get [lindex [R 0 cluster slot-stats slotsrange $slot $slot] 0 1] network-bytes-out]
                catch {$rr xrange $key - +} res
                R 0 config set client-output-buffer-limit {normal 0 0 0}
                catch {$rr close}
                set after [dict get [lindex [R 0 cluster slot-stats slotsrange $slot $slot] 0 1] network-bytes-out]
                assert_equal $expected [expr {$after - $before}]
                if {$limit ne {normal 0 0 0}} {
                    assert_match "*I/O error*" $res
                } else {
                    assert_equal 1 [llength $res]
                }
            }
        }
        R 0 config set io-threads-fast-path $fastpath
    }
}

start_server {
    tags {stream external:skip}
    overrides {keyspace-shard-bits 10 staged-main-lane yes io-threads-parallel-writes-min 1}
} {
    test {Stream range and length replies match the serial bytes across IO thread changes} {
        r client setname stream-control
        r config set notify-keyspace-events ""
        r xadd entries 1-0 f "a\x00b\r\nc"
        r xadd entries 1-1 f 42
        r xadd entries 2-0 g last
        r xadd empty MAXLEN 0 1-0 f v
        r set other string

        set commands {
            {xrange entries - +} {xrevrange entries + -} {xlen entries}
            {xrange entries (1-0 (2-0 COUNT 1} {xrevrange entries (2-0 (1-0 COUNT 1}
            {xrange entries 1 1} {xrange entries 2 1} {xrevrange entries + - COUNT 0}
            {xrange empty - +} {xrevrange empty + -} {xlen empty}
            {xrange missing - +} {xrevrange missing + -} {xlen missing}
            {xrange other - +} {xrevrange other + -} {xlen other}
            {xadd missing NOMKSTREAM * f v} {xadd entries 1-0 f v} {xadd other * f v}
            {ping}
        }
        set pipeline ""
        foreach cmd $commands {append pipeline [format_command {*}$cmd]}
        set rd [valkey_client]
        # The staged event loop uses epoll. Other platforms keep the serial executor.
        set have_lanes [expr {$::tcl_platform(os) eq "Linux"}]
        foreach threads {1 2 8 32 2 1} {
            r config set io-threads $threads
            foreach resp {2 3} {
                $rd write [format_command HELLO $resp]
                $rd flush
                $rd read
                foreach lanes {no yes} {
                    r config set io-threads-parallel-writes $lanes
                    $rd ping
                    set before [getInfoProperty [r info fastpath] fastpath_write_lane_entries]
                    $rd write $pipeline
                    $rd flush
                    # Keep the RESP framing, including newlines inside bulk strings.
                    set bytes ""
                    while {[gets [$rd channel] line] >= 0 && $line ne "+PONG\r"} {
                        append bytes $line "\n"
                    }
                    assert_equal "+PONG\r" $line
                    set after [getInfoProperty [r info fastpath] fastpath_write_lane_entries]
                    if {$lanes eq "no"} {
                        set serial $bytes
                    } else {
                        assert_equal $serial $bytes
                    }
                    set expected [expr {$have_lanes && $threads > 1 && $lanes eq "yes" ? [llength $commands] : 0}]
                    assert_equal $expected [expr {$after - $before}]
                }
            }
        }
        $rd close
    }
}
