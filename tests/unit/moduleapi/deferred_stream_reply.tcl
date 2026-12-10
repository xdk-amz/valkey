set testmodule [file normalize tests/modules/deferred_stream_reply.so]

# Entries of the stream reply as the Tcl client returns them for XREADGROUP of one
# stream, in RESP2 ({{key entries}}) or RESP3 ({key entries}).
proc dsr_entries {reply} {
    if {[llength $reply] == 1} {return [lindex $reply 0 1]}
    return [lindex $reply 1]
}

# Reference output memory of the held reader and the smallest normal hard limit
# that delivers its reply, for a 64-bit jemalloc build, by protocol and
# "key:count". Measured on the parent build at io-threads 1, 2 and 8, which
# agree. Other allocators or word sizes skip these checks.
array set ::dsr_ref_omem {
    2,small:1 1440 2,small:3 2808 2,small:5 4112 2,small:7 4112 2,small:25 14544 2,small:60 34104
    2,mixed:7 6976 2,mixed:25 23392 2,many:350 195800
    3,small:1 1440 3,small:3 2744 3,small:5 4048 3,small:7 4048 3,small:25 14480 3,small:60 34040
    3,mixed:7 6912 3,mixed:25 23328 3,many:350 195736
}
array set ::dsr_ref_first {
    2,small:5 4113 2,small:7 4113 2,mixed:25 23393
    3,small:5 4049 3,small:7 4049 3,mixed:25 23329
}

proc dsr_pinned {} {
    return [expr {[string match {*jemalloc*} [s mem_allocator]] && [s arch_bits] == 64}]
}

# XREADGROUP COUNT count from key for a new consumer of a new group, with the
# reader blocked by the module right after the new-consumer notification, so
# the entries are written into its deferred reply buffer.
#   mode   HOLD: held until DEFERRED_STREAM.RELEASE, sampled while held;
#          <ms>: released by the module's timer after ms milliseconds.
#   proto  the protocol the reader asks for with HELLO (forced RESP3 runs turn 2 into 3).
#   before commands the reader runs first.
#   limit  {param value} the control connection sets just before the read and
#          resets to 'reset' after it; 'counter' names the INFO stats field that
#          must grow by one when the server closes the reader.
# Returns a dict: proto, omem and flags sampled while held (-1 and {} when not
# sampled), and either closed 1, or entries and callback. Command and decoding
# errors are raised, not reported as a close.
proc dsr_trial {key count mode {proto 2} {before {}} {limit {}} {reset 0} {counter {}}} {
    catch {r xgroup destroy $key g}
    r xgroup create $key g 0
    set rd [valkey_deferring_client]
    $rd hello $proto
    set actual [dict get [$rd read] proto]
    $rd client id
    set id [$rd read]
    foreach cmd $before {
        $rd {*}$cmd
        $rd read
    }
    set closes0 [expr {$counter eq {} ? 0 : [s $counter]}]
    if {$limit ne {}} {r config set {*}$limit}
    r deferred_stream.arm $mode
    $rd xreadgroup group g reader count $count streams $key >
    # Wait until the reader has run XREADGROUP (blocked, or done without a
    # block), or until the server has closed it.
    set omem -1
    set flags {}
    wait_for_condition 1000 2 {
        [set line [r client list id $id]] eq {} || [string match "* cmd=xreadgroup *" $line]
    } else {
        fail "reader never ran XREADGROUP: $line"
    }
    if {$line ne {}} {
        regexp { flags=(\S+) } $line -> flags
        regexp { omem=([0-9]+) } $line -> omem
    }
    set unheld 0
    if {[string equal -nocase $mode hold]} {
        if {$line ne {} && [string first b $flags] < 0} {
            # Not held: XREADGROUP did not notify. Disarm, then read its reply,
            # which raises a command error below.
            catch {r deferred_stream.release}
            set unheld 1
        } else {
            assert_equal OK [r deferred_stream.release]
        }
    }
    set res [dict create proto $actual omem $omem flags $flags closed 0]
    if {[catch {set reply [$rd read]} err]} {
        if {$limit ne {}} {r config set [lindex $limit 0] $reset}
        if {![string match "*I/O error*" $err] && ![string match "*connection*closed*" $err]} {
            catch {$rd close}
            error $err
        }
        # The server closed the reader: it is gone before the local handle closes.
        wait_for_condition 100 10 {[r client list id $id] eq {}} else {fail "closed reader still listed"}
        catch {$rd close}
        if {$counter ne {}} {assert_equal [expr {$closes0 + 1}] [s $counter]}
        dict set res closed 1
        return $res
    }
    if {$limit ne {}} {r config set [lindex $limit 0] $reset}
    if {$unheld} {
        $rd close
        fail "reader ran XREADGROUP without being held: $line"
    }
    # The callback is its own frame: read it raw, so the reply transform the
    # client applies to XREADGROUP under RESP3 does not reshape it.
    $rd readraw 1
    set cb [$rd read]
    $rd readraw 0
    $rd close
    if {$counter ne {}} {assert_equal $closes0 [s $counter]}
    dict set res entries [dsr_entries $reply]
    dict set res callback $cb
    return $res
}

# The smallest 'param' setting at which the reader receives its reply, by bisection.
proc dsr_first_delivering {param fmt lo hi key count proto} {
    while {$lo < $hi} {
        set mid [expr {($lo + $hi) / 2}]
        set res [dsr_trial $key $count hold $proto {} [list $param [format $fmt $mid]] [format $fmt 0]]
        if {![dict get $res closed]} {set hi $mid} else {set lo [expr {$mid + 1}]}
    }
    return $lo
}

start_server {tags {"modules stream logreqres:skip"} overrides {hz 100}} {
    r module load $testmodule
    r client no-evict on

    set small {}
    set mixed {}
    for {set j 1} {$j <= 60} {incr j} {
        set v [string repeat [format %c [expr {97 + $j % 26}]] 500]
        r xadd small $j-0 f $v
        lappend small [list $j-0 [list f $v]]
        set v [string repeat [format %c [expr {65 + $j % 26}]] [expr {$j % 3 == 0 ? 1500 : 500}]]
        r xadd mixed $j-0 f $v
        lappend mixed [list $j-0 [list f $v]]
    }
    set many {}
    for {set j 1} {$j <= 350} {incr j} {
        set v [string repeat [format %c [expr {97 + $j % 26}]] 500]
        r xadd many $j-0 f $v
        lappend many [list $j-0 [list f $v]]
    }

    test {XREADGROUP held in the deferred reply buffer returns its entries and then the module reply} {
        foreach proto {2 3} {
            foreach {key count} {small 1 small 5 mixed 7 mixed 25 small 60} {
                set res [dsr_trial $key $count hold $proto]
                assert_match {*b*} [dict get $res flags]
                assert_morethan [dict get $res omem] 0
                if {[dsr_pinned]} {
                    assert_equal $::dsr_ref_omem([dict get $res proto],$key:$count) [dict get $res omem]
                }
                assert_equal [lrange [set $key] 0 [expr {$count - 1}]] [dict get $res entries]
                assert_equal +unblocked [dict get $res callback]
            }
            # The timer releases a held reader the same way.
            set res [dsr_trial small 5 20 $proto]
            assert_equal [lrange $small 0 4] [dict get $res entries]
            assert_equal +unblocked [dict get $res callback]
        }
    }

    test {DEFERRED_STREAM.ARM rejects delays the timer cannot represent} {
        assert_error {*invalid delay*} {r deferred_stream.arm -1}
        assert_error {*invalid delay*} {r deferred_stream.arm 86400001}
        assert_error {*invalid delay*} {r deferred_stream.arm 9223372036854775807}
        assert_error {*no client held*} {r deferred_stream.release}
    }

    test {XREADGROUP errors on a held reader are errors, not closes} {
        r config set client-output-buffer-limit {normal 0 0 0}
        assert_error {*ERR*} {dsr_trial small notanumber hold}
        # The module stays usable after the error.
        assert_error {*no client held*} {r deferred_stream.release}
        assert_equal [lrange $small 0 2] [dict get [dsr_trial small 3 hold] entries]
    }

    test {XREADGROUP in the deferred reply buffer grows output memory in whole reply blocks} {
        # Each piece of these replies is smaller than the deferred buffer's
        # minimum block, so each further block holds the same amount: from
        # three entries on (fewer leave room for the deferred lengths in the
        # blocks they use) the held reader's output memory grows by whole blocks.
        set base [dict get [dsr_trial small 3 hold] omem]
        set growth {}
        foreach count {4 5 6 7 9 11 15 20 25} {
            lappend growth [expr {[dict get [dsr_trial small $count hold] omem] - $base}]
        }
        set block 0
        foreach g $growth {
            if {$g > 0 && ($block == 0 || $g < $block)} {set block $g}
        }
        assert_morethan $block 0
        foreach g $growth {
            if {$g % $block != 0} {fail "output memory growth $growth is not in whole blocks of $block"}
        }
    }

    test {Hard output limit for XREADGROUP in the deferred reply buffer, both sides} {
        test_config_set r client-output-buffer-limit [lindex [r config get client-output-buffer-limit] 1]
        r config set client-output-buffer-limit {normal 0 0 0}
        set counter client_output_buffer_limit_disconnections
        foreach proto {2 3} {
            foreach {key count} {small 5 small 7 mixed 25} {
                set got [dict get [dsr_trial $key $count hold $proto] proto]
                if {[dsr_pinned]} {
                    # The parent's boundary, so a shift either way fails.
                    set first $::dsr_ref_first($got,$key:$count)
                } else {
                    set first [dsr_first_delivering client-output-buffer-limit "normal %d 0 0" 1000 400000 $key $count $proto]
                }
                foreach noevict {off on} {
                    set before [list "client no-evict $noevict"]
                    set res [dsr_trial $key $count hold $proto $before \
                        [list client-output-buffer-limit "normal [expr {$first - 1}] 0 0"] "normal 0 0 0" $counter]
                    assert_equal 1 [dict get $res closed]
                    set res [dsr_trial $key $count hold $proto $before \
                        [list client-output-buffer-limit "normal $first 0 0"] "normal 0 0 0" $counter]
                    assert_equal [lrange [set $key] 0 [expr {$count - 1}]] [dict get $res entries]
                }
            }
        }
    }

    test {Client eviction for XREADGROUP in the deferred reply buffer, both sides} {
        test_config_set r maxmemory-clients [lindex [r config get maxmemory-clients] 1]
        r config set maxmemory-clients 0
        set counter evicted_clients
        # The held reader's output memory is pinned to the parent's; eviction
        # weighs every client's memory, the control connection's too, so the
        # sides are taken a margin away from the found threshold. Client
        # eviction never acts below 128 KB.
        set res [dsr_trial many 350 hold]
        if {[dsr_pinned]} {
            assert_equal $::dsr_ref_omem([dict get $res proto],many:350) [dict get $res omem]
        }
        set first [dsr_first_delivering maxmemory-clients %d 131072 2000000 many 350 2]
        assert_morethan $first [expr {131072 + 4096}]
        set res [dsr_trial many 350 hold 2 {} [list maxmemory-clients [expr {$first - 4096}]] 0 $counter]
        assert_equal 1 [dict get $res closed]
        set res [dsr_trial many 350 hold 2 {{client no-evict on}} [list maxmemory-clients [expr {$first - 4096}]] 0 $counter]
        assert_equal $many [dict get $res entries]
        set res [dsr_trial many 350 hold 2 {} [list maxmemory-clients [expr {$first + 4096}]] 0 $counter]
        assert_equal $many [dict get $res entries]
    }

    test "Unload the module - deferred_stream" {
        assert_equal {OK} [r module unload deferred_stream]
    }
}
