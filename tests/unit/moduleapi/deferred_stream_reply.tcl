set testmodule [file normalize tests/modules/deferred_stream_reply.so]

# Entries of the stream reply as the Tcl client returns them for XREADGROUP of one
# stream, in RESP2 ({{key entries}}) or RESP3 ({key entries}).
proc dsr_entries {reply} {
    if {[llength $reply] == 1} {return [lindex $reply 0 1]}
    return [lindex $reply 1]
}

# XREADGROUP COUNT count from key for a new consumer of a new group, with the
# reader held by the module for ms milliseconds after the new-consumer
# notification, so the entries are written into its deferred reply buffer.
# 'before' runs on the reader first, then the control connection sets
# 'limit' ({param value}, reset to 'reset' afterwards). Returns {omem entries callback-reply}
# with omem sampled from the control connection while the reader is held,
# or {omem closed} when the reader was disconnected.
proc dsr_trial {key count ms {before {}} {limit {}} {reset 0}} {
    catch {r xgroup destroy $key g}
    r xgroup create $key g 0
    set rd [valkey_deferring_client]
    $rd client id
    set id [$rd read]
    foreach cmd $before {
        $rd {*}$cmd
        $rd read
    }
    if {$limit ne {}} {r config set {*}$limit}
    r deferred_stream.arm $ms
    $rd xreadgroup group g reader count $count streams $key >
    set omem -1
    # A reader the limits close while it is held may be gone before it is seen.
    wait_for_condition 500 2 {
        [set line [r client list id $id]] eq {} ||
        ([string match "* cmd=xreadgroup *" $line] && [regexp { omem=([0-9]+) } $line -> omem])
    } else {
        fail "reader never seen held in XREADGROUP"
    }
    set failed [catch {
        set reply [$rd read]
        set cb [$rd read]
    }]
    if {$limit ne {}} {r config set [lindex $limit 0] $reset}
    if {$failed} {
        catch {$rd close}
        wait_for_condition 100 10 {[r client list id $id] eq {}} else {fail "closed reader still listed"}
        return [list $omem closed]
    }
    $rd close
    return [list $omem [dsr_entries $reply] $cb]
}

# The smallest 'param' setting at which the reader receives its reply, by bisection.
proc dsr_first_delivering {param fmt lo hi key count} {
    while {$lo < $hi} {
        set mid [expr {($lo + $hi) / 2}]
        set res [dsr_trial $key $count 50 {} [list $param [format $fmt $mid]] [format $fmt 0]]
        if {[lindex $res 1] ne "closed"} {set hi $mid} else {set lo [expr {$mid + 1}]}
    }
    return $lo
}

start_server {tags {"modules stream logreqres:skip"}} {
    r module load $testmodule
    r client no-evict on
    r config set hz 100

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
        foreach {key count} {small 1 small 5 mixed 7 mixed 25 small 60} {
            set res [dsr_trial $key $count 100]
            assert_morethan [lindex $res 0] 0
            assert_equal [lrange [set $key] 0 [expr {$count - 1}]] [lindex $res 1]
            assert_equal unblocked [lindex $res 2]
        }
    }

    test {XREADGROUP in the deferred reply buffer grows output memory in whole reply blocks} {
        # Each piece of these replies is smaller than the deferred buffer's
        # minimum block, so each further block holds the same amount: from
        # three entries on (fewer leave room for the deferred lengths in the
        # blocks they use) the held reader's output memory grows by whole blocks.
        set base [lindex [dsr_trial small 3 100] 0]
        set growth {}
        foreach count {4 5 6 7 9 11 15 20 25} {
            lappend growth [expr {[lindex [dsr_trial small $count 100] 0] - $base}]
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
        set orig [lindex [r config get client-output-buffer-limit] 1]
        test_defer [list r config set client-output-buffer-limit $orig]
        foreach {key count} {small 5 mixed 25} {
            set first [dsr_first_delivering client-output-buffer-limit "normal %d 0 0" 1000 400000 $key $count]
            foreach noevict {off on} {
                set before [list "client no-evict $noevict"]
                set res [dsr_trial $key $count 50 $before [list client-output-buffer-limit "normal [expr {$first - 1}] 0 0"] "normal 0 0 0"]
                assert_equal closed [lindex $res 1]
                set res [dsr_trial $key $count 50 $before [list client-output-buffer-limit "normal $first 0 0"] "normal 0 0 0"]
                assert_equal [lrange [set $key] 0 [expr {$count - 1}]] [lindex $res 1]
            }
        }
    }

    test {Client eviction for XREADGROUP in the deferred reply buffer, both sides} {
        set orig [lindex [r config get maxmemory-clients] 1]
        test_defer [list r config set maxmemory-clients $orig]
        # Eviction weighs every client's memory, the control connection's too,
        # so the sides are taken a margin away from the found threshold. Client
        # eviction never acts below 128 KB.
        set first [dsr_first_delivering maxmemory-clients %d 131072 2000000 many 350]
        assert_morethan $first [expr {131072 + 4096}]
        set res [dsr_trial many 350 50 {} [list maxmemory-clients [expr {$first - 4096}]] 0]
        assert_equal closed [lindex $res 1]
        set res [dsr_trial many 350 50 {{client no-evict on}} [list maxmemory-clients [expr {$first - 4096}]] 0]
        assert_equal $many [lindex $res 1]
        set res [dsr_trial many 350 50 {} [list maxmemory-clients [expr {$first + 4096}]] 0]
        assert_equal $many [lindex $res 1]
    }

    test "Unload the module - deferred_stream" {
        assert_equal {OK} [r module unload deferred_stream]
    }
}
