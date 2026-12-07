proc get_reply_buffer_size {cname} {

    set clients [split [string trim [r client list]] "\r\n"]
    set c [lsearch -inline $clients *name=$cname*]
    if {![regexp rbs=(\[a-zA-Z0-9-\]+) $c - rbufsize]} {
        error "field rbs not found in $c"
    }
    return $rbufsize
}

start_server {tags {replybufsize needs:debug external:skip} overrides {avoid-copy-reply-mode off io-threads 1}} {
    test {Copied MGET tail at the static buffer boundary} {
        r debug replybuffer resizing 0
        r debug replybuffer peak-reset-time never
        set rd [valkey_client]
        set id [$rd client id]
        set size [get_field_in_client_list $id [r client list] rbs]
        r set tail{t} xyz
        # Allow for the array header, both bulk frames and the three-byte tail.
        set exact [expr {$size - 4 - 5 - [string length $size] - 9}]
        foreach forced {0 1} {
            r debug client-enforce-reply-list $forced
            foreach n [list 64 $exact [expr {$exact + 1}]] {
                set pad [string repeat p $n]
                r set pad{t} $pad
                set before [get_field_in_client_list $id [r client list] rbp]
                $rd write "MGET pad{t} tail{t}\r\n"
                $rd flush
                set frame "*2\r\n\$$n\r\n$pad\r\n\$3\r\nxyz\r\n"
                assert_equal $frame [$rd rawread [string length $frame]]
                set used [expr {$forced ? 0 : min($size, [string length $frame])}]
                assert_equal [expr {max($before, $used)}] [get_field_in_client_list $id [r client list] rbp]
            }
        }
        r debug client-enforce-reply-list 0
        $rd close
    }
}

start_server {tags {"replybufsize"}} {
    # Disable copy avoidance because it affects memory usage
    r config set min-io-threads-avoid-copy-reply 0
    r config set min-string-size-avoid-copy-reply 0
    r config set min-string-size-avoid-copy-reply-threaded 0

    test {verify reply buffer limits} {
        # In order to reduce test time we can set the peak reset time very low
        r debug replybuffer peak-reset-time 100
        
        # Create a simple idle test client
        variable tc [valkey_client]
        $tc client setname test_client
         
        # make sure the client is idle for 1 seconds to make it shrink the reply buffer
        wait_for_condition 10 100 {
            [get_reply_buffer_size test_client] >= 1024 && [get_reply_buffer_size test_client] < 2046
        } else {
            set rbs [get_reply_buffer_size test_client]
            fail "reply buffer of idle client is $rbs after 1 seconds"
        }
        
        r set bigval [string repeat x 32768]
        
        # In order to reduce test time we can set the peak reset time very low
        r debug replybuffer peak-reset-time never

        # Replies grow the client's own buffer only on the main reply path; the fast path writes
        # them from its batches, so the client goes back to main for this part.
        r config set io-threads-fast-path no
        
        wait_for_condition 10 100 {
            [$tc get bigval ; get_reply_buffer_size test_client] >= 16384 && [get_reply_buffer_size test_client] < 32768
        } else {
            set rbs [get_reply_buffer_size test_client]
            fail "reply buffer of busy client is $rbs after 1 seconds"
        }
   
        # Restore the peak reset time to default
        r debug replybuffer peak-reset-time reset
        r config set io-threads-fast-path yes
        
        $tc close
    } {0} {needs:debug}
}
    