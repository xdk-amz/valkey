start_server {tags {"protocol network"}} {
    test "Handle an empty query" {
        reconnect
        r write "\r\n"
        r flush
        assert_equal "PONG" [r ping]
    }

    test "Handle an empty query in pipeline" {
        reconnect
        r write "\r\n*1\r\n\$4\r\nping\r\n"
        r flush
        assert_equal PONG [r read]
    }

    test "Negative multibulk length" {
        reconnect
        r write "*-10\r\n"
        r flush
        assert_equal PONG [r ping]
    }

    test "Negative multibulk length in pipeline" {
        reconnect
        r write "*-10\r\n*1\r\n\$4\r\nping\r\n"
        r flush
        assert_equal PONG [r read]
    }

    test "Out of range multibulk length" {
        reconnect
        r write "*3000000000\r\n"
        r flush
        assert_error "*invalid multibulk length*" {r read}
    }

    test "Wrong multibulk payload header" {
        reconnect
        r write "*3\r\n\$3\r\nSET\r\n\$1\r\nx\r\nfooz\r\n"
        r flush
        assert_error "*expected '$', got 'f'*" {r read}
    }

    test "Negative multibulk payload length" {
        reconnect
        r write "*3\r\n\$3\r\nSET\r\n\$1\r\nx\r\n\$-10\r\n"
        r flush
        assert_error "*invalid bulk length*" {r read}
    }

    test "Out of range multibulk payload length" {
        reconnect
        r write "*3\r\n\$3\r\nSET\r\n\$1\r\nx\r\n\$2000000000\r\n"
        r flush
        assert_error "*invalid bulk length*" {r read}
    }

    test "Non-number multibulk payload length" {
        reconnect
        r write "*3\r\n\$3\r\nSET\r\n\$1\r\nx\r\n\$blabla\r\n"
        r flush
        assert_error "*invalid bulk length*" {r read}
    }

    test "Multi bulk request not followed by bulk arguments" {
        reconnect
        r write "*1\r\nfoo\r\n"
        r flush
        assert_error "*expected '$', got 'f'*" {r read}
    }

    test "Generic wrong number of args" {
        reconnect
        assert_error "*wrong*arguments*ping*" {r ping x y z}
    }

    test "Mixing quoted and unquoted strings" {
        reconnect
        r write "set \"\"\"tes\"t-'k'e\"y\" \"test\"'-'value\r\n"
        r write "get test'-'key\r\n"
        r flush
        assert_equal "OK" [r read]
        assert_equal "test-value" [r read]
    }

    test "Unbalanced single quotes" {
        reconnect
        r write "set foo 'b'a'r\r\n"
        r write "ping\r\n"
        r flush
        assert_error "*unbalanced*" {r read}
    }

    test "Unbalanced double quotes" {
        reconnect
        r write "set foo \"b\"a\"r\r\n"
        r write "ping\r\n"
        r flush
        assert_error "*unbalanced*" {r read}
    }

    test "Inline command with an embedded NUL byte is rejected" {
        reconnect
        # A raw NUL byte is not valid in the inline protocol. The server must
        # fail explicitly instead of silently truncating the command at the
        # NUL (sdssplitargs() treats it as end of input), and close the
        # connection like it does for other inline protocol errors.
        r write "set foo bar\x00 ex 100\r\n"
        r flush
        assert_error "*NUL*" {r read}
        wait_for_condition 100 10 {
            [catch {r ping} e] == 1
        } else {
            fail "Connection not closed after embedded NUL protocol error"
        }
        # The truncated command must not have been executed.
        reconnect
        assert_equal 0 [r exists foo]
    }

    test {Inline command with a quoted \x00 escape still works} {
        reconnect
        # The quoted hex escape is the supported way to embed binary data in
        # the inline protocol and must not be affected by the NUL rejection.
        r write "set foo \"bar\\x00baz\"\r\n"
        r flush
        assert_equal "OK" [r read]
        assert_equal 7 [r strlen foo]
    }

    test "Check CRLF when parsing the querybuf" {
        # Command) SET key value
        # RESP) *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
        # We need to strictly check these \r\n characters.
        set proto "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        reconnect; r write $proto; r flush; assert_equal "OK" [r read]

        # Check if multibulklen `*3\r\n` is followed by `\r\n`
        set proto1 "*3x\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto2 "*3\rx\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto3 "*3xx\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        r write $proto1; r flush; assert_error "*invalid multibulk length*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid multibulk length*" {r read}; reconnect

        # Check if bulklen `$3\r\n` is followed by `\r\n`
        set proto1 "*3\r\n\$3x\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto2 "*3\r\n\$3\rxSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto3 "*3\r\n\$3xxSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        r write $proto1; r flush; assert_error "*invalid bulk length*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid bulk length*" {r read}; reconnect

        # Check if `SET\r\n` is followed by `\r\n`
        set proto1 "*3\r\n\$3\r\nSET\rx\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto2 "*3\r\n\$3\r\nSETx\n\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        set proto3 "*3\r\n\$3\r\nSETxx\$3\r\nkey\r\n\$5\r\nvalue\r\n"
        r write $proto1; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect

        # Check if `key\r\n` is followed by `\r\n`
        set proto1 "*3\r\n\$3\r\nSET\r\n\$3\r\nkeyx\n\$5\r\nvalue\r\n"
        set proto2 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\rx\$5\r\nvalue\r\n"
        set proto3 "*3\r\n\$3\r\nSET\r\n\$3\r\nkeyxx\$5\r\nvalue\r\n"
        r write $proto1; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect

        # Check if bulklen `$5\r\n` is followed by `\r\n`
        set proto1 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5x\nvalue\r\n"
        set proto2 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\rxvalue\r\n"
        set proto3 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5xxvalue\r\n"
        r write $proto1; r flush; assert_error "*invalid bulk length*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid bulk length*" {r read}; reconnect

        # Check if `value\r\n` is followed by `\r\n`
        set proto1 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvaluex\n"
        set proto2 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvalue\rx"
        set proto3 "*3\r\n\$3\r\nSET\r\n\$3\r\nkey\r\n\$5\r\nvaluexx"
        r write $proto1; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto2; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
        r write $proto3; r flush; assert_error "*invalid CRLF in request*" {r read}; reconnect
    }

    set c 0
    foreach seq [list "\x00" "*\x00" "$\x00" "*1\r\n$\x00"] {
        incr c
        test "Protocol desync regression test #$c" {
            if {$::tls} {
                set s [::tls::socket [srv 0 host] [srv 0 port]]
            } else {
                set s [socket [srv 0 host] [srv 0 port]]
            }
            fconfigure $s -translation binary
            puts -nonewline $s $seq
            # PROTO_INLINE_MAX_SIZE is hardcoded in Valkey code to 64K. doing the same here 
            # since we would like to validate it is enforced. 
            set PROTO_INLINE_MAX_SIZE [expr 1024 * 64]
            set payload [string repeat A 1024]
            set payload_size 0
            while {$payload_size <= $PROTO_INLINE_MAX_SIZE} {
                if {[catch {
                    incr payload_size [string length $payload]
                    puts -nonewline $s $payload
                    flush $s
                }]} {
                    assert_morethan $payload_size $PROTO_INLINE_MAX_SIZE
                    break
                }
            }
            assert_match {*Protocol error*} [gets $s]]
            close $s
        }
    }
    unset c

    # recover the broken connection
    reconnect
    r ping

    # raw RESP response tests
    r readraw 1

    set nullres {*-1}
    if {$::force_resp3} {
        set nullres {_}
    }

    test "raw protocol response" {
        r srandmember nonexisting_key
    } "$nullres"

    r deferred 1

    test "raw protocol response - deferred" {
        r srandmember nonexisting_key
        r read
    } "$nullres"

    test "raw protocol response - multiline" {
        r sadd ss a
        assert_equal [r read] {:1}
        r srandmember ss 100
        assert_equal [r read] {*1}
        assert_equal [r read] {$1}
        assert_equal [r read] {a}
    }

    # restore connection settings
    r readraw 0
    r deferred 0

    # check the connection still works
    assert_equal [r ping] {PONG}

    test {RESP3 attributes} {
        r hello 3
        assert_equal {Some real reply following the attribute} [r debug protocol attrib]
        assert_equal {key-popularity {key:123 90}} [r attributes]

        # make sure attributes are not kept from previous command
        r ping
        assert_error {*attributes* no such element in array} {r attributes}

        # restore state
        r hello 2
        set _ ""
    } {} {needs:debug resp3}

    test {RESP3 attributes readraw} {
        r hello 3
        r readraw 1
        r deferred 1

        r debug protocol attrib
        assert_equal [r read] {|1}
        assert_equal [r read] {$14}
        assert_equal [r read] {key-popularity}
        assert_equal [r read] {*2}
        assert_equal [r read] {$7}
        assert_equal [r read] {key:123}
        assert_equal [r read] {:90}
        assert_equal [r read] {$39}
        assert_equal [r read] {Some real reply following the attribute}

        # restore state
        r readraw 0
        r deferred 0
        r hello 2
        set _ {}
    } {} {needs:debug resp3}

    test {RESP3 attributes on RESP2} {
        r hello 2
        set res [r debug protocol attrib]
        set _ $res
    } {Some real reply following the attribute} {needs:debug}

    test "test big number parsing" {
        r hello 3
        r debug protocol bignum
    } {1234567999999999999999999999999999999} {needs:debug resp3}

    test "test bool parsing" {
        r hello 3
        assert_equal [r debug protocol true] 1
        assert_equal [r debug protocol false] 0
        r hello 2
        assert_equal [r debug protocol true] 1
        assert_equal [r debug protocol false] 0
        set _ {}
    } {} {needs:debug resp3}

    test "test verbatim str parsing" {
        r hello 3
        r debug protocol verbatim
    } "This is a verbatim\nstring" {needs:debug resp3}

    test "test large number of args" {
        r flushdb
        set args [split [string trim [string repeat "k v " 10000]]]
        lappend args "{k}2" v2
        r mset {*}$args
        assert_equal [r get "{k}2"] v2
    }
    
    test "test argument rewriting - issue 9598" {
        # INCRBYFLOAT uses argument rewriting for correct float value propagation.
        # We use it to make sure argument rewriting works properly. It's important 
        # this test is run under valgrind to verify there are no memory leaks in 
        # arg buffer handling.
        r flushdb

        # Test normal argument handling
        r set k 0
        assert_equal [r incrbyfloat k 1.0] 1
        
        # Test argument handing in multi-state buffers
        r multi
        r incrbyfloat k 1.0
        assert_equal [r exec] 2
    }

    test "Partial command after blocking command is completed on unblock" {
        reconnect
        set rd [valkey_deferring_client]
        $rd client id
        set cid [$rd read]
        $rd write "*3\r\n\$5\r\nBLPOP\r\n\$6\r\nmylist\r\n\$1\r\n0\r\n*3\r\n\$3\r\nSET\r\n\$3\r\n"
        $rd flush
        wait_for_blocked_client
        $rd write "key\r\n\$5\r\nvalue\r\n"
        $rd flush
        wait_for_condition 50 100 {
            [regexp {qbuf=([1-9][0-9]*)} [r client list id $cid]]
        } else {
            fail "completion bytes never reached the query buffer"
        }
        r rpush mylist item
        assert_equal {mylist item} [$rd read]
        assert_equal "OK" [$rd read]
        assert_equal "value" [r get key]
        $rd close
    }

}

start_server {tags {"protocol hello"}} {
    test {HELLO without protover} {
        set reply [r HELLO 3]
        assert_equal [dict get $reply proto] 3

        set reply [r HELLO]
        assert_equal [dict get $reply proto] 3

        set reply [r HELLO 2]
        assert_equal [dict get $reply proto] [expr $::force_resp3 ? 3 : 2]

        set reply [r HELLO]
        assert_equal [dict get $reply proto] [expr $::force_resp3 ? 3 : 2]
    }

    test {HELLO and availability-zone} {
        r CONFIG SET availability-zone myzone

        set reply [r HELLO 3]
        assert_equal [dict get $reply availability_zone] myzone

        set reply [r HELLO 2]
        assert_equal [dict get $reply availability_zone] myzone

        r CONFIG SET availability-zone ""

        set reply [r HELLO 3]
        assert_equal [dict exists $reply availability_zone] 0

        set reply [r HELLO 2]
        assert_equal [dict exists $reply availability_zone] 0
    }
}

start_server {tags {"regression"}} {
    test "Regression for a crash on zero-length multibulk" {
        reconnect
        r write "*0\r\nPING\r\n"
        r flush
        assert_equal "PONG" [r ping]
    }

    test "Regression for a crash with blocking ops and pipelining" {
        set rd [valkey_deferring_client]
        set fd [r channel]
        set proto "*3\r\n\$5\r\nBLPOP\r\n\$6\r\nnolist\r\n\$1\r\n0\r\n"
        puts -nonewline $fd $proto$proto
        flush $fd
        set res {}

        $rd rpush nolist a
        $rd read
        $rd rpush nolist a
        $rd read
        $rd close
    }
}

source tests/support/replication-fragments.tcl

start_server {tags {protocol repl external:skip}} {
start_server {} {
    test {Fragmented bulk headers and payload terminators preserve command boundaries} {
        set replica [srv -1 client]
        test_defer [list $replica replicaof no one]
        set upstream [attach_to_replica $replica]
        set offset [status $replica slave_repl_offset]
        attach_to_replication_stream true
        set rd [valkey_client]
        test_defer [list $rd close]
        set id [$rd client id]
        # Select the replication stream's DB before measuring command offsets.
        $rd set warmup 1
        set received [get_field_in_client_info [r client list id $id] tot-net-in]
        foreach len {0 9 10 99 100} {
            set value [string repeat x $len]
            set body "\$$len\r\n$value\r\n"
            set headerlen [string length "\$$len\r\n"]
            set cmd [format_command SET target $value]
            set head [string range $cmd 0 end-[string length $body]]
            foreach prefix [list {} [format_command SET before 1]] {
                for {set cut 0} {$cut <= [string length $body]} {incr cut} {
                    if {$cut > $headerlen && $cut < $headerlen + $len} continue
                    set base [s master_repl_offset]
                    set part "$prefix$head[string range $body 0 $cut-1]"
                    set end [expr {$offset + [string length $prefix] + [string length $cmd]}]
                    set first [expr {$cut == [string length $body] ? $end : $offset + [string length $prefix]}]
                    set context "length $len, cut $cut, predecessor bytes [string length $prefix]"
                    send_replication_fragment $replica $upstream $part offset $first $context
                    $rd write $part
                    $rd flush
                    incr received [string length $part]
                    wait_for_condition 100 10 {
                        [get_field_in_client_info [r client list id $id] tot-net-in] == $received
                    } else { fail "server did not read the fragment at $len/$cut" }
                    if {$prefix ne {}} { assert_equal OK [$rd read] }
                    set applied [expr {$base + [string length $prefix]}]
                    if {$cut < [string length $body]} {
                        assert_equal $applied [s master_repl_offset]
                        set rest [string range $body $cut end]
                        send_replication_fragment $replica $upstream $rest offset $end $context
                        $rd write $rest
                        $rd flush
                        incr received [string length $rest]
                    }
                    assert_equal OK [$rd read]
                    assert_equal $value [r get target]
                    assert_equal [expr {$applied + [string length $cmd]}] [s master_repl_offset]
                }
            }
        }
    }
}}

start_server {tags {protocol auth external:skip} overrides {requirepass secret proto-max-bulk-len 1mb}} {
    test {Raw bulk header errors retain precedence, reply order and connection close} {
        foreach authenticated {0 1} {
            set limit [expr {$authenticated ? 1048576 : 16384}]
            if {$authenticated} {
                set prefix [format_command PING]
                set reply "+PONG\r\n"
                set limit_error {invalid bulk length}
            } else {
                set prefix [format_command RESET]
                set reply "+RESET\r\n"
                set limit_error {unauthenticated bulk length}
            }
            foreach {header error} [list "\$00\r\n" {invalid bulk length} \
                    "\$+1\r\n" {invalid bulk length} "\$-1\r\n" {invalid bulk length} \
                    "\$1x\r\n" {invalid bulk length} "\$1x\r!" {invalid CRLF in request} \
                    "?1\r!" {expected '$', got '?'} "\$[expr {$limit + 1}]\r\n" $limit_error] {
                set rd [valkey [srv host] [srv port] 0 $::tls]
                with_cleanup {
                    if {$authenticated} { assert_equal OK [$rd auth secret] }
                    $rd write "$prefix*1\r\n$header"
                    $rd flush
                    # Reading up to EOF also checks that the protocol error closes the socket.
                    set context "header [string map {\r {\r} \n {\n}} $header], authenticated $authenticated"
                    assert_equal "$reply-ERR Protocol error: $error\r\n" [read_wire_bytes [$rd channel] -1 $context]
                } {$rd close}
            }

            set rd [valkey [srv host] [srv port] 0 $::tls]
            with_cleanup {
                if {$authenticated} { assert_equal OK [$rd auth secret] }
                $rd write "$prefix*2\r\n\$6\r\nSTRLEN\r\n\$$limit\r"
                $rd flush
                assert_equal $reply [$rd rawread [string length $reply]]
                # A lone CR at the limit is incomplete. Supplying LF must resume parsing.
                $rd write "\n[string repeat x $limit]\r\n"
                $rd flush
                if {$authenticated} {
                    assert_equal 0 [$rd read]
                } else {
                    assert_error {NOAUTH Authentication required.} {$rd read}
                }
            } {$rd close}
        }
    }
}
