start_server {tags {intern} overrides {string-interning-enabled yes}} {
    test {Symbol blocks preserve arbitrary bytes, field order and the plain dump} {
        set fields [list {} 0 -0 001 32767 [binary format H* 80ff00] [binary format H* 000180]]
        for {set i 0} {$i < 32} {incr i} {lappend fields x$i}
        for {set i 0} {$i < 6} {incr i} {
            foreach f [lsort -decreasing $fields] {r hset warm:$i $f $f; r sadd members:$i $f}
        }
        assert_morethan [s intern_symbol_refs] 0
        foreach enabled {yes no} {
            r config set string-interning-enabled $enabled
            foreach f $fields {r hset h:$enabled $f $f; r sadd s:$enabled $f}
            assert_encoding listpack h:$enabled
            assert_encoding listpack s:$enabled
        }
        foreach type {h s} {
            assert_equal [r dump $type:no] [r dump $type:yes]
            assert_equal [r debug digest-value $type:no] [r debug digest-value $type:yes]
            r restore restored:$type 0 [r dump $type:yes]
            assert_equal [r dump $type:yes] [r dump restored:$type]
        }
        set refs [s intern_symbol_refs]
        r copy h:yes h:copy
        r copy s:yes s:copy
        assert_equal $refs [s intern_symbol_refs]
        assert_equal [r hgetall h:no] [r hgetall h:copy]
        assert_equal [lsort $fields] [lsort [r smembers s:copy]]
        assert_equal [r hscan h:no 0] [r hscan h:yes 0]
        assert_equal [r sscan s:no 0] [r sscan s:yes 0]
        assert_equal [r hscan h:no 0 match x* novalues] [r hscan h:yes 0 match x* novalues]
        foreach {f v} [r hrandfield h:yes -50 withvalues] {assert_equal $f $v}
        assert_equal 12 [llength [lsort -unique [r srandmember s:yes 12]]]
        assert_equal 0 [r hset h:yes x7 next]
        assert_equal 1 [r hdel h:yes x8]
        assert_equal 1 [r srem s:yes x9]
        assert_equal 1 [r sadd s:yes next]
        assert_equal x7 [r hget h:copy x7]
        assert_equal 1 [r sismember s:copy x9]
        assert_equal next [r hget h:yes x7]
        assert_equal 1 [r hpexpire h:yes 60000 fields 1 x7]
        assert_encoding listpack h:yes
        assert_equal 1 [r hpersist h:yes fields 1 x7]
        r flushall async
        wait_for_condition 100 10 {[s intern_symbol_refs] == 0 && [s intern_symbols] == 0} else {
            fail "symbol references survived flush: [r info memory]"
        }
    } {} {needs:debug}

    test {Shared hashtable fields change form for TTL, stringRef, updates and COPY} {
        r config set string-interning-enabled yes
        set module [file normalize tests/modules/hash_stringref.so]
        if {![file exists $module]} {
            exec make -C tests/modules hash_stringref.so 2>@1
        }
        r module load $module
        for {set i 0} {$i < 8} {incr i} {
            r hset h:$i large [string repeat x 100] a short b shared c shared
        }
        assert_encoding hashtable h:7
        assert_morethan [s intern_symbol_refs] 0
        assert_equal 0 [r hash.set_stringref h:7 a external]
        assert_equal 1 [r hash.has_stringref h:7 a]
        r copy h:7 copy
        r hset h:7 a replaced
        assert_equal 0 [r hash.has_stringref h:7 a]
        assert_equal OK [r module unload hash.stringref]
        assert_equal external [r hget copy a]
        assert_equal replaced [r hget h:7 a]
        assert_equal 1 [r hpexpire h:7 60000 fields 1 b]
        assert_equal 1 [r hpersist h:7 fields 1 b]
        r hset h:7 c [string repeat y 300]
        r hset h:7 c back
        assert_equal {replaced shared back} [r hmget h:7 a b c]
        foreach {f v} [r hrandfield h:7 3 withvalues] {assert_equal [r hget h:7 $f] $v}
        r flushall sync
        assert_equal 0 [s intern_symbols]
    } {} {external:skip}
}

start_server {tags {intern external:skip} overrides {string-interning-enabled yes}} {
    test {Compact hashes and sets survive AOF rewrite without an RDB preamble} {
        for {set i 0} {$i < 16} {incr i} {
            r hset hash:$i a 001 b shared c {} d "\x00\xff"
            r sadd set:$i x 12 012 {} "\xff\x00"
        }
        set digest [debug_digest]
        r config set aof-use-rdb-preamble no
        r config set appendonly yes
        waitForBgrewriteaof r
        r bgrewriteaof
        waitForBgrewriteaof r
        r config set string-interning-enabled no
        r debug loadaof
        assert_equal $digest [debug_digest]
        assert_equal 0 [s intern_symbol_refs]
        assert_equal OK [r config set appendonly no]
    } {} {needs:debug}

    start_server {overrides {string-interning-enabled no}} {
        test {MIGRATE to a plain server preserves compact DUMP bytes} {
            set src [srv -1 client]
            $src config set string-interning-enabled yes
            for {set i 0} {$i < 8} {incr i} {
                $src hset payload:$i f t a [binary format H* ff008001]
                $src sadd member:$i [binary format H* 8000] 0001 t
            }
            set h [$src dump payload:7]
            set s [$src dump member:7]
            assert_equal OK [$src migrate [srv 0 host] [srv 0 port] {} 9 5000 keys payload:7 member:7]
            assert_equal $h [r dump payload:7]
            assert_equal $s [r dump member:7]
            assert_equal 0 [s intern_symbol_refs]
        }
    }
}

# This fixture measures the work performed by one foreground write.
start_server {tags {intern} overrides {string-interning-enabled no string-interning-converge no hash-max-listpack-entries 2048 set-max-listpack-entries 2048}} {
    test {Large native hashes and sets migrate in bounded blocks and preserve order and expiries} {
        for {set i 0} {$i < 512} {incr i} {
            r hset h field:$i common
            r sadd s member:$i
        }
        set hashdump [r dump h]
        set setdump [r dump s]
        set digest [debug_digest]
        r config set string-interning-enabled yes
        for {set i 0} {$i < 36} {incr i} {
            set refs [s intern_symbol_refs]
            r hset h field:0 common
            assert_range [expr {[s intern_symbol_refs] - $refs}] 0 34
            r sadd s member:0
            assert_equal $hashdump [r dump h]
            assert_equal $setdump [r dump s]
        }
        assert_morethan [s intern_symbol_refs] 450
        assert_equal $digest [debug_digest]
        assert_encoding listpack h
        assert_encoding listpack s
        set deadline [expr {[clock seconds] * 1000 + 3600000}]
        assert_equal {1 1} [r hpexpireat h $deadline fields 2 field:300 field:0]
        r copy h ht
        assert_equal $deadline [r hpexpiretime ht fields 1 field:0]
        r restore restored 0 [r dump h]
        assert_equal [r dump h] [r dump restored]
        assert_equal {1 1} [r hpersist h fields 2 field:300 field:0]
        assert_equal $hashdump [r dump h]
        assert_equal {0 {field:300 common}} [r hscan h 0 match field:300]
        assert_equal 5 [llength [r srandmember s 5]]
        assert_equal 1 [r hdel h field:3]
        assert_equal 1 [r srem s member:3]
        assert_equal 511 [r hlen h]
        assert_equal 511 [r scard s]
        assert_equal 511 [r zinterstore zs 1 s]
        assert_equal 511 [r sintercard 1 s]
        assert_equal 10 [llength [r spop s 10]]
        r config set string-interning-enabled no
        set refs [s intern_symbol_refs]
        r copy h private
        r copy s private:set
        assert_equal $refs [s intern_symbol_refs]
        r hset h field:2 [string repeat x 100]
        assert_encoding hashtable h
        assert_equal common [r hget private field:2]
        r flushall async
        wait_for_condition 100 10 {[s intern_symbol_refs] == 0} else {fail "segmented owners survived FLUSHALL"}
    } {} {needs:debug}
}

start_server {tags {intern external:skip} overrides {string-interning-enabled yes set-max-listpack-entries 0 set-max-intset-entries 0}} {
    test {Large set directory keeps first owners across dispersed insertions} {
        set members [list 0 -0 +1 01 000000001 9223372036854775807 -9223372036854775808 9223372036854775808 "a\x00b" "" [string repeat L 300]]
        r sadd first {*}$members
        for {set i 0} {$i < 20000} {incr i} {r sadd unrelated "member-$i"}
        r sadd second {*}$members
        assert_equal 20010 [s intern_member_records]
        assert_equal 20020 [s intern_member_refs]
        assert_equal 0 [r sadd second {*}$members]
        assert_equal 20020 [s intern_member_refs]
        assert_equal hashtable [r object encoding first]
        assert_equal [lsort $members] [lsort [r sinter first second]]
        assert_equal 20000 [r scard unrelated]
        assert_equal [r dbsize] 3
        assert_equal 1 [r copy first dup]
        assert_equal 1 [r srem dup 01]
        assert_equal 1 [r sismember first 01]
        set digest [debug_digest]
        set data [r dump first]
        assert_equal 2 [scan [string index $data 0] %c]
        r config set string-interning-enabled no
        r del first
        r restore first 0 $data
        assert_equal $digest [debug_digest]
        assert_equal 1 [r sadd second private]
        r config set string-interning-enabled yes
        assert_equal 0 [r sadd second private]
        assert_equal 1 [r srem second private]
        set cur 0
        set seen {}
        while 1 {
            lassign [r sscan unrelated $cur count 8] cur items
            foreach m $items {dict set seen $m 1}
            if {$cur == 0} break
        }
        assert_equal 20000 [dict size $seen]
        r unlink unrelated
        r flushall async
        wait_for_condition 100 50 {[s intern_member_records] == 0 && [s intern_member_refs] == 0} else {fail "member records still live"}
    } {} {needs:debug}

    test {Every eligible SET and in-place mutation is offered after a stream of misses} {
        for {set i 0} {$i < 1000} {incr i} {r set u$i "[string repeat a 300]$i"}
        set raw [string repeat a 300]
        set before [s intern_sampled]
        r mset a $raw b $raw
        assert_morethan [s intern_sampled] $before
        set embedded [string repeat b 50]
        for {set i 0} {$i < 8} {incr i} {r set e$i $embedded px 600000}
        assert_equal raw [r object encoding e7]
        set ttl [r pexpiretime e7]
        r set e7 $embedded keepttl
        assert_equal $ttl [r pexpiretime e7]
        r setrange e7 0 x
        assert_equal $embedded [r get e6]
        r append acc [string repeat a 299]
        r append acc a
        assert_equal $raw [r get acc]
        r setbit b 0 1
        assert_equal $raw [r get a]
        r bitfield b set u1 0 0
        assert_equal $raw [r get b]
        set refs [s intern_refs]
        set queued [valkey_client]
        $queued multi
        $queued set private-after-toggle $raw
        r config set string-interning-enabled no
        assert_equal OK [$queued exec]
        $queued close
        assert_equal $refs [s intern_refs]
        assert_equal $raw [r get private-after-toggle]
        r flushall
    }

    test {Small hashtable values and sparse HLL mutations share their final bytes} {
        r config set string-interning-enabled yes hash-max-listpack-entries 0
        set value [string repeat v 40]
        for {set i 0} {$i < 12} {incr i} {r hset filled unique-$i $value}
        assert_morethan [s intern_refs] 8
        r hset filled unique-1 changed
        assert_equal $value [r hget filled unique-2]
        for {set i 0} {$i < 12} {incr i} {r pfadd sketch-$i one two}
        set before [r get sketch-2]
        r pfadd sketch-1 three
        assert_equal $before [r get sketch-2]
        assert_equal 2 [r pfcount sketch-2]
        assert_equal 3 [r pfcount sketch-1]
        r flushall
    }
}

start_server {tags {intern external:skip} overrides {string-interning-enabled yes set-max-listpack-entries 8}} {
    test {Rewritten AOF and MIGRATE preserve a mixed large set on a plain server} {
        for {set i 0} {$i < 600} {incr i} {r sadd ids "id:$i"}
        r sadd ids {} 00000001 -9223372036854775808 [binary format H* 00fa01] [string repeat X 300]
        r config set string-interning-enabled no
        r sadd ids private
        set digest [r debug digest-value ids]
        r config set aof-use-rdb-preamble no
        r config set appendonly yes
        waitForBgrewriteaof r
        r debug loadaof
        assert_equal $digest [r debug digest-value ids]
        r config set string-interning-enabled yes
        r sadd ids indexed
        set digest [r debug digest-value ids]
        start_server {overrides {string-interning-enabled no}} {
            set src [srv -1 client]
            assert_equal OK [$src migrate [srv 0 host] [srv 0 port] ids 9 5000]
            assert_equal $digest [r debug digest-value ids]
            assert_encoding hashtable ids
        }
    } {} {needs:debug}
}

start_server {tags {intern needs:debug} overrides {string-interning-enabled no string-interning-converge no}} {
    test {Convergence converts resident owners across databases and preserves key metadata} {
        set v [string repeat v 300]
        for {set i 0} {$i < 300} {incr i} {
            r set k$i $v
            r hset h$i repeated-field $i another-field value
            r sadd s$i read write edit
        }
        set olddb [r client info]
        regexp {db=([0-9]+)} $olddb -> db
        set next [expr {($db+1)%16}]
        r select $next
        for {set i 0} {$i < 300} {incr i} {r set other$i $v}
        r select $db
        r pexpire k1 600000
        set expiry [r pexpiretime k1]
        set digest [debug_digest]
        set watcher [valkey_client]
        $watcher select $db
        $watcher watch k1 h1 s1
        r config set string-interning-enabled yes
        assert_equal 0 [s intern_converge_running]
        assert_equal 0 [s intern_refs]
        r config set string-interning-ramp-speed 1 string-interning-converge yes
        r config set string-interning-ramp-speed 50
        wait_for_condition 200 10 {[s intern_converge_passes] > 0} else {fail "resident walk did not finish"}
        assert_morethan [s intern_refs] 500
        assert_morethan [s intern_symbol_refs] 1000
        assert_equal $expiry [r pexpiretime k1]
        assert_equal $digest [debug_digest]
        $watcher multi
        $watcher ping
        assert_equal PONG [$watcher exec]
        $watcher close
        assert_equal listpack [r object encoding h0]
        assert_equal listpack [r object encoding s0]
        r config set string-interning-ramp-speed 10
        assert_error {*between*} {r config set string-interning-ramp-speed 0}
        r flushall sync
    }

    test {A paused partially converted set survives scans, mutations, rename and asynchronous deletion} {
        r config set string-interning-enabled no string-interning-converge no
        set members {}
        for {set i 0} {$i < 30000} {incr i} {lappend members m:$i}
        r sadd big {*}$members
        lassign [r sscan big 0 count 1] cursor page
        set seen {}
        foreach m $page {dict set seen $m 1}
        r config set string-interning-ramp-speed 1 string-interning-enabled yes string-interning-converge yes
        wait_for_condition 200 5 {[s intern_member_refs] > 0} else {fail "set walk did not start"}
        r config set string-interning-converge no
        assert_morethan [r scard big] [s intern_member_refs]
        while {$cursor != 0} {
            lassign [r sscan big $cursor count 64] cursor page
            foreach m $page {dict set seen $m 1}
        }
        assert_equal 30000 [dict size $seen]
        assert_equal 1 [r srem big m:123]
        assert_equal 1 [r sadd big new]
        set digest [debug_digest]
        r config set string-interning-converge yes
        r rename big renamed
        r rename renamed big
        r config set string-interning-ramp-speed 100
        wait_for_condition 300 10 {[s intern_converge_running] == 0} else {fail "renamed walk did not finish"}
        assert_equal $digest [debug_digest]
        assert_equal 30000 [r scard big]
        r config set string-interning-enabled no
        r unlink big
        wait_for_condition 200 10 {[s intern_member_refs] == 0} else {fail "set references still live"}
    }
}

start_server {tags {intern external:skip} overrides {string-interning-enabled no string-interning-converge no set-max-listpack-entries 0}} {
    test {Live miss ramp follows the knob and verified hits share immediately} {
        set counts {}
        foreach speed {1 50 1} {
            r config set string-interning-enabled no
            r flushall sync
            wait_for_condition 200 10 {[s intern_member_records] == 0} else {fail "prior set records still live"}
            r set marker loaded
            r config set string-interning-ramp-speed $speed string-interning-enabled yes
            set items {}
            for {set i 0} {$i < 160} {incr i} {lappend items ramp:$i}
            r sadd a {*}$items
            lappend counts [s intern_member_records]
            set first [s intern_member_refs]
            r sadd b {*}$items
            assert_morethan [s intern_member_refs] [expr {$first + [lindex $counts end] - 1}]
            assert_equal 0 [s intern_converge_running]
        }
        assert_equal [lindex $counts 0] [lindex $counts 2]
        assert_morethan [lindex $counts 1] [lindex $counts 0]
    }
}

start_server {tags {intern} overrides {string-interning-enabled no string-interning-converge yes}} {
    test {Enabling on an empty DB walks only owners present before live writes} {
        # Put the writes in the same event-loop turn as the enable.
        r multi
        r config set string-interning-enabled yes
        for {set i 0} {$i < 100} {incr i} {r set k$i [string repeat x 300]}
        r exec
        wait_for_condition 200 10 {[s intern_converge_passes] > 0} else {fail "enable walk did not finish"}
        assert_equal 0 [s intern_converge_keys]
        assert_morethan [s intern_refs] 90
        r config set string-interning-converge no
        r config set string-interning-converge yes
        wait_for_condition 200 10 {[s intern_converge_passes] > 0 && [s intern_converge_keys] == 100} else {
            fail "explicit walk did not visit the populated DB"
        }
    }
}

start_server {tags {intern external:skip} overrides {string-interning-enabled no string-interning-ramp-speed 1 io-threads 4 io-threads-always-active yes}} {
    test {The resident walker earns credit during continuous IO reads} {
        set members {}
        for {set i 0} {$i < 30000} {incr i} {lappend members member:$i}
        r sadd big {*}$members
        set load [open "|[list $::VALKEY_BENCHMARK_BIN -h [srv 0 host] -p [srv 0 port] -c 4 -P 1 --duration 5 -q SISMEMBER big member:0]" r]
        set reads [s io_threaded_reads_processed]
        wait_for_condition 200 10 {[s io_threaded_reads_processed] > $reads + 500} else {fail "IO readers did not start"}
        r config set string-interning-enabled yes
        set reads [s io_threaded_reads_processed]
        wait_for_condition 200 10 {[s io_threaded_reads_processed] > $reads + 1000} else {fail "IO readers stopped"}
        set before [s intern_member_refs]
        r config set string-interning-ramp-speed 50
        wait_for_condition 300 10 {[s intern_member_refs] >= $before + 256} else {fail "IO polling starved the walk"}
        read $load
        close $load
        assert_equal 30000 [r scard big]
    }
}

start_server {tags {intern} overrides {string-interning-enabled no io-threads 4 io-threads-always-active yes}} {
    test {Cold pipelines leave admission, the resident walk and the load directory idle} {
        set rd [valkey_deferring_client]
        set v [string repeat cold 75]
        set members {}
        set fields {}
        for {set i 0} {$i < 256} {incr i} {
            lappend members member:$i
            lappend fields field:$i $v
        }
        $rd set cold $v
        $rd hset hash {*}$fields
        $rd sadd set {*}$members
        $rd sismember set member:17
        assert_equal OK [$rd read]
        assert_equal 256 [$rd read]
        assert_equal 256 [$rd read]
        assert_equal 1 [$rd read]
        $rd close
        set digest [debug_digest]
        r debug reload
        assert_equal $digest [debug_digest]
        foreach field {intern_refs intern_singletons intern_table_bytes intern_hot_hits intern_sampled
                       intern_symbols intern_member_records intern_load_directory_peak intern_converge_units} {
            assert_equal 0 [s $field]
        }
    } {} {needs:debug}

    test {A native hash keeps its fields across symbol stores, TTL changes, and COPY} {
        r config set hash-max-listpack-entries 0 string-interning-enabled no
        for {set i 0} {$i < 32} {incr i} {r hset mixed f$i v$i}
        r hexpire mixed 600 fields 1 f0
        r config set string-interning-enabled yes string-interning-converge no
        for {set i 0} {$i < 32} {incr i} {r hset donor:$i name value}
        r hset mixed name value
        r config set string-interning-enabled no
        assert_equal 1 [r hpersist mixed fields 1 f0]
        assert_equal 31 [llength [r hrandfield mixed 31]]
        assert_equal 1 [r copy mixed copied]
        assert_equal [lsort [r hgetall mixed]] [lsort [r hgetall copied]]
        assert_equal {v0 value} [r hmget copied f0 name]
    }

    test {A split bulk request and queued writes survive disabling a warm parser} {
        r config set string-interning-enabled yes string-interning-converge no
        set v [string repeat warm 75]
        for {set i 0} {$i < 24} {incr i} {r set warm:$i $v}
        set rd [valkey_deferring_client]
        # PING's reply establishes that the preceding read consumed this batch.
        $rd write "[formatCommand PING]*4\r\n\$4\r\nHSET\r\n\$5\r\nsplit\r\n\$1\r\nf\r\n\$300\r\n"
        $rd flush
        assert_equal PONG [$rd read]
        r config set string-interning-enabled no
        $rd write "$v\r\n[formatCommand MULTI][formatCommand SADD members $v][formatCommand SET plain $v][formatCommand EXEC]"
        $rd flush
        foreach expected {1 OK QUEUED QUEUED {1 OK}} {assert_equal $expected [$rd read]}
        $rd close
        assert_equal $v [r hget split f]
        assert_equal $v [r get plain]
        assert_equal 1 [r sismember members $v]
    }
}
