source tests/support/aofmanifest.tcl
source tests/support/replication-fragments.tcl

proc assert_reload_with_command_names {client} {
    assert_equal 0 [catch {$client debug loadaof} result] $result
    assert_equal OK $result
}

proc assert_aof_valid_with_config {path config} {
    assert_equal 0 [catch {exec $::VALKEY_CHECK_AOF_BIN $path $config} result] $result
    assert_match "*ok_up_to=[file size $path],*is valid*" $result
}

foreach occupied {0 1} {
    set renames {rename-command {SET ""}}
    if {$occupied} {
        lappend renames rename-command {APPEND SET} rename-command {ECHO @set}
    }
    start_server [list tags {aof external:skip} config_lines $renames overrides {
        appendonly yes appendfsync always aof-use-rdb-preamble no
    }] {
        test "GETSET replays a replacement with disabled SET, displaced spelling $occupied" {
            r mset k old
            assert_equal old [r getset k new]
            assert_reload_with_command_names r
            assert_equal new [r get k]
            if {$occupied} {
                assert_equal 4 [r SET k !]
                assert_equal occupied [r @set occupied]
                assert_reload_with_command_names r
                assert_equal new! [r get k]
            } else {
                assert_error {*unknown command*} {r SET k other}
            }

            set fd [open [get_last_incr_aof_path r] rb]
            set stream [read $fd]
            close $fd
            lassign [regexp -inline {\*3\r\n\$[0-9]+\r\n([^\r]+)\r\n\$1\r\nk\r\n\$3\r\nnew\r\n} $stream] frame replay_set
            assert {$frame ne ""}
            assert_error {*unknown command*} {r $replay_set k forbidden}
            set digest [r debug digest]
            r bgrewriteaof
            waitForBgrewriteaof r
            assert_reload_with_command_names r
            assert_equal $digest [r debug digest]
        }
    }
}

set renames {rename-command {SET ""} rename-command {APPEND SET}}
start_server [list tags {repl external:skip} config_lines $renames] {
    start_server [list config_lines $renames overrides {keyspace-shard-bits 8}] {
        test {Replica replays generated replacement and client APPEND when SET is disabled} {
            set primary [srv -1 client]
            set replica [srv 0 client]
            $replica replicaof [srv -1 host] [srv -1 port]
            wait_for_sync $replica
            $primary mset k old
            assert_equal old [$primary getset k new]
            assert_equal 4 [$primary SET k !]
            wait_for_ofs_sync $primary $replica
            assert_equal new! [$replica get k]
            assert_equal [$primary debug digest] [$replica debug digest]
        }
    }
}

start_server {tags {aof external:skip} overrides {appendonly yes aof-use-rdb-preamble no}
    config_lines {rename-command {SET write-value} rename-command {SADD SET}}} {
    test {RESP base rewrite preserves strings with SADD occupying SET} {
        assert_equal OK [r write-value str hello]
        set digest [r debug digest]
        r bgrewriteaof
        waitForBgrewriteaof r
        assert_reload_with_command_names r
        assert_equal string [r type str]
        assert_equal hello [r get str]
        assert_equal $digest [r debug digest]
    }
}

foreach missing {SELECT MULTI EXEC} {
    set renames [list rename-command "$missing \"\""]
    start_server [list tags {aof repl singledb external:skip} config_lines $renames overrides {
        appendonly yes appendfsync always
    }] {
        start_server [list config_lines $renames overrides {keyspace-shard-bits 8 io-threads-parallel-writes-min 1}] {
            test "Script transaction replays atomically with $missing disabled" {
                set primary [srv -1 client]
                set replica [srv 0 client]
                assert_error {*unknown command*} {$primary $missing}
                if {$missing ne "SELECT"} { $primary select 3 }
                assert_equal 1 [$primary eval {redis.call('incr','left'); return redis.call('incr','right')} 0]
                set digest [$primary debug digest]
                assert_reload_with_command_names $primary
                assert_equal $digest [$primary debug digest]
                set fd [open [get_last_incr_aof_path $primary] rb]
                set bytes [read $fd]
                close $fd

                # Stop one byte before the commit in the actual persisted stream.
                $replica config set notify-keyspace-events ""
                test_defer [list $replica replicaof no one]
                set upstream [attach_to_replica $replica]
                set offset [status $replica slave_repl_offset]
                send_replication_fragment $replica $upstream [string range $bytes 0 end-1] offset $offset queued
                if {$missing ne "SELECT"} { $replica select 3 }
                assert_equal 0 [$replica exists left right]
                send_replication_fragment $replica $upstream [string index $bytes end] offset [expr {$offset+1}] commit
                assert_equal {1 1} [$replica mget left right]
                assert_equal $digest [$replica debug digest]
                assert_aof_valid_with_config [get_last_incr_aof_path $primary] [srv -1 config_file]
            }
        }
    }
}

foreach closer {EXEC commit-tx} {
    set renames {rename-command {MULTI start-tx}}
    if {$closer ne "EXEC"} { lappend renames rename-command {EXEC commit-tx} }
    start_server [list tags {aof external:skip singledb} config_lines $renames overrides {appendonly yes appendfsync always}] {
        test "AOF checker tracks start-tx through $closer and its incomplete prefix" {
            r SET before yes
            r start-tx
            r SET inside-1 yes
            r SET inside-2 yes
            assert_equal {OK OK} [r $closer]
            r SET after yes
            assert_reload_with_command_names r
            assert_equal {yes yes yes yes} [r mget before inside-1 inside-2 after]
            set file [get_last_incr_aof_path r]
            set size [expr {$closer eq "EXEC" ? 194 : 199}]
            assert_equal $size [file size $file]
            assert_aof_valid_with_config $file [srv config_file]
            set fd [open $file rb]
            set prefix [read $fd 147]
            close $fd
            set cut [tmpfile before-commit.aof]
            set fd [open $cut wb]
            puts -nonewline $fd $prefix
            close $fd
            assert_equal 1 [catch {exec $::VALKEY_CHECK_AOF_BIN $cut [srv config_file]} result]
            assert_match {*Reached EOF*size=147, ok_up_to=57,*} $result
        }
    }
}

start_server {tags {aof external:skip} overrides {appendonly yes appendfsync always}
    config_lines {rename-command {MULTI start-tx} rename-command {EXEC commit-tx}
                  rename-command {LPUSH MULTI} rename-command {RPUSH EXEC}}} {
    test {AOF checker treats writes on displaced MULTI and EXEC spellings as ordinary} {
        r EXEC items tail
        r start-tx
        r MULTI items head
        assert_equal 2 [r commit-tx]
        assert_reload_with_command_names r
        assert_equal {head tail} [r lrange items 0 -1]
        assert_aof_valid_with_config [get_last_incr_aof_path r] [srv config_file]
    }
}
