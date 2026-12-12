# Copyright (c) Valkey Contributors
# SPDX-License-Identifier: BSD-3-Clause

tags {aof external:skip} {
    # A hard stop can leave conf.d at 0000 before test_defer restores it.
    # Restore owner access so the harness can remove the old fixture on exit.
    foreach stale [glob -nocomplain -directory $::tmproot -types d server.aof-checker.*.*/*/conf.d] {
        if {([file attributes $stale -permissions] & 0777) == 0} {
            file attributes $stale -permissions 0700
        }
    }
    set dir [file normalize [tmpdir server.aof-checker]]
    set before "[formatCommand SELECT 0][formatCommand SET before yes]"
    set inside "[formatCommand SET inside-1 yes][formatCommand SET inside-2 yes]"
    set after "[formatCommand EXEC][formatCommand SET after yes]"
    foreach {format opener} {canonical MULTI renamed start-tx} {
        set prefix "$before[formatCommand $opener]$inside"
        write_binary_file $dir/$format-cut.aof $prefix
        write_binary_file $dir/$format.aof "$prefix$after"
    }
    write_file $dir/names.conf "include \"$dir/optional-*.conf\"\nrename-command MULTI start-tx\n"
    write_file $dir/bad-include.conf "include \"$dir\"\n"

    foreach {case config} [list missing-pattern $dir/missing-*.conf directory $dir include-directory $dir/bad-include.conf] {
        test "AOF checker requires a readable configuration before checking or repairing ($case)" {
            foreach file {renamed.aof renamed-cut.aof} {
                set path $dir/$file
                set bytes [read_binary_file $path]
                foreach options {{} --fix} {
                    set rc [catch {exec $::VALKEY_CHECK_AOF_BIN {*}$options $path $config << "n\n" 2>@1} result]
                    assert_equal 1 $rc $result
                    assert_match {*config file*} $result
                    assert { [string first $dir $result] >= 0 }
                    assert_no_match {*AOF analyzed*} $result
                    assert_no_match {*Continue?*} $result
                    assert_equal $bytes [read_binary_file $path]
                }
            }
        }
    }

    test {AOF checker uses the data-server vocabulary with a config file named --sentinel} {
        test_defer [list cd [pwd]]
        cd $dir
        file copy names.conf --sentinel
        assert_match {*ok_up_to=194,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN renamed.aof --sentinel]
        assert_error {*ok_up_to=57,*} {exec $::VALKEY_CHECK_AOF_BIN renamed-cut.aof --sentinel}
        write_file --sentinel ""
        assert_match {*ok_up_to=191,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN canonical.aof --sentinel]
    }

    test {AOF recovery guidance selects the wrapper names written by the producer} {
        # An older server with MULTI renamed emitted the same frames as a stock server.
        assert_match {*ok_up_to=191,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN $dir/canonical.aof]
        assert_error {*size=144, ok_up_to=57,*} {exec $::VALKEY_CHECK_AOF_BIN $dir/canonical-cut.aof}
        assert_match {*ok_up_to=194,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN $dir/renamed.aof $dir/names.conf]
        assert_error {*size=147, ok_up_to=57,*} {exec $::VALKEY_CHECK_AOF_BIN $dir/renamed-cut.aof $dir/names.conf}
        assert_error {*canonical MULTI/EXEC*omit server.conf*renamed or private*server.conf*} {
            exec $::VALKEY_CHECK_AOF_BIN
        }
    }

    foreach {case pattern} {denied conf.d/*.conf partial *.d/*.conf literal-tail *.d/names.conf} {
        test "AOF checker rejects an unreadable wildcard include before check or repair ($case)" {
            if {[exec id -u] == 0} {skip "root bypasses directory permissions"}
            set denied $dir/$case/conf.d
            file mkdir $denied
            set config $dir/$case/server.conf
            write_file $config "include \"$dir/$case/$pattern\"\n"
            assert_match {*ok_up_to=191,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN $dir/canonical.aof $config]

            if {$case ne "denied"} {
                file mkdir $dir/$case/another.d
                write_file $dir/$case/another.d/names.conf "# readable match\n"
            }
            write_file $denied/names.conf "rename-command MULTI start-tx\n"
            assert_match {*ok_up_to=194,*is valid*} [exec $::VALKEY_CHECK_AOF_BIN $dir/renamed.aof $config]
            assert_error {*size=147, ok_up_to=57,*} {exec $::VALKEY_CHECK_AOF_BIN $dir/renamed-cut.aof $config}

            test_defer [list file attributes $denied -permissions [file attributes $denied -permissions]]
            file attributes $denied -permissions 0000
            foreach file {renamed.aof renamed-cut.aof} {
                set bytes [read_binary_file $dir/$file]
                set path $dir/$case/$file
                foreach options {{} --fix} {
                    write_binary_file $path $bytes
                    set rc [catch {exec $::VALKEY_CHECK_AOF_BIN {*}$options $path $config << "y\n" 2>@1} result info]
                    assert_equal 1 $rc $result
                    assert_match {CHILDSTATUS * 1} [dict get $info -errorcode]
                    assert_match {*config file*} $result
                    assert_no_match {*AOF analyzed*} $result
                    assert_no_match {*ok_up_to=*} $result
                    assert_no_match {*Continue?*} $result
                    assert_equal $bytes [read_binary_file $path]
                }
            }
        }
    }
}
