# A module thread replies to a blocked client without the server lock, through the blocked client's fake
# reply client, while main changes the reply copy-avoidance policy. The fake client never takes a
# reference, so the replies stay exact whatever the policy reads on main.

set testmodule [file normalize tests/modules/blockedclient.so]

start_server {tags {"modules external:skip needs:debug"} overrides {enable-debug-command yes save ""}} {
    r module load $testmodule

    test {Lock-free module replies stay exact while the copy-avoidance policy changes} {
        set big [string repeat "b" 200000]
        r set cab:big $big
        r set cab:small small
        set rd [valkey_deferring_client]
        set policy {
            {config set avoid-copy-reply-mode adaptive} {debug copy-avoid engage 1}
            {debug copy-avoid release 2147483647} {config set avoid-copy-reply-mode static}
            {config set min-string-size-avoid-copy-reply 1} {config set min-string-size-avoid-copy-reply 16384}
            {config set avoid-copy-reply-mode off} {config set avoid-copy-reply-mode adaptive}
        }
        for {set round 0} {$round < 40} {incr round} {
            # Queue lock-free replies (acquire_gil replies after unlocking; do_bg_rm_call replies with the
            # call reply after unlocking), then change the policy while their threads run.
            $rd acquire_gil
            $rd do_bg_rm_call get cab:big
            $rd do_bg_rm_call get cab:small
            $rd flush
            r {*}[lindex $policy [expr {$round % [llength $policy]}]]
            assert_equal OK [$rd read]
            assert_equal $big [$rd read]
            assert_equal small [$rd read]
        }
        $rd close
        r config set avoid-copy-reply-mode static
        r config set min-string-size-avoid-copy-reply 16384
        assert_equal PONG [r ping]
    }
}
