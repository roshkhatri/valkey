set hellostorage [file normalize tests/modules/hellostorage.so]

# INFO ext_storage is empty on a valkey server built without data tiering, and
# then there is nothing to test.
set built_in 0
start_server {} {
    set built_in [string match {*ext_storage_enabled:*} [r info ext_storage]]
}
if {!$built_in} {
    puts "Skipping unit/moduleapi/storage_engine: built without data tiering"
    return
}

# A storage engine may finish a spill after DEBUG EXT-STORAGE SPILL returns, so
# this waits until each key's value is on flash.
proc wait_for_flash {args} {
    foreach key $args {
        wait_for_condition 100 50 {
            [string match {* storage_state:2 *} [r debug object $key fast]]
        } else {
            puts [r info ext_storage]
            fail "$key didn't reach flash"
        }
    }
}

proc ext_info {field} {
    return [getInfoProperty [r info ext_storage] ext_storage_$field]
}

# Puts 'key' on flash with a TTL that ends after the spill, then waits until
# the TTL has passed.
proc put_expired_key_on_flash {key} {
    set deadline [expr {[clock milliseconds] + 1000}]
    r set $key [string repeat x 1000] PXAT $deadline
    r debug ext-storage spill $key
    wait_for_flash $key
    assert_morethan $deadline [clock milliseconds]
    wait_for_condition 200 50 {
        [clock milliseconds] > $deadline
    } else {
        fail "the TTL of $key didn't pass"
    }
}

# Each entry is a storage engine name and the module that provides it. The
# built-in mock needs no module.
set storage_engines [list mock {} hellostorage $hellostorage]

# Invariant under test: a storage engine is selected by ext-storage-engine and
# opened at startup the same way, whether built in or loaded from a module.
foreach {engine module} $storage_engines {
    set overrides [list ext-storage-enabled yes ext-storage-engine $engine]
    if {$module ne {}} {
        lappend overrides loadmodule $module
    }

    start_server [list tags {"modules" "ext-storage"} overrides $overrides] {
        if {$module ne {}} {
            test "$engine: module registers the storage engine" {
                verify_log_message 0 "*Module registered storage engine: $engine*" 0
            }
        }

        test "$engine: INFO ext_storage reports the storage engine" {
            set info [r info ext_storage]
            assert_equal [getInfoProperty $info ext_storage_enabled] 1
            assert_equal [getInfoProperty $info ext_storage_engine] $engine
            assert_equal [getInfoProperty $info ext_storage_api_version] 1
        }

        test "$engine: spilled values come back from the storage engine" {
            set keys {}
            for {set i 0} {$i < 20} {incr i} {
                r set key:$i [string repeat v$i 100]
                r debug ext-storage spill key:$i
                lappend keys key:$i
            }
            wait_for_flash {*}$keys
            for {set i 0} {$i < 20} {incr i} {
                assert_equal [string repeat v$i 100] [r get key:$i]
            }
            set info [r info ext_storage]
            assert_morethan_equal [getInfoProperty $info ext_storage_total_num_items_spilled_to_storage] 20
            assert_morethan_equal [getInfoProperty $info ext_storage_total_num_items_fetched_from_storage] 20
        } {} {needs:debug}

        test "$engine: a spilled key can be deleted and overwritten" {
            r set gone [string repeat g 1000]
            r set kept [string repeat k 1000]
            r debug ext-storage spill gone
            r debug ext-storage spill kept
            wait_for_flash gone kept
            assert_equal 1 [r del gone]
            assert_equal 0 [r exists gone]
            r set kept new
            assert_equal new [r get kept]
        } {} {needs:debug}

        test "$engine: PAUSE-FOREGROUND holds a finished spill until resumed" {
            r set held [string repeat h 1000]
            r debug ext-storage pause-foreground 1
            r debug ext-storage spill held
            after 100
            assert_match {* storage_state:1 *} [r debug object held fast]
            r debug ext-storage pause-foreground 0
            wait_for_flash held
            assert_equal [string repeat h 1000] [r get held]
        } {} {needs:debug}

        test "$engine: a command on a key pending deletion waits, then sees no key" {
            r flushall
            r debug set-active-expire 0
            put_expired_key_on_flash k
            # The paused foreground holds the delete's completion.
            r debug ext-storage pause-foreground 1
            set rd [valkey_deferring_client]
            $rd get k
            wait_for_blocked_clients_count 1
            assert_equal 1 [ext_info num_items_deleting_from_storage]
            assert_equal 1 [r dbsize]
            r debug ext-storage pause-foreground 0
            wait_for_blocked_clients_count 0
            assert_equal {} [$rd read]
            assert_equal 0 [r dbsize]
            $rd close
            r debug set-active-expire 1
        } {OK} {needs:debug}

        test "$engine: SWAPDB waits for a delete in flight" {
            r flushall
            r debug set-active-expire 0
            put_expired_key_on_flash k
            r debug ext-storage pause-foreground 1
            assert_equal {0 {}} [r scan 0]
            assert_equal 1 [ext_info num_items_deleting_from_storage]
            assert_equal OK [r swapdb 9 8]
            assert_equal 0 [ext_info num_items_deleting_from_storage]
            assert_equal 0 [ext_info foreground_paused]
            assert_equal 0 [r dbsize]
            r select 8
            assert_equal 0 [r dbsize]
            r select 9
            r debug set-active-expire 1
        } {OK} {needs:debug}

        if {$module ne {}} {
            test "$engine: PAUSE-BACKGROUND is refused without pause_processing" {
                assert_error "*does not support pausing*" {r debug ext-storage pause-background 1}
                assert_equal 0 [getInfoProperty [r info ext_storage] ext_storage_background_paused]
            }

            test "$engine: module that registered the storage engine cannot be unloaded" {
                assert_error "*registered a storage engine*" {r module unload $engine}
                assert_equal [getInfoProperty [r info ext_storage] ext_storage_engine] $engine
            }
        }
    }
}

# Invariant under test: the storage engine registration is dropped when the
# module that made it fails OnLoad, so another module can register.
start_server {tags {"modules" "ext-storage"}} {
    test {failed OnLoad drops the storage engine registration} {
        assert_error "*module initialization failed*" {r module load $hellostorage noload}
        assert_equal {OK} [r module load $hellostorage]
    }
}

# Invariant under test: a module that fails to load without registering a
# storage engine leaves the registered one alone.
set hooks [file normalize tests/modules/hooks.so]
start_server [list tags {"modules" "ext-storage"} overrides [list loadmodule $hellostorage ext-storage-enabled yes ext-storage-engine hellostorage]] {
    test {a failed load of another module keeps the storage engine registration} {
        assert_error "*module initialization failed*" {r module load $hooks noload}
        assert_error "*registered a storage engine*" {r module unload hellostorage}
        assert_equal [getInfoProperty [r info ext_storage] ext_storage_engine] hellostorage
    }
}

# Invariant under test: a failed delete still removes the expired key, so a
# command on it gets a reply, and the record left on flash is counted.
start_server [list tags {"modules" "ext-storage"} overrides [list loadmodule "$hellostorage faildeletes" ext-storage-enabled yes ext-storage-engine hellostorage]] {
    test {a failed delete of an expired key on flash still removes the key} {
        r debug set-active-expire 0
        r set k [string repeat x 1000] PX 300
        r debug ext-storage spill k
        wait_for_flash k
        after 350
        set rd [valkey_deferring_client]
        $rd get k
        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            puts [r info ext_storage]
            fail "the command on the key didn't finish"
        }
        assert_equal {} [$rd read]
        $rd close
        assert_equal 1 [ext_info total_num_delete_errors]
        assert_equal 1 [ext_info total_num_keys_expired_on_storage]
        assert_equal 0 [ext_info num_items_deleting_from_storage]

        # Active expiry removes the key the same way.
        r debug set-active-expire 1
        r set k2 [string repeat x 1000] PX 1000
        r debug ext-storage spill k2
        wait_for_flash k2
        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            puts [r info ext_storage]
            fail "active expiry didn't remove the key"
        }
        assert_equal 2 [ext_info total_num_delete_errors]
    } {} {needs:debug}
}

# Invariant under test: a module subscribed to key events gets the unlink event
# for an expired key in memory, and none for an expired key on flash, whose
# value isn't in memory.
foreach {engine module} $storage_engines {
set overrides [list ext-storage-enabled yes ext-storage-engine $engine]
if {$module ne {}} {
    lappend overrides loadmodule $module
}
start_server [list tags {"modules" "ext-storage"} overrides $overrides] {
    test "$engine: a key on flash expires with a key event module loaded" {
        r module load $hooks
        r set k [string repeat x 1000] PX 1000
        r set mem [string repeat x 1000] PX 1000
        r debug ext-storage spill k
        wait_for_flash k
        wait_for_condition 100 50 {
            [r dbsize] == 0
        } else {
            puts [r info ext_storage]
            fail "the keys didn't expire"
        }
        assert_equal 1 [getInfoProperty [r info ext_storage] ext_storage_total_num_keys_expired_on_storage]
        assert_equal 1 [r hooks.event_count key-info-mem]
        assert_equal 0 [r hooks.event_count key-info-k]
    } {} {needs:debug}
}
}
