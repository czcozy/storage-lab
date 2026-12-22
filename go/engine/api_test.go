// Storage Lab / CONTRACT TEST
// Role: 固定公开行为；实现时不要通过删改断言让测试变绿。
// Spec: docs/ROADMAP.md
// Check: go test -race ./...
package storage_test

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"testing"

	storage "example.com/storage-lab/engine"
)

const crashHelperEnv = "STORAGE_LAB_CRASH_HELPER_DIR"

func openDB(t *testing.T, dir string, opts storage.Options) *storage.DB {
	t.Helper()
	db, err := storage.Open(dir, opts)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	return db
}

func closeDB(t *testing.T, db *storage.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func put(t *testing.T, db *storage.DB, key, value string) {
	t.Helper()
	if err := db.Put([]byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func getString(t *testing.T, db *storage.DB, key string) (string, bool) {
	t.Helper()
	got, found, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return string(got), found
}

func collect(t *testing.T, it storage.Iterator) (keys, values []string) {
	t.Helper()
	for it.SeekToFirst(); it.Valid(); it.Next() {
		keys = append(keys, string(append([]byte(nil), it.Key()...)))
		values = append(values, string(append([]byte(nil), it.Value()...)))
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator Close: %v", err)
	}
	return keys, values
}

func TestBasicCRUDAndCleanReopen(t *testing.T) {
	dir := t.TempDir()
	opts := storage.DefaultOptions()
	db := openDB(t, dir, opts)

	if err := db.Put(nil, []byte("v")); !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("empty-key Put error = %v, want ErrInvalidKey", err)
	}

	put(t, db, "alpha", "one")
	put(t, db, "alpha", "two")
	put(t, db, "beta", "three")
	if err := db.Delete([]byte("alpha")); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if _, found := getString(t, db, "alpha"); found {
		t.Fatal("deleted key is still visible before close")
	}
	got, found := getString(t, db, "beta")
	if !found || got != "three" {
		t.Fatalf("beta = %q, %v; want three, true", got, found)
	}

	closeDB(t, db)
	if err := db.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, _, err := db.Get([]byte("beta")); !errors.Is(err, storage.ErrClosed) {
		t.Fatalf("Get after Close error = %v, want ErrClosed", err)
	}

	db = openDB(t, dir, opts)
	defer closeDB(t, db)
	if _, found := getString(t, db, "alpha"); found {
		t.Fatal("deleted key returned after reopen")
	}
	got, found = getString(t, db, "beta")
	if !found || got != "three" {
		t.Fatalf("beta after reopen = %q, %v; want three, true", got, found)
	}
}

func TestWriteBatchIsAtomicAndCopiesInput(t *testing.T) {
	dir := t.TempDir()
	opts := storage.DefaultOptions()
	db := openDB(t, dir, opts)

	put(t, db, "old", "remove-me")

	invalid := storage.NewWriteBatch()
	if err := invalid.Put([]byte("must-not-appear"), []byte("x")); err != nil {
		t.Fatalf("building invalid batch: %v", err)
	}
	if err := invalid.Put(nil, []byte("bad")); !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("empty key in batch error = %v, want ErrInvalidKey", err)
	}
	if err := db.Apply(invalid); !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("Apply invalid batch error = %v, want ErrInvalidKey", err)
	}
	if _, found := getString(t, db, "must-not-appear"); found {
		t.Fatal("part of an invalid batch became visible")
	}

	batch := storage.NewWriteBatch()
	key := []byte("stable")
	value := []byte("v1")
	if err := batch.Put(key, value); err != nil {
		t.Fatalf("batch Put stable: %v", err)
	}
	if err := batch.Put([]byte("new"), []byte("v2")); err != nil {
		t.Fatalf("batch Put new: %v", err)
	}
	if err := batch.Delete([]byte("old")); err != nil {
		t.Fatalf("batch Delete old: %v", err)
	}
	key[0] = 'X'
	value[0] = 'Y'

	if err := db.Apply(batch); err != nil {
		t.Fatalf("Apply valid batch: %v", err)
	}
	if got, found := getString(t, db, "stable"); !found || got != "v1" {
		t.Fatalf("stable = %q, %v; batch did not copy inputs", got, found)
	}
	if _, found := getString(t, db, "old"); found {
		t.Fatal("old key still visible after batch Delete")
	}

	closeDB(t, db)
	db = openDB(t, dir, opts)
	defer closeDB(t, db)
	for key, want := range map[string]string{"stable": "v1", "new": "v2"} {
		if got, found := getString(t, db, key); !found || got != want {
			t.Fatalf("%s after reopen = %q, %v; want %q", key, got, found, want)
		}
	}
	if _, found := getString(t, db, "old"); found {
		t.Fatal("batch delete lost after reopen")
	}
}

func TestSnapshotIsolationAndOrderedIteration(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, storage.DefaultOptions())
	defer closeDB(t, db)

	put(t, db, "a", "old-a")
	put(t, db, "a\x00", "nul-suffix")
	put(t, db, "b", "old-b")

	snap, err := db.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Errorf("snapshot Close: %v", err)
		}
	}()

	put(t, db, "a", "new-a")
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatalf("Delete b: %v", err)
	}
	put(t, db, "c", "new-c")

	got, found, err := snap.Get([]byte("a"))
	if err != nil || !found || string(got) != "old-a" {
		t.Fatalf("snapshot a = %q, %v, %v; want old-a, true, nil", got, found, err)
	}
	got, found, err = snap.Get([]byte("b"))
	if err != nil || !found || string(got) != "old-b" {
		t.Fatalf("snapshot b = %q, %v, %v; want old-b, true, nil", got, found, err)
	}
	got, found, err = db.Get([]byte("a"))
	if err != nil || !found || string(got) != "new-a" {
		t.Fatalf("current a = %q, %v, %v; want new-a, true, nil", got, found, err)
	}
	got, found, err = db.Get([]byte("c"))
	if err != nil || !found || string(got) != "new-c" {
		t.Fatalf("current c = %q, %v, %v; want new-c, true, nil", got, found, err)
	}

	it, err := snap.NewIterator()
	if err != nil {
		t.Fatalf("snapshot NewIterator: %v", err)
	}
	keys, _ := collect(t, it)
	want := []string{"a", "a\x00", "b"}
	if fmt.Sprint(keys) != fmt.Sprint(want) {
		t.Fatalf("snapshot keys = %q; want %q", keys, want)
	}

	it, err = db.NewIterator(nil)
	if err != nil {
		t.Fatalf("current NewIterator: %v", err)
	}
	it.SeekGE([]byte("a\x00"))
	var visited []string
	for ; it.Valid(); it.Next() {
		visited = append(visited, string(append([]byte(nil), it.Key()...)))
	}
	if err := it.Err(); err != nil {
		t.Fatalf("SeekGE iterator: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("SeekGE Close: %v", err)
	}
	if got, want := fmt.Sprint(visited), fmt.Sprint([]string{"a\x00", "c"}); got != want {
		t.Fatalf("SeekGE keys = %s; want %s", got, want)
	}

	if err := snap.Close(); err != nil {
		t.Fatalf("snapshot Close: %v", err)
	}
	if _, _, err := snap.Get([]byte("a")); !errors.Is(err, storage.ErrClosed) {
		t.Fatalf("closed snapshot Get error = %v, want ErrClosed", err)
	}
}

func TestAutomaticFlushCompactionAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := storage.DefaultOptions()
	opts.MemTableBytes = 512
	db := openDB(t, dir, opts)

	const count = 2000
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key-%05d", i)
		put(t, db, key, fmt.Sprintf("value-%05d", i))
		if i%9 == 0 {
			if err := db.Delete([]byte(key)); err != nil {
				t.Fatalf("Delete(%q): %v", key, err)
			}
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	stats := db.Stats()
	if stats.FlushCount == 0 || stats.SSTableCount == 0 {
		t.Fatalf("unexpected stats after flush/compact: %+v", stats)
	}

	closeDB(t, db)
	db = openDB(t, dir, opts)
	defer closeDB(t, db)
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("key-%05d", i)
		got, found := getString(t, db, key)
		if i%9 == 0 {
			if found {
				t.Fatalf("%s reappeared with %q", key, got)
			}
			continue
		}
		want := fmt.Sprintf("value-%05d", i)
		if !found || got != want {
			t.Fatalf("%s = %q, %v; want %q, true", key, got, found, want)
		}
	}
}

func TestActiveSnapshotSurvivesCompaction(t *testing.T) {
	dir := t.TempDir()
	opts := storage.DefaultOptions()
	db := openDB(t, dir, opts)

	put(t, db, "a", "old-a")
	put(t, db, "b", "old-b")
	snap, err := db.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	put(t, db, "a", "new-a")
	if err := db.Delete([]byte("b")); err != nil {
		t.Fatalf("Delete b: %v", err)
	}
	put(t, db, "c", "new-c")
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact with active snapshot: %v", err)
	}

	got, found, err := snap.Get([]byte("a"))
	if err != nil || !found || string(got) != "old-a" {
		t.Fatalf("snapshot a after compaction = %q, %v, %v; want old-a", got, found, err)
	}
	got, found, err = snap.Get([]byte("b"))
	if err != nil || !found || string(got) != "old-b" {
		t.Fatalf("snapshot b after compaction = %q, %v, %v; want old-b", got, found, err)
	}
	it, err := snap.NewIterator()
	if err != nil {
		t.Fatalf("snapshot NewIterator after compaction: %v", err)
	}
	keys, _ := collect(t, it)
	if got, want := fmt.Sprint(keys), fmt.Sprint([]string{"a", "b"}); got != want {
		t.Fatalf("snapshot keys after compaction = %s; want %s", got, want)
	}

	if err := snap.Close(); err != nil {
		t.Fatalf("snapshot Close: %v", err)
	}
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact after snapshot close: %v", err)
	}
	closeDB(t, db)

	db = openDB(t, dir, opts)
	defer closeDB(t, db)
	if got, found := getString(t, db, "a"); !found || got != "new-a" {
		t.Fatalf("a after reopen = %q, %v; want new-a, true", got, found)
	}
	if _, found := getString(t, db, "b"); found {
		t.Fatal("deleted b returned after compaction and reopen")
	}
	if got, found := getString(t, db, "c"); !found || got != "new-c" {
		t.Fatalf("c after reopen = %q, %v; want new-c, true", got, found)
	}
}

func TestConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, storage.DefaultOptions())

	const (
		writers  = 8
		perWrite = 250
	)
	errs := make(chan error, writers)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(writer int) {
			defer wg.Done()
			for i := 0; i < perWrite; i++ {
				key := fmt.Sprintf("w%02d-%04d", writer, i)
				value := fmt.Sprintf("v-%02d-%04d", writer, i)
				if err := db.Put([]byte(key), []byte(value)); err != nil {
					errs <- fmt.Errorf("Put(%q): %w", key, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	closeDB(t, db)
	db = openDB(t, dir, storage.DefaultOptions())
	defer closeDB(t, db)
	for w := 0; w < writers; w++ {
		for i := 0; i < perWrite; i++ {
			key := fmt.Sprintf("w%02d-%04d", w, i)
			want := fmt.Sprintf("v-%02d-%04d", w, i)
			if got, found := getString(t, db, key); !found || got != want {
				t.Fatalf("%s = %q, %v; want %q, true", key, got, found, want)
			}
		}
	}
}

const (
	crashWriterCount = 64
)

func TestCrashWriterHelper(t *testing.T) {
	dir := os.Getenv(crashHelperEnv)
	if dir == "" {
		return
	}
	opts := storage.DefaultOptions()
	opts.SyncWrites = true
	db, err := storage.Open(dir, opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper Open:", err)
		os.Exit(2)
	}
	for i := 0; i < crashWriterCount; i++ {
		key := []byte(fmt.Sprintf("crash-%02d", i))
		value := []byte(fmt.Sprintf("durable-%02d", i))
		if err := db.Put(key, value); err != nil {
			fmt.Fprintln(os.Stderr, "helper Put:", err)
			os.Exit(2)
		}
	}
	// Deliberately do not call Close: recovery must replay synced WAL records.
	os.Exit(0)
}

func TestRecoveryWithoutCleanClose(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashWriterHelper$")
	cmd.Env = append(os.Environ(), crashHelperEnv+"="+dir)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash writer failed: %v\n%s", err, output)
	}

	db := openDB(t, dir, storage.DefaultOptions())
	defer closeDB(t, db)
	for i := 0; i < crashWriterCount; i++ {
		key := fmt.Sprintf("crash-%02d", i)
		want := fmt.Sprintf("durable-%02d", i)
		if got, found := getString(t, db, key); !found || got != want {
			t.Fatalf("%s after abrupt exit = %q, %v; want %q, true", key, got, found, want)
		}
	}
}
