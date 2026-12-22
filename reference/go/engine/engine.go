// Storage Lab / REFERENCE
// Stage: 02-memtable | 05-iterator | 06-engine | 07-hardening
// Role: 参考实现恢复、写入、快照、迭代、Flush、Compaction 与 Close。
// Spec: docs/ROADMAP.md
// Check: go test -race ./...
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

func Open(dir string, opts Options) (*DB, error) {
	if opts.MemTableBytes <= 0 {
		opts.MemTableBytes = DefaultOptions().MemTableBytes
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	db := &DB{
		dir:       dir,
		opts:      opts,
		mem:       make(map[string][]versionedRecord),
		snapshots: make(map[*Snapshot]struct{}),
	}

	mf, err := readManifest(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read manifest: %w", err)
		}
		mf = &manifest{gen: 1}
		if err := writeManifest(dir, *mf); err != nil {
			return nil, fmt.Errorf("initialize manifest: %w", err)
		}
	}
	db.manifestGen = mf.gen
	db.persistedSeq = mf.lastSeq
	db.lastSeq = mf.lastSeq

	for _, meta := range mf.tables {
		table, err := openSSTable(dir, meta)
		if err != nil {
			db.closeTablesLocked()
			return nil, err
		}
		db.tables = append(db.tables, table)
	}

	maxTableID, maxManifestID, maxWALID, err := scanFileIDs(dir)
	if err != nil {
		db.closeTablesLocked()
		return nil, err
	}
	db.nextTableID = maxTableID + 1
	db.nextManifestID = maxManifestID + 1
	db.nextWALID = maxWALID + 1

	wals, err := listWALFiles(dir)
	if err != nil {
		db.closeTablesLocked()
		return nil, err
	}
	for _, entry := range wals {
		scanned, err := scanWAL(entry.path, entry.id)
		if err != nil {
			db.closeTablesLocked()
			return nil, fmt.Errorf("scan WAL %s: %w", entry.path, err)
		}
		for _, batch := range scanned.batches {
			for _, record := range batch {
				if record.seq <= db.persistedSeq {
					continue
				}
				db.insertMemLocked(record)
				if record.seq > db.lastSeq {
					db.lastSeq = record.seq
				}
			}
		}
		if scanned.maxSeq <= db.persistedSeq {
			_ = os.Remove(entry.path)
		}
	}

	if err := db.cleanupOrphansLocked(); err != nil {
		db.closeTablesLocked()
		return nil, err
	}

	wal, path, err := openNewWAL(dir, db.nextWALID)
	if err != nil {
		db.closeTablesLocked()
		return nil, err
	}
	db.nextWALID++
	db.wal = wal
	db.walPath = path
	return db, nil
}

func scanFileIDs(dir string) (maxTable, maxManifest, maxWAL uint64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if id, ok := parseFileID(entry.Name(), "sst-", ".sst"); ok && id > maxTable {
			maxTable = id
		}
		if id, ok := parseFileID(entry.Name(), "manifest-", ".bin"); ok && id > maxManifest {
			maxManifest = id
		}
		if id, ok := parseFileID(entry.Name(), "wal-", ".wal"); ok && id > maxWAL {
			maxWAL = id
		}
	}
	return maxTable, maxManifest, maxWAL, nil
}

func (db *DB) cleanupOrphansLocked() error {
	referenced := make(map[string]struct{}, len(db.tables))
	for _, table := range db.tables {
		referenced[filepath.Base(table.path)] = struct{}{}
	}
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if id, ok := parseFileID(name, "sst-", ".sst"); ok {
			_ = id
			if _, keep := referenced[name]; !keep {
				if err := os.Remove(filepath.Join(db.dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
				removed = true
			}
		}
	}
	if err := cleanupOldManifests(db.dir, db.manifestGen); err != nil {
		return err
	}
	if removed {
		return syncDir(db.dir)
	}
	return nil
}

func (db *DB) closeTablesLocked() {
	for _, table := range db.tables {
		_ = table.close()
	}
	db.tables = nil
}

func (db *DB) insertMemLocked(record versionedRecord) {
	versions := db.mem[record.key]
	for i := range versions {
		if versions[i].seq == record.seq {
			return
		}
	}
	copied := record
	copied.value = append([]byte(nil), record.value...)
	db.mem[record.key] = append(versions, copied)
	db.memBytes += int64(17 + len(record.key) + len(record.value))
}

func (db *DB) checkOpenLocked() error {
	if db.closed {
		return ErrClosed
	}
	return nil
}

func (db *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	batch := NewWriteBatch()
	if err := batch.Put(key, value); err != nil {
		return err
	}
	return db.Apply(batch)
}

func (db *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrInvalidKey
	}
	batch := NewWriteBatch()
	if err := batch.Delete(key); err != nil {
		return err
	}
	return db.Apply(batch)
}

func (db *DB) Apply(batch *WriteBatch) error {
	if batch == nil {
		return errors.New("storage: nil write batch")
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return err
	}
	operations := batch.ordered()
	if len(operations) == 0 {
		return nil
	}
	for _, operation := range operations {
		if len(operation.Key) == 0 {
			return ErrInvalidKey
		}
	}
	if uint64(len(operations)) > ^uint64(0)-db.lastSeq {
		return errors.New("storage: sequence number overflow")
	}

	records := make([]versionedRecord, 0, len(operations))
	for i, operation := range operations {
		records = append(records, versionedRecord{
			key:     string(operation.Key),
			seq:     db.lastSeq + uint64(i) + 1,
			deleted: operation.Delete,
			value:   append([]byte(nil), operation.Value...),
		})
	}
	frame, err := encodeWALBatch(records)
	if err != nil {
		return err
	}
	if err := appendWAL(db.wal, frame, db.opts.SyncWrites); err != nil {
		return err
	}

	for _, record := range records {
		db.insertMemLocked(record)
		if record.seq > db.lastSeq {
			db.lastSeq = record.seq
		}
	}
	if db.memBytes >= db.opts.MemTableBytes {
		if err := db.flushLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, ErrInvalidKey
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return nil, false, err
	}
	record, found, err := db.getAtLocked(string(key), db.lastSeq)
	if err != nil {
		return nil, false, err
	}
	if !found || record.deleted {
		return nil, false, nil
	}
	return append([]byte(nil), record.value...), true, nil
}

func (db *DB) getAtLocked(key string, readSeq uint64) (versionedRecord, bool, error) {
	var best versionedRecord
	found := false
	for _, record := range db.mem[key] {
		if record.seq <= readSeq && (!found || record.seq > best.seq) {
			best = record
			found = true
		}
	}
	for _, table := range db.tables {
		record, tableFound, err := table.get(key, readSeq)
		if err != nil {
			return versionedRecord{}, false, err
		}
		if tableFound && (!found || record.seq > best.seq) {
			best = record
			found = true
		}
	}
	return best, found, nil
}

func (db *DB) Snapshot() (*Snapshot, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return nil, err
	}
	snapshot := &Snapshot{db: db, seq: db.lastSeq}
	db.snapshots[snapshot] = struct{}{}
	return snapshot, nil
}

func (s *Snapshot) Get(key []byte) ([]byte, bool, error) {
	if len(key) == 0 {
		return nil, false, ErrInvalidKey
	}
	db := s.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if s.closed || db.closed {
		return nil, false, ErrClosed
	}
	record, found, err := db.getAtLocked(string(key), s.seq)
	if err != nil {
		return nil, false, err
	}
	if !found || record.deleted {
		return nil, false, nil
	}
	return append([]byte(nil), record.value...), true, nil
}

func (s *Snapshot) NewIterator() (Iterator, error) {
	db := s.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if s.closed || db.closed {
		return nil, ErrClosed
	}
	records, err := db.collectVisibleLocked(s.seq)
	if err != nil {
		return nil, err
	}
	return &materializedIterator{records: records, pos: -1}, nil
}

func (s *Snapshot) Close() error {
	db := s.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	delete(db.snapshots, s)
	return nil
}

func (db *DB) NewIterator(snapshot *Snapshot) (Iterator, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return nil, err
	}
	readSeq := db.lastSeq
	if snapshot != nil {
		if snapshot.db != db || snapshot.closed {
			return nil, ErrClosed
		}
		readSeq = snapshot.seq
	}
	records, err := db.collectVisibleLocked(readSeq)
	if err != nil {
		return nil, err
	}
	return &materializedIterator{records: records, pos: -1}, nil
}

func (db *DB) collectVisibleLocked(readSeq uint64) ([]versionedRecord, error) {
	latest := make(map[string]versionedRecord)
	consider := func(record versionedRecord) {
		if record.seq > readSeq {
			return
		}
		current, ok := latest[record.key]
		if !ok || record.seq > current.seq {
			latest[record.key] = record
		}
	}
	for _, versions := range db.mem {
		for _, record := range versions {
			consider(record)
		}
	}
	for _, table := range db.tables {
		records, err := table.allEntries()
		if err != nil {
			return nil, err
		}
		for _, record := range records {
			consider(record)
		}
	}
	result := make([]versionedRecord, 0, len(latest))
	for _, record := range latest {
		if record.deleted {
			continue
		}
		result = append(result, record)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].key < result[j].key })
	return result, nil
}

func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return err
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if len(db.mem) == 0 {
		return nil
	}
	records := make([]versionedRecord, 0)
	for _, versions := range db.mem {
		records = append(records, versions...)
	}
	tableID := db.nextTableID
	table, err := writeSSTable(db.dir, tableID, 0, records)
	if err != nil {
		return err
	}
	db.nextTableID++

	newWALID := db.nextWALID
	newWAL, newWALPath, err := openNewWAL(db.dir, newWALID)
	if err != nil {
		_ = table.close()
		_ = os.Remove(table.path)
		return err
	}
	db.nextWALID++

	tablesForManifest := make([]tableMeta, 0, len(db.tables)+1)
	for _, existing := range db.tables {
		tablesForManifest = append(tablesForManifest, existing.meta)
	}
	tablesForManifest = append(tablesForManifest, table.meta)
	newManifest := manifest{
		gen:     db.nextManifestID,
		lastSeq: db.lastSeq,
		tables:  tablesForManifest,
	}
	if err := writeManifest(db.dir, newManifest); err != nil {
		_ = newWAL.Close()
		_ = os.Remove(newWALPath)
		_ = table.close()
		_ = os.Remove(table.path)
		return err
	}
	db.nextManifestID++
	db.manifestGen = newManifest.gen

	oldWAL := db.wal
	db.wal = newWAL
	db.walPath = newWALPath
	db.tables = append(db.tables, table)
	db.mem = make(map[string][]versionedRecord)
	db.memBytes = 0
	db.persistedSeq = db.lastSeq
	db.flushCount++

	if oldWAL != nil {
		_ = oldWAL.Close()
	}
	cleanupErr := removeWALsExcept(db.dir, db.walPath)
	if err := cleanupOldManifests(db.dir, db.manifestGen); cleanupErr == nil {
		cleanupErr = err
	}
	return cleanupErr
}

func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.checkOpenLocked(); err != nil {
		return err
	}
	if err := db.flushLocked(); err != nil {
		return err
	}
	if len(db.tables) == 0 {
		return nil
	}

	var records []versionedRecord
	for _, table := range db.tables {
		entries, err := table.allEntries()
		if err != nil {
			return err
		}
		records = append(records, entries...)
	}
	sortRecords(records)

	preserveAllVersions := len(db.snapshots) != 0
	if !preserveAllVersions {
		collapsed := make([]versionedRecord, 0, len(records))
		lastKey := ""
		first := true
		for _, record := range records {
			if !first && record.key == lastKey {
				continue
			}
			first = false
			lastKey = record.key
			if !record.deleted {
				collapsed = append(collapsed, record)
			}
		}
		records = collapsed
	}

	var newTable *sstable
	var err error
	if len(records) != 0 {
		newTable, err = writeSSTable(db.dir, db.nextTableID, 1, records)
		if err != nil {
			return err
		}
		db.nextTableID++
	}

	oldTables := db.tables
	newTables := []tableMeta(nil)
	if newTable != nil {
		newTables = []tableMeta{newTable.meta}
	}
	newManifest := manifest{
		gen:     db.nextManifestID,
		lastSeq: db.lastSeq,
		tables:  newTables,
	}
	if err := writeManifest(db.dir, newManifest); err != nil {
		if newTable != nil {
			_ = newTable.close()
			_ = os.Remove(newTable.path)
		}
		return err
	}
	db.nextManifestID++
	db.manifestGen = newManifest.gen

	if newTable == nil {
		db.tables = nil
	} else {
		db.tables = []*sstable{newTable}
	}
	for _, old := range oldTables {
		_ = old.close()
		_ = os.Remove(old.path)
	}
	db.compactionCount++

	if err := syncDir(db.dir); err != nil {
		return err
	}
	return cleanupOldManifests(db.dir, db.manifestGen)
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	if len(db.mem) != 0 {
		if err := db.flushLocked(); err != nil {
			return err
		}
	}
	if db.wal != nil {
		if err := db.wal.Sync(); err != nil {
			return err
		}
		if err := db.wal.Close(); err != nil {
			return err
		}
		db.wal = nil
	}
	for _, table := range db.tables {
		if err := table.close(); err != nil {
			return err
		}
	}
	db.tables = nil
	db.closed = true
	return nil
}

func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	var diskBytes int64
	for _, table := range db.tables {
		diskBytes += table.size
	}
	return Stats{
		FlushCount:      db.flushCount,
		CompactionCount: db.compactionCount,
		SSTableCount:    uint64(len(db.tables)),
		DiskBytes:       diskBytes,
	}
}

type materializedIterator struct {
	records []versionedRecord
	pos     int
	closed  bool
}

func (it *materializedIterator) Valid() bool {
	return !it.closed && it.pos >= 0 && it.pos < len(it.records)
}

func (it *materializedIterator) SeekToFirst() {
	if it.closed {
		return
	}
	if len(it.records) == 0 {
		it.pos = len(it.records)
	} else {
		it.pos = 0
	}
}

func (it *materializedIterator) SeekGE(key []byte) {
	if it.closed {
		return
	}
	target := string(key)
	it.pos = sort.Search(len(it.records), func(i int) bool {
		return it.records[i].key >= target
	})
}

func (it *materializedIterator) Next() {
	if it.closed || it.pos < 0 {
		return
	}
	if it.pos < len(it.records) {
		it.pos++
	}
}

func (it *materializedIterator) Key() []byte {
	if !it.Valid() {
		return nil
	}
	return []byte(it.records[it.pos].key)
}

func (it *materializedIterator) Value() []byte {
	if !it.Valid() {
		return nil
	}
	return append([]byte(nil), it.records[it.pos].value...)
}

func (it *materializedIterator) Err() error {
	return nil
}

func (it *materializedIterator) Close() error {
	it.closed = true
	it.pos = len(it.records)
	return nil
}
