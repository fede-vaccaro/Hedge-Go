package memtable

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"unsafe"

	"hedgedb/go/internal/db/block"
	"hedgedb/go/internal/db/record"
)

type OwnerConfig struct {
	// Block controls inline record limits for writes and replay. Zero fields
	// use the block defaults. Supply the same settings when reopening the WAL.
	Block        block.BlockCfg
	Table        Config
	Writers      int
	QueueSize    int
	BatchSize    int
	Budget       int64
	WALDir       string
	FileSizeHint int64
	SyncInterval uint64
	MaxSeqNr     uint64
}

var (
	ErrNoWAL     = errors.New("wal is disabled")
	ErrNotSealed = errors.New("generation is not the oldest sealed table")
)

type writerStripe struct {
	sync.Mutex
	_ [cacheLineSize - unsafe.Sizeof(sync.Mutex{})]byte
}

type Owner struct {
	cfg       OwnerConfig
	writers   *writers
	seq       sequence
	stripes   []writerStripe
	tablesMu  sync.RWMutex
	active    *generation
	sealed    []*generation
	ready     chan replacement
	closeOnce sync.Once
	closeErr  error
}

func Open(cfg OwnerConfig) (*Owner, error) {
	cfg.Block = cfg.Block.WithDefaults()
	if err := cfg.Block.Validate(); err != nil {
		return nil, err
	}
	if cfg.Writers < 0 || cfg.BatchSize < 0 || cfg.QueueSize < 0 || cfg.Budget < 0 || cfg.FileSizeHint < 0 {
		return nil, errors.New("negative writer configuration")
	}
	if cfg.Writers == 0 {
		cfg.Writers = runtime.GOMAXPROCS(0)
	}
	if cfg.FileSizeHint == 0 {
		cfg.FileSizeHint = cfg.Budget / int64(cfg.Writers)
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 64
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 1
	}
	if cfg.Table.P == 0 {
		cfg.Table.P = defaultP
	}
	cfg.Table.ArenaShards = nextPow2(cfg.Writers)
	o := &Owner{
		cfg:     cfg,
		stripes: make([]writerStripe, cfg.Writers),
		ready:   make(chan replacement, 1),
	}
	if err := o.recover(); err != nil {
		o.releaseTables()
		return nil, err
	}
	if o.active == nil {
		g, err := o.newGeneration(o.nextSlot(), false)
		if err != nil {
			o.releaseTables()
			return nil, err
		}
		o.active = g
	}
	if len(o.ready) == 0 {
		o.prepare(o.nextSlot())
	}
	o.writers = newWriters(cfg.Writers, cfg.QueueSize, cfg.BatchSize, o.write)
	return o, nil
}

func (o *Owner) Put(ctx context.Context, key, value []byte, kind Kind, syncWrite bool) error {
	e := record.Entry{Key: key, Value: value, Kind: kind}
	if err := e.ValidateForBlock(o.cfg.Block); err != nil {
		return err
	}
	if syncWrite && o.cfg.WALDir == "" {
		return ErrNoWAL
	}
	return o.writers.submit(ctx, e, syncWrite)
}

func (o *Owner) full(g *generation) bool {
	return o.cfg.Budget > 0 && g.table.Size() >= o.cfg.Budget && g.table.Len() > 0
}

func (o *Owner) write(writer int, entries []record.Entry, syncWrite bool) error {
	stripe := &o.stripes[writer]
	for {
		stripe.Lock()
		g := o.active
		if o.full(g) {
			stripe.Unlock()
			if err := o.rotate(g); err != nil {
				return err
			}
			continue
		}
		err := o.apply(g, writer, entries, syncWrite)
		full := o.full(g)
		stripe.Unlock()
		if full {
			o.rotate(g)
		}
		return err
	}
}

func (o *Owner) apply(g *generation, writer int, entries []record.Entry, syncWrite bool) error {
	first, err := o.seq.reserve(uint64(len(entries)))
	if err != nil {
		return err
	}
	if g.log != nil {
		if err := g.log.AppendBatch(writer, first, entries, syncWrite); err != nil {
			return err
		}
	}
	shard := g.table.arena.shards[writer]
	for i, e := range entries {
		if err := g.table.insert(shard, e.Key, e.Value, first+uint64(i), e.Kind); err != nil {
			return err
		}
	}
	return nil
}

func (o *Owner) Rotate() error { return o.rotate(nil) }

func (o *Owner) rotate(expected *generation) error {
	for i := range o.stripes {
		o.stripes[i].Lock()
	}
	defer func() {
		for i := len(o.stripes) - 1; i >= 0; i-- {
			o.stripes[i].Unlock()
		}
	}()
	o.tablesMu.Lock()
	defer o.tablesMu.Unlock()
	if o.active == nil {
		return ErrClosed
	}
	if expected != nil && expected != o.active || o.active.table.Len() == 0 {
		return nil
	}
	next := <-o.ready
	if next.err != nil {
		o.prepare(next.slot)
		return next.err
	}
	o.sealed = append(o.sealed, o.active)
	o.active = next.g
	o.prepare(o.nextSlot())
	return nil
}

func (o *Owner) Sync() error {
	o.tablesMu.RLock()
	defer o.tablesMu.RUnlock()
	if o.active == nil {
		return ErrClosed
	}
	if o.active.log == nil {
		return ErrNoWAL
	}
	var errs []error
	for _, g := range o.sealed {
		errs = append(errs, g.log.Sync())
	}
	return errors.Join(append(errs, o.active.log.Sync())...)
}

func (o *Owner) releaseTables() error {
	var errs []error
	for _, g := range o.sealed {
		errs = append(errs, g.close())
	}
	o.sealed = nil
	if o.active != nil {
		errs = append(errs, o.active.close())
		o.active = nil
	}
	return errors.Join(errs...)
}

func (o *Owner) Close() error {
	o.closeOnce.Do(func() {
		o.writers.close()
		o.tablesMu.Lock()
		defer o.tablesMu.Unlock()
		next := <-o.ready
		if next.g != nil {
			o.closeErr = next.g.close()
		}
		o.closeErr = errors.Join(o.closeErr, o.releaseTables())
	})
	return o.closeErr
}
