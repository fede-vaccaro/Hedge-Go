package memtable

import (
	"errors"
	"os"
	"sync/atomic"

	"hedgedb/go/internal/db/record"
	"hedgedb/go/internal/db/wal"
)

type batchLog interface {
	AppendBatch(int, uint64, []record.Entry, bool) error
	Sync() error
	Close() error
}

type generation struct {
	table *Memtable
	slot  wal.Config
	log   batchLog
	refs  atomic.Int64
}

func (g *generation) release() {
	if g.refs.Add(-1) == 0 {
		g.table.Close()
	}
}

func (g *generation) close() error {
	g.release()
	if g.log != nil {
		return g.log.Close()
	}
	return nil
}

func (o *Owner) newGeneration(slot wal.Config, recoverLog bool) (*generation, error) {
	slot.Block = o.cfg.Block
	if slot.Generation == 0 {
		return nil, errors.New("wal generation overflow")
	}
	m, err := New(o.cfg.Table)
	if err != nil {
		return nil, err
	}
	g := &generation{table: m, slot: slot}
	g.refs.Store(1)
	if slot.BasePath == "" {
		return g, nil
	}
	if recoverLog {
		if err := wal.Replay(slot.Paths(), func(raw wal.Entry) error {
			e, err := record.DecodeForBlock(raw.Key, raw.Payload, slot.Block)
			if err != nil {
				return err
			}
			o.seq.last.Store(max(o.seq.last.Load(), raw.SeqNr))
			return m.Put(e.Key, e.Value, raw.SeqNr, e.Kind)
		}); err != nil {
			m.Close()
			return nil, err
		}
		if m.Len() == 0 {
			slot.NThreads = max(slot.NThreads, o.cfg.Writers)
			g.slot = slot
		}
	}
	log, err := wal.New(slot)
	if err != nil {
		m.Close()
		return nil, err
	}
	g.log = log
	if recoverLog && m.Len() == 0 {
		if err := log.Reset(); err != nil {
			g.close()
			return nil, err
		}
	}
	return g, nil
}

func (o *Owner) nextSlot() wal.Config {
	var id uint64
	used := make(map[int]bool, len(o.sealed)+1)
	for _, g := range o.sealed {
		used[g.slot.SlotIdx] = true
		id = g.slot.Generation
	}
	if o.active != nil {
		used[o.active.slot.SlotIdx] = true
		id = o.active.slot.Generation
	}
	i := 0
	for used[i] {
		i++
	}
	return wal.Config{
		BasePath:     o.cfg.WALDir,
		Generation:   id + 1,
		SlotIdx:      i,
		NThreads:     o.cfg.Writers,
		FileSizeHint: o.cfg.FileSizeHint,
		SyncInterval: o.cfg.SyncInterval,
	}
}

func (o *Owner) recover() error {
	o.seq.last.Store(o.cfg.MaxSeqNr)
	if o.cfg.WALDir == "" {
		return nil
	}
	slots, err := wal.Slots(o.cfg.WALDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for i, slot := range slots {
		slot.SyncInterval = o.cfg.SyncInterval
		slot.FileSizeHint = o.cfg.FileSizeHint
		g, err := o.newGeneration(slot, true)
		if err != nil {
			return err
		}
		switch {
		case o.active != nil:
			if g.table.Len() > 0 || i != len(slots)-1 {
				g.close()
				return wal.ErrCorrupt
			}
			o.ready <- replacement{g: g}
		case g.table.Len() == 0:
			o.active = g
		default:
			o.sealed = append(o.sealed, g)
		}
	}
	return nil
}

type replacement struct {
	g    *generation
	slot wal.Config
	err  error
}

func (o *Owner) prepare(slot wal.Config) {
	go func() {
		g, err := o.newGeneration(slot, false)
		o.ready <- replacement{g, slot, err}
	}()
}
