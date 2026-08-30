package memtable

import "bytes"

type View struct {
	tables []*generation
}

func (o *Owner) Pin() (*View, error) {
	o.tablesMu.RLock()
	defer o.tablesMu.RUnlock()
	if o.active == nil {
		return nil, ErrClosed
	}
	v := &View{tables: make([]*generation, 0, len(o.sealed)+1)}
	v.tables = append(v.tables, o.active)
	for i := len(o.sealed) - 1; i >= 0; i-- {
		v.tables = append(v.tables, o.sealed[i])
	}
	for _, g := range v.tables {
		g.refs.Add(1)
	}
	return v, nil
}

func (v *View) Get(key []byte) ([]byte, Kind, bool) {
	for _, g := range v.tables {
		if value, kind, ok := g.table.Get(key); ok {
			return value, kind, true
		}
	}
	return nil, 0, false
}

func (v *View) Close() {
	for _, g := range v.tables {
		g.release()
	}
	v.tables = nil
}

type FlushCursor struct {
	g  *generation
	it Iterator
}

func (o *Owner) FlushCursor() (*FlushCursor, error) {
	o.tablesMu.RLock()
	defer o.tablesMu.RUnlock()
	if o.active == nil {
		return nil, ErrClosed
	}
	if len(o.sealed) == 0 {
		return nil, ErrNotSealed
	}
	g := o.sealed[0]
	g.refs.Add(1)
	return &FlushCursor{g, g.table.Iterator()}, nil
}

func (c *FlushCursor) Generation() uint64 { return c.g.slot.Generation }
func (c *FlushCursor) Valid() bool        { return c.it.Valid() }
func (c *FlushCursor) KeyRef() []byte     { return c.it.KeyRef() }
func (c *FlushCursor) ValueRef() []byte   { return c.it.ValueRef() }
func (c *FlushCursor) SeqNr() uint64      { return c.it.SeqNr() }
func (c *FlushCursor) Kind() Kind         { return c.it.Kind() }

func (c *FlushCursor) Next() bool {
	if !c.Valid() {
		return false
	}
	key := c.KeyRef()
	for c.it.Next() {
		if !bytes.Equal(key, c.KeyRef()) {
			return true
		}
	}
	return false
}

func (c *FlushCursor) Close() {
	if c.g != nil {
		c.g.release()
		*c = FlushCursor{}
	}
}

func (o *Owner) Acknowledge(id uint64) error {
	o.tablesMu.Lock()
	defer o.tablesMu.Unlock()
	if o.active == nil {
		return ErrClosed
	}
	if len(o.sealed) == 0 || o.sealed[0].slot.Generation != id {
		return ErrNotSealed
	}
	g := o.sealed[0]
	if g.log != nil {
		if err := g.slot.Retire(); err != nil {
			return err
		}
	}
	o.sealed[0] = nil
	o.sealed = o.sealed[1:]
	return g.close()
}
