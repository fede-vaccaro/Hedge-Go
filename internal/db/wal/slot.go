package wal

import (
	"cmp"
	"fmt"
	"os"
	"slices"
)

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func Slots(dir string) ([]Config, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	byID := make(map[uint64]Config)
	for _, file := range files {
		var writer, slot int
		var id uint64
		if file.IsDir() {
			continue
		}
		if _, err := fmt.Sscanf(file.Name(), "log.%d.%d.%d", &writer, &slot, &id); err != nil {
			continue
		}
		cfg := Config{BasePath: dir, SlotIdx: slot, Generation: id}
		if writer < 0 || slot < 0 || id == 0 || file.Name() != fmt.Sprintf("log.%d.%d.%d", writer, slot, id) {
			continue
		}
		if writer >= len(files) {
			return nil, ErrCorrupt
		}
		old, ok := byID[id]
		if ok && old.SlotIdx != slot {
			return nil, ErrCorrupt
		}
		cfg.NThreads = max(old.NThreads, writer+1)
		byID[id] = cfg
	}
	var slots []Config
	for _, cfg := range byID {
		slots = append(slots, cfg)
	}
	slices.SortFunc(slots, func(a, b Config) int { return cmp.Compare(a.Generation, b.Generation) })
	return slots, nil
}

func (cfg Config) Paths() []string {
	paths := make([]string, cfg.NThreads)
	for i := range paths {
		paths[i] = cfg.path(i)
	}
	return paths
}

func (cfg Config) Retire() error {
	for _, path := range cfg.Paths() {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return syncDir(cfg.BasePath)
}
