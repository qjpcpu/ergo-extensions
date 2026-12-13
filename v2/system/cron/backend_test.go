package cron

import (
	"context"

	"ergo.services/ergo/gen"
	"github.com/qjpcpu/ergo-extensions/v2/system/internal/core"
)

func persistedSlot(s *MemoryStore, id uint32) int64 {
	marks, _ := s.LoadWatermarks(context.Background(), []uint32{id})
	if w, ok := marks[id]; ok {
		return w.slot()
	}
	return -1
}

func testBook(names ...gen.Atom) *core.AddressBook {
	b := core.NewAddressBook()
	_ = b.SetAvailableNodes(core.NewNodeList(names...))
	return b
}

type testTopology struct {
	*core.AddressBook
	locator RouteLocator
}

func (t testTopology) Locate(ctx context.Context, name gen.Atom) (gen.PID, bool, error) {
	return t.locator.Locate(ctx, name)
}
