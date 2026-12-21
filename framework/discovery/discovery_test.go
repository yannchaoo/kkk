package discovery

import (
	"context"
	"testing"
	"time"
)

func TestListWorld(t *testing.T) {
	d := NewMemory()
	_ = d.Register(Info{ID: 1, Name: "game", Addr: "a", World: 1})
	_ = d.Register(Info{ID: 2, Name: "room", Addr: "b", World: 9001})
	_ = d.Register(Info{ID: 3, Name: "room", Addr: "b", World: 9001})

	if got := d.ListWorld(1); len(got) != 1 {
		t.Fatalf("world 1 want 1, got %d", len(got))
	}
	if got := d.ListWorld(9001); len(got) != 2 {
		t.Fatalf("world 9001 want 2, got %d", len(got))
	}
	if got := d.ListWorld(9999); len(got) != 0 {
		t.Fatalf("world 9999 want 0, got %d", len(got))
	}
}

func TestInstances(t *testing.T) {
	d := NewMemory()
	_ = d.Register(Info{ID: 1, Name: "game", Addr: "a", World: 1})
	_ = d.Register(Info{ID: 2, Name: "game", Addr: "b", World: 2})
	_ = d.Register(Info{ID: 3, Name: "room", Addr: "c", World: 1})

	if got := d.Instances("game", 0); len(got) != 2 {
		t.Fatalf("game all worlds want 2, got %d", len(got))
	}
	if got := d.Instances("game", 1); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("game world 1 want id 1, got %+v", got)
	}
	if got := d.Instances("game", 2); len(got) != 1 || got[0].ID != 2 {
		t.Fatalf("game world 2 want id 2, got %+v", got)
	}
	if got := d.Instances("room", 0); len(got) != 1 {
		t.Fatalf("room want 1, got %d", len(got))
	}
	if got := d.Instances("game", 9); len(got) != 0 {
		t.Fatalf("game world 9 want 0, got %d", len(got))
	}
	if got := d.Instances("none", 0); len(got) != 0 {
		t.Fatalf("none want 0, got %d", len(got))
	}
}

func TestWatchWorlds(t *testing.T) {
	d := NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	events := make(chan WorldEvent, 10)
	if err := d.WatchWorlds(ctx, []int64{2}, func(ev WorldEvent) { events <- ev }); err != nil {
		t.Fatal(err)
	}

	// world 1 不在监听范围（被过滤）。
	_ = d.Register(Info{ID: 1, Name: "game", Addr: "a", World: 1})
	// world 2 匹配。
	_ = d.Register(Info{ID: 2, Name: "room", Addr: "b", World: 2})
	// world 2 注销。
	_ = d.Deregister(2)

	var got []WorldEvent
	timeout := time.After(2 * time.Second)
	for len(got) < 2 {
		select {
		case ev := <-events:
			got = append(got, ev)
		case <-timeout:
			t.Fatalf("timeout, got %d events", len(got))
		}
	}
	if got[0].World != 2 || !got[0].Added || got[0].Info.ID != 2 {
		t.Fatalf("unexpected add event: %+v", got[0])
	}
	if got[1].World != 2 || got[1].Added || got[1].Info.ID != 2 {
		t.Fatalf("unexpected delete event: %+v", got[1])
	}
}
