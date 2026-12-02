package discovery

import "testing"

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

	if got := d.Instances("game"); len(got) != 2 {
		t.Fatalf("game want 2, got %d", len(got))
	}
	if got := d.Instances("room"); len(got) != 1 {
		t.Fatalf("room want 1, got %d", len(got))
	}
	if got := d.Instances("none"); len(got) != 0 {
		t.Fatalf("none want 0, got %d", len(got))
	}
}
