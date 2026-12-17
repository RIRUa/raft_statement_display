package wal

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
)

func entry(i, term int, data string) raft.Entry {
	return raft.Entry{Index: raft.Index(i), Term: raft.Term(term), Type: raft.EntryCommand, Data: []byte(data)}
}

// seed は 3 回の Save を行い、ファイルのパスと、最後の Save より前のサイズを返す。
func seed(t *testing.T, dir string) (path string, beforeLast int64) {
	t.Helper()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	path = filepath.Join(dir, fileName)
	for i, u := range []raft.Update{
		{HardState: &raft.HardState{Term: 1, VotedFor: "a"}, Entries: []raft.Entry{entry(1, 1, "x"), entry(2, 1, "y")}},
		{HardState: &raft.HardState{Term: 2}, TruncateFrom: 2, Entries: []raft.Entry{entry(2, 2, "z")}},
		{Entries: []raft.Entry{entry(3, 2, "last")}},
	} {
		if i == 2 {
			st, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			beforeLast = st.Size()
		}
		if err := w.Save(u); err != nil {
			t.Fatal(err)
		}
	}
	return path, beforeLast
}

func load(t *testing.T, dir string) (raft.HardState, []raft.Entry, error) {
	t.Helper()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	return w.Load()
}

func TestReplay(t *testing.T) {
	dir := t.TempDir()
	seed(t, dir)
	hard, got, err := load(t, dir)
	want := []raft.Entry{entry(1, 1, "x"), entry(2, 2, "z"), entry(3, 2, "last")}
	if err != nil || hard != (raft.HardState{Term: 2}) || !reflect.DeepEqual(got, want) {
		t.Fatalf("hard=%v entries=%v err=%v", hard, got, err)
	}
}

func TestTornTailIsDroppedAtEveryByte(t *testing.T) {
	src := t.TempDir()
	path, before := seed(t, src)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for size := int(before); size < len(full); size++ {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, fileName), full[:size], 0o600); err != nil {
			t.Fatal(err)
		}
		if _, got, err := load(t, dir); err != nil || len(got) != 2 {
			t.Fatalf("size=%d: entries=%v err=%v", size, got, err)
		}
		// 切り捨て後に追記しても読み直せること。
		w, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(w.Save(raft.Update{Entries: []raft.Entry{entry(3, 2, "again")}}), w.Close()); err != nil {
			t.Fatal(err)
		}
		if _, got, err := load(t, dir); err != nil || len(got) != 3 {
			t.Fatalf("size=%d: 追記後 entries=%v err=%v", size, got, err)
		}
	}
}

func TestCorruptionInTheMiddleIsAnError(t *testing.T) {
	dir := t.TempDir()
	path, _ := seed(t, dir)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[headerSize] ^= 0xff
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := load(t, dir); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("err = %v, want ErrCorrupted", err)
	}
}

func TestDirectoryIsLocked(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if _, err := Open(dir); err == nil {
		t.Fatal("二重に開けてしまった")
	}
}
