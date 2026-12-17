// Package wal は usecase.LogStorage のファイル実装（追記専用の Write-Ahead Log）。
//
// レコード形式: [長さ uint32 LE][CRC32C uint32 LE][raftv1.WalRecord]
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"syscall"

	"google.golang.org/protobuf/proto"

	"github.com/RIRUa/raft_statement_display/app/internal/adapter/protoconv"
	"github.com/RIRUa/raft_statement_display/app/internal/domain/raft"
	raftv1 "github.com/RIRUa/raft_statement_display/app/internal/gen/raft/v1"
)

const (
	fileName   = "raft.wal"
	headerSize = 8
)

var (
	ErrCorrupted = errors.New("wal: ファイルが破損している")
	castagnoli   = crc32.MakeTable(crc32.Castagnoli)
)

type WAL struct{ f *os.File }

// Open は dir の WAL を開く。同じ dir を別プロセスが使っていれば失敗する。
func Open(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, fileName), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("wal: 別プロセスが使用中: %w", err), f.Close())
	}
	// 作成したファイル名自体も永続化する。
	d, err := os.Open(dir)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if err := errors.Join(d.Sync(), d.Close()); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &WAL{f: f}, nil
}

func (w *WAL) Close() error { return w.f.Close() }

// Load は全レコードを再生する。書き込み中のクラッシュで欠けた末尾は切り捨てる
// （Save が成功を返していないので、捨てても約束は破らない）。
func (w *WAL) Load() (raft.HardState, []raft.Entry, error) {
	var hard raft.HardState
	var entries []raft.Entry
	buf, err := os.ReadFile(w.f.Name())
	if err != nil {
		return hard, nil, err
	}
	off := 0
	for off < len(buf) {
		payload, ok := next(buf[off:])
		if !ok {
			if !isTornTail(buf[off:]) {
				return hard, nil, fmt.Errorf("%w: offset %d", ErrCorrupted, off)
			}
			if err := errors.Join(w.f.Truncate(int64(off)), w.f.Sync()); err != nil {
				return hard, nil, err
			}
			break
		}
		rec := &raftv1.WalRecord{}
		if err := proto.Unmarshal(payload, rec); err != nil {
			return hard, nil, fmt.Errorf("%w: offset %d: %w", ErrCorrupted, off, err)
		}
		switch r := rec.GetRecord().(type) {
		case *raftv1.WalRecord_HardState:
			hard = raft.HardState{Term: raft.Term(r.HardState.GetTerm()), VotedFor: raft.NodeID(r.HardState.GetVotedFor())}
		case *raftv1.WalRecord_Append:
			e, err := protoconv.EntryFromProto(r.Append)
			if err != nil || e.Index != raft.Index(len(entries)+1) {
				return hard, nil, fmt.Errorf("%w: offset %d: 不正なエントリ index=%d: %v", ErrCorrupted, off, e.Index, err)
			}
			entries = append(entries, e)
		case *raftv1.WalRecord_TruncateFrom:
			if r.TruncateFrom == 0 || r.TruncateFrom > uint64(len(entries)) {
				return hard, nil, fmt.Errorf("%w: offset %d: 不正な切り詰め位置 %d", ErrCorrupted, off, r.TruncateFrom)
			}
			entries = entries[:r.TruncateFrom-1]
		default:
			return hard, nil, fmt.Errorf("%w: offset %d: 未知のレコード %T", ErrCorrupted, off, r)
		}
		off += headerSize + len(payload)
	}
	return hard, entries, nil
}

func (w *WAL) Save(u raft.Update) error {
	var recs []*raftv1.WalRecord
	if h := u.HardState; h != nil {
		recs = append(recs, &raftv1.WalRecord{Record: &raftv1.WalRecord_HardState{
			HardState: &raftv1.HardState{Term: uint64(h.Term), VotedFor: string(h.VotedFor)},
		}})
	}
	if u.TruncateFrom > 0 {
		recs = append(recs, &raftv1.WalRecord{Record: &raftv1.WalRecord_TruncateFrom{TruncateFrom: uint64(u.TruncateFrom)}})
	}
	for _, e := range u.Entries {
		recs = append(recs, &raftv1.WalRecord{Record: &raftv1.WalRecord_Append{Append: protoconv.EntryToProto(e)}})
	}
	var buf []byte
	for _, r := range recs {
		payload, err := proto.Marshal(r)
		if err != nil {
			return err
		}
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
		buf = binary.LittleEndian.AppendUint32(buf, crc32.Checksum(payload, castagnoli))
		buf = append(buf, payload...)
	}
	if _, err := w.f.Write(buf); err != nil {
		return err
	}
	return w.f.Sync()
}

func next(b []byte) (payload []byte, ok bool) {
	if len(b) < headerSize {
		return nil, false
	}
	size := int64(binary.LittleEndian.Uint32(b))
	if size == 0 || size > int64(len(b)-headerSize) {
		return nil, false
	}
	payload = b[headerSize : headerSize+size]
	return payload, crc32.Checksum(payload, castagnoli) == binary.LittleEndian.Uint32(b[4:])
}

// isTornTail は、読めないレコードが最後の書き込みの欠損かを判定する。
// 後ろに正常なレコードが続いていれば、確定済みデータの破損なので切り捨ててはならない。
func isTornTail(b []byte) bool {
	for i := 1; i < len(b); i++ {
		if _, ok := next(b[i:]); ok {
			return false
		}
	}
	return true
}
