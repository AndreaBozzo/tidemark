package tidemark

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/nats-io/nats.go/jetstream"
)

const positionKey = "tidemark.position"

type position struct {
	Version int       `json:"version"`
	Stream  string    `json:"stream"`
	Created time.Time `json:"created"`
	Filter  string    `json:"filter"`
	First   uint64    `json:"first_sequence"`
	Last    uint64    `json:"last_sequence"`
	// Rejected is the UUID of the table that holds refused rows. Without it, a
	// writer pointed at another one would lose sight of them. Version 2 only.
	Rejected string `json:"rejected_table,omitempty"`
}

// readPosition decodes the position on the destination table alone. Use
// tables.position when a table of rejected rows belongs to it.
func readPosition(tbl *table.Table) (*position, error) {
	raw, found := tbl.Properties()[positionKey]
	if !found {
		if tbl.CurrentSnapshot() != nil {
			return nil, errors.New("main has a snapshot but no tidemark.position")
		}
		return nil, nil
	}
	var p position
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil, fmt.Errorf("decode tidemark.position: %w", err)
	}
	if (p.Version != 1 || p.Rejected != "") && (p.Version != 2 || p.Rejected == "") || p.Stream == "" || p.Created.IsZero() || p.Filter == "" ||
		p.First == 0 || p.First > p.Last || p.Last > math.MaxInt64 {
		return nil, errors.New("invalid tidemark.position")
	}
	// With a second table, every row so far may have been rejected.
	if tbl.CurrentSnapshot() == nil && p.Version == 1 {
		return nil, errors.New("tidemark.position exists without a main snapshot")
	}
	return &p, nil
}

// tables is what one publish works on. rejected is nil for a raw destination.
type tables struct {
	main     *table.Table
	rejected *table.Table
}

func (t tables) position() (*position, error) {
	p, err := readPosition(t.main)
	if err != nil {
		return nil, err
	}
	if t.rejected == nil {
		if p != nil && p.Version != 1 {
			return nil, errors.New("table holds typed orders, not raw messages")
		}
		return p, nil
	}
	filled := t.rejected.CurrentSnapshot() != nil
	switch {
	case p == nil && filled:
		return nil, errors.New("rejected rows exist but no tidemark.position")
	case p == nil:
		return nil, nil
	case p.Version != 2:
		return nil, errors.New("table holds raw messages, not typed orders")
	case p.Rejected != t.rejected.Metadata().TableUUID().String():
		return nil, errors.New("tidemark.position belongs to another table of rejected rows")
	}
	// Neither table may have a snapshot here: a peer's first publish can fall
	// between the two loads. The commit then fails on the older head.
	return p, nil
}

func (p position) checkSource(info *jetstream.StreamInfo, filter string) error {
	if p.Stream != info.Config.Name {
		return fmt.Errorf("position stream %q differs from broker stream %q", p.Stream, info.Config.Name)
	}
	if !p.Created.Equal(info.Created) {
		return errors.New("stream creation time differs from position")
	}
	if p.Filter != filter {
		return fmt.Errorf("position filter %q differs from configured filter %q", p.Filter, filter)
	}
	return nil
}

func (p position) resume(info *jetstream.StreamInfo, filter string) (uint64, error) {
	if err := p.checkSource(info, filter); err != nil {
		return 0, err
	}
	if info.State.FirstSeq > p.Last+1 {
		return 0, fmt.Errorf("stream starts at %d after the next sequence %d", info.State.FirstSeq, p.Last+1)
	}
	return p.Last + 1, nil
}
