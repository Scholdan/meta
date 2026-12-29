package connector

import (
	"os"
	"sync"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

type presenceCounts struct {
	Tables     int         `json:"tables"`
	Rows       int         `json:"rows"`
	Codes      map[int]int `json:"codes,omitempty"`
	Other      int         `json:"other"`
	WithExpiry int         `json:"with_expiry"`
	WithActive int         `json:"with_last_active"`
	Resets     int         `json:"resets"`
}

type presenceWindow struct {
	Initial           presenceCounts `json:"initial"`
	Socket            presenceCounts `json:"socket"`
	EncryptedPresence int            `json:"encrypted_presence"`
}

type presenceProbe struct {
	stream bool
	once   sync.Once
	mu     sync.Mutex
	window presenceWindow
}

func (p *presenceProbe) observe(tbl *table.LSTable, initial bool) {
	if p == nil || tbl == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	c := &p.window.Socket
	if initial {
		c = &p.window.Initial
	}
	c.Tables++
	c.Resets += len(tbl.LSTruncatePresenceDatabase)
	for _, row := range tbl.LSDeleteThenInsertContactPresence {
		if row == nil {
			continue
		}
		c.Rows++
		// Bound the histogram even if the upstream field order changes.
		if row.Status >= 0 && row.Status <= 255 {
			if c.Codes == nil {
				c.Codes = make(map[int]int)
			}
			c.Codes[int(row.Status)]++
		} else {
			c.Other++
		}
		if row.ExpirationTimestampMs > 0 {
			c.WithExpiry++
		}
		if row.LastActiveTimestampMs > 0 {
			c.WithActive++
		}
	}
}

func (p *presenceProbe) take() presenceWindow {
	p.mu.Lock()
	defer p.mu.Unlock()
	w := p.window
	p.window = presenceWindow{}
	return w
}

func (m *MetaConnector) startPresenceProbe() {
	if os.Getenv("META_PRESENCE_PROBE") != "1" {
		return
	}
	p := &presenceProbe{stream: os.Getenv("META_PRESENCE_STREAM_PROBE") == "1"}
	m.presenceProbe = p
	go func() {
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-m.Bridge.BackgroundCtx.Done():
				return
			case <-tick.C:
				m.Bridge.Log.Info().Interface("counts", p.take()).Msg("Messenger presence probe")
			}
		}
	}()
}
