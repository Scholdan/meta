package connector

import (
	"encoding/json"
	"strings"
	"testing"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

func TestPresenceProbe(t *testing.T) {
	p := &presenceProbe{}
	p.observe(&table.LSTable{LSDeleteThenInsertContactPresence: []*table.LSDeleteThenInsertContactPresence{
		{ContactId: 123456789, Status: 2, ExpirationTimestampMs: 123456789},
	}}, true)
	p.observe(&table.LSTable{LSUpdateTypingIndicator: []*table.LSUpdateTypingIndicator{{}}}, false)
	p.observe(&table.LSTable{LSDeleteThenInsertContactPresence: []*table.LSDeleteThenInsertContactPresence{
		{Status: 123456789, LastActiveTimestampMs: 123456789}, nil,
	}}, false)
	w := p.take()
	if w.Initial.Codes[2] != 1 || w.Initial.WithExpiry != 1 || w.Socket.Tables != 2 || w.Socket.Rows != 1 || w.Socket.WithActive != 1 || w.Socket.Other != 1 || p.take().Socket.Rows != 0 {
		t.Fatalf("unexpected counts: %+v", w)
	}
	data, err := json.Marshal(w)
	if err != nil || strings.Contains(string(data), "123456789") {
		t.Fatal("invalid or identifying diagnostic output")
	}
}
