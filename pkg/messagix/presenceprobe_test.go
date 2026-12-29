package messagix

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-meta/pkg/instameow/thrift"
	"go.mau.fi/mautrix-meta/pkg/instameow/thrift/requeststream"
)

func TestPassivePresenceRequest(t *testing.T) {
	frame, err := presenceRequest("123")
	if err != nil {
		t.Fatal(err)
	}
	var msg requeststream.Payload
	if err = thrift.Unmarshal(frame, &msg); err != nil || msg.RequestBody == nil {
		t.Fatal("missing stream request", err)
	}
	var fields map[string]any
	if err = json.Unmarshal(msg.RequestBody.Body, &fields); err != nil || len(fields) != 4 || fields["appId"] != "123" || fields["appFamily"] != 1.0 || fields["publishEncoding"] != 2.0 || fields["pollingMode"] != 1.0 {
		t.Fatal("unexpected fields in passive request", fields, err)
	}
}

func TestPresenceStreamTotals(t *testing.T) {
	var totals presenceTotals
	totals.count([]byte(`{"publishType":1,"presenceUpdates":[{"userId":"123456789","presenceStatus":2,"lastActiveTimeSeconds":"987654321"},{"userId":"0","presenceStatus":2}]}`))
	totals.count([]byte(`{"publishType":2,"presenceUpdates":[{"userId":123456789,"presenceStatus":0},{"userId":"42","presenceStatus":null}]}`))
	totals.count([]byte(`invalid`))
	var out bytes.Buffer
	totals.report(zerolog.New(&out), "finished")
	var fields map[string]any
	if err := json.Unmarshal(out.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"snapshots", "changes", "online", "offline", "unknown", "last_active", "invalid"} {
		if fields[key] != 1.0 {
			t.Errorf("unexpected %s: %v", key, fields[key])
		}
	}
	if bytes.Contains(out.Bytes(), []byte("123456789")) || bytes.Contains(out.Bytes(), []byte("987654321")) {
		t.Fatal("identifying stream data in summary")
	}
}
