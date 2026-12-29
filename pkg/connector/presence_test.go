package connector

import (
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-meta/pkg/messagix"
)

func TestPresenceExpiry(t *testing.T) {
	now := time.Now()
	s := make(presenceSet)
	s.apply(now, messagix.PresenceUpdate{Full: true, Online: map[int64]bool{1: true, 2: true, 3: true}})
	s.apply(now.Add(time.Minute), messagix.PresenceUpdate{Online: map[int64]bool{1: false, 2: true}})
	if len(s) != 2 || s[3].IsZero() || s[2].IsZero() {
		t.Fatal("incremental offline update lost unrelated contacts")
	}
	s.apply(now.Add(10*time.Minute), messagix.PresenceUpdate{})
	if len(s) != 1 || s[2].IsZero() {
		t.Fatal("only refreshed contacts should survive expiry")
	}
	s.apply(now.Add(10*time.Minute), messagix.PresenceUpdate{Full: true})
	if len(s) != 0 {
		t.Fatal("disconnect must clear online contacts")
	}
}

func TestPresenceDMFilter(t *testing.T) {
	p := database.Portal{PortalKey: networkid.PortalKey{Receiver: "1"}, OtherUserID: "2", MXID: "!dm:example.org", RoomType: database.RoomTypeDM}
	if !eligibleDM(&p, "2", "1") || eligibleDM(nil, "2", "1") || eligibleDM(&p, "2", "3") || eligibleDM(&p, "3", "1") {
		t.Fatal("wrong DM scope")
	}
	for _, change := range []func(*database.Portal){
		func(q *database.Portal) { q.UserBlocked = true },
		func(q *database.Portal) { q.MessageRequest = true },
		func(q *database.Portal) { q.MXID = "" },
		func(q *database.Portal) { q.RoomType = "" },
	} {
		q := p
		change(&q)
		if eligibleDM(&q, "2", "1") {
			t.Fatal("unexpected presence target")
		}
	}
}
