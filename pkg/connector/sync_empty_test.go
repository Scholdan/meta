package connector

import (
	"testing"

	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

func TestEligibleDM(t *testing.T) {
	p := &database.Portal{PortalKey: networkid.PortalKey{Receiver: "owner"}, MXID: "!room", OtherUserID: "contact", RoomType: database.RoomTypeDM, Metadata: &metaid.PortalMetadata{ThreadType: table.ENCRYPTED_OVER_WA_ONE_TO_ONE}}
	if !eligibleDM(p, "owner", 0) || eligibleDM(p, "other", 0) || eligibleDM(p, "owner", 1) {
		t.Fatal("incorrect owner or message check")
	}
	p.MessageRequest = true
	if eligibleDM(p, "owner", 0) {
		t.Fatal("included request")
	}
	p.MessageRequest = false
	p.RoomType = database.RoomTypeDefault
	if eligibleDM(p, "owner", 0) {
		t.Fatal("included group")
	}
}

func TestPrivateMembers(t *testing.T) {
	members := map[id.UserID]*event.MemberEventContent{"a": {Membership: "join"}, "bot": {Membership: "join"}, "b": {Membership: "join"}}
	if !privateMembers(members, "a", "bot", "b", "self") {
		t.Fatal("expected DM")
	}
	members["third"] = &event.MemberEventContent{Membership: "invite"}
	if privateMembers(members, "a", "bot", "b", "self") {
		t.Fatal("included third party")
	}
}
