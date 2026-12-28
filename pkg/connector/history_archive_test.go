package connector

import (
	"encoding/json"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestArchiveCheckpoint(t *testing.T) {
	a := archiveProgress{Cursor: 500, Left: 130}
	if a.advance(100, 400, true) != nil || a.Indexed || a.Left != 30 {
		t.Fatal("first page")
	}
	data, err := json.Marshal(a)
	var resume archiveProgress
	if err != nil || json.Unmarshal(data, &resume) != nil || resume.advance(30, 300, true) != nil {
		t.Fatal("failed to resume")
	}
	if !resume.Indexed || resume.Left != 0 || len(resume.Ranges) != 2 || resume.Ranges[1] != (archiveRange{400, 30}) || resume.Ranges[0] != (archiveRange{500, 100}) {
		t.Fatal("incorrect reverse page order or budget")
	}
	if a.advance(31, 300, true) == nil || a.advance(20, 400, true) == nil || a.advance(20, 0, true) == nil || a.Left != 30 {
		t.Fatal("invalid page changed checkpoint")
	}
	if a.advance(0, 0, false) != nil || !a.Indexed || len(a.Ranges) != 1 {
		t.Fatal("empty final page")
	}
}

func TestArchiveAudience(t *testing.T) {
	members := map[id.UserID]*event.MemberEventContent{"a": {Membership: "join"}, "bot": {Membership: "join"}}
	if !privatePair(members, "a", "bot") || privatePair(members, "b", "bot") {
		t.Fatal("wrong account")
	}
	members["third"] = &event.MemberEventContent{Membership: "invite"}
	if privatePair(members, "a", "bot") {
		t.Fatal("invite must stop archive")
	}
}

func TestArchiveMedia(t *testing.T) {
	msg := &bridgev2.BackfillMessage{ID: "test", Sender: bridgev2.EventSender{IsFromMe: true}}
	part := &bridgev2.ConvertedMessagePart{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgImage, URL: "mxc://test/file"}}
	if archivePart(msg, part) != nil {
		t.Fatal("accepted unencrypted media")
	}
	part.Content = &event.MessageEventContent{MsgType: event.MsgText, Body: "hello", Mentions: &event.Mentions{Room: true}}
	if out := archivePart(msg, part); out.Body != "Me: hello" || out.Mentions.Room || out.MsgType != event.MsgNotice {
		t.Fatal("wrong attribution or notification")
	}
}
