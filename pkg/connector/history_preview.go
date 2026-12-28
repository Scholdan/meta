// SPDX-License-Identifier: AGPL-3.0-only
package connector

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sort"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-meta/pkg/messagix/securehistory"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

var cmdHistoryPreview = &commands.FullHandler{
	Name: "history-preview", RequiresLogin: true, RequiresLoginPermission: true,
	Func: func(ce *commands.Event) { runHistoryCheck(ce, true) },
	Help: commands.HelpMeta{Section: commands.HelpSectionChats, Args: "<room ID>", Description: "Preview older texts in a private encrypted archive room"},
}

type previewText struct {
	id, body string
	ms       int64
}

func selectPreview(items []previewText, before int64) []previewText {
	seen := make(map[string]bool)
	items = slices.DeleteFunc(items, func(item previewText) bool {
		if item.id == "" || item.body == "" || item.ms <= 0 || item.ms > before || seen[item.id] {
			return true
		}
		seen[item.id] = true
		return false
	})
	sort.SliceStable(items, func(i, j int) bool { return items[i].ms < items[j].ms })
	return items[max(0, len(items)-50):]
}

func (m *MetaClient) previewHistory(ctx context.Context, ce *commands.Event, portal *bridgev2.Portal, device *securehistory.Device, page *securehistory.MessageRange, before int64) {
	key := database.Key("history_preview:" + string(ce.User.MXID) + ":" + string(portal.MXID))
	prev, err := ce.Bridge.DB.KV.GetWithError(ctx, key)
	if err == nil && prev != "" {
		ce.Reply("Preview already created: %s", id.RoomID(prev).URI().MatrixToURL())
		return
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		ce.Reply("Could not check previous preview.")
		return
	}
	dp := ce.User.DoublePuppet(ctx)
	state, ok := ce.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	member, err := ce.Bridge.Matrix.GetMemberInfo(ctx, portal.MXID, ce.User.MXID)
	if !ok || dp == nil || dp.GetMXID() != ce.User.MXID || err != nil || member == nil || member.Membership != "join" || portal.Disappear.Timer != 0 {
		ce.Reply("Preview requires current membership, double puppeting and a non-disappearing chat.")
		return
	}
	if page.Epochs != nil && len(page.Epochs.Edges) > 0 {
		device, err = device.WithEpochs(page.Epochs)
		if err != nil {
			ce.Reply("Unable to open archive page.")
			return
		}
	}
	thread := portal.Metadata.(*metaid.PortalMetadata).JID(portal.ID).User
	var items []previewText
	for _, record := range page.Decrypt(ctx, device, thread, metaid.ParseUserLoginID(m.UserLogin.ID), false) {
		// Only simple text. Skip attachments and events with edits or revocations.
		if record == nil || record.Message == nil || len(record.Supplementals) != 0 || len(record.Attachments) != 0 {
			continue
		}
		msg, err := m.decodeArchiveMessage(portal, record.Message.Message, record.Message.TimestampMS)
		if err != nil || msg == nil {
			continue
		}
		text := msg.GetConsumerApplication().GetPayload().GetContent().GetMessageText().GetText()
		if text == "" || len(text) > 16000 {
			continue
		}
		prefix := "Contact: "
		if msg.Info.IsFromMe {
			prefix = "Me: "
		} else if msg.Info.Sender.User != thread {
			continue
		}
		items = append(items, previewText{record.ID, prefix + text, record.Message.TimestampMS})
	}
	items = selectPreview(items, before)
	if len(items) == 0 {
		ce.Reply("No eligible older plain text messages on this archive page.")
		return
	}
	room, err := ce.Bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
		Name: "Messenger history preview", Visibility: "private", Preset: "private_chat",
		CreationContent: map[string]any{"m.federate": false}, Invite: []id.UserID{ce.User.MXID},
		PowerLevelOverride: &event.PowerLevelsEventContent{InvitePtr: new(100), Users: map[id.UserID]int{ce.Bot.GetMXID(): 100}},
	})
	if err != nil || room == "" || room == portal.MXID || room == ce.RoomID {
		ce.Reply("Could not create separate preview room.")
		return
	}
	enc, err := state.GetStateEvent(ctx, room, event.StateEncryption, "")
	if err != nil || enc == nil || enc.Content.AsEncryption().Algorithm != id.AlgorithmMegolmV1 || dp.EnsureJoined(ctx, room) != nil {
		ce.Reply("Could not verify encryption and join the preview.")
		return
	}
	members, err := ce.Bridge.Matrix.GetMembers(ctx, room)
	if err != nil || len(members) != 2 || members[ce.User.MXID] == nil || members[ce.Bot.GetMXID()] == nil || members[ce.User.MXID].Membership != "join" || members[ce.Bot.GetMXID()].Membership != "join" {
		ce.Reply("Could not verify private membership.")
		return
	}
	if ce.Bridge.DB.KV.SetWithError(ctx, key, string(room)) != nil {
		ce.Reply("Could not record preview destination.")
		return
	}
	for i, item := range items {
		content := &event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: item.body, Mentions: &event.Mentions{}}}
		resp, sendErr := ce.Bot.SendMessage(ctx, room, event.EventMessage, content, &bridgev2.MatrixSendExtra{Timestamp: time.UnixMilli(item.ms)})
		if sendErr != nil || resp == nil || resp.EventID == "" {
			ce.Reply("Stopped after %d messages: %s", i, room.URI().MatrixToURL())
			return
		}
	}
	ce.Reply("Preview: %d older texts. Check readability in %s", len(items), room.URI().MatrixToURL())
}
