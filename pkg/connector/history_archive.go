// SPDX-License-Identifier: AGPL-3.0-only
package connector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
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

var cmdHistoryArchive = &commands.FullHandler{
	Name: "history-archive", RequiresLogin: true, RequiresLoginPermission: true,
	Func: historyProbe,
	Help: commands.HelpMeta{Section: commands.HelpSectionChats, Args: "<room ID>", Description: "Copy older history to a separate private encrypted archive"},
}

var archiveRunning atomic.Bool

// First index only the ranges, then replay them oldest first. Never persist
// Messenger payloads or hold the entire conversation in memory.
type archiveRange struct {
	Before int64
	Count  int
}

type archiveProgress struct {
	Room    id.RoomID
	Ranges  []archiveRange
	Cursor  int64
	Left    int
	Indexed bool
	Sent    int
	Skipped int
	LastMS  int64
}

func (a *archiveProgress) advance(count int, next int64, more bool) error {
	if a.Indexed || a.Left <= 0 || count < 0 || count > min(100, a.Left) || (more && (next <= 0 || next >= a.Cursor)) {
		return errors.New("invalid page boundary")
	}
	if count > 0 {
		a.Ranges = append(a.Ranges, archiveRange{a.Cursor, min(100, a.Left)})
		a.Left -= count
	}
	a.Cursor = next
	a.Indexed = !more || a.Left == 0
	return nil
}

func (m *MetaClient) startArchive(ce *commands.Event, portal *bridgev2.Portal, before int64) {
	if !archiveRunning.CompareAndSwap(false, true) {
		ce.Reply("An archive is already running.")
		return
	}
	copyEvent := *ce
	copyEvent.Ctx = ce.Bridge.BackgroundCtx
	ce.Reply("Checking Messenger archive. Repeat this command to resume after an interruption.")
	go func() {
		defer archiveRunning.Store(false)
		ctx, cancel := context.WithTimeout(copyEvent.Ctx, 6*time.Hour)
		defer cancel()
		if err := m.archive(ctx, &copyEvent, portal, before); err != nil {
			copyEvent.Reply("Archive paused: %s. Your original chat is still active.", err.Error())
		}
	}()
}

func privatePair(members map[id.UserID]*event.MemberEventContent, user, bot id.UserID) bool {
	return user != bot && len(members) == 2 && members[user] != nil && members[bot] != nil && members[user].Membership == "join" && members[bot].Membership == "join"
}

func (m *MetaClient) archive(ctx context.Context, ce *commands.Event, portal *bridgev2.Portal, before int64) error {
	user, source := ce.User.MXID, portal.MXID
	state, ok := ce.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	dp := ce.User.DoublePuppet(ctx)
	if !ok || dp == nil || dp.GetMXID() != user || !ce.Bridge.Config.Backfill.Enabled {
		return errors.New("missing prerequisites")
	}
	key := database.Key(fmt.Sprintf("archive-v1:%s:%s:%s", user, m.UserLogin.ID, source))
	a := archiveProgress{Cursor: before, Left: min(50000, ce.Bridge.Config.Backfill.MaxInitialMessages)}
	raw, err := ce.Bridge.DB.KV.GetWithError(ctx, key)
	if err == nil {
		if json.Unmarshal([]byte(raw), &a) != nil {
			return errors.New("invalid checkpoint")
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return errors.New("checkpoint unavailable")
	}
	save := func() error {
		data, err := json.Marshal(a)
		if err != nil || ce.Bridge.DB.KV.SetWithError(ctx, key, string(data)) != nil {
			return errors.New("checkpoint write failed")
		}
		return nil
	}
	check := func() error {
		if ctx.Err() != nil || !m.IsLoggedIn() || portal.MXID != source || portal.Receiver != m.UserLogin.ID || portal.MessageRequest || portal.UserBlocked || portal.Disappear.Timer != 0 || ce.User.ManagementRoom != ce.RoomID {
			return errors.New("source no longer eligible")
		}
		member, err := ce.Bridge.Matrix.GetMemberInfo(ctx, source, user)
		if err != nil || member == nil || member.Membership != "join" {
			return errors.New("source membership unavailable")
		}
		if a.Room != "" {
			members, err := ce.Bridge.Matrix.GetMembers(ctx, a.Room)
			if err != nil || a.Room == source || a.Room == ce.RoomID || !privatePair(members, user, ce.Bot.GetMXID()) {
				return errors.New("archive membership changed")
			}
			enc, err := state.GetStateEvent(ctx, a.Room, event.StateEncryption, "")
			if err != nil || enc == nil || enc.Content.AsEncryption().Algorithm != id.AlgorithmMegolmV1 {
				return errors.New("cannot confirm encryption")
			}
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	thread := portal.Metadata.(*metaid.PortalMetadata).JID(portal.ID).User
	fetch := func(r archiveRange) (*securehistory.MessageRange, error) {
		select {
		case <-ctx.Done():
			return nil, errors.New("timeout")
		case <-time.After(2 * time.Second):
		}
		if err := check(); err != nil {
			return nil, err
		}
		client, device := m.Client, m.historyDevice()
		if client == nil || device == nil || r.Count <= 0 || r.Count > 100 {
			return nil, errors.New("archive unavailable")
		}
		page, err := client.GetSecureHistoryClient().FetchMessages(ctx, device, thread, true, r.Before, r.Count)
		if err != nil || page == nil || page.Range == nil || page.Range.HasMoreBefore == nil || len(page.Messages) > r.Count {
			return nil, errors.New("requested Messenger range unavailable")
		}
		if _, err = m.saveHistoryEpochs(ctx, device, page.Epochs); err != nil {
			return nil, errors.New("archive key update failed")
		}
		return page, nil
	}
	empty := 0
	for !a.Indexed {
		page, err := fetch(archiveRange{a.Cursor, min(100, a.Left)})
		if err != nil {
			return err
		}
		if err = a.advance(len(page.Messages), page.Range.Before, *page.Range.HasMoreBefore); err != nil {
			return err
		}
		if len(page.Messages) == 0 {
			empty++
		} else {
			empty = 0
		}
		if err = save(); err != nil {
			return err
		}
		if empty >= 3 && !a.Indexed {
			return errors.New("repeated empty pages")
		}
	}
	if a.Room == "" {
		if len(a.Ranges) == 0 {
			return errors.New("no older records")
		}
		a.Room, err = ce.Bot.CreateRoom(ctx, &mautrix.ReqCreateRoom{
			Name: "Messenger archive", Visibility: "private", Preset: "private_chat",
			CreationContent: map[string]any{"m.federate": false}, Invite: []id.UserID{user},
			PowerLevelOverride: &event.PowerLevelsEventContent{InvitePtr: new(100), Users: map[id.UserID]int{ce.Bot.GetMXID(): 100}},
		})
		if err != nil || a.Room == "" || dp.EnsureJoined(ctx, a.Room) != nil {
			return errors.New("could not create and join archive")
		}
		if err = check(); err != nil {
			return err
		}
		if err = save(); err != nil {
			return err
		}
		ce.Reply("Importing %d pages to %s", len(a.Ranges), a.Room.URI().MatrixToURL())
	}
	for len(a.Ranges) > 0 {
		i := len(a.Ranges) - 1
		page, err := fetch(a.Ranges[i])
		if err != nil {
			return err
		}
		device := m.historyDevice()
		if device == nil {
			return errors.New("missing history device")
		}
		var batch []*bridgev2.BackfillMessage
		for _, record := range page.Decrypt(ctx, device, thread, metaid.ParseUserLoginID(m.UserLogin.ID), false) {
			if record == nil || record.Message == nil || record.Message.Message == nil || record.Message.TimestampMS > before || record.Message.TimestampMS <= 0 {
				continue
			}
			msg, err := m.decodeArchiveMessage(portal, record.Message.Message, record.Message.TimestampMS)
			if err != nil || msg == nil || (!msg.Info.IsFromMe && msg.Info.Sender.User != thread) || msg.FBApplication.GetMetadata().GetChatEphemeralSetting().GetEphemeralExpiration() != 0 {
				continue
			}
			content := msg.GetConsumerApplication().GetPayload().GetContent()
			if content == nil || content.GetViewOnceMessage() != nil {
				continue
			}
			converted, err := m.convertArchiveMessage(ctx, portal, record)
			if err == nil && converted != nil && converted.ConvertedMessage != nil && converted.Disappear.Timer == 0 {
				batch = append(batch, converted)
			}
		}
		if err = check(); err != nil {
			return err
		}
		batch = sortAndDedupHistory(batch)
		a.Skipped += len(page.Messages) - len(batch)
		for _, msg := range batch {
			if msg.Timestamp.UnixMilli() < a.LastMS {
				a.Skipped++
				continue
			}
			for j, part := range msg.Parts {
				body := archivePart(msg, part)
				if body == nil {
					a.Skipped++
					continue
				}
				txn := fmt.Sprintf("history-%x", sha256.Sum256(fmt.Appendf(nil, "%s/%s/%d", a.Room, msg.ID, j)))
				resp, err := ce.Bot.SendMessage(ctx, a.Room, event.EventMessage, &event.Content{Parsed: body}, &bridgev2.MatrixSendExtra{Timestamp: msg.Timestamp, TransactionID: txn})
				if err != nil || resp == nil || resp.EventID == "" {
					return errors.New("failed to send to Matrix")
				}
				a.Sent++
				a.LastMS = msg.Timestamp.UnixMilli()
			}
		}
		a.Ranges = a.Ranges[:i]
		if err = save(); err != nil {
			return err
		}
	}
	ce.Reply("Archive finished: %d parts sent, %d skipped. %s", a.Sent, a.Skipped, a.Room.URI().MatrixToURL())
	return nil
}

func archivePart(msg *bridgev2.BackfillMessage, part *bridgev2.ConvertedMessagePart) *event.MessageEventContent {
	if part == nil || part.DontBridge || part.Content == nil || part.Type != event.EventMessage || msg.ID == "" {
		return nil
	}
	c := part.Content
	out := &event.MessageEventContent{Body: "Contact: " + c.Body, MsgType: event.MsgNotice, Mentions: &event.Mentions{}}
	if msg.Sender.IsFromMe {
		out.Body = "Me: " + c.Body
	}
	switch c.MsgType {
	case event.MsgText, event.MsgEmote:
	case event.MsgImage, event.MsgVideo, event.MsgFile, event.MsgAudio:
		if c.File == nil || c.File.URL == "" || c.URL != "" || (c.Info != nil && c.Info.ThumbnailURL != "") {
			return nil
		}
		out.MsgType, out.File, out.FileName, out.Info = c.MsgType, c.File, c.FileName, c.Info
	default:
		return nil
	}
	for _, r := range msg.Reactions {
		if r != nil && r.Emoji != "" {
			out.Body += " [" + r.Emoji + "]"
		}
	}
	return out
}
