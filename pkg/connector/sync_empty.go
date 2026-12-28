// SPDX-License-Identifier: AGPL-3.0-only
package connector

import (
	"context"
	"sync/atomic"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

var cmdSyncEmpty = &commands.FullHandler{
	Name: "sync-empty", RequiresLogin: true, RequiresLoginPermission: true,
	Func: syncEmpty,
	Help: commands.HelpMeta{Section: commands.HelpSectionChats, Description: "Backfill empty private Messenger chats in place, one at a time"},
}

var syncingEmpty atomic.Bool

func eligibleDM(p *database.Portal, receiver networkid.UserLoginID, count int) bool {
	if p == nil || receiver == "" || receiver != p.Receiver || p.MXID == "" || count != 0 || p.RoomType != database.RoomTypeDM || p.MessageRequest || p.UserBlocked || p.Disappear.Timer != 0 {
		return false
	}
	meta, ok := p.Metadata.(*metaid.PortalMetadata)
	return ok && meta != nil && meta.ThreadType == table.ENCRYPTED_OVER_WA_ONE_TO_ONE && p.OtherUserID != ""
}

func syncEmpty(ce *commands.Event) {
	if ce.Sudo || ce.Portal != nil || ce.OrigRoomID == "" || ce.OrigRoomID != ce.User.ManagementRoom || ce.RoomID != ce.OrigRoomID || len(ce.Args) != 0 {
		return
	}
	login := ce.User.GetDefaultLogin()
	if login == nil || login.UserMXID != ce.User.MXID || !ce.Bridge.Config.Backfill.Enabled {
		return
	}
	client, ok := login.Client.(*MetaClient)
	if !ok || !client.canBackfillEncrypted() || !client.Main.Config.HistoryOnCreate.Enabled {
		ce.Reply("Encrypted history unavailable.")
		return
	}
	if !syncingEmpty.CompareAndSwap(false, true) {
		ce.Reply("A sync is already running.")
		return
	}
	job := *ce
	job.Ctx = ce.Bridge.BackgroundCtx
	ce.Reply("Checking empty DMs. Existing rooms will be kept.")
	go func() {
		defer syncingEmpty.Store(false)
		client.syncEmptyDMs(&job, login)
	}()
}

func (m *MetaClient) syncEmptyDMs(ce *commands.Event, login *bridgev2.UserLogin) {
	ctx := ce.Ctx
	links, err := ce.Bridge.DB.UserPortal.GetAllForLogin(ctx, login.UserLogin)
	if err != nil {
		ce.Reply("Cannot list chats.")
		return
	}
	var attempted, populated int
	for _, link := range links {
		if !m.IsLoggedIn() || !m.canBackfillEncrypted() || ce.User.GetDefaultLogin() != login || ce.User.ManagementRoom != ce.RoomID {
			ce.Reply("Sync stopped: check login and encrypted history.")
			return
		}
		if link.UserMXID != ce.User.MXID || link.Portal.Receiver != login.ID {
			continue
		}
		portal, err := ce.Bridge.GetExistingPortalByKey(ctx, link.Portal)
		if err != nil || portal == nil || !eligibleDM(portal.Portal, login.ID, 0) {
			continue
		}
		room := portal.MXID
		eligible := func(ctx context.Context) bool {
			count, err := ce.Bridge.DB.Message.CountMessagesInPortal(ctx, link.Portal)
			if err != nil || portal.MXID != room || !eligibleDM(portal.Portal, login.ID, count) {
				return false
			}
			members, err := ce.Bridge.Matrix.GetMembers(ctx, room)
			if err != nil || !privateMembers(members, ce.User.MXID, ce.Bot.GetMXID(), ce.Bridge.Matrix.FormatGhostMXID(portal.OtherUserID), ce.Bridge.Matrix.FormatGhostMXID(networkid.UserID(login.ID))) {
				return false
			}
			state, ok := ce.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
			if !ok {
				return false
			}
			enc, err := state.GetStateEvent(ctx, room, event.StateEncryption, "")
			return err == nil && enc != nil && enc.Content.AsEncryption().Algorithm == id.AlgorithmMegolmV1
		}
		if !eligible(ctx) {
			continue
		}
		done := make(chan struct{})
		result := login.QueueRemoteEvent(&simplevent.ChatResync{
			EventMeta: simplevent.EventMeta{
				Type: bridgev2.RemoteEventChatResync, PortalKey: link.Portal, OnlyExisting: true,
				PostHandleFunc: func(context.Context, *bridgev2.Portal) { close(done) },
			},
			CheckNeedsBackfillFunc: func(inner context.Context, latest *database.Message) (bool, error) {
				return latest == nil && eligible(inner), nil
			},
		})
		if result.Ignored || result.Error != nil {
			ce.Reply("Stopped: could not queue a chat. Repeat to retry empty rooms.")
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-done:
		case <-time.After(4 * time.Hour):
			ce.Reply("Stopped waiting for a chat. Check progress before retrying.")
			return
		}
		attempted++
		if count, err := ce.Bridge.DB.Message.CountMessagesInPortal(ctx, link.Portal); err == nil && count > 0 {
			populated++
		}
		if attempted%10 == 0 {
			ce.Reply("Checked %d empty chats, %d now have messages.", attempted, populated)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
	ce.Reply("Finished: %d chats attempted, %d now have messages.", attempted, populated)
}

func privateMembers(members map[id.UserID]*event.MemberEventContent, user, bot, contact, self id.UserID) bool {
	for _, mxid := range []id.UserID{user, bot, contact} {
		if members[mxid] == nil || members[mxid].Membership != event.MembershipJoin {
			return false
		}
	}
	for mxid, member := range members {
		if member != nil && member.Membership.IsInviteOrJoin() && mxid != user && mxid != bot && mxid != contact && mxid != self {
			return false
		}
	}
	return true
}
