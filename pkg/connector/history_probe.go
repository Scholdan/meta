// SPDX-License-Identifier: AGPL-3.0-only
package connector

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-meta/pkg/messagix/securehistory"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

var cmdHistoryProbe = &commands.FullHandler{
	Name: "history-probe", Func: historyProbe, RequiresLogin: true, RequiresLoginPermission: true,
	Help: commands.HelpMeta{Section: commands.HelpSectionChats, Args: "<room ID>", Description: "Check for older Messenger archive records from your management room"},
}

func historyProbe(ce *commands.Event) {
	runHistoryCheck(ce, false)
}

func runHistoryCheck(ce *commands.Event, preview bool) {
	if ce.Sudo || ce.Portal != nil || ce.OrigRoomID == "" || ce.OrigRoomID != ce.User.ManagementRoom || ce.RoomID != ce.OrigRoomID || len(ce.Args) != 1 {
		return
	}
	ctx, cancel := context.WithTimeout(ce.Ctx, 2*time.Minute)
	defer cancel()
	members, err := ce.Bridge.Matrix.GetMembers(ctx, ce.RoomID)
	if err != nil || len(members) != 2 {
		return
	}
	for _, u := range []id.UserID{ce.User.MXID, ce.Bot.GetMXID()} {
		if members[u] == nil || members[u].Membership != "join" {
			return
		}
	}
	login := ce.User.GetDefaultLogin()
	if login == nil || login.UserMXID != ce.User.MXID {
		return
	}
	client, ok := login.Client.(*MetaClient)
	if !ok || !client.canBackfillEncrypted() || waitForHistoryE2EE(ctx, client) != nil {
		ce.Reply("Encrypted history unavailable or disconnected.")
		return
	}
	portal, err := ce.Bridge.GetPortalByMXID(ctx, id.RoomID(ce.Args[0]))
	if err != nil || portal == nil || portal.Receiver != login.ID || portal.Receiver == "" || portal.RoomType != database.RoomTypeDM || portal.MessageRequest || portal.UserBlocked {
		ce.Reply("No eligible private chat.")
		return
	}
	meta := portal.Metadata.(*metaid.PortalMetadata)
	first, err := ce.Bridge.DB.Message.GetFirstPortalMessage(ctx, portal.PortalKey)
	if err != nil || first == nil || first.Timestamp.UnixMilli() <= 1 || meta.ThreadType != table.ENCRYPTED_OVER_WA_ONE_TO_ONE {
		ce.Reply("No encrypted chat with an existing message to compare.")
		return
	}
	if ce.Command == "history-archive" {
		client.startArchive(ce, portal, first.Timestamp.UnixMilli()-1)
		return
	}
	release, err := client.Main.acquireHistoryOnCreateSlot(ctx)
	if err != nil {
		ce.Reply("History import busy. Try again later.")
		return
	}
	defer release()
	before := first.Timestamp.UnixMilli() - 1
	device := client.historyDevice()
	page, err := client.Client.GetSecureHistoryClient().FetchMessages(ctx, device, meta.JID(portal.ID).User, true, before, 50)
	switch {
	case errors.Is(err, securehistory.ErrArchiveThreadNotFound):
		ce.Reply("Thread not found in encrypted history.")
	case errors.Is(err, securehistory.ErrArchiveRangeRejected):
		ce.Reply("Messenger rejected this archive range.")
	case err != nil:
		ce.Reply("Archive request failed.")
	case preview:
		client.previewHistory(ctx, ce, portal, device, page, before)
	default:
		ce.Reply("Archive records returned: %d. Before: %s UTC. More before: %t. No import performed.", len(page.Messages), first.Timestamp.UTC().Format(time.DateTime), *page.Range.HasMoreBefore)
	}
}
