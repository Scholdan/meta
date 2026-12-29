package connector

import (
	"context"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

func (m *MetaClient) cancelPresence() {
	if cancel := m.stopPresence.Swap(nil); cancel != nil {
		(*cancel)()
	}
}

func (m *MetaClient) startPresence(parent context.Context) {
	cli := m.Client
	owner := m.Main.Config.PresenceOwner
	if cli == nil || owner == "" || owner != string(m.UserLogin.UserMXID) || !m.Main.Bridge.Config.SplitPortals {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	if old := m.stopPresence.Swap(&cancel); old != nil {
		(*old)()
	}
	go func() {
		m.presenceLock.Lock()
		defer m.presenceLock.Unlock()
		defer cancel()
		if ctx.Err() != nil {
			return
		}
		updates := make(chan messagix.PresenceUpdate, 8)
		go func() {
			defer close(updates)
			cli.StreamPresence(ctx, m.Main.Bridge.Log, updates)
		}()
		m.receivePresence(ctx, updates)
	}()
}

type presenceSet map[int64]time.Time

func (s presenceSet) apply(now time.Time, update messagix.PresenceUpdate) {
	if update.Full {
		clear(s)
	}
	for peer, online := range update.Online {
		if online {
			s[peer] = now.Add(10 * time.Minute)
		} else {
			delete(s, peer)
		}
	}
	for peer, expiry := range s {
		if !now.Before(expiry) {
			delete(s, peer)
		}
	}
}

func eligibleDM(p *database.Portal, peer networkid.UserID, login networkid.UserLoginID) bool {
	return p != nil && p.MXID != "" && p.RoomType == database.RoomTypeDM && p.Receiver == login &&
		p.OtherUserID == peer && string(peer) != string(login) && !p.MessageRequest && !p.UserBlocked
}

func (m *MetaClient) presenceClient(ctx context.Context, peer int64) *mautrix.Client {
	br := m.Main.Bridge
	uid := metaid.MakeUserID(peer)
	p, err := br.DB.Portal.GetByKey(ctx, networkid.PortalKey{ID: metaid.MakeFBPortalID(peer), Receiver: m.UserLogin.ID})
	if err != nil || !eligibleDM(p, uid, m.UserLogin.ID) {
		return nil
	}
	ghost, err := br.GetExistingGhostByID(ctx, uid)
	if err != nil || ghost == nil {
		return nil
	}
	intent, ok := ghost.Intent.(interface{ Matrix() *appservice.IntentAPI })
	if !ok {
		return nil
	}
	cli := intent.Matrix().Client
	if cli.StateStore == nil || !cli.StateStore.IsInRoom(ctx, p.MXID, cli.UserID) || !cli.StateStore.IsInRoom(ctx, p.MXID, m.UserLogin.UserMXID) {
		return nil
	}
	return cli
}

func (m *MetaClient) receivePresence(ctx context.Context, updates <-chan messagix.PresenceUpdate) {
	// Refresh before Synapse's default 30-second online timeout.
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	online := make(presenceSet)
	sent := make(map[int64]*mautrix.Client)
	for {
		var update messagix.PresenceUpdate
		var refresh, done bool
		select {
		case <-ctx.Done():
			done = true
		case u, ok := <-updates:
			update, done = u, !ok
		case <-tick.C:
			refresh = true
		}
		if done {
			clear(online)
		} else {
			online.apply(time.Now(), update)
		}
		batch, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
		failed := 0
		for peer, cli := range sent {
			if _, ok := online[peer]; !ok {
				if err := cli.SetPresence(batch, mautrix.ReqPresence{Presence: event.PresenceOffline}); err == nil {
					delete(sent, peer)
				} else {
					failed++
				}
			}
		}
		for peer := range online {
			if ctx.Err() != nil || batch.Err() != nil {
				break
			}
			if !refresh && sent[peer] != nil {
				continue
			}
			cli := m.presenceClient(batch, peer)
			if cli == nil {
				delete(online, peer)
				continue
			}
			if err := cli.SetPresence(batch, mautrix.ReqPresence{Presence: event.PresenceOnline}); err == nil {
				sent[peer] = cli
			} else {
				failed++
			}
		}
		cancel()
		if failed > 0 {
			m.Main.Bridge.Log.Warn().Int("failures", failed).Msg("Matrix presence updates failed")
		}
		if !refresh {
			m.Main.Bridge.Log.Info().Int("online", len(sent)).Msg("Messenger presence applied to Matrix")
		}
		if done {
			return
		}
	}
}
