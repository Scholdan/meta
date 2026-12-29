package messagix

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-meta/pkg/instameow/thrift"
	"go.mau.fi/mautrix-meta/pkg/instameow/thrift/requeststream"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
)

type presenceTotals struct {
	Snapshots, Changes, Online, Offline, Unknown, LastActive, Invalid atomic.Int64
}

type PresenceUpdate struct {
	Full   bool
	Online map[int64]bool
}

func (t *presenceTotals) count(data []byte) *PresenceUpdate {
	var pub struct {
		PublishType     int
		PresenceUpdates []struct {
			UserID                json.Number
			PresenceStatus        *int
			LastActiveTimeSeconds json.Number
		}
	}
	if json.Unmarshal(data, &pub) != nil || pub.PresenceUpdates == nil {
		t.Invalid.Add(1)
		return nil
	}
	switch pub.PublishType {
	case 1:
		t.Snapshots.Add(1)
	case 2:
		t.Changes.Add(1)
	default:
		t.Invalid.Add(1)
		return nil
	}
	upt := &PresenceUpdate{Full: pub.PublishType == 1, Online: make(map[int64]bool)}
	for _, u := range pub.PresenceUpdates {
		id, err := u.UserID.Int64()
		if err != nil || id <= 0 {
			continue
		}
		switch {
		case u.PresenceStatus != nil && *u.PresenceStatus == 2:
			t.Online.Add(1)
			upt.Online[id] = true
		case u.PresenceStatus != nil && *u.PresenceStatus == 0:
			t.Offline.Add(1)
			upt.Online[id] = false
		default:
			t.Unknown.Add(1)
		}
		if ts, _ := u.LastActiveTimeSeconds.Float64(); ts > 0 {
			t.LastActive.Add(1)
		}
	}
	return upt
}

func (t *presenceTotals) report(log zerolog.Logger, state string) {
	log.Info().Str("state", state).Int64("snapshots", t.Snapshots.Load()).Int64("changes", t.Changes.Load()).
		Int64("online", t.Online.Load()).Int64("offline", t.Offline.Load()).Int64("unknown", t.Unknown.Load()).
		Int64("last_active", t.LastActive.Load()).Int64("invalid", t.Invalid.Load()).Msg("Messenger presence stream totals")
}

// Request only the passive stream. Never include a presenceReportingRequest.
func presenceRequest(appID string) ([]byte, error) {
	body, err := json.Marshal(map[string]any{"appFamily": 1, "appId": appID, "pollingMode": 1, "publishEncoding": 2})
	if err != nil {
		return nil, err
	}
	return thrift.Marshal(&requeststream.Payload{RequestBody: &requeststream.RequestStreamBody{Body: body}})
}

// ProbePresence observes one authenticated session for at most 30 minutes.
func (c *Client) ProbePresence(parent context.Context, log zerolog.Logger) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Minute)
	defer cancel()
	c.StreamPresence(ctx, log, nil)
}

func (c *Client) StreamPresence(parent context.Context, log zerolog.Logger, updates chan<- PresenceUpdate) {
	if c.Platform != types.Messenger && c.Platform != types.Facebook {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var totals presenceTotals
	defer totals.report(log, "finished")
	params, err := json.Marshal(map[string]string{
		"x-dgw-app-XRSS-method":       "PresenceUnifiedJSON",
		"x-dgw-app-xrs-body":          "true",
		"x-dgw-app-XRS-Accept-Ack":    "RSAck",
		"x-dgw-app-XRSS-http_referer": strings.TrimSuffix(c.GetEndpoint("messages"), "/") + "/",
	})
	if err != nil || c.socket.AppID == "" {
		return
	}
	request, err := presenceRequest(c.socket.AppID)
	if err != nil {
		return
	}
	go func() {
		if updates != nil {
			return
		}
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				totals.report(log, "sampling")
			}
		}
	}()
	for attempt := 0; ctx.Err() == nil && c.IsConnected(); attempt++ {
		started := time.Now()
		attemptCtx, stop := context.WithCancel(ctx)
		deadline := time.AfterFunc(45*time.Second, stop)
		var terminated atomic.Bool
		sock := dgw.NewSocket(dgw.SocketOptions{
			GetCookies: c.socket.GetCookies, DialOpts: *c.http.GetWebsocketDialer(), Log: zerolog.Nop(),
			Origin: c.socket.Origin, WSURL: strings.TrimSuffix(c.socket.WSURL, "/ws/lightspeed") + "/ws/streamcontroller",
			Facebook: true, AppStreamGroup: "group1", AppID: c.socket.AppID, DeviceID: c.socket.DeviceID, UserID: c.socket.UserID,
			OnConnect: func(connCtx context.Context, socket *dgw.Socket, fatal func(error)) error {
				stream, openErr := socket.EstablishStream(connCtx, dgw.StreamInit{
					Parameters: params, LogName: "presence",
					OnClose: func(dgw.EndOfDataReason) { fatal(errors.New("presence stream closed")) },
					FrameHandler: func(_ context.Context, frame []byte) error {
						var msg requeststream.Payload
						if thrift.Unmarshal(frame, &msg) != nil {
							totals.Invalid.Add(1)
							return nil
						}
						if msg.Response == nil {
							return nil
						}
						for _, d := range msg.Response.Delta {
							if d.GetTermination() != nil {
								terminated.Store(true)
								fatal(errors.New("presence terminated"))
								return nil
							}
							if d.GetFlowStatus() == requeststream.FlowStatus_Started || d.GetData() != nil {
								if deadline.Stop() {
									totals.report(log, "started")
								}
							}
							if data := d.GetData(); data != nil {
								if u := totals.count(data.Bytes); u != nil && updates != nil {
									select {
									case updates <- *u:
									case <-attemptCtx.Done():
									}
								}
							}
						}
						return nil
					},
				})
				if openErr != nil {
					return openErr
				}
				return stream.SendData(connCtx, request)
			},
		})
		err = sock.Connect(attemptCtx)
		deadline.Stop()
		stop()
		if ctx.Err() != nil {
			return
		}
		if terminated.Load() || dgw.IsUnauthorized(err) || errors.Is(err, dgw.ErrDeauthFrame) ||
			(err != nil && strings.Contains(err.Error(), "status code 4")) {
			totals.report(log, "refused")
			return
		}
		if updates != nil {
			select {
			case updates <- PresenceUpdate{Full: true}:
			case <-ctx.Done():
				return
			}
			if time.Since(started) > 5*time.Minute {
				attempt = 0
			}
		} else if attempt >= 2 {
			return
		}
		totals.report(log, "retry")
		select {
		case <-ctx.Done():
			return
		case <-time.After((15 * time.Second) << min(attempt, 5)):
		}
	}
}
