// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package cmd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"github.com/spf13/cobra"

	"github.com/iyear/tdl/app/forward"
	"github.com/iyear/tdl/core/forwarder"
	"github.com/iyear/tdl/core/relaywatch"
	"github.com/iyear/tdl/core/storage"
	tclientcore "github.com/iyear/tdl/core/tclient"
	"github.com/iyear/tdl/core/util/tutil"
	"github.com/iyear/tdl/pkg/tclient"
)

func NewRelayWatch() *cobra.Command {
	var from, to, state string
	cmd := &cobra.Command{
		Use:     "relay-watch",
		Short:   "Watch and clone one Telegram broadcast channel into another",
		GroupID: groupTools.ID,
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			wake := make(chan struct{}, 1)
			var sourceID atomic.Int64
			opts, err := tOptions(cmd.Context())
			if err != nil {
				return err
			}
			opts.UpdateHandler = telegram.UpdateHandlerFunc(func(_ context.Context, updates tg.UpdatesClass) error {
				if relaySourceChanged(updates, sourceID.Load()) {
					select {
					case wake <- struct{}{}:
					default:
					}
				}
				return nil
			})
			client, err := tclient.New(cmd.Context(), opts, false)
			if err != nil {
				return err
			}
			err = tclientcore.RunWithAuth(cmd.Context(), client, func(ctx context.Context) error {
				manager := peers.Options{Storage: storage.NewPeers(opts.KV)}.Build(client.API())
				self, err := manager.Self(ctx)
				if err != nil {
					return err
				}
				source, err := relayChannel(ctx, manager, from)
				if err != nil {
					return fmt.Errorf("source: %w", err)
				}
				target, err := relayChannel(ctx, manager, to)
				if err != nil {
					return fmt.Errorf("target: %w", err)
				}
				if source.Raw().Left {
					return fmt.Errorf("the TDL account must join the source channel")
				}
				rights, admin := target.Raw().GetAdminRights()
				if !target.Raw().Creator && (!admin || !rights.PostMessages) {
					return fmt.Errorf("the TDL account needs posting rights in the target channel")
				}
				if err := manager.Apply(ctx, nil, []tg.ChatClass{source.Raw(), target.Raw()}); err != nil {
					return err
				}
				route := relaywatch.Route{Actor: self.ID(), Source: source.ID(), Target: target.ID()}
				adapter := &relayTelegram{
					client: client, rpc: client.API(), kv: opts.KV, route: route,
					source: source.InputPeer().(*tg.InputPeerChannel),
				}
				watch, err := relaywatch.Open(state, route, adapter, cmd.ErrOrStderr())
				if err != nil {
					return err
				}
				defer watch.Close()
				sourceID.Store(source.ID())
				fmt.Fprintf(cmd.ErrOrStderr(), "watching Telegram channel %d -> %d\n", source.ID(), target.ID())
				return watch.Run(ctx, wake)
			})
			if cmd.Context().Err() != nil && errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		},
	}
	cmd.Flags().StringVar(&from, "source", "", "Joined broadcast channel username or cached raw ID")
	cmd.Flags().StringVar(&to, "target", "", "Writable broadcast channel username or cached raw ID")
	cmd.Flags().StringVar(&state, "state", "", "Persistent state file dedicated to this route")
	for _, flag := range []string{"source", "target", "state"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	return cmd
}

func relayChannel(ctx context.Context, manager *peers.Manager, name string) (peers.Channel, error) {
	p, err := tutil.GetInputPeer(ctx, manager, name)
	if err != nil {
		return peers.Channel{}, err
	}
	channel, ok := p.(peers.Channel)
	if !ok || !channel.IsBroadcast() {
		return peers.Channel{}, fmt.Errorf("%q must be a broadcast channel", name)
	}
	return channel, nil
}

func relaySourceChanged(updates tg.UpdatesClass, source int64) bool {
	if source == 0 {
		return false
	}
	var list []tg.UpdateClass
	switch u := updates.(type) {
	case *tg.UpdatesTooLong:
		return true
	case *tg.Updates:
		list = u.Updates
	case *tg.UpdatesCombined:
		list = u.Updates
	case *tg.UpdateShort:
		list = []tg.UpdateClass{u.Update}
	}
	for _, update := range list {
		switch u := update.(type) {
		case *tg.UpdateChannelTooLong:
			if u.ChannelID == source {
				return true
			}
		case *tg.UpdateNewChannelMessage:
			if relayMessageChannel(u.Message) == source {
				return true
			}
		}
	}
	return false
}

func relayMessageChannel(message tg.MessageClass) int64 {
	switch m := message.(type) {
	case *tg.Message:
		return tutil.GetPeerID(m.PeerID)
	case *tg.MessageService:
		return tutil.GetPeerID(m.PeerID)
	}
	return 0
}

type relayTelegram struct {
	client *telegram.Client
	rpc    *tg.Client
	kv     storage.Storage
	route  relaywatch.Route
	source *tg.InputPeerChannel
}

func (a *relayTelegram) Baseline(ctx context.Context) (relaywatch.Cursor, error) {
	dialogs, err := a.rpc.MessagesGetPeerDialogs(ctx, []tg.InputDialogPeerClass{
		&tg.InputDialogPeer{Peer: a.source},
	})
	if err != nil {
		return relaywatch.Cursor{}, err
	}
	for _, raw := range dialogs.Dialogs {
		if dialog, ok := raw.(*tg.Dialog); ok && tutil.GetPeerID(dialog.Peer) == a.route.Source {
			if pts, exists := dialog.GetPts(); exists && pts > 0 {
				return relaywatch.Cursor{PTS: pts, Top: dialog.TopMessage}, nil
			}
		}
	}
	return relaywatch.Cursor{}, fmt.Errorf("source dialog did not return a channel cursor")
}

func (a *relayTelegram) Difference(ctx context.Context, current relaywatch.Cursor) (relaywatch.Page, error) {
	res, err := a.rpc.UpdatesGetChannelDifference(ctx, &tg.UpdatesGetChannelDifferenceRequest{
		Channel: &tg.InputChannel{ChannelID: a.source.ChannelID, AccessHash: a.source.AccessHash},
		Filter:  &tg.ChannelMessagesFilterEmpty{},
		Pts:     current.PTS,
		Limit:   100,
	})
	if err != nil {
		return relaywatch.Page{}, err
	}
	page := relaywatch.Page{Cursor: current}
	add := func(message tg.MessageClass) {
		if relayMessageChannel(message) != a.route.Source {
			return
		}
		page.Cursor.Top = max(page.Cursor.Top, message.GetID())
		if m, ok := message.(*tg.Message); ok && m.ID > 0 {
			page.Posts = append(page.Posts, relaywatch.Post{ID: m.ID, Group: m.GroupedID})
		}
	}
	switch d := res.(type) {
	case *tg.UpdatesChannelDifferenceEmpty:
		page.Cursor.PTS, page.More = d.Pts, !d.Final
	case *tg.UpdatesChannelDifference:
		page.Cursor.PTS, page.More = d.Pts, !d.Final
		for _, message := range d.NewMessages {
			add(message)
		}
		for _, raw := range d.OtherUpdates {
			if update, ok := raw.(*tg.UpdateNewChannelMessage); ok {
				add(update.Message)
			}
		}
	case *tg.UpdatesChannelDifferenceTooLong:
		dialog, ok := d.Dialog.(*tg.Dialog)
		if !ok || tutil.GetPeerID(dialog.Peer) != a.route.Source {
			return relaywatch.Page{}, fmt.Errorf("source gap returned an unexpected dialog")
		}
		pts, ok := dialog.GetPts()
		if !ok || pts <= 0 {
			return relaywatch.Page{}, fmt.Errorf("source gap did not return a channel cursor")
		}
		if err := a.history(ctx, current.Top, dialog.TopMessage, add); err != nil {
			return relaywatch.Page{}, err
		}
		page.Cursor.PTS = pts
		page.Cursor.Top = max(current.Top, dialog.TopMessage)
		page.More = true
	default:
		return relaywatch.Page{}, fmt.Errorf("unexpected channel difference %T", d)
	}
	return page, nil
}

func (a *relayTelegram) history(ctx context.Context, after, through int, add func(tg.MessageClass)) error {
	if through <= after {
		return nil
	}
	offset := through + 1
	for {
		result, err := a.rpc.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
			Peer: a.source, OffsetID: offset, Limit: 100,
		})
		if err != nil {
			return err
		}
		history, ok := result.AsModified()
		if !ok {
			return fmt.Errorf("unexpected source history response %T", result)
		}
		messages := history.GetMessages()
		if len(messages) == 0 {
			return nil
		}
		oldest := messages[0].GetID()
		for _, message := range messages {
			id := message.GetID()
			if id > after && id <= through {
				add(message)
			}
			oldest = min(oldest, id)
		}
		if oldest <= after {
			return nil
		}
		if oldest >= offset {
			return fmt.Errorf("source history did not advance from message %d", offset)
		}
		offset = oldest
	}
}

func (a *relayTelegram) Album(ctx context.Context, post relaywatch.Post) ([]int, error) {
	api := a.rpc
	message, err := tutil.GetSingleMessage(ctx, api, a.source, post.ID)
	if err != nil {
		return nil, err
	}
	if message == nil || message.GroupedID != post.Group {
		return nil, fmt.Errorf("source album anchor %d no longer belongs to group %d", post.ID, post.Group)
	}
	messages, err := tutil.GetGroupedMessages(ctx, api, a.source, message)
	if err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(messages))
	for _, message := range messages {
		ids = append(ids, message.ID)
	}
	return ids, nil
}

func (a *relayTelegram) Clone(ctx context.Context, ids []int, path, token string, beforeSend func() error) error {
	return forward.Run(ctx, a.client, a.kv, forward.Options{
		From: []string{fmt.Sprintf("https://t.me/c/%d/%d", a.route.Source, ids[0])},
		To:   strconv.FormatInt(a.route.Target, 10),
		Mode: forwarder.ModeClone, RelayActor: a.route.Actor,
		RelayMembers: ids, RelayReceipt: path, RelayToken: token, RelayBeforeSend: beforeSend,
	})
}
