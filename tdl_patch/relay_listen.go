// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/spf13/cobra"

	"github.com/iyear/tdl/core/storage"
	tclientcore "github.com/iyear/tdl/core/tclient"
	"github.com/iyear/tdl/core/util/tutil"
	"github.com/iyear/tdl/pkg/tclient"
)

type listenRequest struct {
	Serial    int64  `json:"serial"`
	Operation string `json:"operation"`
	Source    int64  `json:"source"`
	PTS       int    `json:"pts"`
	IDs       []int  `json:"ids"`
	Offset    int    `json:"offset"`
}

type listenMessage struct {
	ID      int   `json:"id"`
	Group   int64 `json:"group,omitempty"`
	Date    int   `json:"date"`
	Edited  int   `json:"edited,omitempty"`
	EditPTS int   `json:"edit_pts,omitempty"`
}

type listenPage struct {
	PTS      int             `json:"pts"`
	Final    bool            `json:"final"`
	Top      *int            `json:"top,omitempty"`
	Next     int             `json:"next,omitempty"`
	Messages []listenMessage `json:"messages"`
}

type listenReply struct {
	Serial int64       `json:"serial"`
	Result *listenPage `json:"result,omitempty"`
	Retry  int         `json:"retry,omitempty"`
}

// Resolve the publishing session without registering an update handler.
func NewRelayIdentity() *cobra.Command {
	return &cobra.Command{
		Use:    "relay-identity",
		Short:  "Report the signed-in relay publisher",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return tRun(cmd.Context(), func(ctx context.Context, client *telegram.Client, kv storage.Storage) error {
				manager := peers.Options{Storage: storage.NewPeers(kv)}.Build(client.API())
				self, err := manager.Self(ctx)
				if err != nil {
					return err
				}
				return json.NewEncoder(cmd.OutOrStdout()).Encode(map[string]int64{"actor": self.ID()})
			})
		},
	}
}

func NewRelayListen() *cobra.Command {
	return &cobra.Command{
		Use:    "relay-listen",
		Short:  "Serve channel updates and source message metadata over standard input/output",
		Hidden: true,
		Args:   cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			wake := make(chan int64, 256)
			opts, err := tOptions(cmd.Context())
			if err != nil {
				return err
			}
			opts.ReportFloodWait = true
			opts.UpdateHandler = telegram.UpdateHandlerFunc(func(_ context.Context, updates tg.UpdatesClass) error {
				for _, source := range listenChangedChannels(updates) {
					select {
					case wake <- source:
					default:
					}
				}
				return nil
			})
			client, err := tclient.New(cmd.Context(), opts, false)
			if err != nil {
				return err
			}
			return tclientcore.RunWithAuth(cmd.Context(), client, func(ctx context.Context) error {
				manager := peers.Options{Storage: storage.NewPeers(opts.KV)}.Build(client.API())
				channels := make(map[int64]peers.Channel)
				self, err := manager.Self(ctx)
				if err != nil {
					return err
				}
				out := json.NewEncoder(cmd.OutOrStdout())
				if err := out.Encode(map[string]int64{"ready": self.ID()}); err != nil {
					return err
				}
				requests := make(chan []byte)
				go func() {
					defer close(requests)
					in := bufio.NewScanner(os.Stdin)
					for in.Scan() {
						line := append([]byte(nil), in.Bytes()...)
						select {
						case requests <- line:
						case <-ctx.Done():
							return
						}
					}
				}()
				for {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case source := <-wake:
						if err := out.Encode(map[string]int64{"wake": source}); err != nil {
							return err
						}
					case line, ok := <-requests:
						if !ok {
							return nil
						}
						var request listenRequest
						if err := json.Unmarshal(line, &request); err != nil {
							return fmt.Errorf("invalid relay listener request: %w", err)
						}
						step, cancel := context.WithTimeout(ctx, 12*time.Second)
						page, err := listenQuery(step, manager, channels, request)
						cancel()
						reply := listenReply{Serial: request.Serial}
						if err == nil {
							reply.Result = &page
						} else {
							// Bound the retry without exposing access hashes or account data.
							if wait, limited := tgerr.AsFloodWait(err); limited {
								reply.Retry = max(1, int(wait/time.Second))
							}
						}
						if err := out.Encode(reply); err != nil {
							return err
						}
					}
				}
			})
		},
	}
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

func listenChangedChannels(updates tg.UpdatesClass) []int64 {
	var list []tg.UpdateClass
	switch u := updates.(type) {
	case *tg.UpdatesTooLong:
		return []int64{0}
	case *tg.Updates:
		list = u.Updates
	case *tg.UpdatesCombined:
		list = u.Updates
	case *tg.UpdateShort:
		list = []tg.UpdateClass{u.Update}
	}
	var channels []int64
	for _, raw := range list {
		var id int64
		switch update := raw.(type) {
		case *tg.UpdateNewChannelMessage:
			id = relayMessageChannel(update.Message)
		case *tg.UpdateEditChannelMessage:
			id = relayMessageChannel(update.Message)
		case *tg.UpdateChannelTooLong:
			id = update.ChannelID
		}
		if id > 0 {
			channels = append(channels, id)
		}
	}
	return channels
}

func listenQuery(ctx context.Context, manager *peers.Manager, channels map[int64]peers.Channel, req listenRequest) (listenPage, error) {
	var page listenPage
	if req.Source <= 0 {
		return page, fmt.Errorf("invalid source")
	}
	channel, exists := channels[req.Source]
	if !exists {
		var err error
		channel, err = tutil.ResolveRelayChannel(ctx, manager, req.Source)
		if err != nil {
			return page, err
		}
		if !channel.IsBroadcast() || channel.Raw().Left {
			return page, fmt.Errorf("source must be a joined broadcast channel")
		}
		channels[req.Source] = channel
	}
	api := manager.API()
	input := channel.Raw().AsInput()
	add := func(raw tg.MessageClass, editPTS int) {
		msg, ok := raw.(*tg.Message)
		if ok && relayMessageChannel(msg) == req.Source && msg.Post {
			page.Messages = append(page.Messages, listenMessage{
				ID: msg.ID, Group: msg.GroupedID, Date: msg.Date, Edited: msg.EditDate, EditPTS: editPTS,
			})
		}
	}
	switch req.Operation {
	case "baseline":
		full, err := channel.FullRaw(ctx)
		if err != nil {
			if tg.IsChannelInvalid(err) || tg.IsChannelPrivate(err) {
				delete(channels, req.Source)
			}
			return page, err
		}
		page.PTS = full.Pts
	case "difference":
		response, err := api.UpdatesGetChannelDifference(ctx, &tg.UpdatesGetChannelDifferenceRequest{
			Channel: input, Filter: &tg.ChannelMessagesFilterEmpty{}, Pts: req.PTS, Limit: 100,
		})
		if err != nil {
			return page, err
		}
		switch diff := response.(type) {
		case *tg.UpdatesChannelDifferenceEmpty:
			page.PTS, page.Final = diff.Pts, diff.Final
		case *tg.UpdatesChannelDifferenceTooLong:
			dialog, ok := diff.Dialog.(*tg.Dialog)
			if !ok {
				return page, fmt.Errorf("source snapshot missing dialog")
			}
			peer, ok := dialog.Peer.(*tg.PeerChannel)
			if !ok || peer.ChannelID != req.Source {
				return page, fmt.Errorf("source snapshot returned another channel")
			}
			page.PTS, page.Top, page.Final = dialog.Pts, &dialog.TopMessage, diff.Final
			for _, m := range diff.Messages {
				add(m, 0)
			}
		case *tg.UpdatesChannelDifference:
			page.PTS, page.Final = diff.Pts, diff.Final
			for _, m := range diff.NewMessages {
				add(m, 0)
			}
			for _, u := range diff.OtherUpdates {
				switch update := u.(type) {
				case *tg.UpdateNewChannelMessage:
					add(update.Message, 0)
				case *tg.UpdateEditChannelMessage:
					add(update.Message, update.Pts)
				}
			}
		default:
			return page, fmt.Errorf("unsupported difference response %T", response)
		}
	case "messages":
		if len(req.IDs) == 0 || len(req.IDs) > 240 {
			return page, fmt.Errorf("invalid message range")
		}
		ids := make([]tg.InputMessageClass, 0, len(req.IDs))
		for _, id := range req.IDs {
			if id <= 0 || id >= 1<<31 {
				return page, fmt.Errorf("invalid message ID")
			}
			ids = append(ids, &tg.InputMessageID{ID: id})
		}
		response, err := api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{Channel: input, ID: ids})
		if err != nil {
			return page, err
		}
		messages, ok := response.AsModified()
		if !ok {
			return page, fmt.Errorf("missing messages")
		}
		for _, m := range messages.GetMessages() {
			add(m, 0)
		}
	case "history":
		if req.Offset < 0 || req.Offset >= 1<<31 {
			return page, fmt.Errorf("invalid history offset")
		}
		response, err := api.MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
			Peer: channel.InputPeer(), OffsetID: req.Offset, Limit: 100,
		})
		if err != nil {
			return page, err
		}
		history, ok := response.AsModified()
		if !ok {
			return page, fmt.Errorf("missing history")
		}
		messages := history.GetMessages()
		for _, m := range messages {
			id := m.GetID()
			if id <= 0 || (req.Offset != 0 && id >= req.Offset) {
				continue
			}
			if page.Next == 0 || id < page.Next {
				page.Next = id
			}
			add(m, 0)
		}
		if len(messages) != 0 && page.Next == 0 {
			return page, fmt.Errorf("history cursor did not advance")
		}
	default:
		return page, fmt.Errorf("unknown listener operation")
	}
	return page, nil
}
