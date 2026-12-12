// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package cmd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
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
	cmd := &cobra.Command{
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
	cmd.AddCommand(newRelayVerify())
	return cmd
}

// Verify an administrator-specified destination using the actual publishing session.
// Return only matched metadata, never message bodies, credentials or media references.
func newRelayVerify() *cobra.Command {
	var actor, source, target, group int64
	var members []int
	var anchor int
	cmd := &cobra.Command{
		Use: "verify", Short: "Verify existing relay posts without sending messages",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if actor <= 0 || source <= 0 || target <= 0 || source == target ||
				len(members) == 0 || len(members) > 10 || (group == 0) != (len(members) == 1) {
				return fmt.Errorf("invalid relay verification request")
			}
			return tRun(cmd.Context(), func(ctx context.Context, client *telegram.Client, kv storage.Storage) error {
				manager := peers.Options{Storage: storage.NewPeers(kv)}.Build(client.API())
				self, err := manager.Self(ctx)
				if err != nil || self.ID() != actor {
					return fmt.Errorf("cannot confirm original relay publisher")
				}
				sources, err := reviewPosts(ctx, manager, source, members)
				if err != nil {
					return err
				}
				targets, err := reviewPosts(ctx, manager, target, []int{anchor})
				if err != nil {
					return err
				}
				if len(sources) != len(members) || len(targets) != len(members) || sources[0].GroupedID != group {
					return fmt.Errorf("relay album membership changed")
				}
				out := json.NewEncoder(cmd.OutOrStdout())
				for i, src := range sources {
					dst := targets[i]
					if src.ID != members[i] || !matchesReviewPost(src, dst) {
						return fmt.Errorf("relay content or publisher mismatch")
					}
					original, candidate := reviewMedia(src), reviewMedia(dst)
					if original == "" || candidate == "" {
						return fmt.Errorf("unsupported relay media")
					}
					// Python checks media identity against durable per-member receipts.
					if err := out.Encode(map[string]any{
						"actor": self.ID(), "from": source, "to": target, "group": src.GroupedID,
						"source": src.ID, "target": dst.ID, "date": dst.Date,
						"source_key": original, "target_key": candidate,
					}); err != nil {
						return err
					}
				}
				return nil
			})
		},
	}
	cmd.Flags().Int64Var(&actor, "actor", 0, "Original publisher")
	cmd.Flags().Int64Var(&source, "from", 0, "Source channel")
	cmd.Flags().Int64Var(&target, "to", 0, "Destination channel")
	cmd.Flags().IntSliceVar(&members, "members", nil, "Exact source message IDs")
	cmd.Flags().Int64Var(&group, "group", 0, "Original album group, zero for a single post")
	cmd.Flags().IntVar(&anchor, "target", 0, "Existing destination message")
	return cmd
}

func matchesReviewPost(src, dst *tg.Message) bool {
	return dst.Out && src.Message == dst.Message && reflect.DeepEqual(src.Entities, dst.Entities)
}

func reviewMedia(msg *tg.Message) string {
	var kind string
	var id int64
	var spoiler bool
	switch media := msg.Media.(type) {
	case nil, *tg.MessageMediaWebPage:
		if msg.Message != "" && msg.GroupedID == 0 {
			return "text"
		}
	case *tg.MessageMediaPhoto:
		if photo, ok := media.Photo.(*tg.Photo); ok && media.TTLSeconds == 0 {
			kind, id, spoiler = "photo", photo.ID, media.Spoiler
		}
	case *tg.MessageMediaDocument:
		if doc, ok := media.Document.(*tg.Document); ok && media.TTLSeconds == 0 {
			kind, id, spoiler = "document", doc.ID, media.Spoiler
		}
	}
	if id == 0 {
		return ""
	}
	flag := "False"
	if spoiler {
		flag = "True"
	}
	return fmt.Sprintf("%s:%d:%s", kind, id, flag)
}

// Use the same bounded album window as monitor_clone.read_members. An adjacent
// channel post is never a member unless Telegram supplies the same grouped ID.
func reviewPosts(ctx context.Context, manager *peers.Manager, channelID int64, ids []int) ([]*tg.Message, error) {
	const maxID = 1<<31 - 1
	if len(ids) == 0 || len(ids) > 10 {
		return nil, fmt.Errorf("invalid relay member count")
	}
	first, last := ids[0], ids[len(ids)-1]
	if !slices.IsSorted(ids) || first < 1 || last > maxID || last-first > 1000 {
		return nil, fmt.Errorf("invalid relay message range")
	}
	isChannelPost := func(msg *tg.Message) bool {
		peer, ok := msg.PeerID.(*tg.PeerChannel)
		return ok && peer.ChannelID == channelID && msg.Post
	}
	channel, err := tutil.ResolveRelayChannel(ctx, manager, channelID)
	if err != nil || !channel.IsBroadcast() || channel.ID() != channelID {
		return nil, fmt.Errorf("cannot verify relay channel")
	}
	read := func(low, high int) ([]tg.MessageClass, error) {
		request := &tg.ChannelsGetMessagesRequest{Channel: channel.Raw().AsInput()}
		for id := low; id <= high; id++ {
			request.ID = append(request.ID, &tg.InputMessageID{ID: id})
		}
		response, err := manager.API().ChannelsGetMessages(ctx, request)
		if err != nil {
			return nil, err
		}
		messages, ok := response.AsModified()
		if !ok {
			return nil, fmt.Errorf("missing relay channel posts")
		}
		return messages.GetMessages(), nil
	}
	raw, err := read(first, first)
	if err != nil || len(raw) != 1 {
		return nil, fmt.Errorf("missing relay post")
	}
	anchor, ok := raw[0].(*tg.Message)
	if !ok || anchor.ID != first || !isChannelPost(anchor) {
		return nil, fmt.Errorf("invalid relay post")
	}
	if anchor.GroupedID == 0 {
		return []*tg.Message{anchor}, nil
	}
	low, high := max(1, first-100), min(maxID, last+100)
	var posts []*tg.Message
	for start := low; start <= high; start += 100 {
		end := min(start+99, high)
		batch, err := read(start, end)
		if err != nil {
			return nil, err
		}
		for _, raw := range batch {
			msg, ok := raw.(*tg.Message)
			if !ok || msg.GroupedID != anchor.GroupedID {
				continue
			}
			if !isChannelPost(msg) || msg.ID < start || msg.ID > end ||
				(msg.ID == low && low > 1) || (msg.ID == high && high < maxID) {
				return nil, fmt.Errorf("uncertain relay album boundary")
			}
			posts = append(posts, msg)
		}
	}
	slices.SortFunc(posts, func(a, b *tg.Message) int { return a.ID - b.ID })
	if len(posts) < 2 || len(posts) > 10 || !slices.ContainsFunc(posts, func(post *tg.Message) bool { return post.ID == first }) {
		return nil, fmt.Errorf("incomplete relay album")
	}
	for i := 1; i < len(posts); i++ {
		if posts[i-1].ID == posts[i].ID {
			return nil, fmt.Errorf("duplicate relay album member")
		}
	}
	return posts, nil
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
