// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package forwarder

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/iyear/tdl/core/tmedia"
	"github.com/iyear/tdl/core/util/tutil"
)

// Relay records only API-confirmed results. No history/time-window matching.
type Relay struct {
	File        *os.File
	Token       string
	Actor       int64
	EditTarget  int
	Members     []int
	IntentPath  string
	Publisher   *tg.Client
	ForceUpload bool
	protected   bool
	MediaPair   string
	keys        map[int][2]string
	route       string
	fallback    bool
}

func RelayMediaKey(msg *tg.Message) string {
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

func (r *Relay) recordMedia(source, target *tg.Message) {
	if r.keys == nil {
		r.keys = make(map[int][2]string)
	}
	r.keys[source.ID] = [2]string{RelayMediaKey(source), RelayMediaKey(target)}
}

func (r *Relay) reference(msg *tg.Message) tg.InputMediaClass {
	if r.protected || protectedMessage(msg) {
		r.route = "protected_upload"
		return nil
	}
	if r.ForceUpload {
		r.route = "upload"
		return nil
	}
	if r.fallback {
		return nil
	}
	media, ok := tmedia.ConvInputMedia(msg.Media)
	if ok {
		switch m := media.(type) {
		case *tg.InputMediaPhoto:
			id, valid := m.ID.(*tg.InputPhoto)
			ok = valid && id.ID != 0 && id.AccessHash != 0 && len(id.FileReference) != 0
		case *tg.InputMediaDocument:
			id, valid := m.ID.(*tg.InputDocument)
			ok = valid && id.ID != 0 && id.AccessHash != 0 && len(id.FileReference) != 0
		default:
			ok = false
		}
	}
	if !ok {
		if r.route == "reference" || r.route == "mixed" {
			r.route = "mixed"
		} else {
			r.route = "missing_reference"
		}
		return nil
	}
	if r.route == "" {
		r.route = "reference"
	} else if r.route == "missing_reference" {
		r.route = "mixed"
	}
	r.recordMedia(msg, msg)
	return media
}

// Only a typed, definitive rejection can permit one more publication attempt.
func (r *Relay) retryReference(err error) bool {
	if r == nil || err == nil || r.ForceUpload || r.fallback || (r.route != "reference" && r.route != "mixed") {
		return false
	}
	rpc, ok := tgerr.As(err)
	if !ok || rpc.Code != 400 || !rpc.IsOneOf("FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_INVALID", "FILEREF_UPGRADE_NEEDED") {
		return false
	}
	r.fallback = true
	r.route = "rejected_reference"
	return true
}

func (f *Forwarder) relayPublishClient(ctx context.Context, elem Elem) *tg.Client {
	if relay := f.opts.Relay; relay != nil && relay.Publisher != nil {
		return relay.Publisher
	}
	return f.forwardClient(ctx, elem)
}

func (f *Forwarder) relayPublishError(sendErr error) error {
	relay := f.opts.Relay
	if relay == nil || relay.IntentPath == "" {
		return sendErr
	}
	rpc, ok := tgerr.As(sendErr)
	if !ok || (rpc.Type != "FLOOD_WAIT" && rpc.Type != "FLOOD_PREMIUM_WAIT" && rpc.Type != "SLOWMODE_WAIT") {
		return sendErr
	}
	file, err := os.OpenFile(relay.IntentPath+".rejected", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return sendErr
	}
	defer file.Close()
	if json.NewEncoder(file).Encode(map[string]any{"token": relay.Token, "wait": rpc.Argument,
		"at": time.Now().Unix(), "slow": rpc.Type == "SLOWMODE_WAIT"}) == nil {
		_ = file.Sync()
	}
	return sendErr
}

func (f *Forwarder) relayCheckAlbum(ctx context.Context, elem Elem) error {
	relay := f.opts.Relay
	if relay == nil {
		return nil
	}
	if relay.IntentPath != "" {
		if relay.EditTarget == 0 && len(relay.Members) > 1 {
			api := f.opts.Pool.Default(ctx)
			peer := elem.From().InputPeer()
			anchor, err := tutil.GetSingleMessage(ctx, api, peer, elem.Msg().ID)
			if err != nil {
				return err
			}
			if anchor == nil {
				return fmt.Errorf("album anchor is no longer available")
			}
			current, err := tutil.GetGroupedMessages(ctx, api, peer, anchor)
			if err != nil {
				return err
			}
			if err := relay.Validate(elem, current); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *Forwarder) relayBeforeSend(ctx context.Context, elem Elem) error {
	if err := f.relayCheckAlbum(ctx, elem); err != nil {
		return err
	}
	if relay := f.opts.Relay; relay != nil && relay.IntentPath != "" {
		file, err := os.OpenFile(relay.IntentPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return err
		}
		defer file.Close()
		if _, err := file.WriteString(relay.Token); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
		// Sync the directory entry before a Linux publisher can issue an RPC.
		if runtime.GOOS != "windows" {
			dir, err := os.Open(filepath.Dir(relay.IntentPath))
			if err != nil {
				return err
			}
			defer dir.Close()
			return dir.Sync()
		}
	}
	return nil
}

type relayReceipt struct {
	Version   int    `json:"version"`
	Token     string `json:"token"`
	Actor     int64  `json:"actor"`
	From      int64  `json:"from"`
	To        int64  `json:"to"`
	Source    int    `json:"source"`
	Target    int    `json:"target"`
	Operation string `json:"operation"`
	Route     string `json:"route,omitempty"`
	SourceKey string `json:"source_key,omitempty"`
	TargetKey string `json:"target_key,omitempty"`
}

func (r *Relay) Validate(elem Elem, grouped []*tg.Message) error {
	r.protected = protectedDialog(elem.From()) || protectedMessage(elem.Msg())
	if elem.AsDryRun() || elem.Mode() != ModeClone || elem.From().ID() == elem.To().ID() {
		return fmt.Errorf("relay requires a real clone to a different channel")
	}
	if _, ok := elem.From().InputPeer().(*tg.InputPeerChannel); !ok {
		return fmt.Errorf("relay source must be a channel")
	}
	if _, ok := elem.To().InputPeer().(*tg.InputPeerChannel); !ok {
		return fmt.Errorf("relay destination must be a channel")
	}
	if _, isAlbum := elem.Msg().GetGroupedID(); r.EditTarget == 0 && r.IntentPath != "" && isAlbum && len(grouped) < 2 {
		return fmt.Errorf("automatic relay requires complete album membership")
	}
	ids := []int{elem.Msg().ID}
	if len(grouped) > 0 {
		sort.Slice(grouped, func(i, j int) bool { return grouped[i].ID < grouped[j].ID })
		ids = nil
		for _, m := range grouped {
			if protectedMessage(m) {
				r.protected = true
			}
			ids = append(ids, m.ID)
		}
	}
	sort.Ints(ids)
	expected := append([]int(nil), r.Members...)
	sort.Ints(expected)
	if len(ids) == 0 || len(ids) > 10 || len(ids) != len(expected) {
		return fmt.Errorf("relay album membership changed")
	}
	for i, id := range ids {
		if id <= 0 || id != expected[i] || (i > 0 && id == ids[i-1]) {
			return fmt.Errorf("relay source IDs do not match the event")
		}
	}
	if r.EditTarget != 0 && (r.EditTarget < 0 || r.EditTarget >= 1<<31 || len(ids) != 1 || elem.AsGrouped()) {
		// Edits must explicitly use --single; never recreate an album.
		return fmt.Errorf("relay edit requires exactly one message with --single")
	}
	return nil
}

func receiptIDs(updates tg.UpdatesClass, random []int64) ([]int, error) {
	if short, ok := updates.(*tg.UpdateShortSentMessage); ok && len(random) == 1 && short.ID > 0 {
		return []int{short.ID}, nil
	}
	var list []tg.UpdateClass
	switch u := updates.(type) {
	case *tg.Updates:
		list = u.Updates
	case *tg.UpdatesCombined:
		list = u.Updates
	case *tg.UpdateShort:
		list = []tg.UpdateClass{u.Update}
	default:
		return nil, fmt.Errorf("unsupported receipt response %T", updates)
	}
	byRandom := map[int64]int{}
	for _, update := range list {
		if u, ok := update.(*tg.UpdateMessageID); ok {
			if previous, exists := byRandom[u.RandomID]; exists && previous != u.ID {
				return nil, fmt.Errorf("conflicting random_id receipt")
			}
			byRandom[u.RandomID] = u.ID
		}
	}
	ids := make([]int, len(random))
	seen := map[int]bool{}
	for i, randID := range random {
		id := byRandom[randID]
		if randID == 0 || id <= 0 || seen[id] {
			return nil, fmt.Errorf("incomplete API receipts")
		}
		ids[i], seen[id] = id, true
	}
	return ids, nil
}

func (r *Relay) Write(elem Elem, sources, targets []int, operation string) error {
	if r.File == nil || r.Actor <= 0 || len(sources) != len(targets) || len(sources) == 0 {
		return fmt.Errorf("invalid relay receipt sink")
	}
	for i, source := range sources {
		if source <= 0 || targets[i] <= 0 {
			return fmt.Errorf("invalid relay message ID")
		}
		v := relayReceipt{Version: 1, Token: r.Token, Actor: r.Actor, From: elem.From().ID(),
			To: elem.To().ID(), Source: source, Target: targets[i], Operation: operation, Route: r.route}
		v.SourceKey, v.TargetKey = r.keys[source][0], r.keys[source][1]
		if v.Route == "" {
			switch elem.Msg().Media.(type) {
			case nil, *tg.MessageMediaWebPage:
				v.Route = "text"
			default:
				v.Route = "copy"
			}
		}
		if err := json.NewEncoder(r.File).Encode(v); err != nil {
			return err
		}
	}
	return r.File.Sync()
}

func (f *Forwarder) relaySent(elem Elem, updates tg.UpdatesClass, sources []int, random []int64) error {
	if f.opts.Relay == nil {
		return nil
	}
	ids, err := receiptIDs(updates, random)
	if err != nil {
		return err
	}
	return f.opts.Relay.Write(elem, sources, ids, "send")
}

func (f *Forwarder) relayEdit(ctx context.Context, elem Elem, convert func(*tg.Message) (tg.InputMediaClass, error)) error {
	r := f.opts.Relay
	msg := elem.Msg()
	client := f.forwardClient(ctx, elem)
	target, err := tutil.GetSingleMessage(ctx, client, elem.To().InputPeer(), r.EditTarget)
	if err != nil {
		return fmt.Errorf("read edit target: %w", err)
	}
	req := &tg.MessagesEditMessageRequest{Peer: elem.To().InputPeer(), ID: r.EditTarget}
	if target == nil || target.ID != r.EditTarget {
		return fmt.Errorf("edit target is unavailable")
	}
	req.SetMessage(msg.Message)
	req.SetEntities(msg.Entities)
	switch msg.Media.(type) {
	case nil, *tg.MessageMediaWebPage:
		switch target.Media.(type) {
		case nil, *tg.MessageMediaWebPage:
		default:
			return fmt.Errorf("cannot remove existing target media by editing")
		}
	case *tg.MessageMediaPhoto, *tg.MessageMediaDocument:
		sourceKey, targetKey := RelayMediaKey(msg), RelayMediaKey(target)
		if sourceKey != "" && targetKey != "" && (sourceKey == targetKey || r.MediaPair == sourceKey+"|"+targetKey) {
			r.recordMedia(msg, target)
			r.route = "caption"
			break
		}
		media, e := convert(msg)
		if e != nil {
			return e
		}
		req.SetMedia(media)
	default:
		return fmt.Errorf("unsupported edit media %T", msg.Media)
	}
	req.SetFlags()
	if err := f.relayBeforeSend(ctx, elem); err != nil {
		return err
	}
	_, err = f.relayPublishClient(ctx, elem).MessagesEditMessage(ctx, req)
	if r.retryReference(err) {
		media, convertErr := convert(msg)
		if convertErr != nil {
			return convertErr
		}
		req.SetMedia(media)
		_, err = f.relayPublishClient(ctx, elem).MessagesEditMessage(ctx, req)
	}
	if err != nil && !tgerr.Is(err, "MESSAGE_NOT_MODIFIED") {
		return fmt.Errorf("edit existing message: %w", f.relayPublishError(err))
	}
	return r.Write(elem, []int{msg.ID}, []int{r.EditTarget}, "edit")
}
