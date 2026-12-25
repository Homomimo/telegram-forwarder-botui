package forwarder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func TestReceiptIDsUseRandomIDInsteadOfResponseOrder(t *testing.T) {
	updates := &tg.Updates{Updates: []tg.UpdateClass{
		&tg.UpdateMessageID{ID: 703, RandomID: 13},
		&tg.UpdateMessageID{ID: 701, RandomID: 11},
		&tg.UpdateMessageID{ID: 702, RandomID: 12},
	}}
	ids, err := receiptIDs(updates, []int64{11, 12, 13})
	if err != nil || !reflect.DeepEqual(ids, []int{701, 702, 703}) {
		t.Fatalf("%v %v", ids, err)
	}
}

func TestReceiptIDsRejectAmbiguousOrIncompleteResponses(t *testing.T) {
	for _, tc := range []struct {
		updates tg.UpdatesClass
		random  []int64
	}{
		{&tg.Updates{}, []int64{11}},
		{&tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateMessageID{ID: 0, RandomID: 11}}}, []int64{11}},
		{&tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateMessageID{ID: 71, RandomID: 11}, &tg.UpdateMessageID{ID: 71, RandomID: 12}}}, []int64{11, 12}},
		{&tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateMessageID{ID: 71, RandomID: 11}, &tg.UpdateMessageID{ID: 72, RandomID: 11}}}, []int64{11}},
		{&tg.UpdateShortSentMessage{ID: 71}, []int64{11, 12}},
	} {
		if ids, err := receiptIDs(tc.updates, tc.random); err == nil {
			t.Fatalf("accepted ambiguous receipt %v", ids)
		}
	}
}

func TestReceiptIDsAcceptDirectShortAndCombinedResponses(t *testing.T) {
	for _, updates := range []tg.UpdatesClass{
		&tg.UpdateShortSentMessage{ID: 71},
		&tg.UpdateShort{Update: &tg.UpdateMessageID{ID: 71, RandomID: 11}},
		&tg.UpdatesCombined{Updates: []tg.UpdateClass{&tg.UpdateMessageID{ID: 71, RandomID: 11}}},
	} {
		ids, err := receiptIDs(updates, []int64{11})
		if err != nil || !reflect.DeepEqual(ids, []int{71}) {
			t.Fatalf("%v %v", ids, err)
		}
	}
}

func TestEmptyCaptionAndEntitiesAreExplicitlySent(t *testing.T) {
	req := &tg.MessagesEditMessageRequest{ID: 71}
	req.SetMessage("")
	req.SetEntities(nil)
	req.SetFlags()
	if message, ok := req.GetMessage(); !ok || message != "" {
		t.Fatal("caption clearing flag missing")
	}
	if entities, ok := req.GetEntities(); !ok || len(entities) != 0 {
		t.Fatal("entity clearing flag missing")
	}
}

type relayTestPool struct{ client *tg.Client }

func (p relayTestPool) Client(context.Context, int) *tg.Client  { return p.client }
func (p relayTestPool) Takeout(context.Context, int) *tg.Client { return p.client }
func (p relayTestPool) Default(context.Context) *tg.Client      { return p.client }
func (p relayTestPool) Close() error                            { return nil }

type relayTestInvoker func(context.Context, bin.Encoder, bin.Decoder) error

func (i relayTestInvoker) Invoke(ctx context.Context, in bin.Encoder, out bin.Decoder) error {
	return i(ctx, in, out)
}

type relayTestElem struct {
	from, to peers.Peer
	msg      *tg.Message
	grouped  bool
}

func (e relayTestElem) Mode() Mode       { return ModeClone }
func (e relayTestElem) From() peers.Peer { return e.from }
func (e relayTestElem) To() peers.Peer   { return e.to }
func (e relayTestElem) Msg() *tg.Message { return e.msg }
func (e relayTestElem) Thread() int      { return 0 }
func (e relayTestElem) AsSilent() bool   { return false }
func (e relayTestElem) AsDryRun() bool   { return false }
func (e relayTestElem) AsGrouped() bool  { return e.grouped }

func TestCaptionEditChecksBothMediaKeysAndSpoiler(t *testing.T) {
	for _, tc := range []struct {
		target           int64
		pair             string
		spoiler, replace bool
	}{
		{9, "", false, false},
		{99, "photo:9:False|photo:99:False", false, false},
		{99, "photo:9:False|photo:99:False", true, true},
		{100, "photo:9:False|photo:99:False", false, true},
		{99, "photo:8:False|photo:99:False", false, true},
	} {
		target := &tg.Message{ID: 71, PeerID: &tg.PeerChannel{ChannelID: 22}, Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: tc.target}}}
		client := tg.NewClient(relayTestInvoker(func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
			switch req := in.(type) {
			case *tg.MessagesGetHistoryRequest:
				out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{target}}
			case *tg.MessagesEditMessageRequest:
				if (req.Media != nil) != tc.replace || req.ID != 71 || req.Message != "new" {
					t.Fatalf("wrong edit: %+v", tc)
				}
				out.(*tg.UpdatesBox).Updates = &tg.Updates{}
			default:
				t.Fatalf("unexpected %T", in)
			}
			return nil
		}))
		manager := peers.Options{}.Build(client)
		msg := &tg.Message{ID: 42, Message: "new", Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: 9}, Spoiler: tc.spoiler}}
		elem := relayTestElem{from: manager.Channel(&tg.Channel{ID: 11}), to: manager.Channel(&tg.Channel{ID: 22}), msg: msg}
		file, err := os.CreateTemp(t.TempDir(), "receipt")
		if err != nil {
			t.Fatal(err)
		}
		r := &Relay{File: file, Actor: 77, EditTarget: 71, MediaPair: tc.pair}
		f := New(Options{Pool: relayTestPool{client}, Relay: r})
		err = f.relayEdit(t.Context(), elem, func(*tg.Message) (tg.InputMediaClass, error) {
			if !tc.replace {
				t.Fatal("caption edit attempted to upload")
			}
			return &tg.InputMediaPhoto{}, nil
		})
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestRelayEditNeverSendsNewMessageAndKeepsTargetID(t *testing.T) {
	for _, media := range []tg.InputMediaClass{nil, &tg.InputMediaPhoto{ID: &tg.InputPhoto{ID: 99}}} {
		editCalls := 0
		client := tg.NewClient(relayTestInvoker(func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
			switch req := in.(type) {
			case *tg.MessagesGetHistoryRequest:
				out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: []tg.MessageClass{&tg.Message{ID: 71, PeerID: &tg.PeerChannel{ChannelID: 22}}}}
			case *tg.MessagesEditMessageRequest:
				editCalls++
				if req.ID != 71 {
					t.Fatal("edited a different target")
				}
				if text, ok := req.GetMessage(); !ok || text != "" {
					t.Fatal("failed to clear caption")
				}
				if media != nil && req.Media != media {
					t.Fatal("replacement media missing")
				}
				out.(*tg.UpdatesBox).Updates = &tg.Updates{}
			default:
				return fmt.Errorf("unexpected RPC (must not send a new post): %T", in)
			}
			return nil
		}))
		manager := peers.Options{}.Build(client)
		msg := &tg.Message{ID: 42, PeerID: &tg.PeerChannel{ChannelID: 11}, Message: ""}
		if media != nil {
			msg.Media = &tg.MessageMediaPhoto{Photo: &tg.PhotoEmpty{ID: 99}}
		}
		elem := relayTestElem{from: manager.Channel(&tg.Channel{ID: 11}), to: manager.Channel(&tg.Channel{ID: 22}), msg: msg}
		path := filepath.Join(t.TempDir(), "receipt.jsonl")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		r := &Relay{File: file, Token: "token", Actor: 777, EditTarget: 71, Members: []int{42}}
		f := New(Options{Pool: relayTestPool{client}, Relay: r})
		err = f.relayEdit(context.Background(), elem, func(*tg.Message) (tg.InputMediaClass, error) { return media, nil })
		file.Close()
		if err != nil || editCalls != 1 {
			t.Fatalf("calls=%d error=%v", editCalls, err)
		}
		data, _ := os.ReadFile(path)
		var receipt relayReceipt
		if err := json.Unmarshal(data, &receipt); err != nil || receipt.Target != 71 || receipt.Operation != "edit" || receipt.Source != 42 {
			t.Fatalf("bad receipt: %s", data)
		}
	}
}

func TestRelayRejectsChangedAlbumOrGroupedEditBeforeSending(t *testing.T) {
	manager := peers.Options{}.Build(tg.NewClient(relayTestInvoker(func(context.Context, bin.Encoder, bin.Decoder) error { t.Fatal("unexpected RPC"); return nil })))
	elem := relayTestElem{from: manager.Channel(&tg.Channel{ID: 11}), to: manager.Channel(&tg.Channel{ID: 22}), msg: &tg.Message{ID: 42}, grouped: true}
	r := &Relay{Members: []int{42, 43}}
	if r.Validate(elem, []*tg.Message{{ID: 42}, {ID: 44}}) == nil {
		t.Fatal("accepted changed album")
	}
	r.Members, r.EditTarget = []int{42}, 71
	if r.Validate(elem, nil) == nil {
		t.Fatal("accepted grouped edit that could recreate an album")
	}
}

func TestRelaySortsAlbumMembersBeforeSending(t *testing.T) {
	manager := peers.Options{}.Build(tg.NewClient(relayTestInvoker(func(context.Context, bin.Encoder, bin.Decoder) error { t.Fatal("unexpected RPC"); return nil })))
	elem := relayTestElem{from: manager.Channel(&tg.Channel{ID: 11}), to: manager.Channel(&tg.Channel{ID: 22}), msg: &tg.Message{ID: 42}, grouped: true}
	group := []*tg.Message{{ID: 44}, {ID: 42}, {ID: 43}}
	r := &Relay{Members: []int{42, 43, 44}}
	if err := r.Validate(elem, group); err != nil {
		t.Fatal(err)
	}
	for i, msg := range group {
		if msg.ID != 42+i {
			t.Fatal("album members are out of source order")
		}
	}
}

type relayTestProgress struct{}

func (relayTestProgress) OnAdd(Elem)                  {}
func (relayTestProgress) OnClone(Elem, ProgressState) {}
func (relayTestProgress) OnDone(Elem, error)          {}

func TestAutomaticRelayClonesAlbumInOneSendAfterPersistingIntent(t *testing.T) {
	for _, mode := range []string{"auto", "force", "expired", "lost", "protected", "protected_channel", "protected_force", "rate"} {
		t.Run(mode, func(t *testing.T) { checkAlbumRoute(t, mode) })
	}
}

func checkAlbumRoute(t *testing.T, mode string) {
	group := make([]*tg.Message, 0, 3)
	for id := 41; id <= 43; id++ {
		photo := &tg.Photo{ID: int64(id), DCID: 1, AccessHash: 88, FileReference: []byte("ref"), Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "m", Size: 4}}}
		media := &tg.MessageMediaPhoto{}
		media.SetPhoto(photo)
		message := &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: 11}, Message: fmt.Sprint(id)}
		message.SetMedia(media)
		message.SetGroupedID(500)
		group = append(group, message)
	}

	dir := t.TempDir()
	intent := filepath.Join(dir, "intent")
	uploads, sends := 0, 0
	var original []int64
	client := tg.NewClient(relayTestInvoker(func(_ context.Context, in bin.Encoder, out bin.Decoder) error {
		switch req := in.(type) {
		case *tg.UploadGetFileRequest:
			file := &tg.UploadFile{Bytes: []byte("data")}
			if req.Offset != 0 {
				file.Bytes = nil
			}
			out.(*tg.UploadFileBox).File = file
		case *tg.UploadSaveFilePartRequest:
			out.(*tg.BoolBox).Bool = &tg.BoolTrue{}
		case *tg.MessagesUploadMediaRequest:
			uploads++
			out.(*tg.MessageMediaBox).MessageMedia = group[(uploads-1)%len(group)].Media
		case *tg.MessagesGetHistoryRequest:
			messages := []tg.MessageClass{group[2], group[1], group[0]}
			if req.Limit == 1 {
				messages = []tg.MessageClass{group[0]}
			}
			out.(*tg.MessagesMessagesBox).Messages = &tg.MessagesMessages{Messages: messages}
		case *tg.MessagesSendMultiMediaRequest:
			sends++
			if mode == "lost" {
				return errors.New("response lost")
			}
			if mode == "rate" {
				return tgerr.New(420, "FLOOD_WAIT_5")
			}
			if mode == "expired" && sends == 1 {
				for _, item := range req.MultiMedia {
					original = append(original, item.RandomID)
				}
				return tgerr.New(400, "FILE_REFERENCE_1_EXPIRED")
			}
			token, err := os.ReadFile(intent)
			if err != nil || string(token) != "album" || len(req.MultiMedia) != len(group) {
				return fmt.Errorf("invalid album send: intent=%q count=%d error=%v", token, len(req.MultiMedia), err)
			}
			var updates []tg.UpdateClass
			for i, item := range req.MultiMedia {
				if len(original) > 0 && item.RandomID != original[i] {
					t.Fatal("changed random ID")
				}
				if item.Message != group[i].Message {
					return fmt.Errorf("album caption out of order: %s", item.Message)
				}
				updates = append(updates, &tg.UpdateMessageID{RandomID: item.RandomID, ID: 100 + group[i].ID})
			}
			out.(*tg.UpdatesBox).Updates = &tg.Updates{Updates: updates}
		default:
			return fmt.Errorf("unexpected RPC %T", in)
		}
		return nil
	}))
	manager := peers.Options{}.Build(client)
	elem := relayTestElem{from: manager.Channel(&tg.Channel{ID: 11}), to: manager.Channel(&tg.Channel{ID: 22}), msg: group[0], grouped: true}
	if mode == "protected_channel" {
		channel := &tg.Channel{ID: 11}
		channel.SetNoforwards(true)
		elem.from = manager.Channel(channel)
	}
	file, err := os.Create(filepath.Join(dir, "album.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	relay := &Relay{File: file, Token: "album", Actor: 77, Members: []int{41, 42, 43},
		IntentPath: filepath.Join(dir, "missing", "intent")}
	f := New(Options{Pool: relayTestPool{client}, Progress: relayTestProgress{}, Threads: 1, Relay: relay})

	if mode == "protected" || mode == "protected_force" {
		group[1].SetNoforwards(true)
	}
	if err := f.forwardMessage(t.Context(), elem, group...); !errors.Is(err, os.ErrNotExist) || sends != 0 {
		t.Fatalf("send proceeded without persisted intent: sends=%d error=%v", sends, err)
	}
	relay.IntentPath = intent
	uploads = 0
	relay.ForceUpload = mode == "force" || mode == "protected_force"
	err = f.forwardMessage(t.Context(), elem, group...)
	if mode == "lost" || mode == "rate" {
		if err == nil || sends != 1 || uploads != 0 {
			t.Fatal("unexpected fallback")
		}
		return
	}
	wantSends, wantUploads := 1, 0
	if mode == "expired" {
		wantSends = 2
	}
	if mode != "auto" {
		wantUploads = len(group)
	}
	if err != nil || sends != wantSends || uploads != wantUploads {
		t.Fatalf("album clone failed: sends=%d uploads=%d error=%v", sends, uploads, err)
	}
	if (mode == "protected" || mode == "protected_channel" || mode == "protected_force") && relay.route != "protected_upload" {
		t.Fatal("protected album did not use the upload route")
	}
}

func TestDocumentReferenceAndFallbackGuards(t *testing.T) {
	doc := &tg.Document{ID: 77, AccessHash: 11, FileReference: []byte("ref")}
	msg := &tg.Message{ID: 42, Media: &tg.MessageMediaDocument{Document: doc, Spoiler: true}}
	r := &Relay{}
	ref, ok := r.reference(msg).(*tg.InputMediaDocument)
	if !ok || !ref.Spoiler || r.keys[42][0] != "document:77:True" {
		t.Fatal("document identity or spoiler lost")
	}
	for _, err := range []error{context.DeadlineExceeded, errors.New("FILE_REFERENCE_EXPIRED"),
		tgerr.New(400, "CHAT_FORWARDS_RESTRICTED"), tgerr.New(403, "CHAT_WRITE_FORBIDDEN"), tgerr.New(420, "SLOWMODE_WAIT_12")} {
		if r.retryReference(err) {
			t.Fatalf("unsafe fallback for %v", err)
		}
	}
	doc.FileReference = nil
	if r.reference(msg) != nil || r.route != "mixed" {
		t.Fatal("missing reference should re-upload only this member")
	}
	expired := tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	if !r.retryReference(expired) || r.retryReference(expired) {
		t.Fatal("fallback must happen exactly once")
	}
}

func TestAutomaticRelayOnlyRecordsExplicitRateLimitAsRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "intent")
	f := New(Options{Relay: &Relay{IntentPath: path, Token: "attempt"}})
	transport := errors.New("response lost")
	if f.relayPublishError(transport) != transport {
		t.Fatal("transport failure changed")
	}
	if _, err := os.Stat(path + ".rejected"); !os.IsNotExist(err) {
		t.Fatalf("unknown send was mistaken for a rejection: %v", err)
	}
	limit := tgerr.New(420, "SLOWMODE_WAIT_45")
	if f.relayPublishError(limit) != limit {
		t.Fatal("explicit rejection changed")
	}
	raw, err := os.ReadFile(path + ".rejected")
	if err != nil {
		t.Fatal(err)
	}
	var marker struct {
		Token string
		Wait  int
		At    int64
		Slow  bool
	}
	if err := json.Unmarshal(raw, &marker); err != nil || marker.Token != "attempt" ||
		marker.Wait != 45 || !marker.Slow || marker.At <= 0 {
		t.Fatalf("invalid rejection marker %s: %v", raw, err)
	}
}
