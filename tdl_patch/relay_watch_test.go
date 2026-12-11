package cmd

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/iyear/tdl/core/relaywatch"
)

func TestRelaySourceWakeFiltersOtherChannels(t *testing.T) {
	message := func(id int64) tg.UpdateClass {
		return &tg.UpdateNewChannelMessage{Message: &tg.Message{PeerID: &tg.PeerChannel{ChannelID: id}}}
	}
	if !relaySourceChanged(&tg.UpdatesCombined{Updates: []tg.UpdateClass{message(7), message(8)}}, 8) ||
		relaySourceChanged(&tg.UpdateShort{Update: message(7)}, 8) ||
		!relaySourceChanged(&tg.UpdateShort{Update: &tg.UpdateChannelTooLong{ChannelID: 8}}, 8) ||
		!relaySourceChanged(&tg.UpdatesTooLong{}, 8) {
		t.Fatal("source wake did not match channel and gap updates")
	}
}

type relayTestInvoker func(context.Context, bin.Encoder, bin.Decoder) error

func (f relayTestInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	return f(ctx, input, output)
}

func TestRelayTooLongRecoversHistoryAcrossPages(t *testing.T) {
	current := relaywatch.Cursor{PTS: 20, Top: 100}
	peer := &tg.PeerChannel{ChannelID: 8}
	message := func(id int) *tg.Message { return &tg.Message{ID: id, PeerID: peer} }
	album := message(101)
	album.GroupedID = 50
	disconnected := errors.New("history connection lost")
	fail := true
	a := &relayTelegram{route: relaywatch.Route{Source: 8}, source: &tg.InputPeerChannel{ChannelID: 8}}
	a.rpc = tg.NewClient(relayTestInvoker(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		switch req := input.(type) {
		case *tg.UpdatesGetChannelDifferenceRequest:
			if req.Pts != 20 || req.Limit != 100 {
				t.Fatalf("invalid difference request: %v", req)
			}
			d := &tg.Dialog{Peer: peer, TopMessage: 104}
			d.SetPts(25)
			output.(*tg.UpdatesChannelDifferenceBox).ChannelDifference = &tg.UpdatesChannelDifferenceTooLong{
				Dialog: d, Messages: []tg.MessageClass{message(104)},
			}
		case *tg.MessagesGetHistoryRequest:
			var messages []tg.MessageClass
			switch req.OffsetID {
			case 105:
				messages = []tg.MessageClass{message(104), message(103)}
			case 103:
				if fail {
					return disconnected
				}
				messages = []tg.MessageClass{message(102), album, message(100)}
			default:
				t.Fatalf("unexpected history offset: %d", req.OffsetID)
			}
			output.(*tg.MessagesMessagesBox).Messages = &tg.MessagesChannelMessages{Messages: messages}
		default:
			t.Fatalf("unexpected RPC %T", input)
		}
		return nil
	}))
	page, err := a.Difference(t.Context(), current)
	if !errors.Is(err, disconnected) || page.Cursor != (relaywatch.Cursor{}) || len(page.Posts) != 0 {
		t.Fatalf("incomplete history leaked into result: %+v, %v", page, err)
	}
	fail = false
	page, err = a.Difference(t.Context(), current)
	want := []relaywatch.Post{{ID: 104}, {ID: 103}, {ID: 102}, {ID: 101, Group: 50}}
	if err != nil || page.Cursor != (relaywatch.Cursor{PTS: 25, Top: 104}) || !page.More || !slices.Equal(page.Posts, want) {
		t.Fatalf("invalid history recovery: %+v, %v", page, err)
	}
}
