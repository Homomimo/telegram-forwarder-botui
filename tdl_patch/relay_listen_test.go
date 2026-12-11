package cmd

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
)

func TestRelayListenWakesForChannelPostsEditsAndGaps(t *testing.T) {
	updates := &tg.UpdatesCombined{Updates: []tg.UpdateClass{
		&tg.UpdateNewChannelMessage{Message: &tg.Message{PeerID: &tg.PeerChannel{ChannelID: 11}}},
		&tg.UpdateEditChannelMessage{Message: &tg.Message{PeerID: &tg.PeerChannel{ChannelID: 12}}},
		&tg.UpdateNewChannelMessage{Message: &tg.MessageService{PeerID: &tg.PeerChannel{ChannelID: 13}}},
		&tg.UpdateChannelTooLong{ChannelID: 14},
	}}
	if got := listenChangedChannels(updates); !slices.Equal(got, []int64{11, 12, 13, 14}) {
		t.Fatalf("channel wake IDs = %v", got)
	}
	if got := listenChangedChannels(&tg.UpdatesTooLong{}); !slices.Equal(got, []int64{0}) {
		t.Fatalf("global gap wake IDs = %v", got)
	}
}

func TestRelayListenReadsDifferenceForTheSelectedChannel(t *testing.T) {
	client := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		req, ok := input.(*tg.UpdatesGetChannelDifferenceRequest)
		if !ok || req.Pts != 8 {
			return fmt.Errorf("unexpected difference request: %v", input)
		}
		output.(*tg.UpdatesChannelDifferenceBox).ChannelDifference = &tg.UpdatesChannelDifference{
			Pts: 10, Final: true,
			NewMessages: []tg.MessageClass{
				&tg.Message{ID: 21, Post: true, PeerID: &tg.PeerChannel{ChannelID: 11}},
				&tg.Message{ID: 22, Post: true, PeerID: &tg.PeerChannel{ChannelID: 99}},
			},
			OtherUpdates: []tg.UpdateClass{
				&tg.UpdateEditChannelMessage{Pts: 10, Message: &tg.Message{
					ID: 20, Post: true, EditDate: 100, PeerID: &tg.PeerChannel{ChannelID: 11},
				}},
			},
		}
		return nil
	}))
	manager := peers.Options{}.Build(client)
	channels := map[int64]peers.Channel{11: manager.Channel(&tg.Channel{ID: 11, Broadcast: true})}
	page, err := listenQuery(t.Context(), manager, channels, listenRequest{Operation: "difference", Source: 11, PTS: 8})
	want := []listenMessage{{ID: 21}, {ID: 20, Edited: 100, EditPTS: 10}}
	if err != nil || !page.Final || page.PTS != 10 || !slices.Equal(page.Messages, want) {
		t.Fatalf("difference page = %+v, error = %v", page, err)
	}
}
