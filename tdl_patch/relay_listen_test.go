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

func TestReviewPostsReadsOnlyCompleteBroadcastAlbums(t *testing.T) {
	post := func(id int) *tg.Message {
		return &tg.Message{ID: id, Post: true, PeerID: &tg.PeerChannel{ChannelID: 11}, GroupedID: 7}
	}
	posts := []*tg.Message{post(201), post(203), post(202)}
	posts[2].GroupedID = 8
	client := tg.NewClient(telegram.InvokeFunc(func(_ context.Context, input bin.Encoder, output bin.Decoder) error {
		switch req := input.(type) {
		case *tg.ChannelsGetChannelsRequest:
			output.(*tg.MessagesChatsBox).Chats = &tg.MessagesChats{Chats: []tg.ChatClass{
				&tg.Channel{ID: 11, Broadcast: true},
			}}
		case *tg.ChannelsGetMessagesRequest:
			if req.Channel.(*tg.InputChannel).ChannelID != 11 || len(req.ID) > 100 {
				return fmt.Errorf("invalid channel or page size")
			}
			result := &tg.MessagesChannelMessages{}
			for _, id := range req.ID {
				for _, msg := range posts {
					if msg.ID == id.(*tg.InputMessageID).ID {
						result.Messages = append(result.Messages, msg)
					}
				}
			}
			output.(*tg.MessagesMessagesBox).Messages = result
		default:
			t.Fatalf("unexpected RPC during read-only verification: %T", req)
		}
		return nil
	}))
	manager := peers.Options{}.Build(client)
	read := func() ([]*tg.Message, error) {
		return reviewPosts(t.Context(), manager, 11, []int{203})
	}
	if got, err := read(); err != nil || !slices.Equal(got, posts[:2]) {
		t.Fatalf("album = %v, error = %v", got, err)
	}
	posts[0].PeerID = &tg.PeerUser{UserID: 11}
	if _, err := read(); err == nil {
		t.Fatal("accepted a different peer in the album")
	}
	posts[0] = post(103)
	if _, err := read(); err == nil {
		t.Fatal("accepted an album touching the search boundary")
	}
	posts = posts[1:]
	if _, err := read(); err == nil {
		t.Fatal("accepted an album with only one visible member")
	}
}

func TestReviewPostRequiresPublisherAndMatchingTextEntities(t *testing.T) {
	src := &tg.Message{Message: "caption", Entities: []tg.MessageEntityClass{&tg.MessageEntityBold{Length: 3}},
		Media: &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: 42}, Spoiler: true}}
	dst := *src
	if matchesReviewPost(src, &dst) {
		t.Fatal("accepted another publisher's post")
	}
	dst.Out = true
	if !matchesReviewPost(src, &dst) || reviewMedia(&dst) != "photo:42:True" {
		t.Fatal("did not preserve verified content and media identity")
	}
	dst.Entities = nil
	if matchesReviewPost(src, &dst) {
		t.Fatal("accepted a different entity list")
	}
	dst.Entities = src.Entities
	dst.Message = "changed"
	dst.Media = &tg.MessageMediaPhoto{Photo: &tg.Photo{ID: 42}, TTLSeconds: 10}
	if matchesReviewPost(src, &dst) || reviewMedia(&dst) != "" {
		t.Fatal("accepted changed text or expiring media")
	}
}
