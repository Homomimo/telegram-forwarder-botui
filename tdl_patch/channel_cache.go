// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package tutil

import (
	"context"

	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/telegram/query"
	"github.com/gotd/td/tg"
)

// ResolveRelayChannel fills the cache for private channels on a fresh TDL login.
func ResolveRelayChannel(ctx context.Context, manager *peers.Manager, id int64) (peers.Channel, error) {
	channel, err := manager.ResolveChannelID(ctx, id)
	if err == nil {
		return channel, nil
	}
	dialogs := query.GetDialogs(manager.API()).BatchSize(100).Iter()
	for dialogs.Next(ctx) {
		if raw, ok := dialogs.Value().Entities.Channel(id); ok {
			if err := manager.Apply(ctx, nil, []tg.ChatClass{raw}); err != nil {
				return peers.Channel{}, err
			}
			return manager.Channel(raw), nil
		}
	}
	if dialogs.Err() != nil {
		return peers.Channel{}, dialogs.Err()
	}
	return peers.Channel{}, err
}
