package tclient

import (
	"context"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func TestListenerReportsSourceFloodWaitBeforeTheRequestDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	var request tg.Invoker = telegram.InvokeFunc(func(context.Context, bin.Encoder, bin.Decoder) error {
		return tgerr.New(420, "FLOOD_WAIT_120")
	})
	middleware := newMiddlewares(ctx, 0, true)
	for i := len(middleware) - 1; i >= 0; i-- {
		request = middleware[i].Handle(request)
	}
	err := request.Invoke(ctx, &tg.UpdatesGetChannelDifferenceRequest{}, &tg.UpdatesChannelDifferenceBox{})
	if wait, ok := tgerr.AsFloodWait(err); !ok || wait != 120*time.Second {
		t.Fatalf("listening lost the explicit flood wait: %v, %s", err, wait)
	}
}
