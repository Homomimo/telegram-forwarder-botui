package relaywatch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

var testRoute = Route{Actor: 1, Source: 2, Target: 3}

type fakeTelegram struct {
	baseline   Cursor
	difference func(Cursor) (Page, error)
	album      func(Post) ([]int, error)
	clone      func([]int, string, string, func() error) error
}

func (f *fakeTelegram) Baseline(context.Context) (Cursor, error) { return f.baseline, nil }
func (f *fakeTelegram) Difference(_ context.Context, c Cursor) (Page, error) {
	return f.difference(c)
}
func (f *fakeTelegram) Album(_ context.Context, post Post) ([]int, error) { return f.album(post) }
func (f *fakeTelegram) Clone(_ context.Context, ids []int, path, token string, start func() error) error {
	return f.clone(ids, path, token, start)
}

func openTest(t *testing.T, path string, api *fakeTelegram) *Watch {
	t.Helper()
	w, err := Open(path, testRoute, api, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

func writeReceipt(ids []int, path, token string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	for _, id := range ids {
		if _, err := fmt.Fprintf(file, `{"version":1,"token":%q,"actor":1,"from":2,"to":3,"source":%d,"target":%d,"operation":"send"}`+"\n", token, id, id+100); err != nil {
			return err
		}
	}
	return file.Sync()
}

func TestWakeSendsImmediatelyWithoutPolling(t *testing.T) {
	initial := make(chan struct{}, 1)
	posts := make(chan []Post, 1)
	sent := make(chan int, 1)
	api := &fakeTelegram{baseline: Cursor{PTS: 1, Top: 10}}
	api.difference = func(c Cursor) (Page, error) {
		select {
		case p := <-posts:
			return Page{Cursor: Cursor{PTS: 2, Top: 11}, Posts: p}, nil
		default:
			select {
			case initial <- struct{}{}:
			default:
			}
			return Page{Cursor: c}, nil
		}
	}
	api.clone = func(ids []int, path, token string, start func() error) error {
		if err := start(); err != nil {
			return err
		}
		if err := writeReceipt(ids, path, token); err != nil {
			return err
		}
		sent <- ids[0]
		return nil
	}
	w := openTest(t, filepath.Join(t.TempDir(), "state.db"), api)
	w.poll = time.Hour
	wake := make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, wake) }()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case <-ctx.Done():
		t.Fatal("baseline did not run")
	case <-initial:
	}
	posts <- []Post{{ID: 11}}
	wake <- struct{}{}
	select {
	case <-ctx.Done():
		t.Fatal("push did not trigger a send")
	case id := <-sent:
		if id != 11 {
			t.Fatalf("unexpected send: %d", id)
		}
	}
}

func TestInterruptedDifferencePersistsPagesAndAlbum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	offline := errors.New("disconnected")
	api := &fakeTelegram{baseline: Cursor{PTS: 10, Top: 100}}
	api.difference = func(c Cursor) (Page, error) {
		if c.PTS == 10 {
			return Page{Cursor: Cursor{11, 101}, Posts: []Post{{101, 90}}, More: true}, nil
		}
		return Page{}, offline
	}
	w := openTest(t, path, api)
	if caughtUp, err := w.catchUp(t.Context()); caughtUp || !errors.Is(err, offline) {
		t.Fatalf("catch-up = %v, %v", caughtUp, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	api.difference = func(c Cursor) (Page, error) {
		if c != (Cursor{11, 101}) {
			t.Fatalf("incorrect resume cursor: %+v", c)
		}
		return Page{Cursor: Cursor{12, 102}, Posts: []Post{{102, 90}, {101, 90}}}, nil
	}
	api.album = func(Post) ([]int, error) { return []int{101}, nil }
	w = openTest(t, path, api)
	if caughtUp, err := w.catchUp(t.Context()); !caughtUp || err != nil {
		t.Fatalf("catch-up = %v, %v", caughtUp, err)
	}
	event := onlyEvent(t, w)
	if err := w.deliver(t.Context(), event, event.Ready); err != nil {
		t.Fatal(err)
	}
	event = onlyEvent(t, w)
	if !slices.Equal(event.IDs, []int{101, 102}) || event.Token != "" {
		t.Fatalf("partial album read changed the queued group: %+v", event)
	}
	api.album = func(Post) ([]int, error) { return []int{101, 102}, nil }
	api.clone = func(ids []int, path, token string, start func() error) error {
		if !slices.Equal(ids, []int{101, 102}) {
			t.Fatalf("clone got %v", ids)
		}
		if err := start(); err != nil {
			return err
		}
		return writeReceipt(ids, path, token)
	}
	if err := w.deliver(t.Context(), event, event.Ready); err != nil {
		t.Fatal(err)
	}
	if events, err := w.pending(); err != nil || len(events) != 0 {
		t.Fatalf("still pending: %v, %v", events, err)
	}
}

func TestAlbumChangingDuringUploadWaitsThenSendsFullGroup(t *testing.T) {
	api := &fakeTelegram{}
	w := openTest(t, filepath.Join(t.TempDir(), "state.db"), api)
	now := time.Now()
	if err := w.savePage(Page{Cursor: Cursor{3, 12}, Posts: []Post{{11, 5}, {12, 5}}}, now); err != nil {
		t.Fatal(err)
	}
	visible := []int{11, 12}
	api.album = func(Post) ([]int, error) { return visible, nil }
	sends := 0
	api.clone = func(ids []int, path, token string, start func() error) error {
		visible = []int{11, 12, 13}
		if err := start(); err != nil {
			return err
		}
		sends++
		return writeReceipt(ids, path, token)
	}
	for range 3 {
		e := onlyEvent(t, w)
		if err := w.deliver(t.Context(), e, e.Ready); err != nil {
			t.Fatal(err)
		}
	}
	if sends != 1 {
		t.Fatalf("expected one full album send, got %d", sends)
	}
}

func TestRestartFinalizesReceiptButDoesNotReplayUncertainSend(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(fmt.Sprint(complete), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.db")
			api := &fakeTelegram{}
			w := openTest(t, path, api)
			page := Page{Cursor: Cursor{3, 12}, Posts: []Post{{ID: 12}}}
			now := time.Now()
			if err := w.savePage(page, now); err != nil {
				t.Fatal(err)
			}
			e := onlyEvent(t, w)
			e.Token = "started-before-crash"
			if err := w.saveEvent(key(page.Posts[0]), e, false); err != nil {
				t.Fatal(err)
			}
			if complete {
				if err := writeReceipt(e.IDs, w.receiptPath(e.Token), e.Token); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			w = openTest(t, path, api)
			if err := w.savePage(page, now); err != nil {
				t.Fatal(err)
			}
			if err := w.deliver(t.Context(), onlyEvent(t, w), now); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			w = openTest(t, path, api)
			if err := w.savePage(page, now); err != nil {
				t.Fatal(err)
			}
			events, err := w.pending()
			if err != nil || (complete && len(events) != 0) ||
				(!complete && (len(events) != 1 || events[0].Token != e.Token)) {
				t.Fatalf("unexpected state after restart: %v, %v", events, err)
			}
		})
	}
}

func onlyEvent(t *testing.T, w *Watch) event {
	t.Helper()
	events, err := w.pending()
	if err != nil || len(events) != 1 {
		t.Fatalf("pending = %v, %v", events, err)
	}
	return events[0]
}
