// Telegram Forwarder Web extension to pinned TDL v0.20.4 (AGPL-3.0).
package relaywatch

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"go.etcd.io/bbolt"
)

type Route struct{ Actor, Source, Target int64 }
type Cursor struct{ PTS, Top int }
type Post struct {
	ID    int
	Group int64
}
type Page struct {
	Cursor Cursor
	Posts  []Post
	More   bool
}

type Telegram interface {
	Baseline(context.Context) (Cursor, error)
	Difference(context.Context, Cursor) (Page, error)
	Album(context.Context, Post) ([]int, error)
	Clone(ctx context.Context, ids []int, receiptPath, token string, beforeSend func() error) error
}

type event struct {
	IDs   []int
	Group int64
	Ready time.Time
	Token string
}

var (
	meta      = []byte("route")
	queue     = []byte("pending")
	finished  = []byte("finished")
	cursorKey = []byte("cursor")
)

type Watch struct {
	db                 *bbolt.DB
	dir                string
	route              Route
	api                Telegram
	log                io.Writer
	quiet, poll, retry time.Duration
}

func Open(path string, route Route, api Telegram, log io.Writer) (*Watch, error) {
	if path == "" {
		return nil, fmt.Errorf("missing state file path")
	}
	if route.Actor <= 0 || route.Source <= 0 || route.Target <= 0 || route.Source == route.Target {
		return nil, fmt.Errorf("invalid relay route")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dir := path + ".receipts"
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := bbolt.Open(path, 0600, &bbolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	w := &Watch{db: db, dir: dir, route: route, api: api, log: log,
		quiet: 3 * time.Second, poll: 10 * time.Second, retry: 10 * time.Second}
	err = db.Update(func(tx *bbolt.Tx) error {
		for _, name := range [][]byte{meta, queue, finished} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		b := tx.Bucket(meta)
		raw, err := json.Marshal(route)
		if err != nil {
			return err
		}
		if previous := b.Get([]byte("v1")); previous != nil && !bytes.Equal(previous, raw) {
			return fmt.Errorf("state belongs to a different Telegram account or route")
		}
		return b.Put([]byte("v1"), raw)
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return w, nil
}

func (w *Watch) Close() error { return w.db.Close() }

func key(post Post) []byte {
	if post.Group != 0 {
		return []byte("album/" + strconv.FormatInt(post.Group, 10))
	}
	return []byte("post/" + strconv.Itoa(post.ID))
}

func put(b *bbolt.Bucket, key []byte, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return b.Put(key, raw)
}

func (w *Watch) cursor() (Cursor, error) {
	var cur Cursor
	err := w.db.View(func(tx *bbolt.Tx) error {
		if raw := tx.Bucket(meta).Get(cursorKey); raw != nil {
			return json.Unmarshal(raw, &cur)
		}
		return nil
	})
	return cur, err
}

// savePage advances the Telegram cursor only after all posts have been stored.
func (w *Watch) savePage(page Page, now time.Time) error {
	var late []int
	err := w.db.Update(func(tx *bbolt.Tx) error {
		pending, done := tx.Bucket(queue), tx.Bucket(finished)
		for _, post := range page.Posts {
			k := key(post)
			var e event
			if raw := done.Get(k); raw != nil {
				if err := json.Unmarshal(raw, &e); err != nil {
					return err
				}
				if slices.Contains(e.IDs, post.ID) {
					continue
				}
				// Reopen the record for review. The previous receipt prevents a send.
				late = append(late, post.ID)
				if err := done.Delete(k); err != nil {
					return err
				}
			} else if raw := pending.Get(k); raw != nil {
				if err := json.Unmarshal(raw, &e); err != nil {
					return err
				}
				if slices.Contains(e.IDs, post.ID) {
					continue
				}
			}
			e.Group = post.Group
			e.IDs = append(e.IDs, post.ID)
			slices.Sort(e.IDs)
			e.Ready = now
			if e.Group != 0 {
				e.Ready = now.Add(w.quiet)
			}
			if err := put(pending, k, e); err != nil {
				return err
			}
		}
		return put(tx.Bucket(meta), cursorKey, page.Cursor)
	})
	if err == nil && len(late) != 0 {
		fmt.Fprintf(w.log, "late members of a sent album require review: %v\n", late)
	}
	return err
}

func (w *Watch) catchUp(ctx context.Context) (bool, error) {
	cur, err := w.cursor()
	if err != nil {
		return false, err
	}
	if cur.PTS == 0 {
		cur, err = w.api.Baseline(ctx)
		if err != nil {
			return false, err
		}
		if cur.PTS <= 0 {
			return false, fmt.Errorf("missing source baseline PTS")
		}
		if err := w.savePage(Page{Cursor: cur}, time.Now()); err != nil {
			return false, err
		}
		fmt.Fprintf(w.log, "source baseline saved: PTS %d, top post %d\n", cur.PTS, cur.Top)
	}
	// Yield between bounded batches so a busy source cannot hide an increasing backlog.
	for range 20 {
		page, err := w.api.Difference(ctx, cur)
		if err != nil {
			return false, err
		}
		if page.Cursor.PTS < cur.PTS || page.Cursor.Top < cur.Top ||
			(page.More && page.Cursor.PTS == cur.PTS && page.Cursor.Top == cur.Top) {
			return false, fmt.Errorf("source difference did not advance from %+v", cur)
		}
		if page.Cursor != cur || len(page.Posts) > 0 {
			if err := w.savePage(page, time.Now()); err != nil {
				return false, err
			}
		}
		cur = page.Cursor
		if !page.More {
			return true, nil
		}
	}
	return false, nil
}

func (w *Watch) pending() ([]event, error) {
	var events []event
	err := w.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(queue).ForEach(func(_, raw []byte) error {
			var e event
			if err := json.Unmarshal(raw, &e); err != nil {
				return err
			}
			if len(e.IDs) == 0 {
				return fmt.Errorf("empty pending event")
			}
			events = append(events, e)
			return nil
		})
	})
	slices.SortFunc(events, func(a, b event) int { return a.IDs[0] - b.IDs[0] })
	return events, err
}

func (w *Watch) saveEvent(k []byte, e event, sent bool) error {
	return w.db.Update(func(tx *bbolt.Tx) error {
		pending := tx.Bucket(queue)
		if !sent {
			return put(pending, k, e)
		}
		if err := put(tx.Bucket(finished), k, e); err != nil {
			return err
		}
		return pending.Delete(k)
	})
}

func (w *Watch) deliver(ctx context.Context, e event, now time.Time) error {
	post := Post{ID: e.IDs[0], Group: e.Group}
	k := key(post)
	deferRetry := func(err error) error {
		fmt.Fprintf(w.log, "posts %v: %v\n", e.IDs, err)
		e.Ready = now.Add(w.retry)
		return w.saveEvent(k, e, false)
	}
	if e.Token == "" {
		if e.Group != 0 {
			previousCount := len(e.IDs)
			ids, err := w.api.Album(ctx, post)
			if err != nil {
				return deferRetry(err)
			}
			// A partial source read cannot shrink the expected membership.
			for _, id := range ids {
				if !slices.Contains(e.IDs, id) {
					e.IDs = append(e.IDs, id)
				}
			}
			slices.Sort(e.IDs)
			if !slices.Equal(ids, e.IDs) || len(ids) < 2 || len(ids) > 10 {
				return deferRetry(fmt.Errorf("waiting for all album members"))
			}
			if len(ids) != previousCount {
				e.Ready = now.Add(w.quiet)
				return w.saveEvent(k, e, false)
			}
		}
		random := make([]byte, 16)
		if _, err := rand.Read(random); err != nil {
			return err
		}
		token := hex.EncodeToString(random)
		path := w.receiptPath(token)
		err := w.api.Clone(ctx, e.IDs, path, token, func() error {
			if e.Token != "" {
				return fmt.Errorf("send already started")
			}
			if e.Group != 0 {
				ids, err := w.api.Album(ctx, post)
				if err != nil {
					return err
				}
				if !slices.Equal(ids, e.IDs) {
					return fmt.Errorf("source album changed while preparing the clone")
				}
			}
			intent := e
			intent.Token = token
			if err := w.saveEvent(k, intent, false); err != nil {
				return err
			}
			e = intent
			return nil
		})
		if e.Token == "" {
			if err == nil {
				err = fmt.Errorf("TDL returned without issuing a send")
			}
			_ = os.Remove(path)
			return deferRetry(err)
		}
		if err != nil {
			fmt.Fprintf(w.log, "send of %v returned: %v\n", e.IDs, err)
		}
	}
	if err := w.checkReceipt(e); err != nil {
		fmt.Fprintf(w.log, "posts %v require review (receipt %s): %v\n", e.IDs, e.Token, err)
		e.Ready = now.Add(time.Minute)
		return w.saveEvent(k, e, false)
	}
	if err := w.saveEvent(k, e, true); err != nil {
		return err
	}
	fmt.Fprintf(w.log, "sent %v\n", e.IDs)
	return nil
}

func (w *Watch) receiptPath(token string) string {
	return filepath.Join(w.dir, token+".jsonl")
}

func (w *Watch) checkReceipt(e event) error {
	file, err := os.Open(w.receiptPath(e.Token))
	if err != nil {
		return err
	}
	defer file.Close()
	dec := json.NewDecoder(file)
	sources, targets := map[int]bool{}, map[int]bool{}
	for {
		var row struct {
			Version          int
			Token, Operation string
			Actor, From, To  int64
			Source, Target   int
		}
		if err := dec.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		if row.Version != 1 || row.Token != e.Token || row.Operation != "send" ||
			row.Actor != w.route.Actor || row.From != w.route.Source || row.To != w.route.Target ||
			!slices.Contains(e.IDs, row.Source) || sources[row.Source] ||
			row.Target <= 0 || targets[row.Target] {
			return fmt.Errorf("invalid receipt row")
		}
		sources[row.Source], targets[row.Target] = true, true
	}
	if len(sources) != len(e.IDs) {
		return fmt.Errorf("incomplete receipt")
	}
	return nil
}

func (w *Watch) Run(ctx context.Context, wake <-chan struct{}) error {
	next := time.NewTimer(0)
	defer next.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-next.C:
		case <-wake:
			next.Stop()
		}
		caughtUp, err := w.catchUp(ctx)
		delay := w.poll
		switch {
		case err != nil:
			fmt.Fprintf(w.log, "source catch-up: %v\n", err)
			delay = w.retry
		case !caughtUp:
			delay = time.Second
		default:
			events, err := w.pending()
			if err != nil {
				return err
			}
			for _, e := range events {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !e.Ready.After(time.Now()) {
					if err := w.deliver(ctx, e, time.Now()); err != nil {
						return err
					}
				}
			}
			events, err = w.pending()
			if err != nil {
				return err
			}
			for _, e := range events {
				delay = min(delay, max(100*time.Millisecond, time.Until(e.Ready)))
			}
		}
		next.Reset(delay)
	}
}
