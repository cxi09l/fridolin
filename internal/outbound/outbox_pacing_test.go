package outbound

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Icewater1337/fridolin/internal/store"
)

type outboxPacingLink struct {
	Link
	started time.Time
	sent    []string
	elapsed []time.Duration
}

func (m *outboxPacingLink) SendMessage(_ context.Context, _ string, text string) error {
	m.sent = append(m.sent, text)
	m.elapsed = append(m.elapsed, time.Since(m.started))
	return nil
}

func TestOutboxPacesPendingParts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		pace      time.Duration
		next      int
		timeout   time.Duration
		wantSent  []string
		wantTimes []time.Duration
	}{
		{name: "new reply", pace: OutboxPace, wantSent: []string{"a", "b", "c"}, wantTimes: []time.Duration{0, OutboxPace, 2 * OutboxPace}},
		{name: "resumed reply", pace: OutboxPace, next: 1, wantSent: []string{"b", "c"}, wantTimes: []time.Duration{0, OutboxPace}},
		{name: "no pacing", wantSent: []string{"a", "b", "c"}, wantTimes: []time.Duration{0, 0, 0}},
		{name: "deadline during pause", pace: OutboxPace, timeout: OutboxPace / 2, wantSent: []string{"a"}, wantTimes: []time.Duration{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := store.Open(filepath.Join(t.TempDir(), "fixture.db"), "ERROR")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			ctx := context.Background()
			row := store.OutboxRow{Chat: "fixture", CreatedAt: time.Now(), Parts: []store.OutboxPart{{Text: "a"}, {Text: "b"}, {Text: "c"}}}
			id, err := s.AddOutbox(ctx, row)
			if err != nil {
				t.Fatal(err)
			}
			if tc.next > 0 {
				if err := s.OutboxSent(ctx, id, tc.next); err != nil {
					t.Fatal(err)
				}
			}
			rows, err := s.PendingOutbox(ctx)
			if err != nil || len(rows) != 1 {
				t.Fatalf("pending rows=%v, err=%v, want one row", rows, err)
			}
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				if tc.timeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.timeout)
					defer cancel()
				}
				link := &outboxPacingLink{started: time.Now()}
				o := NewPausedOutbox(s, func() Link { return link }, tc.pace, nil)
				defer o.Stop()
				err := o.deliver(ctx, &rows[0])
				if tc.timeout > 0 {
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("deliver err=%v, want deadline exceeded", err)
					}
				} else if err != nil {
					t.Error(err)
				}
				if !slices.Equal(link.sent, tc.wantSent) || !slices.Equal(link.elapsed, tc.wantTimes) {
					t.Errorf("sent=%v at %v, want %v at %v", link.sent, link.elapsed, tc.wantSent, tc.wantTimes)
				}
			})
			pending, err := s.PendingOutbox(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if tc.timeout == 0 {
				if len(pending) != 0 {
					t.Fatalf("delivered reply still pending: %v", pending)
				}
			} else if len(pending) != 1 || pending[0].NextPart != tc.next+len(tc.wantSent) {
				t.Fatalf("pending=%v, want saved progress after %d sends", pending, len(tc.wantSent))
			}
		})
	}
}
