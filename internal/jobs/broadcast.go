package jobs

import (
	"context"
	"sync"
	"time"

	"github.com/riverqueue/river"

	jobsv1 "github.com/ogen-app/river-service/gen/jobs/v1"
	"github.com/ogen-app/river-service/internal/queue"
)

// --- marketing broadcasts -------------------------------------------------

// broadcastPageTimeout bounds one dispatch page: a few ogen calls that count
// the audience and answer with up to 500 children.
const broadcastPageTimeout = 2 * time.Minute

// BroadcastDispatchArgs sends one page of a broadcast. ogen answers with a
// send_email child per recipient in the page and the next page while any are
// left; scheduling queues the first page for the broadcast's time.
type BroadcastDispatchArgs struct {
	BroadcastID string `json:"broadcast_id"`
	Cursor      string `json:"cursor,omitempty"`
	RunID       string `json:"run_id"`
}

func (BroadcastDispatchArgs) Kind() string { return "broadcast_dispatch" }

// InsertOpts keep one job per page: a page whose children weren't queued
// runs again and answers with the same page, whose emails' keys stop a
// second send.
func (BroadcastDispatchArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{MaxAttempts: 5, UniqueOpts: river.UniqueOpts{ByArgs: true}}
}

func registerBroadcasts(reg *queue.Registry, d stepDeps) {
	queue.Register(reg, newStepWorker[BroadcastDispatchArgs](d, broadcastPageTimeout), func(m *jobsv1.BroadcastDispatchArgs) BroadcastDispatchArgs {
		return BroadcastDispatchArgs{BroadcastID: m.GetBroadcastId(), Cursor: m.GetCursor(), RunID: m.GetRunId()}
	})
	d.children.build[BroadcastDispatchArgs{}.Kind()] = childOf[BroadcastDispatchArgs]()
	d.children.build[SendEmailArgs{}.Kind()] = childOf[SendEmailArgs]()
}

// pacer spaces calls at least every apart across this replica's workers. A
// nil pacer doesn't wait.
type pacer struct {
	mu    sync.Mutex
	every time.Duration
	next  time.Time
}

// maxPaceWait is the longest a send waits in its attempt for its turn. A
// later turn snoozes the job instead: no attempt is used, and no worker is
// held past its timeout, however low the rate.
const maxPaceWait = 10 * time.Second

// newPacer allows perSecond calls a second; zero or less doesn't pace.
func newPacer(perSecond float64) *pacer {
	if perSecond <= 0 {
		return nil
	}
	return &pacer{every: time.Duration(float64(time.Second) / perSecond)}
}

// take claims the next turn when it comes within maxWait and returns how long
// to wait for it. A turn further off isn't claimed: take returns false and
// how long until it comes, for the caller to come back then.
func (p *pacer) take(maxWait time.Duration) (time.Duration, bool) {
	if p == nil {
		return 0, true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	turn := now
	if p.next.After(now) {
		turn = p.next
	}
	wait := turn.Sub(now)
	if wait > maxWait {
		return wait, false
	}
	p.next = turn.Add(p.every)
	return wait, true
}

// wait claims the next turn and blocks until it, or snoozes the job when the
// turn is more than maxPaceWait away. A wait cut short by ctx keeps its turn
// taken, which only spaces the next ones a little more.
func (p *pacer) wait(ctx context.Context) error {
	wait, ok := p.take(maxPaceWait)
	if !ok {
		return river.JobSnooze(wait)
	}
	return sleep(ctx, wait)
}
