package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river/rivertype"

	jobrpcv1 "github.com/ogen-app/river-service/gen/jobrpc/v1"
	jobsv1 "github.com/ogen-app/river-service/gen/jobs/v1"
	"github.com/ogen-app/river-service/internal/config"
	"github.com/ogen-app/river-service/internal/queue"
)

// TestBroadcastEmailsGoToTheBulkQueue keeps transactional email on default
// and sends a broadcast's emails on bulk_email.
func TestBroadcastEmailsGoToTheBulkQueue(t *testing.T) {
	if q := (SendEmailArgs{TemplateKey: "welcome"}).InsertOpts().Queue; q != "" {
		t.Errorf("transactional email queue = %q, want the default", q)
	}
	opts := SendEmailArgs{TemplateKey: "broadcast", BroadcastID: "b1"}.InsertOpts()
	if opts.Queue != config.QueueBulkEmail || opts.MaxAttempts != 5 || !opts.UniqueOpts.ByArgs {
		t.Errorf("broadcast email opts = %+v", opts)
	}
}

// TestBroadcastDispatchChildren registers the dispatch and lets it answer
// with send_email children and its next page, the JSON ogen sends.
func TestBroadcastDispatchChildren(t *testing.T) {
	d := stepDeps{ogen: &scriptedSteps{}, actions: &recordingActions{}, children: newChildKinds()}
	reg := queue.NewRegistry()
	registerBroadcasts(reg, d)
	if reg.Len() != 1 {
		t.Fatalf("kinds = %d, want 1", reg.Len())
	}
	args, kind, ok := reg.Args(&jobsv1.EnqueueRequest{Args: &jobsv1.EnqueueRequest_BroadcastDispatch{BroadcastDispatch: &jobsv1.BroadcastDispatchArgs{BroadcastId: "b1", RunId: "r1"}}})
	if !ok || kind != "broadcast_dispatch" || args.(BroadcastDispatchArgs) != (BroadcastDispatchArgs{BroadcastID: "b1", RunID: "r1"}) {
		t.Fatalf("args = %+v, %s, %v", args, kind, ok)
	}

	child, err := d.children.args("send_email", []byte(`{"template_key":"broadcast","email_kind":"marketing","idempotency_key":"broadcast:b1:c1","contact_id":"c1","topic":"product_updates","broadcast_id":"b1"}`))
	if err != nil {
		t.Fatal(err)
	}
	email := child.(SendEmailArgs)
	if email.BroadcastID != "b1" || email.ContactID != "c1" || email.InsertOpts().Queue != config.QueueBulkEmail {
		t.Errorf("send_email child = %+v", email)
	}
	if out := email.proto(); out.GetBroadcastId() != "b1" {
		t.Errorf("the broadcast isn't passed back to ogen: %v", out)
	}
	next, err := d.children.args("broadcast_dispatch", []byte(`{"broadcast_id":"b1","cursor":"c500","run_id":"r1"}`))
	if err != nil || next.(BroadcastDispatchArgs).Cursor != "c500" {
		t.Errorf("next page = %+v, %v", next, err)
	}
}

func TestSendEmailArgsCarryTheBroadcast(t *testing.T) {
	stored, err := json.Marshal(sendEmailArgs(&jobsv1.SendEmailArgs{TemplateKey: "broadcast", BroadcastId: "b1"}))
	if err != nil {
		t.Fatal(err)
	}
	var loaded SendEmailArgs
	if err := json.Unmarshal(stored, &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.proto().GetBroadcastId() != "b1" {
		t.Fatalf("round trip through %s lost the broadcast", stored)
	}
}

// TestBroadcastSendsArePaced sends broadcast emails no faster than the
// pacer allows, and transactional email without waiting.
func TestBroadcastSendsArePaced(t *testing.T) {
	ogen := &fakeEmailJobs{prepare: toSend()}
	mailer := &fakeMailer{id: "m1"}
	w := &sendEmailWorker{ogen: ogen, keys: fakeKeys{key: "re_1"}, mailer: mailer, bulk: newPacer(20)}

	job := emailJob()
	job.Args.BroadcastID = "b1"
	start := time.Now()
	for range 3 {
		if err := w.Work(t.Context(), job); err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(start); took < 90*time.Millisecond {
		t.Errorf("three paced sends at 20/s took %s, want at least 100ms between the first and the third", took)
	}

	start = time.Now()
	if err := w.Work(t.Context(), emailJob()); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 40*time.Millisecond {
		t.Errorf("a transactional email waited %s behind the pacer", took)
	}
	if len(mailer.sent) != 4 {
		t.Errorf("sent %d, want 4", len(mailer.sent))
	}
}

func TestPacerGivesUpWithItsContext(t *testing.T) {
	p := newPacer(1)
	if err := p.wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := p.wait(ctx); err == nil {
		t.Error("a wait past its context's end returned nil")
	}
	if newPacer(0) != nil {
		t.Error("zero per second paces")
	}
}

// TestSlowPaceSnoozes paces at one send per 100 seconds, far longer than an
// attempt lasts: a send whose turn is that far off snoozes until it, without
// claiming the turn, so no attempt is used and no worker waits past its
// timeout.
func TestSlowPaceSnoozes(t *testing.T) {
	p := newPacer(0.01)
	if err := p.wait(t.Context()); err != nil {
		t.Fatalf("the first send waited: %v", err)
	}
	err := p.wait(t.Context())
	snooze, ok := errors.AsType[*rivertype.JobSnoozeError](err)
	if !ok || snooze.Duration < 90*time.Second || snooze.Duration > 100*time.Second {
		t.Fatalf("the second send = %v, want a snooze of about 100s", err)
	}
	if again, _ := errors.AsType[*rivertype.JobSnoozeError](p.wait(t.Context())); again == nil || again.Duration > 100*time.Second {
		t.Errorf("a snoozed send claimed a turn: the next one snoozes %v", again)
	}
}

// TestBroadcastPagesStoreTheirEmails runs two dispatch pages through River:
// the first answers with a full page of emails and the next page, the next
// with the same emails again. River stores each email once, on bulk_email
// with five attempts, and the next page on default.
func TestBroadcastPagesStoreTheirEmails(t *testing.T) {
	ctx := t.Context()
	pool, schema := testSchema(t)
	children := make([]*jobrpcv1.ChildJob, 0, 501)
	for i := range 500 {
		children = append(children, &jobrpcv1.ChildJob{Kind: "send_email", Args: fmt.Appendf(nil,
			`{"template_key":"broadcast","email_kind":"marketing","idempotency_key":"broadcast:b1:c%03d","contact_id":"c%03d","topic":"product_updates","broadcast_id":"b1","vars":{"broadcast_run":"r1"}}`, i, i)})
	}
	page := func(cursor string) []*jobrpcv1.ChildJob {
		if cursor == "" {
			return append(children[:500:500], &jobrpcv1.ChildJob{Kind: "broadcast_dispatch", Args: []byte(`{"broadcast_id":"b1","cursor":"c499","run_id":"r1"}`)})
		}
		return children[:500] // a page that answers with the same emails again
	}
	steps := &scriptedSteps{byKind: func(in *jobrpcv1.StepRequest) *jobrpcv1.StepResponse {
		var args BroadcastDispatchArgs
		_ = json.Unmarshal(in.GetArgs(), &args)
		return &jobrpcv1.StepResponse{Next: &jobrpcv1.StepResponse_Done{Done: &jobrpcv1.StepDone{Enqueue: page(args.Cursor)}}}
	}}
	// Only default is worked, so the emails stay where they were stored.
	cfg := &config.Config{
		RiverSchema: schema, RiverQueues: []string{config.QueueDefault}, DefaultWorkers: 2,
		ShutdownTimeout: time.Minute, RescueStuckJobsAfter: time.Hour,
	}
	reg := queue.NewRegistry()
	d := stepDeps{ogen: steps, actions: &recordingActions{}, children: newChildKinds()}
	registerEmail(reg, &fakeEmailJobs{}, &fakeMaintenance{}, fakeKeys{}, &fakeMailer{}, 0)
	registerBroadcasts(reg, d)
	client, err := queue.NewClient(pool, cfg, reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = client.Stop(stopCtx)
	})
	if _, err := client.Insert(ctx, BroadcastDispatchArgs{BroadcastID: "b1", RunID: "r1"}, nil); err != nil {
		t.Fatal(err)
	}

	table := pgx.Identifier{schema, "river_job"}.Sanitize()
	type row struct {
		kind, queue string
		attempts    int
		n           int
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		var got []row
		rows, err := pool.Query(ctx, `SELECT kind, queue, max_attempts, count(*) FROM `+table+` WHERE kind IN ('broadcast_dispatch', 'send_email') GROUP BY 1, 2, 3 ORDER BY 1, 2`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.kind, &r.queue, &r.attempts, &r.n); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		rows.Close()
		var pages int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE kind = 'broadcast_dispatch' AND state = 'completed'`).Scan(&pages)
		if pages == 2 {
			want := []row{{"broadcast_dispatch", config.QueueDefault, 5, 2}, {"send_email", config.QueueBulkEmail, 5, 500}}
			if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
				t.Fatalf("stored jobs = %+v, want %+v", got, want)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the pages didn't both complete: %+v", got)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
