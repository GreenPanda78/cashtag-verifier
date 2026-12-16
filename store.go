package main

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type store struct {
	db      *pgxpool.Pool
	spacing time.Duration
}

// One atomic admission per slot across all replicas. A crashed worker's
// lease expires without losing the job or allowing its late result to win.
func (s store) claim(ctx context.Context) (binding, bool, error) {
	var b binding
	err := s.db.QueryRow(ctx, `
 WITH gate AS MATERIALIZED (
    SELECT singleton FROM provider_gate
    WHERE next_slot<=clock_timestamp() AND paused_until<=clock_timestamp()
    FOR UPDATE SKIP LOCKED
 ), candidate AS (
    SELECT binding_id FROM bindings
    WHERE EXISTS (SELECT 1 FROM gate) AND due_at<=now()
      AND (lease_until IS NULL OR lease_until<=now())
    ORDER BY due_at,binding_id LIMIT 1 FOR UPDATE SKIP LOCKED
 ), admitted AS (
    UPDATE provider_gate SET next_slot=clock_timestamp()+$1::interval
    WHERE singleton IN (SELECT singleton FROM gate) AND EXISTS(SELECT 1 FROM candidate)
    RETURNING singleton
 )
 UPDATE bindings b SET lease_until=clock_timestamp()+$2::interval,fence=fence+1
 FROM candidate c,admitted WHERE b.binding_id=c.binding_id
 RETURNING b.binding_id::text,handle,coalesce(customer_id,''),state,version,fence,attempts,
    coalesce(now()-mismatch_at BETWEEN $3::interval AND interval '2 hours',false)`,
		s.spacing, lease, confirmationDelay).Scan(&b.ID, &b.Handle, &b.Customer, &b.State, &b.Version, &b.Fence, &b.Attempts, &b.Confirmable)
	if errors.Is(err, pgx.ErrNoRows) {
		return binding{}, false, nil
	}
	return b, err == nil, err
}

// Keep result, next run and review notification atomic. Pauses protect the
// whole client even when this particular link changed under us.
func (s store) finish(ctx context.Context, b binding, r result, d decision) (bool, error) {
	var applied bool
	err := s.db.QueryRow(ctx, `
 WITH pause AS (
   UPDATE provider_gate SET
      failures=CASE WHEN $3 IN ('transport','service') THEN least(5,failures+1) ELSE 0 END,
      paused_until=greatest(paused_until,clock_timestamp()+$1::interval,
         CASE WHEN $3 IN ('transport','service') AND failures>=4 THEN clock_timestamp()+interval '1 minute' END)
   WHERE $3 NOT IN ('needs_link','invalid_format')
 ), saved AS (
   UPDATE bindings SET state=$2,reason=$3,attempts=$4,checked_at=now(),
      verified_at=CASE WHEN $3='match' THEN now() ELSE verified_at END,
      mismatch_at=CASE WHEN $3='mismatch' THEN now() WHEN $3='match' THEN NULL ELSE mismatch_at END,
      due_at=CASE WHEN $5::interval>interval '0' THEN now()+$5::interval END,
      lease_until=NULL,revision=revision+CASE WHEN state<>$2 THEN 1 ELSE 0 END
   WHERE binding_id=$6 AND version=$7 AND fence=$8 AND lease_until>clock_timestamp()
   RETURNING binding_id,version,revision,state,reason
 ), queued AS (
   INSERT INTO outbox(binding_id,version,revision,state,reason)
   SELECT binding_id,version,revision,state,reason FROM saved WHERE state<>$9
 )
 SELECT EXISTS(SELECT 1 FROM saved)`, d.Pause, d.State, r.Reason, d.Attempts, d.Delay, b.ID, b.Version, b.Fence, b.State).Scan(&applied)
	return applied, err
}

type event struct {
	current   bool
	ID        int64     `json:"event_id,string"`
	BindingID string    `json:"binding_id"`
	Version   int64     `json:"version,string"`
	Revision  int64     `json:"revision,string"`
	State     string    `json:"state"`
	Reason    string    `json:"reason"`
	Created   time.Time `json:"created_at"`
}

// No row lock during network I/O. The incremented attempt fences a delayed
// acknowledgement. Consumers must still tolerate duplicates and stale events.
func (s store) nextEvent(ctx context.Context) (event, int, error) {
	var e event
	var attempt int
	err := s.db.QueryRow(ctx, `
 WITH candidate AS (
   SELECT event_id FROM outbox WHERE due_at<=now()
   ORDER BY due_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED
 )
 UPDATE outbox o SET due_at=now()+$1::interval,attempts=o.attempts+1
 FROM candidate c,bindings b WHERE o.event_id=c.event_id AND o.binding_id=b.binding_id
 RETURNING o.event_id,o.binding_id::text,o.version,o.revision,o.state,o.reason,o.created_at,o.attempts,
 (o.version=b.version AND o.revision=b.revision)`, lease).Scan(&e.ID, &e.BindingID, &e.Version, &e.Revision, &e.State, &e.Reason, &e.Created, &attempt, &e.current)
	return e, attempt, err
}

func (s store) ack(ctx context.Context, id int64, attempt int, failed bool) error {
	if failed {
		_, err := s.db.Exec(ctx, `UPDATE outbox SET due_at=now()+$3::interval WHERE event_id=$1 AND attempts=$2`, id, attempt, backoff(attempt))
		return err
	}
	_, err := s.db.Exec(ctx, `DELETE FROM outbox WHERE event_id=$1 AND attempts=$2`, id, attempt)
	return err
}
