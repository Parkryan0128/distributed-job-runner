package queue

import (
	"context"

	"github.com/jackc/pgx/v5"
)

type expiredAttempt struct {
	id                   string
	attempt, maxAttempts int
}

func (s *Store) Recover(ctx context.Context) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id::text,attempt,max_attempts FROM jobs WHERE status='running' AND lease_until<=clock_timestamp()
	 ORDER BY lease_until FOR UPDATE SKIP LOCKED LIMIT 100`)
	if err != nil {
		return 0, err
	}
	jobs := make([]expiredAttempt, 0)
	for rows.Next() {
		var j expiredAttempt
		if err := rows.Scan(&j.id, &j.attempt, &j.maxAttempts); err != nil {
			rows.Close()
			return 0, err
		}
		jobs = append(jobs, j)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, j := range jobs {
		if err := recoverAttempt(ctx, tx, j); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(jobs), nil
}

func recoverAttempt(ctx context.Context, tx pgx.Tx, j expiredAttempt) error {
	status := "queued"
	if j.attempt >= j.maxAttempts {
		status = "dead"
	}
	_, err := tx.Exec(ctx, `UPDATE jobs SET status=$2,worker_id=NULL,lease_until=NULL,error='worker lease expired',
		 available_at=CASE WHEN $2='queued' THEN clock_timestamp()+make_interval(secs=>$3) ELSE available_at END,
		 updated_at=clock_timestamp() WHERE id=$1`, j.id, status, RetryDelay(j.attempt).Seconds())
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE attempts SET status='expired',error='worker lease expired',finished_at=clock_timestamp() WHERE job_id=$1 AND number=$2`, j.id, j.attempt)
	return err
}
