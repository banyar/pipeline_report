package main

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// States that pause a run on purpose while the retry worker backs off; they
// are "retrying", never "stuck".
const retryStates = `'CPE_FETCH_RETRY_SCHEDULED','KAFKA_PUBLISH_RETRY_SCHEDULED'`

// ticketCompletedStates are the runs whose RT update succeeded: rtutil
// writes TICKET_COMPLETED, and a succeeded BCS result moves the run on to
// FULLY_COMPLETED (rtdatacore >= v1.1.21). COMPLETED is the state rows had
// before that and is kept so older days still count.
const ticketCompletedStates = `'TICKET_COMPLETED','FULLY_COMPLETED','COMPLETED'`

// finishedStates are the terminal states reached after the API accepted the
// run - the denominator of the success rate. NORMALIZE_FAILED is legacy data.
const finishedStates = ticketCompletedStates + `,'SKIPPED','CONSUME_VALIDATION_FAILED','FAILED_PERMANENT','CPE_NOT_FOUND','RT_UPDATE_FAILED','NORMALIZE_FAILED'`

// classifiedTerminal is every terminal state some bucket counts. A finished
// run outside it is "unclassified" (Q4): a new state was added to rtdatacore
// without updating this report.
const classifiedTerminal = finishedStates + `,'NOT_ELIGIBLE','ALREADY_PROCESSED','API_REJECTED','API_UNREACHABLE'`

// Card conditions on pipeline_runs pr. The summary counts and the case lists
// both use these, so a card's number and the list it opens cannot disagree.
// The kept-in-NOC ones take the NOC queue name twice.
const (
	condSuccess     = `pr.current_state IN (` + ticketCompletedStates + `)`
	condRemote      = condSuccess + ` AND pr.is_remote_resolved = 1`
	condNotRemote   = condSuccess + ` AND COALESCE(pr.is_remote_resolved, 0) = 0`
	condInNOC       = `TRIM(pr.before_queue) = ? AND TRIM(pr.target_queue) = ?`
	condKeptInNOC   = condNotRemote + ` AND ` + condInNOC
	condTransferred = condNotRemote + ` AND NOT COALESCE(` + condInNOC + `, FALSE)`
	condBCSOK       = condRemote + ` AND pr.is_bcs_success = 1`
	// A skipped BCS job (no command sent) also has is_bcs_success = 0, as the
	// channel is unchanged; noc_automation records its bcs_status_message as
	// "Skipped" or "Skipped (<reason>)" (helpers.BCSSkippedPrefix). AC42
	// counts it apart from a failure.
	condBCSSkippedMsg = `COALESCE(pr.bcs_status_message, '') LIKE 'Skipped%'`
	condBCSFailed     = condRemote + ` AND pr.is_bcs_success = 0 AND NOT ` + condBCSSkippedMsg
	condBCSSkipped    = condRemote + ` AND pr.is_bcs_success = 0 AND ` + condBCSSkippedMsg
	// BCS job queued at Peppermint (rtutil stored its job_id) with no result
	// yet: the webhook or rt-external-api's status poll fills it in later.
	condBCSPending = condRemote + ` AND COALESCE(pr.ref_bcs_process_id, '') <> '' AND pr.is_bcs_success IS NULL`
	// Remote resolved but BCS was never sent: no job and no result (e.g. a
	// message from before run_id existed). With BCS ok, failed and pending it
	// accounts for every remote resolved run.
	condBCSNotSent  = condRemote + ` AND COALESCE(pr.ref_bcs_process_id, '') = '' AND pr.is_bcs_success IS NULL`
	condNotEligible = `pr.current_state IN ('NOT_ELIGIBLE','ALREADY_PROCESSED')`
	// Validation failed + API error + failed, whatever the http_status.
	condManualCheck = `pr.current_state IN ('API_REJECTED','API_UNREACHABLE','CONSUME_VALIDATION_FAILED',
	                   'FAILED_PERMANENT','NORMALIZE_FAILED','CPE_NOT_FOUND','RT_UPDATE_FAILED')`
)

// Window is "today" plus the instant every count and age is measured at, so
// the summary and the live list of one refresh agree with each other.
type Window struct {
	Start, End, Now time.Time
	StuckBefore     time.Time
	StuckMinutes    int
	// NOCQueue is the queue name a successful run counts as "kept in NOC"
	// for, when both its before_queue and target_queue are it.
	NOCQueue string
}

func NewWindow(now time.Time, stuckMinutes int) Window {
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	return Window{
		Start:        start,
		End:          start.AddDate(0, 0, 1),
		Now:          now,
		StuckBefore:  now.Add(-time.Duration(stuckMinutes) * time.Minute),
		StuckMinutes: stuckMinutes,
	}
}

type Store struct {
	db     *sql.DB
	logSQL bool
}

// querier is satisfied by *sql.DB and *sql.Tx.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Snapshot runs fn in one read-only REPEATABLE READ transaction, so the
// summary counts and the live rows of one response come from the same
// snapshot (a run finishing between the two queries cannot make them
// disagree), and the report can never write.
func (s *Store) Snapshot(ctx context.Context, fn func(q querier) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("begin read-only transaction: %w", err)
	}
	defer tx.Rollback()
	if s.logSQL {
		return fn(sqlLogger{tx})
	}
	return fn(tx)
}

// Summary is Q1 of pipeline-daily-report-v2.md.
type Summary struct {
	Received          int `json:"received"`
	NotEligible       int `json:"not_eligible"`
	InProgress        int `json:"in_progress"`
	Retrying          int `json:"retrying"`
	Stuck             int `json:"stuck"`
	Success           int `json:"success"`
	RemoteResolved    int `json:"remote_resolved"`
	NotRemoteResolved int `json:"not_remote_resolved"`
	KeptInNOC         int `json:"kept_in_noc"`
	BCSOK             int `json:"bcs_ok"`
	BCSFailed         int `json:"bcs_failed"`
	BCSSkipped        int `json:"bcs_skipped"`
	BCSPending        int `json:"bcs_pending"`
	BCSNotSent        int `json:"bcs_not_sent"`
	Finished          int `json:"finished"`
	ValidationAPI400  int `json:"validation_api_400"`
	ValidationRTUtil  int `json:"validation_rtutil"`
	APIError409       int `json:"api_error_409"`
	APIErrorOther     int `json:"api_error_other"`
	APIUnreachable    int `json:"api_unreachable"`
	FailedPermanent   int `json:"failed_permanent"`
	CPENotFound       int `json:"cpe_not_found"`
	RTUpdateFailed    int `json:"rt_update_failed"`
	Skipped           int `json:"skipped"`
	Unclassified      int `json:"unclassified"`
}

// rejectedStatus joins each of today's API_REJECTED runs to the http_status
// of its api_rejected transition row. AppendEvent-style rows (to_state left
// at the run's current state) are excluded by the to_state filter.
const rejectedStatus = `
  LEFT JOIN (
    SELECT e.run_id, MAX(CAST(JSON_VALUE(e.detail, '$.http_status') AS UNSIGNED)) AS http_status
    FROM pipeline_runs p
    JOIN pipeline_run_events e
      ON e.run_id = p.run_id AND e.to_state = 'API_REJECTED' AND e.event = 'api_rejected'
    WHERE p.created_at >= ? AND p.created_at < ?
      AND p.current_state = 'API_REJECTED'
    GROUP BY e.run_id
  ) rej ON rej.run_id = pr.run_id`

const summaryQuery = `
SELECT
  COUNT(*) AS received,
  COALESCE(SUM(` + condNotEligible + `), 0) AS not_eligible,
  COALESCE(SUM(pr.completed_at IS NULL), 0) AS in_progress,
  COALESCE(SUM(pr.completed_at IS NULL AND pr.current_state IN (` + retryStates + `)), 0) AS retrying,
  COALESCE(SUM(pr.completed_at IS NULL
           AND COALESCE(pr.current_state, '') NOT IN (` + retryStates + `)
           AND COALESCE(pr.updated_at, pr.created_at) < ?), 0) AS stuck,
  COALESCE(SUM(` + condSuccess + `), 0) AS success,
  COALESCE(SUM(` + condRemote + `), 0) AS remote_resolved,
  COALESCE(SUM(` + condNotRemote + `), 0) AS not_remote_resolved,
  COALESCE(SUM(` + condKeptInNOC + `), 0) AS kept_in_noc,
  COALESCE(SUM(` + condBCSOK + `), 0) AS bcs_ok,
  COALESCE(SUM(` + condBCSFailed + `), 0) AS bcs_failed,
  COALESCE(SUM(` + condBCSSkipped + `), 0) AS bcs_skipped,
  COALESCE(SUM(` + condBCSPending + `), 0) AS bcs_pending,
  COALESCE(SUM(` + condBCSNotSent + `), 0) AS bcs_not_sent,
  COALESCE(SUM(pr.current_state IN (` + finishedStates + `)), 0) AS finished,
  COALESCE(SUM(pr.current_state = 'API_REJECTED' AND rej.http_status = 400), 0) AS validation_api_400,
  COALESCE(SUM(pr.current_state = 'CONSUME_VALIDATION_FAILED'), 0) AS validation_rt_util,
  COALESCE(SUM(pr.current_state = 'API_REJECTED' AND rej.http_status = 409), 0) AS api_error_409,
  COALESCE(SUM(pr.current_state = 'API_REJECTED' AND COALESCE(rej.http_status, 0) NOT IN (400, 409)), 0) AS api_error_other,
  COALESCE(SUM(pr.current_state = 'API_UNREACHABLE'), 0) AS api_unreachable,
  COALESCE(SUM(pr.current_state IN ('FAILED_PERMANENT','NORMALIZE_FAILED')), 0) AS failed_permanent,
  COALESCE(SUM(pr.current_state = 'CPE_NOT_FOUND'), 0) AS cpe_not_found,
  COALESCE(SUM(pr.current_state = 'RT_UPDATE_FAILED'), 0) AS rt_update_failed,
  COALESCE(SUM(pr.current_state = 'SKIPPED'), 0) AS skipped,
  COALESCE(SUM(pr.completed_at IS NOT NULL
           AND COALESCE(pr.current_state, '') NOT IN (` + classifiedTerminal + `)), 0) AS unclassified
FROM pipeline_runs pr` + rejectedStatus + `
WHERE pr.created_at >= ? AND pr.created_at < ?`

func querySummary(ctx context.Context, q querier, w Window) (Summary, error) {
	var r Summary
	err := q.QueryRowContext(withSQLTitle(ctx, "summary"), summaryQuery, w.StuckBefore, w.NOCQueue, w.NOCQueue, w.Start, w.End, w.Start, w.End).Scan(
		&r.Received, &r.NotEligible, &r.InProgress, &r.Retrying, &r.Stuck,
		&r.Success, &r.RemoteResolved, &r.NotRemoteResolved, &r.KeptInNOC, &r.BCSOK, &r.BCSFailed, &r.BCSSkipped, &r.BCSPending, &r.BCSNotSent, &r.Finished,
		&r.ValidationAPI400, &r.ValidationRTUtil,
		&r.APIError409, &r.APIErrorOther, &r.APIUnreachable,
		&r.FailedPermanent, &r.CPENotFound, &r.RTUpdateFailed,
		&r.Skipped, &r.Unclassified,
	)
	if err != nil {
		return Summary{}, fmt.Errorf("summary query: %w", err)
	}
	return r, nil
}

// Filter narrows the live list to one of the "In progress now" tabs.
type Filter string

const (
	FilterAll      Filter = "all"
	FilterRetrying Filter = "retrying"
	FilterStuck    Filter = "stuck"
)

func ParseFilter(s string) (Filter, bool) {
	switch f := Filter(strings.ToLower(s)); f {
	case "", FilterAll:
		return FilterAll, true
	case FilterRetrying, FilterStuck:
		return f, true
	}
	return "", false
}

// LiveRun is one row of Q2.
type LiveRun struct {
	RunID        string
	TicketID     sql.NullInt64
	TicketNo     sql.NullString
	CpeID        sql.NullString
	Township     sql.NullString
	State        string
	CreatedAt    time.Time
	UpdatedAt    time.Time
	RetryAttempt sql.NullInt64 // attempt_count + 1: the attempt that runs next
	RetryMax     sql.NullInt64
	NextRetryAt  sql.NullTime
}

// inProgressCond is the condition of one "In progress now" tab.
func inProgressCond(w Window, f Filter) (string, []any) {
	switch f {
	case FilterRetrying:
		return `pr.completed_at IS NULL AND pr.current_state IN (` + retryStates + `)`, nil
	case FilterStuck:
		return `pr.completed_at IS NULL AND COALESCE(pr.current_state, '') NOT IN (` + retryStates + `)
		        AND COALESCE(pr.updated_at, pr.created_at) < ?`, []any{w.StuckBefore}
	}
	return `pr.completed_at IS NULL`, nil
}

func queryInProgress(ctx context.Context, q querier, w Window, f Filter, limit int) ([]LiveRun, error) {
	cond, condArgs := inProgressCond(w, f)
	where := `pr.created_at >= ? AND pr.created_at < ? AND ` + cond
	args := append([]any{w.Start, w.End}, condArgs...)
	query := `
SELECT pr.run_id, pr.ticket_id, pr.ticket_no, pr.cpe_id, pr.township, COALESCE(pr.current_state, ''),
       pr.created_at, COALESCE(pr.updated_at, pr.created_at),
       rj.attempt_count + 1, rj.max_attempts, rj.next_retry_at
FROM pipeline_runs pr
LEFT JOIN retry_jobs rj ON rj.id = pr.active_retry_job_id
WHERE ` + where + `
ORDER BY pr.created_at ASC
LIMIT ?`
	rows, err := q.QueryContext(withSQLTitle(ctx, "in progress"), query, append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("in-progress query: %w", err)
	}
	defer rows.Close()

	runs := []LiveRun{}
	for rows.Next() {
		var r LiveRun
		if err := rows.Scan(&r.RunID, &r.TicketID, &r.TicketNo, &r.CpeID, &r.Township, &r.State,
			&r.CreatedAt, &r.UpdatedAt, &r.RetryAttempt, &r.RetryMax, &r.NextRetryAt); err != nil {
			return nil, fmt.Errorf("in-progress scan: %w", err)
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

// ExportRun is one of today's runs, whatever its state, for the CSV export.
type ExportRun struct {
	RunID            string
	TicketID         sql.NullInt64
	TicketNo         sql.NullString
	CpeID            sql.NullString
	Township         sql.NullString
	State            string
	BeforeQueue      sql.NullString
	TargetQueue      sql.NullString
	HTTPStatus       sql.NullInt64
	IsRemoteResolved sql.NullBool
	IsBCSSuccess     sql.NullBool
	BCSStatusMessage sql.NullString
	RefBCSProcessID  sql.NullString
	BeforeBCSChannel sql.NullInt64
	TargetBCSChannel sql.NullInt64
	LastStateReason  sql.NullString
	CreatedAt        time.Time
	UpdatedAt        sql.NullTime
	CompletedAt      sql.NullTime
}

// ExportDetail is an ExportRun plus the pipeline_runs columns only the CSV
// export shows. rt_request_snapshot (the whole ticket JSON) is left out.
type ExportDetail struct {
	ExportRun
	TicketStatus     sql.NullString
	TicketCreatedAt  sql.NullTime
	TicketProblem    sql.NullString
	Tags             sql.NullString
	ServiceArea      sql.NullString
	LocalServiceID   sql.NullString
	ONUSerial        sql.NullString
	OLTHostname      sql.NullString
	CA1              sql.NullString
	Uplink           sql.NullString
	ActiveRetryJobID sql.NullInt64
	FinalMessage     sql.NullString
}

const runSelect = `
SELECT pr.run_id, pr.ticket_id, pr.ticket_no, pr.cpe_id, pr.township, COALESCE(pr.current_state, ''),
       pr.before_queue, pr.target_queue, rej.http_status, pr.is_remote_resolved, pr.is_bcs_success, pr.bcs_status_message,
       pr.ref_bcs_process_id, pr.before_bcs_channel, pr.target_bcs_channel, pr.last_state_reason,
       pr.created_at, pr.updated_at, pr.completed_at`

const runFrom = `
FROM pipeline_runs pr` + rejectedStatus + `
WHERE pr.created_at >= ? AND pr.created_at < ?`

const runColumns = runSelect + runFrom

const exportColumns = runSelect + `,
       pr.ticket_status, pr.ticket_created_at, pr.ticket_problem, pr.tags, pr.service_area,
       pr.local_service_id, pr.onu_serial, pr.olt_hostname, pr.ca1, pr.uplink,
       pr.active_retry_job_id, pr.final_message` + runFrom

func queryTodayRuns(ctx context.Context, q querier, w Window) ([]ExportDetail, error) {
	rows, err := q.QueryContext(withSQLTitle(ctx, "export today"), exportColumns+` ORDER BY pr.created_at ASC`, w.Start, w.End, w.Start, w.End)
	if err != nil {
		return nil, fmt.Errorf("export query: %w", err)
	}
	return scanExport(rows, "export")
}

// Case is a report card the page can open as a list of today's runs. The
// in-progress card keeps its own list (queryInProgress) with retry detail.
type Case string

const (
	CaseInProgress     Case = "in_progress"
	CaseReceived       Case = "received"
	CaseSuccess        Case = "success"
	CaseRemoteResolved Case = "remote_resolved"
	CaseNoBCSNeeded    Case = "no_bcs_needed"
	CaseTransferred    Case = "transferred"
	CaseKeptInNOC      Case = "kept_in_noc"
	CaseBCSOK          Case = "bcs_ok"
	CaseBCSFailed      Case = "bcs_failed"
	CaseBCSSkipped     Case = "bcs_skipped"
	CaseBCSPending     Case = "bcs_pending"
	CaseBCSNotSent     Case = "bcs_not_sent"
	CaseNotEligible    Case = "not_eligible"
	CaseManualCheck    Case = "manual_check"
)

// caseCond is each list case's condition and whether it takes the NOC queue
// name twice (condInNOC).
var caseCond = map[Case]struct {
	sql   string
	inNOC bool
}{
	CaseReceived:       {sql: `TRUE`},
	CaseSuccess:        {sql: condSuccess},
	CaseRemoteResolved: {sql: condRemote},
	CaseNoBCSNeeded:    {sql: condNotRemote},
	CaseTransferred:    {sql: condTransferred, inNOC: true},
	CaseKeptInNOC:      {sql: condKeptInNOC, inNOC: true},
	CaseBCSOK:          {sql: condBCSOK},
	CaseBCSFailed:      {sql: condBCSFailed},
	CaseBCSSkipped:     {sql: condBCSSkipped},
	CaseBCSPending:     {sql: condBCSPending},
	CaseBCSNotSent:     {sql: condBCSNotSent},
	CaseNotEligible:    {sql: condNotEligible},
	CaseManualCheck:    {sql: condManualCheck},
}

func ParseCase(s string) (Case, bool) {
	c := Case(strings.ToLower(s))
	if c == "" || c == CaseInProgress {
		return CaseInProgress, true
	}
	_, ok := caseCond[c]
	return c, ok
}

// caseWhere is the condition and its arguments for one case's runs; for
// in_progress, f picks the tab.
func caseWhere(w Window, c Case, f Filter) (string, []any, error) {
	if c == CaseInProgress {
		cond, args := inProgressCond(w, f)
		return cond, args, nil
	}
	cond, ok := caseCond[c]
	if !ok {
		return "", nil, fmt.Errorf("case %q has no run query", c)
	}
	if cond.inNOC {
		return cond.sql, []any{w.NOCQueue, w.NOCQueue}, nil
	}
	return cond.sql, nil, nil
}

// queryCaseCount counts today's runs of one case: a card click that skips
// the summary still needs the list's total.
func queryCaseCount(ctx context.Context, q querier, w Window, c Case) (int, error) {
	cond, condArgs, err := caseWhere(w, c, FilterAll)
	if err != nil {
		return 0, err
	}
	args := append([]any{w.Start, w.End, w.Start, w.End}, condArgs...)
	var n int
	err = q.QueryRowContext(withSQLTitle(ctx, "case "+string(c)+" count"), `SELECT COUNT(*)`+runFrom+` AND `+cond, args...).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("case %s count: %w", c, err)
	}
	return n, nil
}

// queryCaseRuns lists today's runs of one case, newest first.
func queryCaseRuns(ctx context.Context, q querier, w Window, c Case, limit int) ([]ExportRun, error) {
	cond, condArgs, err := caseWhere(w, c, FilterAll)
	if err != nil {
		return nil, err
	}
	args := append([]any{w.Start, w.End, w.Start, w.End}, condArgs...)
	query := runColumns + ` AND ` + cond + ` ORDER BY pr.created_at DESC LIMIT ?`
	rows, err := q.QueryContext(withSQLTitle(ctx, "case "+string(c)+" runs"), query, append(args, limit)...)
	if err != nil {
		return nil, fmt.Errorf("case %s query: %w", c, err)
	}
	return scanRuns(rows, "case "+string(c))
}

// queryCaseExport is every one of today's runs of one case, oldest first, for
// the CSV export of the list the page is showing.
func queryCaseExport(ctx context.Context, q querier, w Window, c Case, f Filter) ([]ExportDetail, error) {
	cond, condArgs, err := caseWhere(w, c, f)
	if err != nil {
		return nil, err
	}
	args := append([]any{w.Start, w.End, w.Start, w.End}, condArgs...)
	rows, err := q.QueryContext(withSQLTitle(ctx, "case "+string(c)+" export"), exportColumns+` AND `+cond+` ORDER BY pr.created_at ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("case %s export query: %w", c, err)
	}
	return scanExport(rows, "case "+string(c)+" export")
}

func scanRuns(rows *sql.Rows, what string) ([]ExportRun, error) {
	defer rows.Close()
	runs := []ExportRun{}
	for rows.Next() {
		var r ExportRun
		if err := rows.Scan(&r.RunID, &r.TicketID, &r.TicketNo, &r.CpeID, &r.Township, &r.State,
			&r.BeforeQueue, &r.TargetQueue, &r.HTTPStatus, &r.IsRemoteResolved, &r.IsBCSSuccess, &r.BCSStatusMessage,
			&r.RefBCSProcessID, &r.BeforeBCSChannel, &r.TargetBCSChannel, &r.LastStateReason,
			&r.CreatedAt, &r.UpdatedAt, &r.CompletedAt); err != nil {
			return nil, fmt.Errorf("%s scan: %w", what, err)
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

func scanExport(rows *sql.Rows, what string) ([]ExportDetail, error) {
	defer rows.Close()
	runs := []ExportDetail{}
	for rows.Next() {
		var r ExportDetail
		if err := rows.Scan(&r.RunID, &r.TicketID, &r.TicketNo, &r.CpeID, &r.Township, &r.State,
			&r.BeforeQueue, &r.TargetQueue, &r.HTTPStatus, &r.IsRemoteResolved, &r.IsBCSSuccess, &r.BCSStatusMessage,
			&r.RefBCSProcessID, &r.BeforeBCSChannel, &r.TargetBCSChannel, &r.LastStateReason,
			&r.CreatedAt, &r.UpdatedAt, &r.CompletedAt,
			&r.TicketStatus, &r.TicketCreatedAt, &r.TicketProblem, &r.Tags, &r.ServiceArea,
			&r.LocalServiceID, &r.ONUSerial, &r.OLTHostname, &r.CA1, &r.Uplink,
			&r.ActiveRetryJobID, &r.FinalMessage); err != nil {
			return nil, fmt.Errorf("%s scan: %w", what, err)
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}
