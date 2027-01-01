SELECT 'inv1_duplicate_side_effects' AS invariant,
       (SELECT COUNT(*) FROM (SELECT idempotency_key FROM side_effects GROUP BY idempotency_key HAVING COUNT(*) > 1) a) +
       (SELECT COUNT(*) FROM (SELECT transaction_ref FROM fund_reservations GROUP BY transaction_ref HAVING COUNT(*) > 1) b) +
       (SELECT COUNT(*) FROM (SELECT transaction_ref FROM payment_settlements GROUP BY transaction_ref HAVING COUNT(*) > 1) c) +
       (SELECT COUNT(*) FROM (SELECT transaction_ref FROM invoices GROUP BY transaction_ref HAVING COUNT(*) > 1) d) AS violations
UNION ALL
SELECT 'inv2_event_seq_gaps_or_dups',
       COUNT(*) FROM (
           SELECT workflow_id, COUNT(*) AS cnt, MAX(seq_no) AS max_seq
           FROM workflow_events
           GROUP BY workflow_id
           HAVING COUNT(*) <> MAX(seq_no)
       ) g
UNION ALL
SELECT 'inv3_completed_tasks_with_invalid_token',
       COUNT(*) FROM workflow_tasks
       WHERE status = 'COMPLETED' AND fencing_token <= 0
UNION ALL
SELECT 'inv4_completed_wf_with_active_tasks',
       COUNT(*) FROM workflow_tasks t
       JOIN workflow_instances w ON w.workflow_id = t.workflow_id
       WHERE w.status = 'COMPLETED' AND t.status IN ('PENDING', 'LEASED', 'RUNNING', 'RETRY_SCHEDULED')
UNION ALL
SELECT 'inv7_completed_tasks_without_idempotency_record',
       COUNT(*) FROM workflow_tasks t
       LEFT JOIN idempotency_records i ON i.task_id = t.task_id
       WHERE t.status = 'COMPLETED' AND i.idempotency_key IS NULL
UNION ALL
SELECT 'inv8_duplicate_logical_step_tasks',
       COUNT(*) FROM (
           SELECT workflow_id, step_id, execution_index
           FROM workflow_tasks
           GROUP BY workflow_id, step_id, execution_index
           HAVING COUNT(*) > 1
       ) d
UNION ALL
SELECT 'inv9_terminal_failed_or_cancelled_with_pending_tasks',
       COUNT(*) FROM workflow_tasks t
       JOIN workflow_instances w ON w.workflow_id = t.workflow_id
       WHERE w.status IN ('FAILED', 'CANCELLED') AND t.status IN ('PENDING', 'RETRY_SCHEDULED');
