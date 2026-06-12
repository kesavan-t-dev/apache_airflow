from airflow.providers.postgres.hooks.postgres import PostgresHook


def reconcile_one(payload):
    """End-to-end reconciliation for a single file's batch.

    Verifies five invariants between the source Excel file and the three
    target tables (employee_expense, employee_expense_reject,
    expense_validation_audit). Writes one row per (batch_id, file_name)
    into expense.reconciliation_report and raises if any invariant fails.

    Invariants (per file):
      1. source_count == approved + rejected + skipped
      2. abs(source_amount_sum - pipeline_amount_sum) < 0.01
      3. employee_expense rows for batch == approved
      4. employee_expense_reject rows for batch == rejected + skipped
      5. expense_validation_audit rows for batch == source_count
    """
    file_name = payload.get("file_name", "?")
    batch_id = payload.get("batch_id")
    source_count = int(payload.get("source_count") or 0)
    source_amount_sum = float(payload.get("source_amount_sum") or 0)

    approved = payload.get("approved", []) or []
    rejected = payload.get("rejected", []) or []
    skipped = payload.get("skipped", []) or []

    approved_count = len(approved)
    rejected_count = len(rejected)
    skipped_count = len(skipped)
    pipeline_total = approved_count + rejected_count + skipped_count

    pipeline_amount_sum = round(
        sum((r.get("expense_amount") or 0) for r in approved + rejected + skipped),
        2,
    )

    hook = PostgresHook(postgres_conn_id="postgres_db")

    db_app = hook.get_first(
        "SELECT COUNT(*) FROM expense.employee_expense WHERE upload_batch_id = %s",
        parameters=(batch_id,),
    )[0]
    db_rej = hook.get_first(
        "SELECT COUNT(*) FROM expense.employee_expense_reject WHERE upload_batch_id = %s",
        parameters=(batch_id,),
    )[0]
    db_audit = hook.get_first(
        "SELECT COUNT(*) FROM expense.expense_validation_audit WHERE upload_batch_id = %s",
        parameters=(batch_id,),
    )[0]

    mismatches = []
    if source_count != pipeline_total:
        mismatches.append(
            f"Row count mismatch: source = {source_count}, pipeline = {pipeline_total}"
        )
    if abs(source_amount_sum - pipeline_amount_sum) > 0.01:
        mismatches.append(
            f"Amount sum mismatch: source = {source_amount_sum}, "
            f"pipeline = {pipeline_amount_sum}"
        )
    if db_app != approved_count:
        mismatches.append(
            f"employee_expense count = {db_app}, expected = {approved_count}"
        )
    expected_reject = rejected_count + skipped_count
    if db_rej != expected_reject:
        mismatches.append(
            f"employee_expense_reject count = {db_rej}, expected = {expected_reject}"
        )
    if db_audit != source_count:
        mismatches.append(
            f"expense_validation_audit count = {db_audit}, expected = {source_count}"
        )

    status = "FAIL" if mismatches else "PASS"
    mismatches_text = "; ".join(mismatches) if mismatches else None

    hook.run(
        """
        INSERT INTO expense.reconciliation_report
        (upload_batch_id, file_name, source_count, approved_count, rejected_count,
         skipped_count, db_employee_expense_count, db_employee_expense_reject_count,
         db_audit_count, source_amount_sum, pipeline_amount_sum, status, mismatches)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (upload_batch_id, file_name) DO UPDATE SET
            source_count = EXCLUDED.source_count,
            approved_count = EXCLUDED.approved_count,
            rejected_count = EXCLUDED.rejected_count,
            skipped_count = EXCLUDED.skipped_count,
            db_employee_expense_count = EXCLUDED.db_employee_expense_count,
            db_employee_expense_reject_count = EXCLUDED.db_employee_expense_reject_count,
            db_audit_count = EXCLUDED.db_audit_count,
            source_amount_sum = EXCLUDED.source_amount_sum,
            pipeline_amount_sum = EXCLUDED.pipeline_amount_sum,
            status = EXCLUDED.status,
            mismatches = EXCLUDED.mismatches,
            run_at = NOW()
        """,
        parameters=(
            batch_id, file_name, source_count, approved_count, rejected_count,
            skipped_count, db_app, db_rej, db_audit,
            source_amount_sum, pipeline_amount_sum, status, mismatches_text,
        ),
    )

    print("=" * 70)
    print(f"RECONCILIATION REPORT  (file = {file_name}, batch_id = {batch_id})")
    print("=" * 70)
    print(f"Source rows:{source_count}")
    print(f"Pipeline rows:(approved = {approved_count}, rejected = {rejected_count}, skipped = {skipped_count})"
        f"(approved = {approved_count}, rejected = {rejected_count}, skipped = {skipped_count})"
    )
    print(f"DB employee_expense:{db_app}")
    print(f"DB employee_expense_reject:{db_rej}")
    print(f"DB expense_validation_audit:{db_audit}")
    print(f"Source amount sum:{source_amount_sum}")
    print(f"Pipeline amount sum:{pipeline_amount_sum}")
    print(f"STATUS:{status}")
    if mismatches:
        print("Mismatches:")
        for m in mismatches:
            print(f"-{m}")
    print("=" * 70)

    if mismatches:
        raise ValueError(
            f"RECONCILIATION FAILED for file = {file_name} batch = {batch_id}: {'; '.join(mismatches)}"
        )