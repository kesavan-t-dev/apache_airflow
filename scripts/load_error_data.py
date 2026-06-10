from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_error_data(**context):
    """
    Write invalid records (full draft data) to member_error_log.
    This allows reviewing and correcting the actual data that failed.
    """
    invalid_records = context['ti'].xcom_pull(
        task_ids='validate_data',
        key='invalid_records'
    ) or []

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        # Always clear previous error log for this fresh run
        cursor.execute("TRUNCATE TABLE member_error_log RESTART IDENTITY")

        if not invalid_records:
            conn.commit()
            print("No errors to log. Error log cleared.")
            return

        for rec in invalid_records:
            cursor.execute(
                """
                INSERT INTO member_error_log 
                (
                    row_no, error_message,
                    cover_month, scheme_code, first_name, surname, gender,
                    dob, id_no, annual_income, monthly_income, cell_phone, email
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    rec["row_no"], rec["error_message"],
                    rec["cover_month"], rec["scheme_code"], rec["first_name"],
                    rec["surname"], rec["gender"], rec["dob"], rec["id_no"],
                    rec["annual_income"], rec["monthly_income"],
                    rec["cell_phone"], rec["email"],
                )
            )

        conn.commit()
        print(f"Logged {len(invalid_records)} error(s) with full draft data to member_error_log")

    finally:
        cursor.close()
        conn.close()
