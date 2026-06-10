from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_valid_data(**context):
    """
    STRICT loader: if ANY validation errors exist, FAIL without inserting
    anything to members. Only loads when every single row is valid.
    Now includes cell_phone field.
    """
    valid_records = context['ti'].xcom_pull(
        task_ids='validate_data',
        key='valid_records'
    )
    invalid_records = context['ti'].xcom_pull(
        task_ids='validate_data',
        key='invalid_records'
    )

    # STRICT CHECK: if there are ANY errors, fail immediately
    if invalid_records:
        error_count = len(invalid_records)
        first_error = invalid_records[0]
        raise ValueError(
            f"STOPPED: {error_count} validation error(s) found. "
            f"First error at row {first_error['row_no']} "
            f"(id_no={first_error['id_no']}): {first_error['error_message']}. "
            f"Check member_error_log for full draft records. Fix all errors and re-run."
        )

    if not valid_records:
        print("No valid records to load.")
        return

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        # UPSERT: Update existing records, insert new ones (no delete)
        for row in valid_records:
            cursor.execute(
                """
                INSERT INTO members
                (
                    cover_month, scheme_code, first_name, surname, gender,
                    dob, id_no, annual_income, monthly_income, cell_phone, email
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (id_no) DO UPDATE SET
                    cover_month = EXCLUDED.cover_month,
                    scheme_code = EXCLUDED.scheme_code,
                    first_name = EXCLUDED.first_name,
                    surname = EXCLUDED.surname,
                    gender = EXCLUDED.gender,
                    dob = EXCLUDED.dob,
                    annual_income = EXCLUDED.annual_income,
                    monthly_income = EXCLUDED.monthly_income,
                    cell_phone = EXCLUDED.cell_phone,
                    email = EXCLUDED.email
                """,
                (
                    row["cover_month"], row["scheme_code"], row["first_name"],
                    row["surname"], row["gender"], row["dob"], row["id_no"],
                    row["annual_income"], row["monthly_income"],
                    row["cell_phone"], row["email"],
                )
            )

        conn.commit()
        print(f"SUCCESS: Loaded {len(valid_records)} rows into members (0 errors)")

    except Exception:
        conn.rollback()
        raise

    finally:
        cursor.close()
        conn.close()
