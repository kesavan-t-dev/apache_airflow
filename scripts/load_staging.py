from airflow.providers.postgres.hooks.postgres import PostgresHook


def load_staging(**context):
    """
    Land all raw rows into stg_members as one atomic batch. If any row fails to
    insert, the whole staging load is rolled back and the task fails (stop).
    """
    records = context['ti'].xcom_pull(
        task_ids='read_excel',
        key='excel_data'
    )

    hook = PostgresHook(postgres_conn_id="postgres_db")
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        cursor.execute("TRUNCATE TABLE stg_members RESTART IDENTITY")

        for row in records:
            cursor.execute(
                """
                INSERT INTO stg_members
                (
                    cover_month, scheme_code, first_name, surname, gender,
                    dob, id_no, annual_income, monthly_income, cell_phone, email
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                (
                    row["cover_month"], row["scheme_code"], row["first_name"],
                    row["surname"], row["gender"], row["dob"], row["id_no"],
                    row["annual_income"], row["monthly_income"],
                    row["cell_phone"], row["email"],
                )
            )

        conn.commit()
        print(f"Staged {len(records)} rows into stg_members")

    except Exception:
        conn.rollback()
        raise

    finally:
        cursor.close()
        conn.close()
