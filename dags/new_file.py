from airflow.sdk import dag, task


@dag
def new_dag():

    @task
    def t_1():
        return "A"

    @task
    def t_2():
        return "B"

    @task
    def t_3():
        return "C"

    @task(trigger_rule="none_failed_min_one_success")
    def t_4():
        return "D"

    @task
    def t_5():
        return "E"

    @task.branch
    def choose_best(value: str):
        # `value` is the actual return of t_1 ("A"), passed in as an argument.
        # Return the id of the downstream task that should run.
        if value == "A":
            return "t_2"
        return "t_3"

    first = t_1()
    branch = choose_best(first)

    # The branch runs exactly one of t_2 / t_3; the other is skipped.
    # Both converge on t_4 (which tolerates the skipped branch), then t_5.
    branch >> [t_2(), t_3()] >> t_4() >> t_5()


new_dag()
