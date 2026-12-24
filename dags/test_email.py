"""
test_email.py · Week 11 · send a test email from Airflow
=========================================================
Two things to show:

    send_test_email     EmailOperator: a task whose job IS to send an email
    maybe_fail          a normal task; if it fails, SmtpNotifier sends an alert
                        (this is the "alerting" job from Day 1, slides 13-14)

Needs (no real email is sent, Mailpit catches everything):
  * a mailpit service in docker-compose.yaml, inbox at http://localhost:8025
        mailpit:
          image: axllent/mailpit
          ports:
            - "8025:8025"
  * an Airflow connection smtp_default (Admin -> Connections)
        Type: Email / SMTP   Host: mailpit   Port: 1025   Login/Password: empty
        Extra: {"disable_ssl": true, "disable_tls": true,
                "from_email": "airflow@example.com"}
  * the smtp provider in the image. Check:
        docker compose exec airflow-worker pip show apache-airflow-providers-smtp

Try it:
  1. Trigger with fail = false -> one email ("It works") in Mailpit
  2. Trigger with fail = true  -> a second email: the failure alert for maybe_fail
"""
from airflow.sdk import Param, dag
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.bash import BashOperator

TO = "team@example.com"          # any address: Mailpit catches it

failure_alert = SmtpNotifier(
    to=TO,
    from_email="airflow@example.com",
    subject="[Airflow] {{ dag.dag_id }} failed: {{ ti.task_id }}",
    html_content=(
        "<h3>Task failed</h3>"
        "<p>DAG: {{ dag.dag_id }}<br>"
        "Task: {{ ti.task_id }}<br>"
        "Run: {{ run_id }}</p>"
        "<p>Open the task log in Airflow to see why.</p>"
    ),
)


@dag(
    schedule=None,                       # trigger by hand
    catchup=False,
    tags=["olist", "test", "email"],
    params={
        "fail": Param(False, type="boolean",
                      description="Tick to make maybe_fail fail and send an alert"),
    },
    default_args={"on_failure_callback": failure_alert, "retries": 0},
)
def test_email():

    # 1. EmailOperator: sending the email is the task itself
    EmailOperator(
        task_id="send_test_email",
        to=TO,
        from_email="airflow@example.com",
        subject="Airflow test from olist-de-capstone",
        html_content=(
            "<h3>It works</h3>"
            "<p>Sent by DAG {{ dag.dag_id }}, run {{ run_id }}.</p>"
        ),
    )

    # 2. Alerting: an ordinary task; the email only goes out when it fails
    BashOperator(
        task_id="maybe_fail",
        bash_command=(
            "{% if params.fail %}"
            "echo 'failing on purpose' && exit 1"
            "{% else %}"
            "echo 'all good, no alert'"
            "{% endif %}"
        ),
    )


test_email()
