import logging
import smtplib
import ssl
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.configuration import conf
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.operators.python import PythonOperator

logger = logging.getLogger("airflow.task")

NTFY_SERVER = "https://ntfy.sh"
AIRFLOW_UI = "https://airflow.schooldataservices.com:8080"


def _smtp_login():
    host = conf.get("smtp", "smtp_host")
    port = conf.getint("smtp", "smtp_port")
    user = conf.get("smtp", "smtp_user")
    password = conf.get("smtp", "smtp_password")
    starttls = conf.getboolean("smtp", "smtp_starttls")
    use_ssl = conf.getboolean("smtp", "smtp_ssl")

    if use_ssl:
        client = smtplib.SMTP_SSL(host, port, timeout=20, context=ssl.create_default_context())
    else:
        client = smtplib.SMTP(host, port, timeout=20)
        client.ehlo()
        if starttls:
            client.starttls(context=ssl.create_default_context())
            client.ehlo()
    client.login(user, password)
    client.quit()
    return user, host


def _ntfy_topic():
    topic = Variable.get("ntfy_topic", default_var=None)
    if topic is None or not str(topic).strip():
        raise AirflowException(
            "ntfy is not configured. Set the Airflow Variable ntfy_topic "
            "to the private topic name from the ntfy app."
        )
    return str(topic).strip()


def _send_ntfy(title, body, topic, priority):
    request = urllib.request.Request(
        f"{NTFY_SERVER}/{topic}",
        data=body.encode(),
        method="POST",
    )
    request.add_header("Title", title)
    request.add_header("Priority", priority)
    request.add_header("Tags", "warning")
    request.add_header("Click", AIRFLOW_UI)
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise AirflowException(f"ntfy alert failed: HTTP {exc.code} {detail}") from exc


def check_smtp_and_alert():
    """Log in to the same SMTP account Airflow uses for failure mail.

    Email cannot report that email is down, so a failed login sends an ntfy
    push and then fails the task. This DAG does not send email on failure.
    """
    topic = _ntfy_topic()
    last_error = None
    for attempt in (1, 2):
        try:
            user, host = _smtp_login()
            logger.info("SMTP login succeeded for %s at %s", user, host)
            return
        except Exception as exc:
            last_error = exc
            logger.warning("SMTP login attempt %s failed: %s", attempt, exc)
            if attempt == 1:
                time.sleep(20)

    message = (
        "Airflow email is down. Gmail SMTP login failed, so task failure "
        f"emails will not send. {type(last_error).__name__}: {last_error}"
    )
    try:
        _send_ntfy("Airflow email is down", message, topic, "urgent")
        logger.info("Sent ntfy alert that email is down")
    except Exception as push_error:
        raise AirflowException(f"{message} ntfy alert also failed: {push_error}") from last_error
    raise AirflowException(message) from last_error


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "execution_timeout": timedelta(minutes=5),
}

with DAG(
    dag_id="smtp_health_dag",
    default_args=default_args,
    description="Check Gmail SMTP login and send an ntfy push if Airflow failure email cannot be sent.",
    schedule_interval="59 7 * * *",  # 7:59 AM America/Chicago
    start_date=datetime(2026, 12, 7),
    catchup=False,
    max_active_runs=1,
) as dag:
    PythonOperator(
        task_id="check_smtp_and_alert",
        python_callable=check_smtp_and_alert,
        email_on_failure=False,
    )
