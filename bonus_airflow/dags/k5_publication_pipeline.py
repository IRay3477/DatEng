"""DAG Airflow: Scientific Publication Pipeline Kelompok 5 (bonus, di luar Final Project).

Graph = 11 task PIPELINE_DAG notebook final + 4 task pendukung:
  prepare_run    -> pembuka run_pipeline() (run_id, run_type, aturan 1 snapshot = 1 hari, recovery)
  finalize_run   -> penutup run_pipeline() (log, quality report, monitoring, alert, run metadata)
  build_dashboard-> menulis k5_data/dashboard/dashboard.html dari logs/
  check_run_status -> task terakhir; gagal jika run pipeline gagal, supaya status DAG run di Airflow
                      sama dengan status pipeline (tanpa ini DAG run tampil success karena task
                      terakhirnya, build_dashboard, selalu berhasil)
finalize_run, build_dashboard, dan check_run_status memakai trigger rule all_done agar tetap jalan
saat ada task gagal.

Schedule: "0 9 1 * *" WITA (sama dengan PIPELINE_SCHEDULE notebook). DAG dibuat dalam keadaan paused.
Tanpa start_date + run_immediately=False: saat DAG di-unpause, Airflow TIDAK langsung menjalankan
slot jadwal yang sudah lewat; run terjadwal pertama adalah tanggal 1 berikutnya pukul 09:00 WITA.
Trigger manual boleh mengisi param snapshot_date (rerun/backfill snapshot yang raw-nya sudah lengkap);
kosong = tanggal hari ini (WITA), sama seperti scheduled_run() di notebook.
"""
from airflow.exceptions import AirflowFailException
from airflow.sdk import DAG, Param, task
from airflow.timetables.trigger import CronTriggerTimetable

from k5_pipeline.dag_spec import PIPELINE_DAG

WITA = "Asia/Makassar"


def pipeline_task(name):
    @task(task_id=name)
    def _run(**context):
        from k5_pipeline.airflow_runner import run_task       # import di dalam task: parse DAG tetap ringan
        return run_task(name, context["run_id"])
    return _run()


with DAG(
    dag_id="k5_publication_pipeline",
    description="Crossref + DOAJ + kurs → Parquet + SQLite (Kelompok 5)",
    schedule=CronTriggerTimetable("0 9 1 * *", timezone=WITA, run_immediately=False),
    catchup=False,                 # snapshot lama tidak bisa diambil ulang (sumber hanya kondisi saat ini)
    max_active_runs=1,             # tidak ada dua run yang menulis processed/ bersamaan
    default_args={"retries": 0},   # retry hanya di request HTTP (di dalam task extract), bukan di level task
    params={"snapshot_date": Param(None, type=["null", "string"],
                                   description="YYYY-MM-DD; kosong = hari ini (WITA)")},
    tags=["kelompok5", "data-engineering"],
) as dag:

    @task
    def prepare_run(**context):
        from k5_pipeline.airflow_runner import prepare_run as prepare
        return prepare(context["run_id"], context["params"].get("snapshot_date"))

    @task(trigger_rule="all_done")
    def finalize_run(**context):
        from k5_pipeline.airflow_runner import finalize_run as finalize
        return finalize(context["run_id"])

    @task(trigger_rule="all_done")
    def build_dashboard():
        from k5_pipeline.dashboard import build_dashboard as build
        return build()

    @task(trigger_rule="all_done")
    def check_run_status(**context):
        summary = context["ti"].xcom_pull(task_ids="finalize_run")
        if not summary:
            raise AirflowFailException("finalize_run tidak menghasilkan ringkasan run (lihat log finalize_run)")
        if summary["status"] != "success":
            raise AirflowFailException(f"Run {summary['run_id']} gagal: {summary['error']}")
        return f"{summary['run_id']} success, articles_fingerprint {summary['articles_fingerprint']}"

    start = prepare_run()
    tasks = {name: pipeline_task(name) for name in PIPELINE_DAG}
    for name, upstream in PIPELINE_DAG.items():
        if upstream:
            [tasks[up] for up in upstream] >> tasks[name]
        else:
            start >> tasks[name]
    finish = finalize_run()
    [start, *tasks.values()] >> finish
    finish >> build_dashboard() >> check_run_status()
