"""Runner GitHub Actions: menjalankan run_pipeline() dari kode notebook final (core.py) lalu membuat dashboard.

Pemakaian: python scheduler_github/run_pipeline_gha.py [YYYY-MM-DD]
Butuh env K5_BASE_DIR (folder data) dan PYTHONPATH=bonus_airflow/dags. CROSSREF_EMAIL hanya perlu untuk snapshot baru.
Selalu exit 0; status pipeline ditulis ke GITHUB_OUTPUT supaya langkah simpan data tetap jalan saat run gagal.
"""
import os
import re
import sys
import traceback

from k5_pipeline import core
from k5_pipeline.dashboard import build_dashboard


def write_output(**values):
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            for key, value in values.items():
                handle.write(f"{key}={value}\n")


def main():
    snapshot_date = (sys.argv[1] if len(sys.argv) > 1 else "").strip() or None
    if snapshot_date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", snapshot_date):
        print(f"snapshot_date tidak valid (harus YYYY-MM-DD): {snapshot_date!r}")
        write_output(status="failed", run_id="", snapshot_date="invalid")
        return
    status, run_id, used_date = "failed", "", snapshot_date or core.today_wita()
    try:
        summary = core.run_pipeline(snapshot_date)
        status, run_id = summary["status"], summary["run_id"]
    except BaseException:                       # pipeline gagal: log/alert sudah ditulis oleh run_pipeline
        traceback.print_exc()
        history = core.LOG_DIR / "pipeline_run_history.csv"
        if history.exists():
            run_id = core.pd.read_csv(history, dtype=str)["run_id"].iloc[-1]
    try:
        build_dashboard()
    except Exception:                           # dashboard tidak boleh menutupi status pipeline
        traceback.print_exc()
    print(f"status={status} run_id={run_id} snapshot_date={used_date}")
    write_output(status=status, run_id=run_id, snapshot_date=used_date)


if __name__ == "__main__":
    main()
