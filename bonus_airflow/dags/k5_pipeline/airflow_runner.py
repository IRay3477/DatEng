"""Penghubung antara DAG Airflow dan kode pipeline (core.py, diekspor dari notebook final).

Di notebook, run_pipeline() menjalankan 11 task dalam SATU proses dan task berbagi hasil lewat
dictionary ctx di memori. Di Airflow, setiap task jalan di proses terpisah, jadi modul ini:
  - prepare_run : bagian pembuka run_pipeline() (run_id, run_type, recovery, aturan snapshot)
  - run_task    : satu task DAG = satu fungsi TASK_FUNCTIONS yang sama dengan notebook;
                  ctx dibaca dari / ditulis ke work/_airflow/<run Airflow>/ (pickle per task)
  - finalize_run: bagian penutup run_pipeline() (task_runs, quality report, history,
                  monitoring summary, alert, run metadata), dijalankan walaupun ada task gagal
Status task tetap dicatat dengan TaskTracker dari notebook, jadi isi logs/ sama formatnya.
"""
import json
import pickle
import re
import shutil
import time
from pathlib import Path

import pandas as pd

from k5_pipeline import core
from k5_pipeline.dag_spec import PIPELINE_DAG as AIRFLOW_DAG_SPEC

TRACKER_FIELDS = ("state", "retries", "started_at", "finished_at", "duration_seconds", "message")


def check_dag_spec():
    """DAG di Airflow harus sama persis dengan PIPELINE_DAG notebook."""
    if AIRFLOW_DAG_SPEC != core.PIPELINE_DAG:
        raise RuntimeError("dag_spec.PIPELINE_DAG berbeda dengan PIPELINE_DAG di notebook (core.py)")


def state_dir(airflow_run_id):
    safe = re.sub(r"[^A-Za-z0-9_.-]", "_", airflow_run_id)
    return core.LOCAL_WORK_DIR / "_airflow" / safe


def ancestors(task):
    found, stack = set(), list(core.PIPELINE_DAG[task])
    while stack:
        up = stack.pop()
        if up not in found:
            found.add(up)
            stack.extend(core.PIPELINE_DAG[up])
    return found


# ------------------------------------------------------------------ simpan / baca state antar proses
def write_json(path, data):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)


def load_meta(folder):
    path = folder / "meta.json"
    if not path.exists():
        raise RuntimeError(f"{path} tidak ada: prepare_run belum berjalan untuk run ini")
    return json.loads(path.read_text(encoding="utf-8"))


def build_ctx(meta, tasks):
    """ctx seperti di run_pipeline(), ditambah hasil task yang sudah selesai (urut topological)."""
    ctx = {key: meta[key] for key in ("snapshot_date", "run_id", "run_type", "run_timestamp",
                                      "started", "already_complete")}
    ctx["target_dir"] = Path(meta["target_dir"])
    folder = Path(meta["state_dir"])
    for name in core.TASKS:
        if name in tasks and (folder / f"{name}.pkl").exists():
            ctx.update(pickle.loads((folder / f"{name}.pkl").read_bytes()))
    return ctx


def load_tracker(meta):
    """TaskTracker notebook, diisi ulang dari catatan per task (<task>.json)."""
    tracker = core.TaskTracker(meta["run_id"], meta["snapshot_date"])
    folder = Path(meta["state_dir"])
    events = []
    for name in core.TASKS:
        path = folder / f"{name}.json"
        if path.exists():
            saved = json.loads(path.read_text(encoding="utf-8"))
            for field in TRACKER_FIELDS:
                value = saved["task"][field]
                if field in ("started_at", "finished_at") and value is not None:
                    value = pd.Timestamp(value)
                tracker.tasks[name][field] = value
            events.extend(saved["events"])
    tracker.events = sorted(events, key=lambda event: event["time"])
    return tracker


def save_task(meta, name, tracker, ctx, before):
    """Simpan status task (json) dan bagian ctx yang dibuat/diubah task ini (pickle)."""
    folder = Path(meta["state_dir"])
    task = {field: tracker.tasks[name][field] for field in TRACKER_FIELDS}
    events = [event for event in tracker.events if event["task"] == name and event not in before["events"]]
    write_json(folder / f"{name}.json", {"task": task, "events": events})
    changed = {key: value for key, value in ctx.items()
               if key not in before["ids"] or id(value) != before["ids"][key]}
    tmp = folder / f"{name}.pkl.tmp"
    tmp.write_bytes(pickle.dumps(changed, protocol=pickle.HIGHEST_PROTOCOL))
    tmp.replace(folder / f"{name}.pkl")


# ------------------------------------------------------------------ 3 fungsi yang dipanggil DAG
def prepare_run(airflow_run_id, snapshot_date=None):
    """Pembuka run_pipeline(): identitas run + pengecekan sebelum task pertama."""
    check_dag_spec()
    snapshot_date = snapshot_date or core.today_wita()
    run_start = pd.Timestamp.now(tz="UTC")
    run_id = "run_" + run_start.strftime("%Y%m%dT%H%M%S%f")
    run_type = core.classify_run(snapshot_date)
    target_dir = core.publish_target(run_type, snapshot_date)
    folder = state_dir(airflow_run_id)
    folder.mkdir(parents=True, exist_ok=True)
    meta = {"airflow_run_id": airflow_run_id, "run_id": run_id, "run_type": run_type,
            "snapshot_date": snapshot_date, "run_timestamp": run_start.isoformat(),
            "target_dir": str(target_dir), "started": time.time(),
            "already_complete": core.manifest_path(snapshot_date).exists(),
            "state_dir": str(folder), "prepare_error": None}
    write_json(folder / "meta.json", meta)          # ditulis dulu agar finalize_run tetap bisa mencatat
    print(f"▶️ {run_id} | snapshot {snapshot_date} | {run_type} | Airflow run {airflow_run_id}")
    print(f"   output → {target_dir.relative_to(core.BASE_DIR)}/")
    try:
        core.recover_processed()
        if run_type == "backfill" and not meta["already_complete"]:
            raise ValueError(f"Backfill {snapshot_date} ditolak: raw snapshot belum lengkap (manifest tidak ada). "
                             "Sumber hanya menyediakan data saat ini, jadi snapshot lama tidak bisa diambil ulang.")
        if not meta["already_complete"]:
            core.assert_extract_allowed(snapshot_date)
    except Exception as error:
        meta["prepare_error"] = f"{type(error).__name__}: {error}"
        write_json(folder / "meta.json", meta)
        raise
    return {"run_id": run_id, "run_type": run_type, "snapshot_date": snapshot_date}


def run_task(name, airflow_run_id):
    """Jalankan satu task DAG dengan fungsi yang sama seperti di notebook (TASK_FUNCTIONS)."""
    meta = load_meta(state_dir(airflow_run_id))
    tracker = load_tracker(meta)
    ctx = build_ctx(meta, ancestors(name))
    before = {"ids": {key: id(value) for key, value in ctx.items()}, "events": list(tracker.events)}
    core.ACTIVE_TRACKER = tracker                     # agar status "retrying" saat HTTP retry tercatat
    tracker.start(name)
    try:
        tracker.success(core.TASK_FUNCTIONS[name](ctx))
    except Exception as error:
        tracker.fail(error)
        print(f"      ❌ {type(error).__name__}: {error}")
        raise
    finally:
        core.ACTIVE_TRACKER = None
        save_task(meta, name, tracker, ctx, before)
    return tracker.tasks[name]["message"]


def finalize_run(airflow_run_id):
    """Penutup run_pipeline(): dijalankan walaupun ada task gagal (trigger rule all_done)."""
    folder = state_dir(airflow_run_id)
    meta = load_meta(folder)
    tracker = load_tracker(meta)
    ctx = build_ctx(meta, set(core.TASKS))
    summary = {"run_id": meta["run_id"], "run_type": meta["run_type"], "snapshot_date": meta["snapshot_date"],
               "run_timestamp": meta["run_timestamp"],
               "output_dir": str(Path(meta["target_dir"]).relative_to(core.BASE_DIR)),
               "status": "failed", "error": None}

    if meta["prepare_error"]:                          # gagal sebelum task pertama (seperti run_pipeline)
        summary["error"] = meta["prepare_error"]
        tracker.skip_all_pending(f"run terhenti: {meta['prepare_error'].split(':')[0]}")
    else:
        for name in core.TASKS:                       # task yang tidak dijalankan Airflow → skipped
            if tracker.tasks[name]["state"] in ("pending", "running", "retrying"):
                blocked = tracker.blocked_by(name)
                if blocked:
                    tracker.skip(name, blocked)
                else:
                    tracker._record(name, "skipped", "tidak dijalankan oleh Airflow")
        failed = [name for name in core.TASKS if tracker.tasks[name]["state"] == "failed"]
        if failed:
            summary["error"] = tracker.tasks[failed[0]]["message"]
        else:
            summary.update({
                "status": "success", "articles_rows": len(ctx["final"]),
                "distinct_doi": int(ctx["final"]["DOI"].nunique()), "journals_rows": len(ctx["cleaned_doaj"]),
                "journal_license_rows": len(ctx["journal_license"]),
                "matched": ctx["integration_stats"]["matched"],
                "articles_fingerprint": core.articles_fingerprint(ctx["target_dir"] / "publications.db"),
            })

    # ---- sama dengan blok finally di run_pipeline() notebook
    tracker.save()
    quality = None
    try:
        quality = core.save_quality_report(ctx)
    except Exception as error:
        print(f"   ⚠️ Quality report gagal ditulis: {error}")
    table = tracker.table()
    table.insert(1, "upstream", [", ".join(core.PIPELINE_DAG[t]) or "-" for t in table["task"]])
    core.display(table[["task", "upstream", "state", "retries", "duration_seconds", "message"]])
    summary["duration_seconds"] = round(time.time() - meta["started"], 1)
    history_file = core.LOG_DIR / "pipeline_run_history.csv"
    history = pd.DataFrame([{k: summary.get(k) for k in core.HISTORY_COLUMNS}])
    if history_file.exists():
        history = pd.concat([pd.read_csv(history_file, dtype=str), history], ignore_index=True)
    history[core.HISTORY_COLUMNS].to_csv(history_file, index=False)
    try:
        core.write_monitoring(ctx, summary, tracker, quality)
    except Exception as error:
        print(f"   ⚠️ Monitoring/alert gagal ditulis: {error}")
    try:
        core.write_run_metadata(ctx, summary, tracker)
    except Exception as error:
        print(f"   ⚠️ Run metadata gagal ditulis: {error}")

    shutil.rmtree(folder, ignore_errors=True)          # state antar task tidak diperlukan lagi
    print(f"   {'✅' if summary['status'] == 'success' else '❌'} {summary['run_id']}: {summary['status']}"
          f" ({summary['duration_seconds']} detik)")
    return {k: summary.get(k) for k in ("run_id", "status", "error", "articles_fingerprint")}
