"""Dashboard monitoring statis: satu file HTML dari logs/ pipeline.

Sumber: logs/monitoring_summary.csv, logs/task_runs.csv, logs/alerts.csv, logs/quality_reports/.
Hasil : <K5_BASE_DIR>/dashboard/dashboard.html (plotly.js ikut di dalam file → bisa dibuka offline).
Bisa dijalankan sebagai task Airflow (build_dashboard) atau manual:
    K5_BASE_DIR=<folder data> python -m k5_pipeline.dashboard
"""
import html
import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go

BASE_DIR = Path(os.environ.get("K5_BASE_DIR", "/opt/airflow/k5_data"))
LOG_DIR = BASE_DIR / "logs"
OUT_FILE = BASE_DIR / "dashboard" / "dashboard.html"
TASK_ORDER = ["extract_crossref", "extract_doaj", "extract_fx", "write_manifest", "raw_validation",
              "clean_crossref", "clean_doaj", "integration", "load", "processed_validation", "publish"]
STATE_COLOR = {"success": "#2e7d32", "failed": "#c62828", "skipped": "#9e9e9e",
               "retrying": "#f9a825", "running": "#1565c0", "pending": "#e0e0e0"}
RESULT_COLOR = {"PASS": "#2e7d32", "WARN": "#f9a825", "FAIL": "#c62828", "NOT_RUN": "#9e9e9e"}
LAYOUT = dict(template="plotly_white", margin=dict(l=10, r=10, t=40, b=10), height=340,
              font=dict(family="Segoe UI, Arial, sans-serif", size=12))


def read_csv(path):
    return pd.read_csv(path, dtype=str) if path.exists() else pd.DataFrame()


def run_label(run_id):
    """run_20261126T092731499213 → 26-11 09:27:31 (UTC)"""
    stamp = str(run_id).removeprefix("run_")
    return f"{stamp[6:8]}-{stamp[4:6]} {stamp[9:11]}:{stamp[11:13]}:{stamp[13:15]}"


def fig_html(fig, first):
    return fig.to_html(full_html=False, include_plotlyjs=True if first else False,
                       config={"displaylogo": False, "responsive": True})


def table_html(df, columns, max_rows=15):
    if df.empty:
        return "<p class='empty'>Belum ada data.</p>"
    df = df[[c for c in columns if c in df.columns]].head(max_rows).fillna("")
    head = "".join(f"<th>{html.escape(c)}</th>" for c in df.columns)
    rows = []
    for _, row in df.iterrows():
        cells = []
        for column, value in row.items():
            text = html.escape(str(value))
            css = ""
            if column in ("status", "quality_gate", "result", "severity", "state"):
                css = f" class='tag tag-{text.lower()}'"
            cells.append(f"<td><span{css}>{text}</span></td>" if css else f"<td>{text}</td>")
        rows.append("<tr>" + "".join(cells) + "</tr>")
    return f"<div class='table-wrap'><table><thead><tr>{head}</tr></thead><tbody>{''.join(rows)}</tbody></table></div>"


def kpi(label, value, tone=""):
    return f"<div class='kpi {tone}'><div class='kpi-label'>{html.escape(label)}</div>" \
           f"<div class='kpi-value'>{html.escape(str(value))}</div></div>"


def build_dashboard():
    monitoring = read_csv(LOG_DIR / "monitoring_summary.csv")
    task_runs = read_csv(LOG_DIR / "task_runs.csv")
    alerts = read_csv(LOG_DIR / "alerts.csv")
    generated = pd.Timestamp.now(tz="Asia/Makassar").strftime("%Y-%m-%d %H:%M:%S WITA")
    sections, first = [], True

    if monitoring.empty:
        sections.append("<p class='empty'>Belum ada run yang tercatat di logs/monitoring_summary.csv.</p>")
    else:
        monitoring = monitoring.sort_values("run_id").reset_index(drop=True)
        monitoring_text = monitoring.copy()                # untuk tabel: angka tampil seperti di CSV
        monitoring["label"] = monitoring["run_id"].map(run_label)
        for column in ("duration_seconds", "articles_rows", "match_rate_pct", "warnings", "total_retries"):
            monitoring[column] = pd.to_numeric(monitoring[column], errors="coerce")
        last = monitoring.iloc[-1]
        n_error = int((alerts["severity"] == "ERROR").sum()) if not alerts.empty else 0
        n_success = int((monitoring["status"] == "success").sum())
        cards = [
            kpi("Status run terakhir", last["status"], "ok" if last["status"] == "success" else "bad"),
            kpi("Quality gate terakhir", last["quality_gate"],
                "ok" if last["quality_gate"] == "PASS" else "bad" if last["quality_gate"] == "FAIL" else ""),
            kpi("Snapshot", last["snapshot_date"]),
            kpi("Durasi (detik)", "" if pd.isna(last["duration_seconds"]) else last["duration_seconds"]),
            kpi("Artikel", "-" if pd.isna(last["articles_rows"]) else f"{int(last['articles_rows']):,}"),
            kpi("Match rate DOAJ", "-" if pd.isna(last["match_rate_pct"]) else f"{last['match_rate_pct']:.2f}%"),
            kpi("Run sukses / total", f"{n_success} / {len(monitoring)}"),
            kpi("Alert ERROR (semua run)", n_error, "bad" if n_error else "ok"),
        ]
        sections.append(f"<p class='muted'>Run terakhir: <b>{html.escape(last['run_id'])}</b> "
                        f"({html.escape(last['run_type'])}), task gagal: {html.escape(last['failed_tasks'])}</p>"
                        f"<div class='kpis'>{''.join(cards)}</div>")

        # 1. durasi per run
        fig = go.Figure(go.Bar(
            x=monitoring["label"], y=monitoring["duration_seconds"],
            marker_color=[STATE_COLOR.get(s, "#607d8b") for s in monitoring["status"]],
            customdata=monitoring[["run_id", "snapshot_date", "run_type", "status", "quality_gate"]],
            hovertemplate="%{customdata[0]}<br>snapshot %{customdata[1]} (%{customdata[2]})<br>"
                          "status %{customdata[3]}, gate %{customdata[4]}<br>%{y} detik<extra></extra>"))
        fig.update_layout(title="Durasi per run (hijau = success, merah = failed)",
                          xaxis_title="waktu run (UTC)", yaxis_title="detik", **LAYOUT)
        sections.append(f"<div class='card'>{fig_html(fig, first)}</div>")
        first = False

        # 2. status task per run (heatmap)
        if not task_runs.empty:
            runs = monitoring["run_id"].tolist()
            states = task_runs[task_runs["run_id"].isin(runs)].drop_duplicates(["run_id", "task"], keep="last")
            pivot = states.pivot(index="task", columns="run_id", values="state").reindex(index=TASK_ORDER,
                                                                                           columns=runs)
            codes = {state: i for i, state in enumerate(STATE_COLOR)}
            z = pivot.apply(lambda col: col.map(lambda s: codes.get(s, codes["pending"])))
            n = len(STATE_COLOR)
            scale = []
            for i, color in enumerate(STATE_COLOR.values()):
                scale += [[i / n, color], [(i + 1) / n, color]]
            fig = go.Figure(go.Heatmap(
                z=z.values, x=[run_label(r) for r in runs], y=TASK_ORDER, text=pivot.fillna("-").values,
                hovertemplate="%{y}<br>%{x}<br>%{text}<extra></extra>", colorscale=scale,
                zmin=-0.5, zmax=n - 0.5, showscale=False, xgap=2, ygap=2))
            fig.update_layout(title="Status 11 task per run (hijau success, merah failed, abu-abu skipped)",
                              yaxis_autorange="reversed", **{**LAYOUT, "height": 420})
            sections.append(f"<div class='card'>{fig_html(fig, first)}</div>")

            # 3. durasi task run terakhir
            latest = states[states["run_id"] == runs[-1]].copy()
            latest["duration_seconds"] = pd.to_numeric(latest["duration_seconds"], errors="coerce")
            latest = latest.set_index("task").reindex(TASK_ORDER).reset_index()
            fig = go.Figure(go.Bar(
                y=latest["task"], x=latest["duration_seconds"], orientation="h",
                marker_color=[STATE_COLOR.get(s, "#e0e0e0") for s in latest["state"].fillna("pending")],
                customdata=latest[["state", "message"]].fillna("-"),
                hovertemplate="%{y}: %{x} detik<br>%{customdata[0]}<br>%{customdata[1]}<extra></extra>"))
            fig.update_layout(title=f"Durasi task pada run terakhir ({runs[-1]})", xaxis_title="detik",
                              yaxis_autorange="reversed", **{**LAYOUT, "height": 380})
            sections.append(f"<div class='card'>{fig_html(fig, first)}</div>")

        # 4. hasil quality rule per run
        reports = []
        for run_id in monitoring["run_id"]:
            path = LOG_DIR / "quality_reports" / f"quality_report_{run_id}.csv"
            if path.exists():
                reports.append(pd.read_csv(path, dtype=str))
        if reports:
            quality = pd.concat(reports, ignore_index=True)
            counts = quality.groupby(["run_id", "result"]).size().unstack(fill_value=0)
            fig = go.Figure([go.Bar(name=result, x=[run_label(r) for r in counts.index], y=counts[result],
                                    marker_color=RESULT_COLOR.get(result, "#607d8b"))
                             for result in ["PASS", "WARN", "FAIL", "NOT_RUN"] if result in counts.columns])
            fig.update_layout(title="Hasil quality rule per run", barmode="stack", yaxis_title="jumlah rule",
                              **LAYOUT)
            sections.append(f"<div class='card'>{fig_html(fig, first)}</div>")
            last_quality = quality[quality["run_id"] == monitoring["run_id"].iloc[-1]]
            not_pass = last_quality[last_quality["result"] != "PASS"]
            sections.append("<div class='card'><h2>Quality rule run terakhir yang tidak PASS</h2>"
                            + table_html(not_pass, ["layer", "dimension", "rule", "actual", "expected",
                                                    "severity", "result"], 40) + "</div>")

        recent = monitoring_text.iloc[::-1]
        sections.append("<div class='card'><h2>Monitoring summary (10 run terakhir)</h2>" + table_html(
            recent, ["run_id", "run_type", "snapshot_date", "status", "failed_tasks", "skipped_tasks",
                     "total_retries", "duration_seconds", "slowest_task", "articles_rows", "match_rate_pct",
                     "quality_gate", "warnings", "snapshot_age_days"], 10) + "</div>")

    if not alerts.empty:
        alerts = alerts.sort_values("time", ascending=False)
    sections.append("<div class='card'><h2>Alert terbaru</h2>" + table_html(
        alerts, ["time", "run_id", "severity", "source", "message"], 20) + "</div>")

    page = f"""<!doctype html>
<html lang="id"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Monitoring Pipeline K5</title>
<style>
body {{ margin: 0; background: #f5f6f8; color: #1f2328; font-family: "Segoe UI", Arial, sans-serif; }}
main {{ max-width: 1200px; margin: 0 auto; padding: 20px 16px 40px; }}
h1 {{ font-size: 22px; margin: 0 0 4px; }} h2 {{ font-size: 15px; margin: 0 0 10px; }}
.muted {{ color: #57606a; font-size: 13px; }}
.kpis {{ display: grid; grid-template-columns: repeat(auto-fill, minmax(150px, 1fr)); gap: 10px; margin: 12px 0 16px; }}
.kpi {{ background: #fff; border: 1px solid #d0d7de; border-radius: 8px; padding: 10px 12px; }}
.kpi.ok {{ border-left: 4px solid #2e7d32; }} .kpi.bad {{ border-left: 4px solid #c62828; }}
.kpi-label {{ font-size: 12px; color: #57606a; }} .kpi-value {{ font-size: 18px; font-weight: 600; margin-top: 2px; }}
.card {{ background: #fff; border: 1px solid #d0d7de; border-radius: 8px; padding: 12px; margin-bottom: 14px; }}
.table-wrap {{ overflow-x: auto; }}
table {{ border-collapse: collapse; width: 100%; font-size: 12px; }}
th, td {{ border-bottom: 1px solid #eaeef2; padding: 5px 8px; text-align: left; white-space: nowrap; }}
th {{ background: #f6f8fa; }}
.tag {{ padding: 1px 6px; border-radius: 10px; font-weight: 600; }}
.tag-success, .tag-pass {{ background: #dcfce7; color: #166534; }}
.tag-failed, .tag-fail, .tag-error {{ background: #fee2e2; color: #991b1b; }}
.tag-warn, .tag-warning {{ background: #fef9c3; color: #854d0e; }}
.tag-skipped, .tag-not_run, .tag-not_reached {{ background: #e5e7eb; color: #374151; }}
.empty {{ color: #57606a; font-style: italic; }}
</style></head><body><main>
<h1>Monitoring Scientific Publication Pipeline — Kelompok 5</h1>
<p class="muted">Dibuat {generated} dari {html.escape(str(LOG_DIR))}. File statis: diperbarui setiap task
build_dashboard (Airflow) atau script ini dijalankan.</p>
{''.join(sections)}
</main></body></html>"""
    OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = OUT_FILE.with_name(OUT_FILE.name + ".tmp")
    tmp.write_text(page, encoding="utf-8")
    tmp.replace(OUT_FILE)
    print(f"📊 Dashboard ditulis: {OUT_FILE} ({OUT_FILE.stat().st_size / 1024:.0f} KB)")
    return str(OUT_FILE)


if __name__ == "__main__":
    build_dashboard()
