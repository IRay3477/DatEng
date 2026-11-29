# Scientific Publication Pipeline — Kelompok 5

Mini project Data Engineering (A), Teknologi Informasi Universitas Udayana.
Dosen: Dr. Eng. Desy Purnami Singgih Putri, S.Si., M.Sc.

| Nama | NIM |
|---|---|
| I Made Ray Adhya Khrisna | 2305551003 |
| Ida Bagus Komang Adi Prayista | 2305551070 |
| Nolan Mahotama Abipantara Urya Gotama | 2305551111 |

## 1. Use case
Menggabungkan metadata artikel ilmiah (Crossref) dengan data jurnal open access (DOAJ) dan kurs (ExchangeRate-API) agar setiap artikel sampel dapat dicek: apakah jurnalnya terdaftar di DOAJ, apa lisensinya, dan berapa APC-nya dalam USD.
Grain output: **1 baris = 1 artikel (DOI unik)**.

## 2. Sumber data & integration key
| Sumber | Endpoint | Cara ambil | Peran |
|---|---|---|---|
| Crossref REST API | `api.crossref.org/works` | stratified random sampling: 1.250 artikel per tahun terbit, 2011 s.d. tahun snapshot | fakta artikel (grain) |
| DOAJ | `doaj.org/csv` | seluruh CSV jurnal | lookup per jurnal (`doaj_id`) |
| ExchangeRate-API | `open.er-api.com/v6/latest/USD` | kurs USD terbaru | konversi APC ke USD |

Integration key: **Print ISSN**, lalu **Online ISSN** bila Print ISSN tidak cocok. LEFT JOIN Crossref ← DOAJ dengan `validate="many_to_one"` (N artikel : 1 jurnal). ISSN DOAJ yang dipakai lebih dari satu jurnal tidak dipakai sebagai key. Hasil join dicatat di `match_status`: `matched_print_issn`, `matched_online_issn`, `ambiguous_issn`, `no_issn`, `not_matched_to_doaj`.

## 3. Arsitektur
```
Crossref API ─┐
DOAJ CSV ─────┼─► raw/ (apa adanya) ─► write_manifest ─► raw_validation ─► clean_crossref ┐
Kurs API ─────┘                                                        └► clean_doaj ─────┴─► integration
   ─► load (Parquet + SQLite di work/<run_id>) ─► processed_validation (quality gate) ─► publish
   ─► processed/ atau processed_backfill/snapshot_date=<tgl>/      log & metadata ─► logs/
```
Diagram arsitektur final:
![Arsitektur final](https://raw.githubusercontent.com/IRay3477/DatEng/main/docs/Diagram_Arsitektur_Final_Kelompok_5.png)

11 task dalam `PIPELINE_DAG` (8 level), dijalankan berurutan sesuai topological order. Diagram DAG (dependency antar-task):
![DAG](https://raw.githubusercontent.com/IRay3477/DatEng/main/docs/Diagram_DAG_Kelompok_5_Final.png)

## 4. Struktur folder (Google Drive: `MyDrive/kelompok5_publication_pipeline/`)
```
raw/
  crossref/ingestion_date=<tgl>/crossref_<tahun>.jsonl.gz
  doaj/ingestion_date=<tgl>/doaj_journals.csv
  fx_rates/ingestion_date=<tgl>/fx_rates_usd.json
  _manifests/manifest_<tgl>.json        ← penanda snapshot lengkap
staging/                                 ← Crossref yang sudah di-flatten (CSV)
processed/                               ← snapshot terbaru
  articles_enriched/issued_year=<tahun>/ ← Parquet dipartisi per tahun terbit
  journals_doaj.parquet, journal_license.parquet, fx_rates.parquet
  publications.db                        ← SQLite (articles, journals_doaj, journal_license, fx_rates, pipeline_runs)
processed_backfill/snapshot_date=<tgl>/  ← hasil backfill, terpisah dari processed/
logs/
  task_runs.csv, task_events.csv, pipeline_run_history.csv
  monitoring_summary.csv, alerts.csv
  quality_reports/quality_report_<run_id>.csv
  run_metadata/run_metadata_<run_id>.json
evidence/<skenario>/<run_id>/            ← salinan bukti run kunci + manifests/ + index.csv (Bagian 13)
requirements.txt                         ← ditulis notebook (Bagian 13)
```
README ini disimpan di repository GitHub (root) dan di folder pengumpulan Google Drive (`project/`), tidak di folder pipeline Drive. Folder pengumpulan juga berisi notebook di `notebook/`, salinan `evidence/`, diagram di `docs/`, salinan data pipeline di `data/` (`raw/`, `processed/`, `processed_backfill/`), `bonus_airflow/`, dan `github_action/`.

## Jadwal otomatis (GitHub Actions)
Workflow `.github/workflows/monthly_pipeline.yml` menjalankan pipeline di server GitHub setiap tanggal 1 pukul 09:00 WITA (`cron: "0 1 1 * *"` dalam UTC), tanpa Colab atau laptop yang menyala. Runner `scheduler_github/run_pipeline_gha.py` memanggil `run_pipeline()` dari kode notebook yang diekspor ke `bonus_airflow/dags/k5_pipeline/core.py`, jadi 11 task tetap dieksekusi berurutan. Runner memakai Python 3.12 dengan versi pandas, numpy, pyarrow, dan requests yang sama dengan `requirements.txt` (Colab memakai Python 3.13).
- Hasil run (raw, processed, logs, dashboard) di-commit ke branch `data`, termasuk run yang gagal. `staging/` dan `work/` tidak disimpan.
- Email polite pool dibaca dari repository secret `CROSSREF_EMAIL`.
- Jalankan manual: tab **Actions** → *Monthly pipeline (Kelompok 5)* → **Run workflow**. `snapshot_date` kosong = snapshot hari ini (WITA); isi tanggal hanya untuk rerun/backfill snapshot yang raw-nya sudah ada di branch `data`.
- Uji manual 2026-11-29 00:51 WITA: success, snapshot 2026-11-29, 209 request Crossref (0 gagal), 20.000 artikel, 23.670 jurnal, 3.729 match (18,64%), gate PASS + 2 WARNING (KPW tanpa kurs; `fx_date` 2026-11-28), durasi 397,7 detik.
- Hanya satu penjadwal yang dipakai: DAG Airflow (bonus) perlu dibiarkan paused agar tidak ada dua run terjadwal di tanggal yang sama.
- Salinan kedua file ada di folder pengumpulan `project/github_action/` (file workflow disalin sebagai `monthly_pipeline.yml`), bersama salinan branch `data` setelah tiga run uji (`raw/`, `processed/`, `logs/`, `dashboard/`).

Bonus (tidak wajib): `bonus_airflow/` menjalankan pipeline yang sama dengan Apache Airflow di Docker dan membuat dashboard monitoring HTML statis. Cara menjalankan dan hasil ujinya ada di `bonus_airflow/README.md`.

## 5. Cara menjalankan
1. Buka notebook `Kelompok_5_Scientific_Publication_Pipeline.ipynb` di Google Colab: [buka di Colab](https://colab.research.google.com/github/IRay3477/DatEng/blob/main/Kelompok_5_Scientific_Publication_Pipeline.ipynb).
2. Buat secret `CROSSREF_EMAIL` di panel 🔑 **Secrets** (isi: email untuk polite pool Crossref) dan aktifkan **Notebook access**. Email tidak ditulis di kode.
3. Atur `INGESTION_DATE` di sel konfigurasi (lihat bagian 6).
4. Jalankan **Runtime → Restart and run all**. Notebook meminta izin mount Google Drive.

Dependency: `pip install -r requirements.txt`. File ini ditulis oleh notebook (Bagian 13) dari versi package yang benar-benar terpasang di Colab saat run. Versi Python saat run: 3.13.18 (Google Colab), tercatat di baris komentar `requirements.txt`.

## 6. Parameter & mode run
| Parameter / fungsi | Arti |
|---|---|
| `INGESTION_DATE = None` | snapshot = tanggal hari ini (WITA); data diambil dari ketiga API bila raw hari ini belum lengkap |
| `INGESTION_DATE = "YYYY-MM-DD"` | memproses snapshot tanggal tersebut. Jika raw-nya sudah lengkap, tidak ada request ke API. Jika belum lengkap, data hanya diambil bila tanggalnya sama dengan hari ini (WITA); selain itu ditolak |
| `run_pipeline(snapshot_date)` | satu entry point untuk seluruh DAG; mengembalikan ringkasan run |
| `scheduled_run()` | entry point untuk scheduler: `run_pipeline(<tanggal hari ini WITA>)` |
| schedule | `0 9 1 * *` Asia/Makassar (tanggal 1 setiap bulan, 09:00 WITA). Notebook tetap manual; jadwal **aktif lewat GitHub Actions** (lihat "Jadwal otomatis") |

Aturan 1 snapshot = 1 hari: snapshot yang belum lengkap hanya boleh diambil pada tanggal snapshot itu sendiri, karena ketiga sumber hanya menyediakan kondisi saat ini. Tanggal lain ditolak (`SnapshotDateError`) sebelum task pertama berjalan.

`run_type` ditentukan otomatis: `normal` (snapshot terbaru, run pertama), `rerun` (snapshot terbaru yang pernah di-run), `backfill` (snapshot lebih lama dari snapshot lengkap terbaru).

Contoh perintah. Tidak ada parameter `--mode`; mode dipilih otomatis dari tanggal yang diberikan. Di Colab, pemanggilan fungsi dijalankan di sel notebook:
```python
# di luar Colab: pip install -r requirements.txt
run_pipeline("2026-11-26")   # snapshot terbaru yang raw-nya lengkap: normal (run pertama) atau rerun
run_pipeline("2026-10-30")   # snapshot lama yang raw-nya lengkap: backfill → processed_backfill/snapshot_date=2026-10-30/
run_pipeline()               # tanpa tanggal: snapshot hari ini (WITA); diambil dari API bila raw belum lengkap
run_pipeline("2026-10-01")   # lebih lama dari snapshot terbaru dan raw tidak ada: backfill ditolak
run_pipeline("2026-12-25")   # bukan hari ini dan raw tidak ada: ditolak (SnapshotDateError)
```

Parameter lain di sel konfigurasi (Bagian 0), terpisah dari kode task:

| Parameter | Nilai | Arti |
|---|---|---|
| `MIN_YEAR` | 2011 | tahun terbit paling awal; tahun terakhir = tahun snapshot |
| `CROSSREF_ROWS_PER_YEAR` | 1250 | kuota artikel per tahun terbit |
| `CROSSREF_DELAY` | 1.0 | jeda antar-request Crossref (detik, polite pool); juga dasar backoff retry (2 dan 4 detik) |
| `DOAJ_MIN_ROWS` | 20000 | batas minimum baris DOAJ (cek raw) |
| `FX_MIN_CURRENCIES` | 100 | batas minimum jumlah mata uang (cek raw) |
| `HTTP_MAX_RETRIES` | 3 | jumlah percobaan request HTTP |

Batas freshness (`FRESHNESS_MAX_DAYS = 35`) didefinisikan di sel quality gate (Bagian 9).

## 7. Quality rules
Quality gate dijalankan pada kandidat output di `work/<run_id>` **sebelum** publish.
- **STOP** (gagal → run berhenti, processed lama tidak diganti):
  - 12 cek raw validation: jumlah artikel per tahun = kuota, total artikel dan baris DOAJ = manifest, DOI tidak kosong, kolom ISSN dan kolom kunci DOAJ ada, DOAJ ≥ 20.000 baris, judul jurnal tidak kosong, basis kurs USD, ≥ 100 mata uang, kurs > 0, kurs USD = 1.
  - 17 cek read-back pada Parquet + SQLite kandidat: row count = hasil transform, DOI tidak NULL dan tidak duplikat, schema kolom, kolom wajib tidak NULL, konsistensi `match_status`/`doaj_id`, foreign key, DOI Parquet = DOI SQLite.
- **WARNING** (dicatat, publish tetap jalan): mata uang APC tanpa kurs, tahun terbit tidak valid, ISSN ambigu, `fx_date` ≠ `snapshot_date`, umur snapshot > 35 hari (tidak dicek untuk backfill).

Schema validation yang diperiksa: kolom wajib, nilai wajib tidak kosong, primary key (DOI unik), foreign key, dan allowed values (`match_status`, basis dan nilai kurs). Tipe data dan format tanggal belum diperiksa sebagai rule (lihat bagian 10).

Status gate: `PASS`, `FAIL`, `NOT_REACHED` (cek STOP yang sempat jalan lolos, tetapi run berhenti sebelum read-back), `NOT_RUN`. Hasil per rule: `logs/quality_reports/quality_report_<run_id>.csv`. Ringkasan per run: `logs/monitoring_summary.csv`; alert ERROR/WARNING: `logs/alerts.csv`.

## 8. Retry & failure policy
- **Retry** hanya untuk request HTTP di task extract dan hanya untuk transient failure: timeout, koneksi putus, HTTP 429/5xx. Maksimal 3 percobaan, backoff 2 dan 4 detik.
- **Langsung stop** untuk HTTP 4xx lain, schema berubah (nama/jumlah kolom), key tidak unik, atau cek validasi gagal.
- Task gagal → `failed`; hanya task turunannya yang `skipped`, cabang lain tetap berjalan.
- Processed hanya diganti oleh task `publish`: salinan diverifikasi dulu, lalu swap; swap gagal → rollback; sesi mati di tengah swap → `recover_processed()` pada run berikutnya.

## 9. Rerun & backfill
- **Load = full refresh per snapshot** (bukan upsert). Rerun snapshot yang sama memakai raw yang sudah ada dan menghasilkan isi tabel `articles` yang identik (dibandingkan lewat `articles_fingerprint`).
- **Backfill** hanya untuk snapshot yang raw-nya sudah lengkap tersimpan; hasilnya ditulis ke `processed_backfill/snapshot_date=<tgl>/` sehingga `processed/` (snapshot terbaru) tidak tertimpa. Snapshot yang tidak pernah diambil tidak bisa di-backfill.
- Setiap run menulis `logs/run_metadata/run_metadata_<run_id>.json`: raw yang dipakai (path + checksum), output (path + checksum), row count, versi package. Checksum `publications.db` selalu berubah antar run karena tabel `pipeline_runs` bertambah, dan nama file partisi Parquet berisi UUID acak yang berbeda setiap run. Karena itu perbandingan isi data antar run memakai `articles_fingerprint`; checksum dipakai untuk memastikan file yang dipakai/dihasilkan satu run tidak berubah setelahnya.

## 10. Keterbatasan
- **Match rate rendah** (lihat run terakhir di bawah). `not_matched_to_doaj` berarti jurnalnya tidak ada di DOAJ atau ISSN-nya tidak cocok, **bukan** berarti artikel tidak terindeks di mana pun: DOAJ hanya berisi jurnal open access yang mendaftar.
- **Sampel acak berganti setiap snapshot.** Selisih angka antar snapshot bukan tren.
- **Normalisasi ISSN membuang nilai yang formatnya tidak valid** (dijadikan kosong, tidak diperbaiki), sehingga sebagian artikel bisa jatuh ke `no_issn`.
- `doaj_id` adalah nomor baris DOAJ setelah dedup pada snapshot tersebut, jadi tidak stabil antar snapshot.
- **Jadwal otomatis hanya lewat GitHub Actions.** Notebook Colab tetap manual. Jadwal GitHub dapat tertunda saat server ramai dan dinonaktifkan otomatis jika repository 60 hari tanpa aktivitas. Data run terjadwal tersimpan di branch `data` (sekitar 100 MB per snapshot), bukan di Google Drive.
- Uji kegagalan (API error, crash saat publish, kandidat rusak) memakai **simulasi** di notebook.
- Alert baru berupa file CSV, belum dikirim ke email/chat.
- Kurs bisa tertinggal satu hari dari tanggal snapshot; selisihnya dicatat sebagai WARNING (`fx_date` ≠ `snapshot_date`).
- Belum ada lock untuk mencegah dua run berjalan bersamaan pada folder yang sama.
- HTTP 429 diulang dengan backoff yang sama; header `Retry-After` belum dibaca.
- Validasi memeriksa struktur, kelengkapan, dan konsistensi, belum akurasi nilai terhadap sumber aslinya.
- Tipe data kolom dan format tanggal belum dicek sebagai rule (SQLite juga tidak menegakkan tipe yang dideklarasikan), dan cek skema SQLite hanya membandingkan jumlah kolom, bukan namanya.
- DOAJ dan kurs hanya menyediakan data saat ini, sehingga snapshot lama tidak bisa diambil ulang.

## Hasil run acuan
Angka dari snapshot 2026-11-26. Snapshot lain memakai sampel acak yang berbeda, jadi angkanya akan berbeda dan selisihnya bukan tren.

| | |
|---|---|
| snapshot_date | 2026-11-26 |
| artikel (1 baris = 1 DOI) | 20.000 |
| jurnal DOAJ (setelah dedup) | 23.667 |
| artikel match ke DOAJ | 3.827 (19,13%): 1.673 via Print ISSN, 2.154 via Online ISSN |
| artikel tanpa ISSN (`no_issn`) | 160 |
| quality gate | PASS (34 rule, 2 WARNING: 1 jurnal dengan APC mata uang KPW yang tidak ada di tabel kurs; `fx_date` 2026-11-25 ≠ snapshot 2026-11-26) |
| ekstraksi ketiga sumber | 627,6 detik (208 request Crossref) |
