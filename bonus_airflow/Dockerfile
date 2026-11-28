# Image Airflow resmi + package pipeline Kelompok 5.
# apache-airflow ikut disebut agar pip tidak mengganti versi Airflow saat memasang package lain.
FROM apache/airflow:3.3.2-python3.12
COPY requirements-k5.txt /requirements-k5.txt
RUN pip install --no-cache-dir "apache-airflow==3.3.2" -r /requirements-k5.txt
