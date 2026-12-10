FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .

EXPOSE 8000
# Single gunicorn process (one lease sweeper + one pointer refresher) with a
# large gthread pool: dozens of long-polling /claim requests each occupy their
# own thread while report/status/ack keep getting threads immediately, so a
# 40-way waiting claim fan-out never blocks writes. The queue pointer and
# cutover state are shared via PostgreSQL, so running two containers of this
# image (ports 8000/8001) stays consistent.
ENV GUNICORN_THREADS=128
CMD ["sh", "-c", "exec gunicorn --workers 1 --threads ${GUNICORN_THREADS} --bind 0.0.0.0:8000 --timeout 120 --graceful-timeout 30 --access-logfile - --error-logfile - app:app"]
