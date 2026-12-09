FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY wsgi.py .

RUN useradd --system --uid 10001 chat
USER 10001
EXPOSE 5000

# gthread: cada conexão SSE ocupa uma thread; 2 workers x 100 threads por Pod.
# Sem --preload: cada worker cria seu próprio Hub (Pub/Sub) e varredor de presença.
CMD ["gunicorn", "wsgi:app", "--bind", "0.0.0.0:5000", \
     "--worker-class", "gthread", "--workers", "2", "--threads", "100", \
     "--graceful-timeout", "10", "--access-logfile", "-"]
