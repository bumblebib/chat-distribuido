"""Execução local para desenvolvimento/demonstração.

    python run.py --port 5001
    python run.py --port 5002      # outra "réplica", mesmo Redis

Em produção (container) usa-se gunicorn com wsgi:app.
"""
import argparse
import logging

from app import create_app

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    # threaded=True: cada conexão SSE ocupa uma thread.
    create_app().run(host=args.host, port=args.port, threaded=True, debug=False)
