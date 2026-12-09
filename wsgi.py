"""Ponto de entrada WSGI (gunicorn wsgi:app)."""
import logging

from app import create_app

logging.basicConfig(level=logging.INFO)
app = create_app()
