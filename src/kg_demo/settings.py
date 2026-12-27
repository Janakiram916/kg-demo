"""Configuration, read from .env (see .env.example)."""

import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from psycopg2.extensions import connection

ROOT = Path(__file__).resolve().parents[2]

load_dotenv(ROOT / ".env")


def connect(database: str) -> connection:
    """Connect to the "SOURCE", "WAREHOUSE" or "TEAM" Postgres."""
    return psycopg2.connect(
        host=os.environ[f"{database}_DB_HOST"],
        port=os.environ[f"{database}_DB_PORT"],
        dbname=os.environ[f"{database}_DB_NAME"],
        user=os.environ[f"{database}_DB_USER"],
        password=os.environ[f"{database}_DB_PASSWORD"],
    )


def db_url(database: str) -> str:
    """SQLAlchemy-style URL of the "SOURCE" or "WAREHOUSE" Postgres."""
    env = {
        k: os.environ[f"{database}_DB_{k}"] for k in ("USER", "PASSWORD", "HOST", "PORT", "NAME")
    }
    return "postgresql://{USER}:{PASSWORD}@{HOST}:{PORT}/{NAME}".format(**env)
