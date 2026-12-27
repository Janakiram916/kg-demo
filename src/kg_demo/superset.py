"""Send the dashboards in superset/assets to Superset, or save changes made in Superset back there.

Superset recognises everything by its uuid, so sending it again replaces it and adds no copies.
"""

import io
import json
import os
import sys
import zipfile
from pathlib import Path
from typing import Any

import requests
import yaml
from psycopg2 import sql

from kg_demo.settings import ROOT, connect

ASSETS = ROOT / "superset" / "assets"
READER = "dashboard_reader"
REPORT_SCHEMAS = ["reports", "ops"]


class Superset:
    def __init__(self) -> None:
        self.api = f"http://127.0.0.1:{os.environ['SUPERSET_PORT']}/api/v1"
        self.session = requests.Session()
        login = {
            "username": os.environ["SUPERSET_ADMIN_USERNAME"],
            "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db",
        }
        token = self.call("POST", "security/login", json=login).json()["access_token"]
        self.session.headers["Authorization"] = f"Bearer {token}"
        csrf_token = self.call("GET", "security/csrf_token/").json()["result"]
        self.session.headers["X-CSRFToken"] = csrf_token

    def call(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        response = self.session.request(method, f"{self.api}/{path}", timeout=60, **kwargs)
        if not response.ok:
            raise RuntimeError(
                f"Superset {method} {path}: {response.status_code} {response.text[:2000]}"
            )
        return response


def create_reader() -> None:
    """A warehouse user that can read only what our own dashboard needs."""
    user = sql.Identifier(READER)
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute("select 1 from pg_roles where rolname = %s", (READER,))
        action = "alter" if cur.fetchone() else "create"
        cur.execute(
            sql.SQL(f"{action} role {{}} login password %s").format(user),
            (os.environ["DASHBOARD_READER_PASSWORD"],),
        )
        for name in REPORT_SCHEMAS:
            schema = sql.Identifier(name)
            for statement in (
                "create schema if not exists {schema}",
                "grant usage on schema {schema} to {user}",
                "grant select on all tables in schema {schema} to {user}",
                # dbt creates its views again on every run.
                "alter default privileges in schema {schema} grant select on tables to {user}",
            ):
                cur.execute(sql.SQL(statement).format(schema=schema, user=user))
    conn.close()


def import_assets() -> None:
    bundle = io.BytesIO()
    with zipfile.ZipFile(bundle, "w") as archive:
        for file in sorted(ASSETS.rglob("*.yaml")):
            # Superset ignores the name of the top folder, but needs one.
            archive.write(file, f"assets/{file.relative_to(ASSETS).as_posix()}")
    passwords = {
        "databases/team.yaml": os.environ["TEAM_DB_PASSWORD"],
        "databases/warehouse.yaml": os.environ["DASHBOARD_READER_PASSWORD"],
    }
    Superset().call(
        "POST",
        "assets/import/",
        files={"bundle": ("assets.zip", bundle.getvalue())},
        data={"passwords": json.dumps(passwords)},
    )


def export_assets() -> None:
    """Replace the files of the charts, datasets and dashboards with what is in Superset now."""
    superset = Superset()
    files = {
        str(yaml.safe_load(file.read_text(encoding="utf-8"))["uuid"]): file
        for file in ASSETS.glob("*/**/*.yaml")
    }
    found = set()
    for file in list(ASSETS.glob("dashboards/*.yaml")):
        slug = yaml.safe_load(file.read_text(encoding="utf-8"))["slug"]
        dashboard = superset.call("GET", f"dashboard/{slug}").json()["result"]["id"]
        content = superset.call("GET", f"dashboard/export/?q=!({dashboard})").content
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            for name in archive.namelist():
                path = Path(*Path(name).parts[1:])
                if path.name == "metadata.yaml":
                    continue
                exported = archive.read(name).decode("utf-8")
                uuid = str(yaml.safe_load(exported)["uuid"])
                found.add(uuid)
                target = files.get(uuid, ASSETS / path)
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(exported, encoding="utf-8", newline="\n")
    for uuid, file in files.items():
        if uuid not in found:
            file.unlink()  # Removed from the dashboard in Superset. Git still has it.


if __name__ == "__main__":
    if sys.argv[1:] == ["export"]:
        export_assets()
    else:
        create_reader()
        import_assets()
