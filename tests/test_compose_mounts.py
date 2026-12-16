import ast
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
PROJECT_PACKAGES = {p.name for p in ROOT.iterdir() if p.is_dir() and (p / "__init__.py").exists()}

# the modules each service runs (DAG commands, compose commands)
AIRFLOW_MODULES = ["spark_jobs.transform_job", "load.postgres_loader", "load.quality", "load.segments", "forecast.train"]
API_MODULES = ["api.app"]


def needed_packages(module: str, seen: set[str] | None = None) -> set[str]:
    seen = set() if seen is None else seen
    if module in seen:
        return set()
    seen.add(module)
    path = ROOT / (module.replace(".", "/") + ".py")
    if not path.exists():
        return set()
    found = {module.split(".")[0]}
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        names = [a.name for a in node.names] if isinstance(node, ast.Import) else \
                [node.module] if isinstance(node, ast.ImportFrom) and node.module and node.level == 0 else []
        for name in names:
            if name.split(".")[0] in PROJECT_PACKAGES:
                found |= needed_packages(name, seen)
    return found


def mounted_packages(service: str) -> set[str]:
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    volumes = compose["services"][service].get("volumes", [])
    return {m.group(1) for v in volumes if (m := re.match(r"\./([\w]+)(?:/|:)", v.split(":")[0] + ":"))}


def test_airflow_mounts_every_package_its_tasks_import():
    needed = set().union(*(needed_packages(m) for m in AIRFLOW_MODULES))
    missing = needed - mounted_packages("airflow")
    assert not missing, f"Airflow tasks import {sorted(missing)} but docker-compose.yml does not mount them"


def test_api_mounts_every_package_it_imports():
    needed = set().union(*(needed_packages(m) for m in API_MODULES))
    missing = needed - mounted_packages("api")
    assert not missing, f"the API imports {sorted(missing)} but docker-compose.yml does not mount them"


def test_segment_loader_does_not_depend_on_routing():
    # it once imported routing.graph for two constants, a package Airflow does not mount
    assert "routing" not in needed_packages("load.segments")
    assert "transform" in needed_packages("load.segments")   # the shared constants now live there
