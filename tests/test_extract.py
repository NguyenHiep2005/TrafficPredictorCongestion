"""
test_extract.py

Tests for extract/here_client.py. No test touches the network: urlopen is
replaced by a fake.
"""

import io
import json
import urllib.error

import pytest

from extract import here_client
from extract.regions import DEFAULT_REGIONS
from extract.here_client import (
    ExtractError,
    build_url,
    check_output_writable,
    fetch_snapshot,
    load_env_file,
    save_snapshot,
    snapshot_path,
)

SNAPSHOT = {"sourceUpdated": "2026-11-13T08:35:47Z", "results": []}
SECRET = "SECRET-KEY-123"
REGION = DEFAULT_REGIONS[1]  # nga_tu_so (circle)


def _fake_urlopen(payload: bytes):
    def fake(url, timeout=None):
        return io.BytesIO(payload)

    return fake


class TestBuildUrl:
    def test_bbox_region(self):
        url = build_url(SECRET, DEFAULT_REGIONS[0])
        assert "in=bbox%3A105.828%2C21.006%2C105.882%2C21.049" in url
        assert "locationReferencing=shape" in url
        assert f"apiKey={SECRET}" in url

    def test_circle_region(self):
        url = build_url(SECRET, REGION)
        assert "in=circle%3A21.0031%2C105.8202%3Br%3D800" in url


class TestFetchSnapshot:
    def test_returns_parsed_snapshot(self, monkeypatch):
        monkeypatch.setattr(here_client.urllib.request, "urlopen", _fake_urlopen(json.dumps(SNAPSHOT).encode()))
        assert fetch_snapshot(SECRET, REGION) == {**SNAPSHOT, "region": "nga_tu_so"}

    def test_http_error_hides_key_and_url(self, monkeypatch):
        def boom(url, timeout=None):
            raise urllib.error.HTTPError(url, 401, "Unauthorized", {}, None)

        monkeypatch.setattr(here_client.urllib.request, "urlopen", boom)
        with pytest.raises(ExtractError) as exc:
            fetch_snapshot(SECRET, REGION)
        assert "401" in str(exc.value)
        assert SECRET not in str(exc.value)
        assert SECRET not in repr(exc.value.__cause__)

    def test_network_error_hides_key(self, monkeypatch):
        def boom(url, timeout=None):
            raise urllib.error.URLError(f"cannot reach {url}")

        monkeypatch.setattr(here_client.urllib.request, "urlopen", boom)
        with pytest.raises(ExtractError) as exc:
            fetch_snapshot(SECRET, REGION)
        assert SECRET not in str(exc.value)
        assert exc.value.__cause__ is None

    def test_invalid_json_raises(self, monkeypatch):
        monkeypatch.setattr(here_client.urllib.request, "urlopen", _fake_urlopen(b"<html>"))
        with pytest.raises(ExtractError, match="invalid JSON"):
            fetch_snapshot(SECRET, REGION)

    def test_payload_without_results_raises(self, monkeypatch):
        monkeypatch.setattr(here_client.urllib.request, "urlopen", _fake_urlopen(b'{"foo": 1}'))
        with pytest.raises(ExtractError, match="unexpected payload"):
            fetch_snapshot(SECRET, REGION)


class TestSaveSnapshot:
    def test_file_name_comes_from_source_updated(self, tmp_path):
        assert snapshot_path(SNAPSHOT, tmp_path).name == "hanoi_flow_hanoi_20261113T083547Z.json"
        tagged = {**SNAPSHOT, "region": "nga_tu_so"}
        assert snapshot_path(tagged, tmp_path).name == "hanoi_flow_nga_tu_so_20261113T083547Z.json"

    def test_same_time_different_regions_are_both_saved(self, tmp_path):
        assert save_snapshot({**SNAPSHOT, "region": "a"}, tmp_path) is not None
        assert save_snapshot({**SNAPSHOT, "region": "b"}, tmp_path) is not None

    def test_empty_leftover_file_does_not_block_saving(self, tmp_path):
        snapshot_path(SNAPSHOT, tmp_path).write_bytes(b"")  # crash leftover
        path = save_snapshot(SNAPSHOT, tmp_path)
        assert path is not None and json.loads(path.read_text()) == SNAPSHOT

    def test_saves_and_roundtrips(self, tmp_path):
        path = save_snapshot(SNAPSHOT, tmp_path / "raw")
        assert json.loads(path.read_text()) == SNAPSHOT
        assert not list(path.parent.glob("*.tmp"))

    def test_same_source_updated_is_skipped(self, tmp_path):
        assert save_snapshot(SNAPSHOT, tmp_path) is not None
        assert save_snapshot(SNAPSHOT, tmp_path) is None

    def test_saved_file_is_readable_by_adapter(self, tmp_path):
        from transform.adapters import adapt_snapshot, load_snapshot

        path = save_snapshot(SNAPSHOT, tmp_path)
        assert adapt_snapshot(load_snapshot(path)) == []


class TestLoadEnvFile:
    def test_loads_values_without_overriding_existing(self, tmp_path, monkeypatch):
        env = tmp_path / ".env"
        env.write_text("# comment\nFOO_TEST=bar\nQUOTED_TEST=\"x y\"\nKEEP_TEST=new\n")
        monkeypatch.delenv("FOO_TEST", raising=False)
        monkeypatch.delenv("QUOTED_TEST", raising=False)
        monkeypatch.setenv("KEEP_TEST", "old")
        load_env_file(env)
        import os

        assert os.environ["FOO_TEST"] == "bar"
        assert os.environ["QUOTED_TEST"] == "x y"
        assert os.environ["KEEP_TEST"] == "old"
        monkeypatch.delenv("FOO_TEST")
        monkeypatch.delenv("QUOTED_TEST")

    def test_missing_file_is_fine(self, tmp_path):
        load_env_file(tmp_path / "nope.env")


class TestCheckOutputWritable:
    def test_creates_missing_dir_and_leaves_no_probe(self, tmp_path):
        out = tmp_path / "raw"
        check_output_writable(out)
        assert out.is_dir() and list(out.iterdir()) == []

    def test_unwritable_target_raises_before_any_api_call(self, tmp_path):
        blocker = tmp_path / "file"
        blocker.write_text("not a directory")
        with pytest.raises(ExtractError, match="cannot write"):
            check_output_writable(blocker / "raw")
