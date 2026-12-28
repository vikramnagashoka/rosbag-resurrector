"""A page opened on an index that has since been deleted and built again."""

from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from resurrector.ingest.indexer import BagIndex, index_bag
from resurrector.ingest.scanner import scan_path
from tests.fixtures.known_values_bag import write_known_values_bag
from tests.fixtures.odd_bags import write_odd_bags


@pytest.mark.asyncio
async def test_a_page_never_gets_another_recording(tmp_path, monkeypatch):
    """Would catch: a page with one bag open showing, exporting and deleting
    the bag that got its number when the index was built again."""
    monkeypatch.setenv("RESURRECTOR_DB_PATH", str(tmp_path / "index.db"))
    from resurrector.dashboard.api import app

    first, second = tmp_path / "a" / "first.mcap", tmp_path / "b" / "second.mcap"
    write_known_values_bag(first)
    second.parent.mkdir()
    write_odd_bags(tmp_path)
    (tmp_path / "robot_names.fixture").rename(second)

    def build(bag):
        for file in tmp_path.glob("index.db*"):
            file.unlink()
        index = BagIndex(tmp_path / "index.db")
        bag_id, _ = index_bag(index, next(iter(scan_path(bag))))
        index.close()
        return bag_id

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        bag_id = build(first)
        page = {"X-Index-Id": (await client.get("/api/bags")).headers["X-Index-Id"]}
        url = f"/api/bags/{bag_id}"
        assert (await client.get(f"{url}/stats?topic=/ramp", headers=page)).status_code == 200

        assert build(second) == bag_id   # the same number
        note = {"t_sec": 1, "text": "here"}
        for r in (
            await client.get(f"{url}/stats?topic=/log", headers=page),
            await client.get(f"{url}/topics/cam_a/frame/0?index={page['X-Index-Id']}"),   # an <img>
            await client.post(f"{url}/annotations", json=note, headers=page),
            await client.delete(url, headers=page),
        ):
            assert r.status_code == 409 and r.json()["detail"]["kind"] == "index_rebuilt", r.text
            assert r.headers["X-Index-Id"] != page["X-Index-Id"]

        # A page opened now, or a script that sends no ID.
        now = (await client.get("/api/bags")).headers
        assert (await client.get(f"{url}/annotations", headers={"X-Index-Id": now["X-Index-Id"]})).json()["annotations"] == []
        assert (await client.post(f"{url}/annotations", json=note)).status_code == 200
