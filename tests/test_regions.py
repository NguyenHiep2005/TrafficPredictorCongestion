"""test_regions.py - region definitions and the no-overlap guarantee."""

from itertools import combinations

import pytest

from extract.regions import DEFAULT_REGIONS, Region, regions_overlap, select_regions


@pytest.mark.parametrize("a,b", list(combinations(DEFAULT_REGIONS, 2)), ids=lambda r: getattr(r, "name", ""))
def test_default_regions_do_not_overlap(a, b):
    assert not regions_overlap(a, b), f"{a.name} overlaps {b.name}"


def test_region_names_are_unique():
    names = [r.name for r in DEFAULT_REGIONS]
    assert len(names) == len(set(names))


class TestOverlapDetection:
    def test_circles(self):
        a = Region("a", center=(21.0, 105.8), radius_m=1000)
        near = Region("b", center=(21.0, 105.81), radius_m=1000)  # ~1.04 km apart
        far = Region("c", center=(21.0, 105.9), radius_m=1000)
        assert regions_overlap(a, near) and not regions_overlap(a, far)

    def test_bboxes(self):
        a = Region("a", bbox=(0, 0, 1, 1))
        assert regions_overlap(a, Region("b", bbox=(0.5, 0.5, 2, 2)))
        assert not regions_overlap(a, Region("c", bbox=(2, 2, 3, 3)))

    def test_circle_and_bbox_both_orders(self):
        box = Region("box", bbox=(105.80, 21.00, 105.81, 21.01))
        inside = Region("in", center=(21.005, 105.805), radius_m=100)
        outside = Region("out", center=(21.05, 105.9), radius_m=100)
        for x, y in ((box, inside), (inside, box)):
            assert regions_overlap(x, y)
        for x, y in ((box, outside), (outside, box)):
            assert not regions_overlap(x, y)


class TestRegion:
    def test_in_param_formats(self):
        assert Region("a", bbox=(1, 2, 3, 4)).in_param == "bbox:1,2,3,4"
        assert Region("a", center=(21.0, 105.8), radius_m=800).in_param == "circle:21.0,105.8;r=800"

    def test_needs_exactly_one_shape(self):
        with pytest.raises(ValueError):
            Region("bad")
        with pytest.raises(ValueError):
            Region("bad", bbox=(1, 2, 3, 4), center=(1, 2), radius_m=5)

    def test_circle_needs_radius(self):
        with pytest.raises(ValueError):
            Region("bad", center=(1, 2))


class TestSelectRegions:
    def test_default_is_all(self):
        assert select_regions(None) == list(DEFAULT_REGIONS)

    def test_by_name(self):
        assert [r.name for r in select_regions(["nga_tu_so"])] == ["nga_tu_so"]

    def test_unknown_name_raises(self):
        with pytest.raises(ValueError, match="unknown region"):
            select_regions(["atlantis"])
