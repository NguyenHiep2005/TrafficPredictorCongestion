import pytest

from routing.graph import NoRoute, RoadGraph, Segment, distance_m

LAT, LNG = 21.0, 105.85
STEP = 0.002  # about 200 m


def pt(col, row):
    return (LAT - row * STEP, LNG + col * STEP)


A, B, C, D, E, F = pt(0, 0), pt(1, 0), pt(2, 0), pt(0, 1), pt(1, 1), pt(2, 1)


def grid(top_speed=10.0, bottom_speed=50.0, closed_bottom=False):
    return [
        Segment("top", [A, B, C], name="Top", speed_kmh=top_speed, free_flow_kmh=50, status="congested"),
        Segment("left", [A, D], name="Left", speed_kmh=40, free_flow_kmh=40, status="free"),
        Segment("bottom", [D, E, F], name="Bottom", speed_kmh=bottom_speed, free_flow_kmh=50,
                status="free", is_closed=closed_bottom),
        Segment("right", [F, C], name="Right", speed_kmh=40, free_flow_kmh=40, status="free"),
    ]


def names(route):
    return [p["name"] for p in route.pieces]


def test_takes_the_faster_detour_when_the_direct_street_is_jammed():
    route = RoadGraph(grid(top_speed=5)).route(A, C)
    assert names(route) == ["Left", "Bottom", "Right"]
    assert route.distance_m == pytest.approx(2 * distance_m(A, D) + 2 * distance_m(A, B), rel=0.01)


def test_takes_the_direct_street_when_it_flows():
    assert names(RoadGraph(grid(top_speed=50)).route(A, C)) == ["Top"]


def test_one_way_streets_are_respected():
    # C -> A would need the top street westbound: it does not exist
    with pytest.raises(NoRoute) as err:
        RoadGraph(grid()).route(C, A)
    assert err.value.reason == "not_connected"


def test_closed_segments_are_avoided():
    assert names(RoadGraph(grid(top_speed=5, closed_bottom=True)).route(A, C)) == ["Top"]


def test_points_near_the_road_are_snapped():
    near_a = (A[0] + 0.0005, A[1])  # ~55 m north of A
    route = RoadGraph(grid(top_speed=50)).route(near_a, C)
    assert names(route) == ["Top"] and 40 < route.start_gap_m < 70


def test_points_far_from_any_road_are_rejected():
    with pytest.raises(NoRoute) as err:
        RoadGraph(grid()).route((LAT + 0.05, LNG), C)
    assert err.value.reason == "start_outside"


def test_durations_use_current_and_free_flow_speeds():
    route = RoadGraph(grid(top_speed=25)).route(A, C)
    length = 2 * distance_m(A, B)
    assert names(route) == ["Top"]
    assert route.duration_s == pytest.approx(length / (25 / 3.6), rel=0.01)
    assert route.duration_free_flow_s == pytest.approx(length / (50 / 3.6), rel=0.01)


def test_unknown_speed_falls_back_to_free_flow():
    segs = grid()
    segs[0].speed_kmh = None  # top street without a fresh reading: driven at its free-flow 50 km/h
    assert names(RoadGraph(segs).route(A, C)) == ["Top"]


def test_same_point_is_reported():
    with pytest.raises(NoRoute) as err:
        RoadGraph(grid()).route(B, (B[0] + 0.0001, B[1]))
    assert err.value.reason == "same_point"


def test_nearby_end_cannot_be_reached_by_jumping():
    # B is only 200 m from A, but the access leg must not replace driving
    route = RoadGraph(grid(top_speed=50)).route(A, B)
    assert names(route) == ["Top"] and route.distance_m == pytest.approx(distance_m(A, B), rel=0.01)
