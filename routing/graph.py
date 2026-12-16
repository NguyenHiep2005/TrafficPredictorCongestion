from __future__ import annotations

import heapq
import math
from collections import defaultdict
from dataclasses import dataclass, field

from transform.geo import M_PER_DEG_LAT, M_PER_DEG_LNG, distance_m

SNAP_M = 5.0
ACCESS_RADIUS_M = 400.0
ACCESS_CANDIDATES = 8
ACCESS_SLACK_M = 100.0    # only nodes about as near as the nearest one are start/end candidates
ACCESS_SPEED_KMH = 10.0   # cost of getting from the clicked point to the road network
MIN_SPEED_KMH = 3.0       # a stopped segment is slow, not impassable
DEFAULT_SPEED_KMH = 20.0  # segment without any reading

_M_PER_DEG = M_PER_DEG_LAT
_KX = M_PER_DEG_LNG


@dataclass
class Segment:
    segment_id: str
    coords: list[tuple[float, float]]           # driving order
    name: str | None = None
    speed_kmh: float | None = None              # current speed; None if unknown
    free_flow_kmh: float | None = None
    status: str = "unknown"
    is_closed: bool = False


@dataclass
class Edge:
    to: int
    length_m: float
    segment: str
    a: tuple[float, float]
    b: tuple[float, float]


@dataclass
class Route:
    distance_m: float
    duration_s: float
    duration_free_flow_s: float
    pieces: list[dict] = field(default_factory=list)
    start_gap_m: float = 0.0
    end_gap_m: float = 0.0


class NoRoute(Exception):
    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason


class RoadGraph:
    def __init__(self, segments: list[Segment], snap_m: float = SNAP_M) -> None:
        self.segments = {s.segment_id: s for s in segments}
        self.snap_m = snap_m
        self._node_of: dict[tuple[int, int], int] = {}
        self.node_pos: list[tuple[float, float]] = []
        self.edges: dict[int, list[Edge]] = defaultdict(list)
        for seg in segments:
            if seg.is_closed:
                continue
            for a, b in zip(seg.coords, seg.coords[1:]):
                na, nb = self._node(a), self._node(b)
                if na != nb:
                    self.edges[na].append(Edge(nb, distance_m(a, b), seg.segment_id, a, b))

    def _node(self, p: tuple[float, float]) -> int:
        key = (round(p[0] * _M_PER_DEG / self.snap_m), round(p[1] * _KX / self.snap_m))
        if key not in self._node_of:
            self._node_of[key] = len(self.node_pos)
            self.node_pos.append((p[0], p[1]))
        return self._node_of[key]

    def _speed(self, segment_id: str) -> float:
        seg = self.segments[segment_id]
        speed = seg.speed_kmh if seg.speed_kmh is not None else (seg.free_flow_kmh or DEFAULT_SPEED_KMH)
        return max(speed, MIN_SPEED_KMH)

    def _free_speed(self, segment_id: str) -> float:
        seg = self.segments[segment_id]
        return max(seg.free_flow_kmh or seg.speed_kmh or DEFAULT_SPEED_KMH, MIN_SPEED_KMH)

    def nearest_nodes(self, p: tuple[float, float], radius_m: float = ACCESS_RADIUS_M,
                      k: int = ACCESS_CANDIDATES) -> list[tuple[float, int]]:
        found = sorted((distance_m(p, pos), n) for n, pos in enumerate(self.node_pos))
        if not found or found[0][0] > radius_m:
            return []
        limit = min(radius_m, found[0][0] + ACCESS_SLACK_M)
        return [(d, n) for d, n in found[:k] if d <= limit]

    def route(self, start: tuple[float, float], end: tuple[float, float]) -> Route:
        starts, ends = self.nearest_nodes(start), self.nearest_nodes(end)
        if not starts:
            raise NoRoute("start_outside", "start point is outside the areas with traffic data")
        if not ends:
            raise NoRoute("end_outside", "end point is outside the areas with traffic data")

        access = ACCESS_SPEED_KMH / 3.6
        exit_cost = {n: d / access for d, n in ends}
        best: dict[int, float] = {}
        came_from: dict[int, tuple[int, Edge] | None] = {}
        heap: list[tuple[float, int]] = []
        for d, n in starts:
            cost = d / access
            if cost < best.get(n, math.inf):
                best[n], came_from[n] = cost, None
                heapq.heappush(heap, (cost, n))

        goal, goal_total = None, math.inf
        while heap:
            cost, n = heapq.heappop(heap)
            if cost > best.get(n, math.inf) or cost >= goal_total:
                if cost >= goal_total:
                    break
                continue
            if n in exit_cost and cost + exit_cost[n] < goal_total:
                goal, goal_total = n, cost + exit_cost[n]
            for e in self.edges.get(n, ()):
                new = cost + e.length_m / (self._speed(e.segment) / 3.6)
                if new < best.get(e.to, math.inf):
                    best[e.to], came_from[e.to] = new, (n, e)
                    heapq.heappush(heap, (new, e.to))
        if goal is None:
            raise NoRoute("not_connected", "no connected road between these points in the collected data")
        if came_from[goal] is None:
            raise NoRoute("same_point", "start and end are at the same place on the road network")

        path: list[Edge] = []
        node = goal
        while came_from[node] is not None:
            node, edge = came_from[node]
            path.append(edge)
        path.reverse()
        return self._summarise(path, start, end, goal)

    def _summarise(self, path: list[Edge], start, end, goal: int) -> Route:
        start_node = self.node_pos[self._node(path[0].a)] if path else self.node_pos[goal]
        route = Route(0.0, 0.0, 0.0, start_gap_m=distance_m(start, start_node),
                      end_gap_m=distance_m(end, self.node_pos[goal]))
        for e in path:
            route.distance_m += e.length_m
            route.duration_s += e.length_m / (self._speed(e.segment) / 3.6)
            route.duration_free_flow_s += e.length_m / (self._free_speed(e.segment) / 3.6)
            if not route.pieces or route.pieces[-1]["segment_id"] != e.segment:
                seg = self.segments[e.segment]
                route.pieces.append({"segment_id": seg.segment_id, "name": seg.name, "status": seg.status,
                                     "speed_kmh": seg.speed_kmh, "length_m": 0.0, "coords": [list(e.a)]})
            route.pieces[-1]["coords"].append(list(e.b))
            route.pieces[-1]["length_m"] += e.length_m
        for piece in route.pieces:
            piece["length_m"] = round(piece["length_m"], 1)
        return route
