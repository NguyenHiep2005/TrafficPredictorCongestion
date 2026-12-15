

from __future__ import annotations

import math
from dataclasses import dataclass

_M_PER_DEG = 111_320.0


@dataclass(frozen=True)
class Region:
    name: str
    bbox: tuple[float, float, float, float] | None = None  # west, south, east, north
    center: tuple[float, float] | None = None  # lat, lng
    radius_m: float | None = None

    def __post_init__(self) -> None:
        if (self.bbox is None) == (self.center is None):
            raise ValueError("a region needs exactly one of bbox or center+radius")
        if self.center is not None and not self.radius_m:
            raise ValueError("a circle region needs radius_m > 0")

    @property
    def in_param(self) -> str:
        """Value of HERE's `in` query parameter."""
        if self.bbox is not None:
            w, s, e, n = self.bbox
            return f"bbox:{w},{s},{e},{n}"
        lat, lng = self.center
        return f"circle:{lat},{lng};r={int(self.radius_m)}"


def _to_xy(lat: float, lng: float, lat0: float) -> tuple[float, float]:
    return lng * _M_PER_DEG * math.cos(math.radians(lat0)), lat * _M_PER_DEG


def regions_overlap(a: Region, b: Region) -> bool:
    """True if the two regions share any area (equirectangular approximation)."""
    if a.bbox and b.bbox:
        aw, as_, ae, an = a.bbox
        bw, bs, be, bn = b.bbox
        return aw < be and bw < ae and as_ < bn and bs < an
    if a.center and b.center:
        lat0 = (a.center[0] + b.center[0]) / 2
        ax, ay = _to_xy(*a.center, lat0)
        bx, by = _to_xy(*b.center, lat0)
        return math.hypot(ax - bx, ay - by) < a.radius_m + b.radius_m
    circle, box = (a, b) if a.center else (b, a)
    w, s, e, n = box.bbox
    lat0 = circle.center[0]
    cx, cy = _to_xy(*circle.center, lat0)
    x0, y0 = _to_xy(s, w, lat0)
    x1, y1 = _to_xy(n, e, lat0)
    nearest_x = min(max(cx, x0), x1)
    nearest_y = min(max(cy, y0), y1)
    return math.hypot(cx - nearest_x, cy - nearest_y) < circle.radius_m


DEFAULT_REGIONS: tuple[Region, ...] = (
    Region("trung_tam", bbox=(105.828, 21.006, 105.882, 21.049)),
    Region("nga_tu_so", center=(21.0031, 105.8202), radius_m=800),
    Region("tran_duy_hung", center=(21.0074, 105.7935), radius_m=1800),
)


def select_regions(names: list[str] | None) -> list[Region]:
    """Return the default regions, or only those named (ValueError if unknown)."""
    if not names:
        return list(DEFAULT_REGIONS)
    by_name = {r.name: r for r in DEFAULT_REGIONS}
    unknown = [n for n in names if n not in by_name]
    if unknown:
        raise ValueError(f"unknown region(s) {unknown}; available: {sorted(by_name)}")
    return [by_name[n] for n in names]
