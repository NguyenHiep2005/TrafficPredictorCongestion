from __future__ import annotations

import math

M_PER_DEG_LAT = 111_320.0                       # metres per degree of latitude
LAT0 = 21.02                                    # Hanoi
M_PER_DEG_LNG = M_PER_DEG_LAT * math.cos(math.radians(LAT0))   # metres per degree of longitude at LAT0


def distance_m(a: tuple[float, float], b: tuple[float, float]) -> float:
    return math.hypot((a[0] - b[0]) * M_PER_DEG_LAT, (a[1] - b[1]) * M_PER_DEG_LNG)
