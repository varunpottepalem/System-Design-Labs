"""Geohash (with 8-neighbor boundary fix) and adaptive Quadtree spatial index."""

from __future__ import annotations

import math
from dataclasses import dataclass

BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def geohash_encode(lat: float, lon: float, precision: int = 6) -> str:
    lat_min, lat_max = -90.0, 90.0
    lon_min, lon_max = -180.0, 180.0
    bits = 0
    bit_count = 0
    is_lon = True
    chars: list[str] = []

    while len(chars) < precision:
        if is_lon:
            mid = (lon_min + lon_max) / 2
            if lon >= mid:
                bits = (bits << 1) | 1
                lon_min = mid
            else:
                bits <<= 1
                lon_max = mid
        else:
            mid = (lat_min + lat_max) / 2
            if lat >= mid:
                bits = (bits << 1) | 1
                lat_min = mid
            else:
                bits <<= 1
                lat_max = mid
        is_lon = not is_lon
        bit_count += 1
        if bit_count == 5:
            chars.append(BASE32[bits])
            bits = 0
            bit_count = 0
    return "".join(chars)


def geohash_bbox(gh: str) -> tuple[float, float, float, float]:
    lat_min, lat_max = -90.0, 90.0
    lon_min, lon_max = -180.0, 180.0
    is_lon = True
    for ch in gh:
        val = BASE32.index(ch)
        for bit in range(4, -1, -1):
            if is_lon:
                mid = (lon_min + lon_max) / 2
                if (val >> bit) & 1:
                    lon_min = mid
                else:
                    lon_max = mid
            else:
                mid = (lat_min + lat_max) / 2
                if (val >> bit) & 1:
                    lat_min = mid
                else:
                    lat_max = mid
            is_lon = not is_lon
    return lat_min, lat_max, lon_min, lon_max


def geohash_neighbors(gh: str) -> list[str]:
    lat_min, lat_max, lon_min, lon_max = geohash_bbox(gh)
    c_lat = (lat_min + lat_max) / 2
    c_lon = (lon_min + lon_max) / 2
    d_lat = lat_max - lat_min
    d_lon = lon_max - lon_min
    p = len(gh)
    cells = {gh}
    for dy in (-1, 0, 1):
        for dx in (-1, 0, 1):
            n_lat = max(-89.999, min(89.999, c_lat + dy * d_lat))
            n_lon = ((c_lon + dx * d_lon + 180.0) % 360.0) - 180.0
            cells.add(geohash_encode(n_lat, n_lon, p))
    return sorted(cells)


class GeohashGridIndex:
    def __init__(self, precision: int = 6) -> None:
        self.precision = precision
        self.cells: dict[str, dict[str, tuple[float, float]]] = {}
        self.entity_cell: dict[str, str] = {}

    def upsert(self, entity_id: str, lat: float, lon: float) -> str:
        old = self.entity_cell.get(entity_id)
        cell = geohash_encode(lat, lon, self.precision)
        if old and old != cell and old in self.cells:
            self.cells[old].pop(entity_id, None)
        self.cells.setdefault(cell, {})[entity_id] = (lat, lon)
        self.entity_cell[entity_id] = cell
        return cell

    def nearby(self, lat: float, lon: float, radius_km: float, include_neighbors: bool = True) -> list[tuple[str, float]]:
        center_cell = geohash_encode(lat, lon, self.precision)
        target_cells = geohash_neighbors(center_cell) if include_neighbors else [center_cell]
        found: list[tuple[str, float]] = []
        for c in target_cells:
            for eid, (elat, elon) in self.cells.get(c, {}).items():
                dist = haversine_km(lat, lon, elat, elon)
                if dist <= radius_km:
                    found.append((eid, round(dist, 3)))
        found.sort(key=lambda x: x[1])
        return found


@dataclass(frozen=True)
class Point:
    entity_id: str
    lat: float
    lon: float


class Quadtree:
    def __init__(self, lat_min: float, lat_max: float, lon_min: float, lon_max: float, capacity: int = 4, depth: int = 0) -> None:
        self.lat_min, self.lat_max = lat_min, lat_max
        self.lon_min, self.lon_max = lon_min, lon_max
        self.capacity = capacity
        self.depth = depth
        self.points: list[Point] = []
        self.children: list[Quadtree] = []

    def _contains(self, lat: float, lon: float) -> bool:
        return self.lat_min <= lat <= self.lat_max and self.lon_min <= lon <= self.lon_max

    def _subdivide(self) -> None:
        mid_lat = (self.lat_min + self.lat_max) / 2
        mid_lon = (self.lon_min + self.lon_max) / 2
        self.children = [
            Quadtree(mid_lat, self.lat_max, self.lon_min, mid_lon, self.capacity, self.depth + 1),
            Quadtree(mid_lat, self.lat_max, mid_lon, self.lon_max, self.capacity, self.depth + 1),
            Quadtree(self.lat_min, mid_lat, self.lon_min, mid_lon, self.capacity, self.depth + 1),
            Quadtree(self.lat_min, mid_lat, mid_lon, self.lon_max, self.capacity, self.depth + 1),
        ]
        for p in self.points:
            for c in self.children:
                if c.insert(p):
                    break
        self.points.clear()

    def insert(self, p: Point) -> bool:
        if not self._contains(p.lat, p.lon):
            return False
        if not self.children:
            if len(self.points) < self.capacity or self.depth >= 12:
                self.points.append(p)
                return True
            self._subdivide()
        for c in self.children:
            if c.insert(p):
                return True
        return False

    def max_depth(self) -> int:
        if not self.children:
            return self.depth
        return max(c.max_depth() for c in self.children)
