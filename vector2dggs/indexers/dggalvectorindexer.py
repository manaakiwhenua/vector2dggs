import math
from collections.abc import Iterable, Sequence
from functools import cache, lru_cache
from typing import Any, cast

import dggal
import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import shapely
from shapely.geometry import LineString, MultiPolygon, Point, Polygon

import vector2dggs.constants as const
from vector2dggs.indexers.vectorindexer import VectorIndexer

# One-off library setup per process; pool workers import this module afresh.
dggal.pydggal_setup(dggal.Application(appGlobals=globals()))

_NULL_ZONE = 2**64 - 1

# The OGC DGGRS register (OGC API - DGGS Annex B). The 4R, RTEA, Z7 and
# NUNIQ grids are not registered.
_OGC_DGGRS = "https://www.opengis.net/def/dggrs/OGC/1.0/"


@cache
def _dggrs(class_name: str) -> Any:
    """One grid object per process: cffi handles neither pickle nor fork."""
    return getattr(dggal, class_name)()


# -- direct C calls ----------------------------------------------------------
# The wrapper builds a Python object per zone, point and vertex, and never
# releases the arrays the library hands back. These call the same C
# functions through the wrapper's own cffi handles (dggal.lib / dggal.ffi,
# an undocumented surface, so dggal is pinned and tests/classes/dggal.py
# checks every helper against the wrapper) into buffers viewed as numpy.
# Angles are radians at the C level; the helpers take and give degrees.

_ffi, _lib = dggal.ffi, dggal.lib
_RAD, _DEG = math.pi / 180, 180 / math.pi
_ARRAY_OFFSET = _lib.class_Array.offset
_POINT_BYTES = _ffi.sizeof("eC_GeoPoint")


def _array_members(instance: Any) -> Any:
    return _ffi.cast(
        "struct class_members_Array *", _ffi.cast("char *", instance) + _ARRAY_OFFSET
    )


def _take_zones(instance: Any) -> np.ndarray:
    """Copy a library-owned zone Array out as uint64, then release it."""
    if instance == _ffi.NULL:
        return np.empty(0, dtype=np.uint64)
    m = _array_members(instance)
    zones = np.frombuffer(_ffi.buffer(m.array, m.count * 8), dtype=np.uint64).copy()
    _lib.Instance_delete(instance)
    return zones


def _take_points(instance: Any) -> np.ndarray:
    """Copy a library-owned GeoPoint Array out as (lon, lat) degrees."""
    if instance == _ffi.NULL:
        return np.empty((0, 2))
    m = _array_members(instance)
    pts = np.frombuffer(
        _ffi.buffer(m.array, m.count * _POINT_BYTES), dtype=np.float64
    ).reshape(-1, 2)
    out = pts[:, ::-1] * _DEG
    _lib.Instance_delete(instance)
    return out


def _list_zones(
    dggrs: Any, level: int, bounds: tuple[float, float, float, float]
) -> np.ndarray:
    minx, miny, maxx, maxy = bounds
    extent = _ffi.new(
        "eC_GeoExtent *",
        {
            "ll": {"lat": miny * _RAD, "lon": minx * _RAD},
            "ur": {"lat": maxy * _RAD, "lon": maxx * _RAD},
        },
    )
    return _take_zones(_lib.DGGRS_listZones(dggrs.impl, level, extent))


def _sub_zones(dggrs: Any, zone: int, depth: int) -> np.ndarray:
    return _take_zones(_lib.DGGRS_getSubZones(dggrs.impl, zone, depth))


def _zone_level(dggrs: Any, zone: int) -> int:
    return int(_lib.DGGRS_getZoneLevel(dggrs.impl, zone))


def _first_sub_zone(dggrs: Any, zone: int, depth: int) -> int:
    return int(_lib.DGGRS_getFirstSubZone(dggrs.impl, zone, depth))


def _centroids(dggrs: Any, zones: np.ndarray) -> np.ndarray:
    n = len(zones)
    buf = _ffi.new("eC_GeoPoint[]", max(n, 1))
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneWGS84Centroid
    for i, z in enumerate(zones.tolist()):
        fn(impl, z, buf + i)
    pts = np.frombuffer(_ffi.buffer(buf, n * _POINT_BYTES), dtype=np.float64)
    return pts.reshape(-1, 2)[:, ::-1] * _DEG


def _corners(dggrs: Any, zones: np.ndarray) -> list[np.ndarray]:
    """Each zone's corner vertices as (lon, lat) degrees; at most six."""
    n = len(zones)
    buf = _ffi.new("eC_GeoPoint[]", max(6 * n, 1))
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneWGS84Vertices
    counts = [fn(impl, z, buf + 6 * i) for i, z in enumerate(zones.tolist())]
    pts = np.frombuffer(_ffi.buffer(buf, 6 * n * _POINT_BYTES), dtype=np.float64)
    pts = pts.reshape(n, 6, 2)[:, :, ::-1] * _DEG
    return [pts[i, :c] for i, c in enumerate(counts)]


def _refined_outline(dggrs: Any, zone: int) -> np.ndarray:
    return _take_points(_lib.DGGRS_getZoneRefinedWGS84Vertices(dggrs.impl, zone, 0))


def _points_to_zones(
    dggrs: Any, level: int, lons: np.ndarray, lats: np.ndarray
) -> np.ndarray:
    pt = _ffi.new("eC_GeoPoint *")
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneFromWGS84Centroid
    out = np.empty(len(lons), dtype=np.uint64)
    for i, (lon, lat) in enumerate(zip(lons.tolist(), lats.tolist(), strict=True)):
        pt.lat = lat * _RAD
        pt.lon = lon * _RAD
        out[i] = fn(impl, level, pt)
    return out


def _edge_neighbours(dggrs: Any, zone: int) -> list[int]:
    buf = _ffi.new("eC_DGGRSZone[6]")
    n = _lib.DGGRS_getZoneNeighbors(dggrs.impl, zone, buf, _ffi.NULL)
    return [int(buf[i]) for i in range(n)]


def _primary_parents(dggrs: Any, zones: np.ndarray) -> np.ndarray:
    impl, fn = dggrs.impl, _lib.DGGRS_getZonePrimaryParent
    return np.fromiter((fn(impl, z) for z in zones.tolist()), np.uint64, len(zones))


@lru_cache(maxsize=1 << 17)
def _primary_children(class_name: str, zone: int) -> tuple[int, ...]:
    """The sub-zones whose primary parent is this zone: 7 on 7H (6 for a
    pentagon), 1 to 7 on 3H. Bounded: siblings share a parent, so a small
    cache serves a feature's compaction; unbounded it would grow with
    every parent a run touches."""
    d = _dggrs(class_name)
    subs = _sub_zones(d, zone, 1)
    return tuple(subs[_primary_parents(d, subs) == np.uint64(zone)].tolist())


def _centroid_child(dggrs: Any, zone: int) -> int:
    return int(_lib.DGGRS_getZoneCentroidChild(dggrs.impl, zone))


class DGGALVectorIndexer(VectorIndexer[str | int]):
    """
    Integration for DGGAL's nested grids (the rhombic ISEA/IVEA/RTEA 4R and
    9R, HEALPix, GNOSIS); DGGALHexVectorIndexer overrides for the hexagonal
    ones. Zones are worked as uint64 throughout; the structured text ID is
    produced at the output boundary.

    DGGAL has no polygon fill or line trace. Polygons are filled from
    listZones over the bounding box filtered on zone centroids, and lines by
    the base class's flood-fill cover.
    """

    DGGRS_CLASS: str
    CODESPACE: str | None = None
    GEODESIC_POLYFILL = False
    CELL_ARROW_TYPE: pa.DataType = pa.uint64()
    LIBRARIES = ("dggal",)

    @property
    def dggrs(self) -> Any:
        return _dggrs(self.DGGRS_CLASS)

    def _zone(self, cell: str | int) -> int:
        """Native int, or a text ID read back from the pipeline's own output."""
        if isinstance(cell, str):
            return int(self.dggrs.getZoneFromTextID(cell))
        return int(cell)

    # -- identity and sizing -------------------------------------------------

    def cells_to_string(self, cells: Iterable[str | int]) -> list[str]:
        d = self.dggrs
        return [d.getZoneTextID(self._zone(c)) for c in cells]

    def grid_metadata(self) -> dict[str, Any]:
        return {"codespace": self.CODESPACE, "grid": self.DGGRS_CLASS}

    def cell_area_m2(self, resolution: int) -> float:
        # equal-area grids: the authalic sphere over the zone count
        return float(
            4
            * np.pi
            * const.EARTH_AUTHALIC_RADIUS_M**2
            / self.dggrs.countZones(resolution)
        )

    @property
    def max_res(self) -> int:
        return int(self.dggrs.getMaxDGGRSZoneLevel())

    # -- points, neighbours, outlines --------------------------------------

    def _zones(self, cells: Iterable[str | int]) -> np.ndarray:
        return np.fromiter((self._zone(c) for c in cells), dtype=np.uint64)

    def _cell_at(self, lon: float, lat: float, resolution: int) -> int:
        d = self.dggrs
        return int(_points_to_zones(d, resolution, np.array([lon]), np.array([lat]))[0])

    def _neighbours(self, cell: str | int) -> list[int]:
        """
        getZoneNeighbors gives edge neighbours only, four on these square
        grids; the second ring supplies the vertex-only ones _cover_segment
        needs.
        """
        d = self.dggrs
        zone = self._zone(cell)
        ring = set(_edge_neighbours(d, zone))
        second = {n for z in ring for n in _edge_neighbours(d, z)}
        return list((ring | second) - {zone})

    def _centroids(self, cells: Iterable[str | int]) -> np.ndarray:
        return _centroids(self.dggrs, self._zones(cells))

    def _rings(self, cells: Iterable[str | int], refined: bool) -> list[np.ndarray]:
        d = self.dggrs
        zones = self._zones(cells)
        if refined:
            return [_refined_outline(d, z) for z in zones.tolist()]
        return _corners(d, zones)

    def cell_to_point(self, cell: str | int) -> Point:
        lon, lat = self._centroids([cell])[0]
        return Point(lon, lat)

    def cells_to_points(self, cells: Iterable[str | int]) -> Iterable[Point]:
        return cast(Iterable[Point], shapely.points(self._centroids(cells)))

    def cell_to_polygon(self, cell: str | int) -> Polygon:
        return Polygon(self._rings([cell], refined=False)[0])

    def cells_to_polygons(self, cells: Iterable[str | int]) -> Iterable[Polygon]:
        # corners only, joined by straight edges (see the README)
        rings = self._rings(cells, refined=False)
        return [Polygon(r) for r in rings]

    def _cells_to_test_polygons(self, cells: Iterable[str | int]) -> Iterable[Any]:
        """
        Refined outlines for the containment tests. A zone straddling the
        antimeridian comes back unwrapped (longitudes past ±180), so it is
        tested as itself and its 360° shift, whichever side the geometry
        under test is on.
        """
        polygons = []
        for ring in self._rings(cells, refined=True):
            lons = ring[:, 0]
            parts = [ring]
            if lons.max() > 180:
                parts.append(ring - (360, 0))
            if lons.min() < -180:
                parts.append(ring + (360, 0))
            polygons.append(
                Polygon(parts[0])
                if len(parts) == 1
                else MultiPolygon([Polygon(p) for p in parts])
            )
        return polygons

    # -- filling -----------------------------------------------------------

    def _bbox_zones(self, geom: Polygon | LineString, resolution: int) -> np.ndarray:
        minx, miny, maxx, maxy = geom.bounds
        bounds = (
            max(minx, -180.0),
            max(miny, -90.0),
            min(maxx, 180.0),
            min(maxy, 90.0),
        )
        return _list_zones(self.dggrs, resolution, bounds)

    def _centre_fill(self, geom: Polygon, resolution: int) -> list[int]:
        zones = self._bbox_zones(geom, resolution)
        if not len(zones):
            return []
        centroids = _centroids(self.dggrs, zones)
        shapely.prepare(geom)
        inside = shapely.contains_xy(geom, centroids[:, 0], centroids[:, 1])
        return cast(list[int], zones[inside].tolist())

    def _polyfill_polygon(self, geom: Polygon, resolution: int) -> list[int]:
        # A cell meeting the polygon either holds its centre inside it or is
        # crossed by its boundary, so the boundary's cover turns the centre
        # fill into intersects (union) or within (difference). The pipeline
        # composes within the same way from intersects; this serves direct
        # callers.
        cells = set(self._centre_fill(geom, resolution))
        if self.mode != const.ContainmentMode.CENTRE:
            boundary: set[int] = set()
            for ring in (geom.exterior, *geom.interiors):
                boundary |= {
                    int(c)
                    for c in self._cover_line(LineString(ring.coords), resolution)
                }
            if self.mode == const.ContainmentMode.INTERSECTS:
                cells |= boundary
            else:
                cells -= boundary
        return list(cells)

    def _linetrace(self, geom: LineString, resolution: int) -> list[int]:
        return [int(c) for c in self._cover_line(geom, resolution)]

    def _polyfill_polygons(self, df: gpd.GeoDataFrame, resolution: int) -> pd.DataFrame:
        return self._geo_to_cells(
            df, resolution, self._polyfill_polygon, df.geometry.name
        )

    def _polyfill_linestrings(
        self, df: gpd.GeoDataFrame, resolution: int
    ) -> pd.DataFrame:
        return self._geo_to_cells(df, resolution, self._linetrace, df.geometry.name)

    def _polyfill_points(self, df: gpd.GeoDataFrame, resolution: int) -> pd.DataFrame:
        return self._geo_to_cells(
            df,
            resolution,
            lambda geom, res: [self._cell_at(geom.x, geom.y, res)],
            df.geometry.name,
        )

    # -- hierarchy ---------------------------------------------------------

    def _ancestors(self, zones: np.ndarray, parent_res: int) -> np.ndarray:
        # a nested zone's ancestor holds its centroid: one point lookup,
        # rather than a walk up the parent chain
        d = self.dggrs
        centroids = _centroids(d, zones)
        return _points_to_zones(d, parent_res, centroids[:, 0], centroids[:, 1])

    def secondary_index(self, df: pd.DataFrame, parent_res: int) -> pd.DataFrame:
        zones = self._zones(df.index.unique())
        parents = pd.Series(self._ancestors(zones, parent_res), index=zones)
        df[f"{self.dggs}_{parent_res:02}"] = df.index.map(parents).astype("uint64")
        return df

    def get_resolution(self, cell: str | int) -> int:
        return _zone_level(self.dggrs, self._zone(cell))

    def children_at_res(self, cell: str | int, target_res: int) -> list[int]:
        zone = self._zone(cell)
        depth = target_res - self.get_resolution(zone)
        if depth <= 0:
            return [zone]
        return cast(list[int], _sub_zones(self.dggrs, zone, depth).tolist())

    def compaction(
        self,
        df: pd.DataFrame,
        res: int,
        col_order: list[str],
        dggs_col: str,
        id_field: str | Sequence[str],
        parent_res: int,
    ) -> pd.DataFrame:
        d = self.dggrs

        def _compact(cells: Iterable[str | int]) -> list[int]:
            # compactZones edits its Array in place: complete sibling sets
            # become their parent, repeated upward
            zones = dggal.Array("<DGGRSZone>")
            for c in cells:
                zones.add(self._zone(c))
            d.compactZones(zones)
            return [int(z) for z in zones]

        def _child(cell: str | int, target: int) -> int:
            # one representative, without listing every descendant
            zone = self._zone(cell)
            return _first_sub_zone(d, zone, target - _zone_level(d, zone))

        return self.compaction_common(
            df,
            res,
            id_field,
            col_order,
            dggs_col,
            _compact,
            _child,
            parent_res,
            self.get_resolution,
            self.children_at_res,
        )


class ISEA4RVectorIndexer(DGGALVectorIndexer):
    """ISEA projection, rhombic zones, refinement ratio 4."""

    DGGRS_CLASS = "ISEA4R"


class IVEA4RVectorIndexer(DGGALVectorIndexer):
    """IVEA projection, rhombic zones, refinement ratio 4."""

    DGGRS_CLASS = "IVEA4R"


class RTEA4RVectorIndexer(DGGALVectorIndexer):
    """RTEA projection, rhombic zones, refinement ratio 4."""

    DGGRS_CLASS = "RTEA4R"


class ISEA9RVectorIndexer(DGGALVectorIndexer):
    """ISEA projection, rhombic zones, refinement ratio 9."""

    DGGRS_CLASS = "ISEA9R"
    CODESPACE = _OGC_DGGRS + "ISEA9R"


class IVEA9RVectorIndexer(DGGALVectorIndexer):
    """IVEA projection, rhombic zones, refinement ratio 9."""

    DGGRS_CLASS = "IVEA9R"
    CODESPACE = _OGC_DGGRS + "IVEA9R"


class RTEA9RVectorIndexer(DGGALVectorIndexer):
    """RTEA projection, rhombic zones, refinement ratio 9."""

    DGGRS_CLASS = "RTEA9R"


# DGGAL's two HEALPix grids name the same nested cells differently. Its
# hierarchical integer is level << 56 | base << 52 | (i * 2^level + j),
# row-major within the base cell; NUNIQ is 4 * 4^level + base' * 4^level +
# morton(j, 2^level - 1 - i), with base' = base ^ 2. Verified on random zones
# at every level; tests/classes/dggal.py re-checks it against the library's
# own geometry, so a change to DGGAL's layout fails there, not silently.
_LEVEL_SHIFT, _BASE_SHIFT, _LOW_MASK = 56, 52, (1 << 52) - 1


def _interleave(x: np.ndarray, y: np.ndarray, level: np.ndarray) -> np.ndarray:
    """Morton index of (x, y), x in the even bits, for level bits each."""
    out = np.zeros_like(x, dtype=np.uint64)
    for bit in range(int(level.max()) if len(level) else 0):
        out |= ((x >> np.uint64(bit)) & np.uint64(1)) << np.uint64(2 * bit)
        out |= ((y >> np.uint64(bit)) & np.uint64(1)) << np.uint64(2 * bit + 1)
    return out


def _deinterleave(m: np.ndarray, level: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    x = np.zeros_like(m, dtype=np.uint64)
    y = np.zeros_like(m, dtype=np.uint64)
    for bit in range(int(level.max()) if len(level) else 0):
        x |= ((m >> np.uint64(2 * bit)) & np.uint64(1)) << np.uint64(bit)
        y |= ((m >> np.uint64(2 * bit + 1)) & np.uint64(1)) << np.uint64(bit)
    return x, y


def _hierarchical_to_nuniq(zones: np.ndarray) -> np.ndarray:
    level = zones >> np.uint64(_LEVEL_SHIFT)
    base = (zones >> np.uint64(_BASE_SHIFT)) & np.uint64(0xF)
    low = zones & np.uint64(_LOW_MASK)
    side = np.uint64(1) << level
    i, j = low // side, low % side
    within = _interleave(j, side - np.uint64(1) - i, level)
    per_base = np.uint64(4) ** level
    return np.asarray(
        np.uint64(4) * per_base + (base ^ np.uint64(2)) * per_base + within,
        dtype=np.uint64,
    )


def _nuniq_to_hierarchical(uniq: np.ndarray) -> np.ndarray:
    # 4 * 4^level <= uniq < 16 * 4^level
    level = (np.floor(np.log2(uniq.astype(np.float64)) / 2) - 1).astype(np.uint64)
    per_base = np.uint64(4) ** level
    ipix = uniq - np.uint64(4) * per_base
    base, within = ipix // per_base, ipix % per_base
    side = np.uint64(1) << level
    j, y = _deinterleave(within, level)
    i = side - np.uint64(1) - y
    return np.asarray(
        (level << np.uint64(_LEVEL_SHIFT))
        | ((base ^ np.uint64(2)) << np.uint64(_BASE_SHIFT))
        | (i * side + j),
        dtype=np.uint64,
    )


class DGGALHexVectorIndexer(DGGALVectorIndexer):
    """
    The hexagonal grids: ISEA/IVEA/RTEA 7H, their Z7 variants, and 3H. A
    zone has several parents; the tree of primary parents (what Z7 digits
    spell) is used for partitioning, compaction and expansion, as H3 does.
    DGGAL's own sub-zones (the 13 touching a 7H zone) are not used: that
    rule overlaps itself and cannot compact within a partition.
    """

    COMPACTION_EXPANSION = "primary-children"
    # levels merged per compaction step: 1 on 7H; 2 on 3H, whose primary
    # grandchildren are always a full set (7 or 13) where a third of zones
    # have a single primary child
    COMPACTION_STEP = 1

    def _neighbours(self, cell: str | int) -> list[int]:
        # all of a hexagon's neighbours share an edge with it
        return _edge_neighbours(self.dggrs, self._zone(cell))

    def _ancestors(self, zones: np.ndarray, parent_res: int) -> np.ndarray:
        d = self.dggrs
        out = zones.copy()
        levels = np.fromiter((_zone_level(d, z) for z in zones.tolist()), np.int64)
        for step in range(int((levels - parent_res).max(initial=0))):
            pending = levels - parent_res > step
            unique, inverse = np.unique(out[pending], return_inverse=True)
            out[pending] = _primary_parents(d, unique)[inverse]
        return out

    def _primary_children(self, zone: int) -> tuple[int, ...]:
        return _primary_children(self.DGGRS_CLASS, zone)

    def children_at_res(self, cell: str | int, target_res: int) -> list[int]:
        zone = self._zone(cell)
        depth = target_res - self.get_resolution(zone)
        if depth <= 0:
            return [zone]
        return self._primary_descendants(zone, depth)

    def _primary_descendants(self, zone: int, depth: int) -> list[int]:
        frontier = [zone]
        for _ in range(depth):
            frontier = [c for z in frontier for c in self._primary_children(z)]
        return frontier

    def _tree_compact(self, cells: Iterable[str | int], parent_res: int) -> set[int]:
        """An ancestor COMPACTION_STEP levels up replaces its primary
        descendants once all are present, repeated down to parent_res."""
        d = self.dggrs
        step = self.COMPACTION_STEP
        zones = self._zones(cells)
        ids = zones.tolist()
        levels = dict(zip(ids, (_zone_level(d, z) for z in ids), strict=True))
        current = set(levels)
        level = max(levels.values(), default=parent_res)
        while level - step >= parent_res:
            at = {z for z in current if levels[z] == level}
            ancestors = np.fromiter(at, np.uint64, len(at))
            for _ in range(step):
                ancestors = _primary_parents(d, np.unique(ancestors))
            for a in set(ancestors.tolist()):
                kids = self._primary_descendants(a, step)
                if at.issuperset(kids):
                    current.difference_update(kids)
                    current.add(a)
                    levels[a] = level - step
            level -= step
        return current

    def compaction(
        self,
        df: pd.DataFrame,
        res: int,
        col_order: list[str],
        dggs_col: str,
        id_field: str | Sequence[str],
        parent_res: int,
    ) -> pd.DataFrame:
        d = self.dggrs

        def _child(cell: str | int, target: int) -> int:
            # the centroid child is always a primary child
            zone = self._zone(cell)
            for _ in range(target - _zone_level(d, zone)):
                zone = _centroid_child(d, zone)
            return zone

        return self.compaction_common(
            df,
            res,
            id_field,
            col_order,
            dggs_col,
            lambda cells: self._tree_compact(cells, parent_res),
            _child,
            parent_res,
            self.get_resolution,
            self.children_at_res,
        )


class ISEA7HVectorIndexer(DGGALHexVectorIndexer):
    DGGRS_CLASS = "ISEA7H"
    CODESPACE = _OGC_DGGRS + "ISEA7H"


class IVEA7HVectorIndexer(DGGALHexVectorIndexer):
    DGGRS_CLASS = "IVEA7H"
    CODESPACE = _OGC_DGGRS + "IVEA7H"


class RTEA7HVectorIndexer(DGGALHexVectorIndexer):
    DGGRS_CLASS = "RTEA7H"


class ISEA7HZ7VectorIndexer(DGGALHexVectorIndexer):
    """ISEA7H with Z7 identifiers: the same zones, integers past 2^63."""

    DGGRS_CLASS = "ISEA7H_Z7"


class IVEA7HZ7VectorIndexer(DGGALHexVectorIndexer):
    DGGRS_CLASS = "IVEA7H_Z7"


class RTEA7HZ7VectorIndexer(DGGALHexVectorIndexer):
    DGGRS_CLASS = "RTEA7H_Z7"


class DGGAL3HVectorIndexer(DGGALHexVectorIndexer):
    """Aperture 3, compacted two levels at a time (as an aperture-9 grid)."""

    COMPACTION_STEP = 2


class ISEA3HVectorIndexer(DGGAL3HVectorIndexer):
    DGGRS_CLASS = "ISEA3H"
    CODESPACE = _OGC_DGGRS + "ISEA3H"


class IVEA3HVectorIndexer(DGGAL3HVectorIndexer):
    DGGRS_CLASS = "IVEA3H"
    CODESPACE = _OGC_DGGRS + "IVEA3H"


class RTEA3HVectorIndexer(DGGAL3HVectorIndexer):
    DGGRS_CLASS = "RTEA3H"


class HEALPixVectorIndexer(DGGALVectorIndexer):
    """
    HEALPix, worked on DGGAL's hierarchical grid (text identifiers like
    `GB-EFC`), with `--cell-id uint64` rendered as NUNIQ (4 * 4^level +
    nested index: what healpy and MOC files read, the level recoverable
    from the value so compacted output stays decodable). DGGAL's own
    `HEALPix_NUNIQ` grid is not used: its compactZones in 0.0.7 never
    shrinks the array it compacts, leaving stale zones behind the result.
    """

    DGGRS_CLASS = "HEALPix"
    CODESPACE = _OGC_DGGRS + "HEALPix"

    def needs_rendering(self, emit_string: bool) -> bool:
        return True

    def cells_to_uint64(self, cells: Iterable[str | int]) -> np.ndarray:
        zones = np.fromiter((self._zone(c) for c in cells), dtype=np.uint64)
        return _hierarchical_to_nuniq(zones)

    def grid_metadata(self) -> dict[str, Any]:
        return {
            "codespace": self.CODESPACE,
            "grid": self.DGGRS_CLASS,
            "identifiers": {"string": "DGGAL hierarchical", "uint64": "NUNIQ"},
        }


class GNOSISGlobalGridVectorIndexer(DGGALVectorIndexer):
    """
    OGC API - DGGS's reference grid: longitude/latitude-aligned rectangles,
    nested, four children except three for the zone touching a pole. Not
    equal-area (cells grow towards the poles), so cell_area_m2 is the mean.
    """

    DGGRS_CLASS = "GNOSISGlobalGrid"
    CODESPACE = _OGC_DGGRS + "GNOSISGlobalGrid"
