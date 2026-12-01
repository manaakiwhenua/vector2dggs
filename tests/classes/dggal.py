from unittest import TestCase

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely
from shapely.geometry import LineString, Polygon, box

from vector2dggs.indexerfactory import indexer_instance
from vector2dggs.indexers.vectorindexer import VectorIndexer

from .base import skip_unless_backend

# A box with a hole, several hundred cells across at each grid's RES.
REGION = Polygon(
    box(174.60, -41.40, 174.90, -41.15).exterior.coords,
    [box(174.72, -41.30, 174.78, -41.25).exterior.coords],
)
LINE = LineString([(174.55, -41.45), (174.70, -41.20), (174.95, -41.35)])
RES = {
    "isea9r": 9,
    "healpix": 14,
    "isea4r": 14,
    "gnosis": 13,
    "isea7h": 10,
    "isea7h_z7": 10,
    "isea3h": 18,
}


class DGGALGridScenarios:
    """
    The contracts a DGGAL grid must meet, asserted against brute force over
    the zones of a bounding box with DGGAL's own refined outlines.
    """

    DGGS: str

    @classmethod
    def setUpClass(cls):
        skip_unless_backend(cls.DGGS)
        super().setUpClass()

    def setUp(self):
        self.res = RES[self.DGGS]
        self.centre = indexer_instance(self.DGGS)
        self.intersects = indexer_instance(self.DGGS, "intersects")
        self.dggrs = self.centre.dggrs

    def _bbox_zones(self, geom):
        return self.centre._bbox_zones(geom, self.res)

    def _refined(self, zones):
        return [Polygon(r) for r in self.centre._rings(zones, refined=True)]

    def test_centre_fill_is_the_zones_with_centroids_inside(self):
        got = set(self.centre._polyfill_polygon(REGION, self.res))
        zones = self._bbox_zones(REGION)
        pts = self.centre._centroids(zones)
        want = {
            z
            for z, (x, y) in zip(zones, pts, strict=True)
            if REGION.contains(shapely.Point(x, y))
        }
        self.assertEqual(got, want)
        self.assertGreater(len(got), 100)

    def test_intersects_fill_is_every_zone_the_region_meets(self):
        got = set(self.intersects._polyfill_polygon(REGION, self.res))
        zones = self._bbox_zones(REGION)
        want = {
            z
            for z, p in zip(zones, self._refined(zones), strict=True)
            if p.intersects(REGION)
        }
        self.assertEqual(got, want)
        self.assertTrue(set(self.centre._polyfill_polygon(REGION, self.res)) < got)

    def test_line_cover_is_every_zone_the_line_crosses(self):
        got = set(self.centre._linetrace(LINE, self.res))
        zones = self._bbox_zones(LINE.buffer(0.01))
        want = {
            z
            for z, p in zip(zones, self._refined(zones), strict=True)
            if p.intersects(LINE)
        }
        self.assertEqual(got, want)

    def test_points_land_in_the_zone_holding_them(self):
        df = gpd.GeoDataFrame(
            {"fid": [1, 2]},
            geometry=[shapely.Point(174.7, -41.3), shapely.Point(0.0, 0.0)],
            crs=4326,
        )
        out = self.centre._polyfill_points(df, self.res)
        for zone, pt in zip(out.index, df.geometry, strict=True):
            self.assertTrue(self.centre.cell_to_polygon(zone).covers(pt))

    def test_parent_partition_is_an_ancestor_at_parent_res(self):
        cells = self.centre._polyfill_polygon(REGION, self.res)[:50]
        df = pd.DataFrame({"fid": 1}, index=pd.Index(cells))
        parent_res = self.res - 3
        out = self.centre.secondary_index(df, parent_res)
        col = f"{self.DGGS}_{parent_res:02}"
        for cell, parent in zip(out.index, out[col], strict=True):
            self.assertEqual(self.centre.get_resolution(int(parent)), parent_res)
            self.assertTrue(
                self.dggrs.isZoneDescendantOf(
                    int(cell), int(parent), self.res - parent_res
                )
            )

    def test_children_area_and_max_res_follow_the_grid(self):
        cell = self.centre._cell_at(174.7, -41.3, self.res - 2)
        # against the library's own count: GNOSIS gives a pole-touching zone
        # three children, not four
        self.assertEqual(
            len(self.centre.children_at_res(cell, self.res)),
            self.dggrs.countSubZones(cell, 2),
        )
        self.assertEqual(self.centre.children_at_res(cell, self.res - 2), [cell])
        # the mean cell area; exact for the equal-area grids
        surface = 4 * np.pi * 6_371_007.180918**2
        self.assertAlmostEqual(
            self.centre.cell_area_m2(self.res),
            surface / self.dggrs.countZones(self.res),
            delta=self.centre.cell_area_m2(self.res) * 1e-9,
        )
        self.assertEqual(self.centre.max_res, self.dggrs.getMaxDGGRSZoneLevel())

    def test_compaction_round_trips_and_respects_the_floor(self):
        parent_res = self.res - 2
        ancestor = self.centre._cell_at(174.7, -41.3, parent_res - 1)
        full = self.centre.children_at_res(ancestor, self.res)
        lone = self.centre._cell_at(174.0, -41.0, self.res)
        cells = [*full, lone]
        df = pd.DataFrame(
            {
                "id": [1] * len(cells),
                "attr": range(len(cells)),
                "c": pd.array(cells, dtype="uint64"),
            }
        ).set_index("c")
        out = self.centre.compaction(
            df, self.res, ["id", "attr"], "c", "id", parent_res
        )
        self.assertTrue(
            all(self.centre.get_resolution(int(c)) >= parent_res for c in out.index)
        )
        expanded = {
            int(x)
            for c in out.index
            for x in self.centre.children_at_res(int(c), self.res)
        }
        self.assertEqual(expanded, set(cells))
        self.assertLess(len(out), len(cells))

    def test_text_ids_round_trip_and_metadata_names_the_grid(self):
        cell = self.centre._cell_at(174.7, -41.3, self.res)
        (text,) = self.centre.cells_to_string([cell])
        self.assertEqual(self.centre._zone(text), cell)
        self.assertEqual(self.centre.get_resolution(text), self.res)
        meta = self.centre.grid_metadata()
        self.assertEqual(meta["grid"], self.centre.DGGRS_CLASS)
        self.assertIsNotNone(self.centre.library_versions()["dggal"])

    def test_direct_calls_match_the_wrapper(self):
        """The indexer calls DGGAL's C functions through the wrapper's cffi
        handles, an undocumented surface; the wrapper's own answers are the
        reference, so a binding change fails here rather than silently."""
        import dggal

        from vector2dggs.indexers import dggalvectorindexer as direct

        d = self.dggrs
        bounds = (174.5, -41.5, 175.2, -40.9)
        zones = direct._list_zones(d, self.res, bounds)
        extent = dggal.GeoExtent(
            ll=dggal.GeoPoint(bounds[1], bounds[0]),
            ur=dggal.GeoPoint(bounds[3], bounds[2]),
        )
        self.assertEqual(
            zones.tolist(), [int(z) for z in d.listZones(self.res, extent)]
        )
        self.assertGreater(len(zones), 100)
        sample = zones[:: max(1, len(zones) // 40)]

        def lonlat(points):
            return np.array([(float(p.lon), float(p.lat)) for p in points])

        np.testing.assert_allclose(
            direct._centroids(d, sample),
            lonlat(d.getZoneWGS84Centroid(int(z)) for z in sample),
            atol=1e-9,
        )
        for z, corners in zip(sample, direct._corners(d, sample), strict=True):
            np.testing.assert_allclose(
                corners, lonlat(d.getZoneWGS84Vertices(int(z))), atol=1e-9
            )
            np.testing.assert_allclose(
                direct._refined_outline(d, int(z)),
                lonlat(d.getZoneRefinedWGS84Vertices(int(z), 0)),
                atol=1e-9,
            )
            self.assertEqual(
                set(direct._edge_neighbours(d, int(z))),
                {int(n) for n in d.getZoneNeighbors(int(z))},
            )
            self.assertEqual(direct._zone_level(d, int(z)), d.getZoneLevel(int(z)))
        centroids = direct._centroids(d, zones)
        np.testing.assert_array_equal(
            direct._points_to_zones(d, self.res, centroids[:, 0], centroids[:, 1]),
            zones,
        )
        parent = int(zones[0])
        self.assertEqual(
            direct._sub_zones(d, parent, 2).tolist(),
            [int(z) for z in d.getSubZones(parent, 2)],
        )
        self.assertEqual(
            direct._first_sub_zone(d, parent, 2), int(d.getFirstSubZone(parent, 2))
        )

    def test_codespace_is_the_registered_ogc_uri(self):
        registered = {
            "ISEA3H",
            "ISEA7H",
            "ISEA9R",
            "IVEA3H",
            "IVEA7H",
            "IVEA9R",
            "HEALPix",
            "GNOSISGlobalGrid",
        }
        cls = self.centre.DGGRS_CLASS
        want = (
            f"https://www.opengis.net/def/dggrs/OGC/1.0/{cls}"
            if cls in registered
            else None
        )
        self.assertEqual(self.centre.grid_metadata()["codespace"], want)

    def test_resolution_floor_helper(self):
        ancestor = self.centre._cell_at(174.7, -41.3, self.res - 3)
        result = VectorIndexer._enforce_resolution_floor(
            {ancestor},
            self.res - 2,
            self.centre.get_resolution,
            self.centre.children_at_res,
        )
        self.assertEqual(
            set(result), set(self.centre.children_at_res(ancestor, self.res - 2))
        )


class TestISEA9RGrid(DGGALGridScenarios, TestCase):
    DGGS = "isea9r"


class TestHEALPixGrid(DGGALGridScenarios, TestCase):
    DGGS = "healpix"

    def test_integers_are_nuniq_and_strings_are_hierarchical(self):
        import dggal

        cell = self.centre._cell_at(174.7, -41.3, self.res)
        # the working form is DGGAL's hierarchical zone, so both outputs
        # are renderings of it
        self.assertTrue(self.centre.needs_rendering(emit_string=True))
        self.assertTrue(self.centre.needs_rendering(emit_string=False))
        (text,) = self.centre.cells_to_string([cell])
        self.assertEqual(self.centre._zone(text), cell)
        self.assertEqual(dggal.HEALPix().getZoneFromTextID(text), cell)
        # NUNIQ: 4 * 4^level + nested index, the level recoverable from it
        (uniq,) = self.centre.cells_to_uint64([cell]).tolist()
        base = 4 * 4**self.res
        self.assertTrue(base <= uniq < base + 12 * 4**self.res)
        nuniq = dggal.HEALPix_NUNIQ()
        self.assertEqual(
            uniq, nuniq.getZoneFromWGS84Centroid(self.res, dggal.GeoPoint(-41.3, 174.7))
        )
        ring = [(float(p.lon), float(p.lat)) for p in nuniq.getZoneWGS84Vertices(uniq)]
        self.assertTrue(
            self.centre.cell_to_polygon(cell).equals_exact(Polygon(ring), 1e-9)
        )

    def test_identifier_arithmetic_matches_the_library(self):
        """The hierarchical <-> NUNIQ conversion is bit arithmetic on DGGAL's
        layout; the library's own geometry is the reference it must match."""
        import random

        import dggal

        from vector2dggs.indexers.dggalvectorindexer import (
            _hierarchical_to_nuniq,
            _nuniq_to_hierarchical,
        )

        hier, nuniq = dggal.HEALPix(), dggal.HEALPix_NUNIQ()
        rng = random.Random(7)
        points = [
            (rng.randint(0, 14), rng.uniform(-89.9, 89.9), rng.uniform(-180, 180))
            for _ in range(300)
        ]
        want_h = np.array(
            [
                int(hier.getZoneFromWGS84Centroid(lv, dggal.GeoPoint(la, lo)))
                for lv, la, lo in points
            ],
            dtype=np.uint64,
        )
        want_n = np.array(
            [
                int(nuniq.getZoneFromWGS84Centroid(lv, dggal.GeoPoint(la, lo)))
                for lv, la, lo in points
            ],
            dtype=np.uint64,
        )
        np.testing.assert_array_equal(_hierarchical_to_nuniq(want_h), want_n)
        np.testing.assert_array_equal(_nuniq_to_hierarchical(want_n), want_h)


class TestISEA4RGrid(DGGALGridScenarios, TestCase):
    DGGS = "isea4r"


class HexGridScenarios(DGGALGridScenarios):
    """The nested grids' contracts, with partitioning by primary parent and
    compaction rejected."""

    def test_primary_parent_is_the_centroid_parent_else_the_first(self):
        d = self.dggrs
        null = 2**64 - 1
        zones = self._bbox_zones(REGION)
        self.assertGreater(len(zones), 100)
        for z in zones.tolist():
            parent = int(d.getZonePrimaryParent(z))
            centroid_parent = int(d.getZoneCentroidParent(z))
            want = (
                centroid_parent
                if centroid_parent != null and d.getMaxParents() == 3
                else int(d.getZoneParents(z)[0])
            )
            self.assertEqual(parent, want)
            self.assertIn(parent, [int(p) for p in d.getZoneParents(z)])
        (ancestor,) = self.centre._ancestors(zones[:1], self.res - 3).tolist()
        walked = int(zones[0])
        for _ in range(3):
            walked = int(d.getZonePrimaryParent(walked))
        self.assertEqual(ancestor, walked)

    def test_parent_partition_is_an_ancestor_at_parent_res(self):
        cells = self.centre._polyfill_polygon(REGION, self.res)[:50]
        df = pd.DataFrame({"fid": 1}, index=pd.Index(cells))
        parent_res = self.res - 3
        out = self.centre.secondary_index(df, parent_res)
        col = f"{self.DGGS}_{parent_res:02}"
        for cell, parent in zip(out.index, out[col], strict=True):
            walked = int(cell)
            for _ in range(self.res - parent_res):
                walked = int(self.dggrs.getZonePrimaryParent(walked))
            self.assertEqual(int(parent), walked)

    def test_neighbours_are_the_edge_neighbours(self):
        cell = self.centre._cell_at(174.7, -41.3, self.res)
        self.assertEqual(
            set(self.centre._neighbours(cell)),
            {int(n) for n in self.dggrs.getZoneNeighbors(cell)},
        )
        self.assertIn(len(self.centre._neighbours(cell)), (5, 6))

    def test_neighbours_are_at_most_six(self):
        self.assertEqual(self.dggrs.getMaxNeighbors(), 6)


class HexTreeScenarios(HexGridScenarios):
    """Compaction by the tree of primary parents, COMPACTION_STEP levels at
    a time: lossless under primary-children expansion, holes kept, no
    overlap, the same per partition as whole."""

    def test_children_area_and_max_res_follow_the_grid(self):
        # children are primary descendants, fewer than DGGAL's sub-zones
        cell = self.centre._cell_at(174.7, -41.3, self.res - 2)
        kids = self.centre.children_at_res(cell, self.res - 1)
        self.assertEqual(
            set(kids),
            {
                int(s)
                for s in self.dggrs.getSubZones(cell, 1)
                if int(self.dggrs.getZonePrimaryParent(s)) == cell
            },
        )
        self.assertEqual(
            len(self.centre.children_at_res(cell, self.res)),
            sum(len(self.centre.children_at_res(k, self.res)) for k in kids),
        )
        self.assertEqual(self.centre.children_at_res(cell, self.res - 2), [cell])
        surface = 4 * np.pi * 6_371_007.180918**2
        self.assertAlmostEqual(
            self.centre.cell_area_m2(self.res),
            surface / self.dggrs.countZones(self.res),
            delta=self.centre.cell_area_m2(self.res) * 1e-9,
        )
        self.assertEqual(self.centre.max_res, self.dggrs.getMaxDGGRSZoneLevel())

    def test_compaction_follows_the_primary_parent_tree(self):
        step = self.centre.COMPACTION_STEP
        parent_res = self.res - 2 * step
        cells = self.centre._polyfill_polygon(REGION, self.res)
        hole = cells[len(cells) // 2]
        with_hole = np.array([c for c in cells if c != hole], dtype="uint64")
        df = pd.DataFrame(
            {"id": 1, "attr": range(len(with_hole)), "c": with_hole}
        ).set_index("c")
        out = self.centre.compaction(
            df, self.res, ["id", "attr"], "c", "id", parent_res
        )
        self.assertEqual(out.reset_index().duplicated(["c", "id"]).sum(), 0)
        levels = {self.centre.get_resolution(int(c)) for c in out.index}
        self.assertTrue(all((self.res - lv) % step == 0 for lv in levels))
        self.assertIn(parent_res, levels)
        expanded = {
            int(x)
            for c in out.index
            for x in self.centre.children_at_res(int(c), self.res)
        }
        self.assertEqual(expanded, set(with_hole.tolist()))
        self.assertNotIn(hole, expanded)
        self.assertLess(len(out) * 2, len(with_hole))
        # a tree: no output cell is a primary descendant of another
        zones = {int(c) for c in out.index}
        for z in zones:
            for depth in range(step, self.res - parent_res + 1, step):
                self.assertTrue(
                    zones.isdisjoint(self.centre._primary_descendants(z, depth))
                )
        # the same zones whether compacted whole or partition by partition
        parts = self.centre._ancestors(with_hole, parent_res)
        per_partition: set[int] = set()
        for part in np.unique(parts):
            per_partition |= self.centre._tree_compact(
                with_hole[parts == part], parent_res
            )
        self.assertEqual(per_partition, zones)
        self.assertEqual(self.centre.COMPACTION_EXPANSION, "primary-children")


class TestISEA7HGrid(HexTreeScenarios, TestCase):
    DGGS = "isea7h"


class TestISEA7HZ7Grid(HexTreeScenarios, TestCase):
    DGGS = "isea7h_z7"

    def test_identifiers_exceed_int64(self):
        cell = self.centre._cell_at(174.7, -41.3, self.res)
        self.assertGreaterEqual(cell, 2**63)
        (uniq,) = self.centre.cells_to_uint64([cell]).tolist()
        self.assertEqual(uniq, cell)
        (text,) = self.centre.cells_to_string([cell])
        self.assertEqual(self.centre._zone(text), cell)


class TestISEA3HGrid(HexTreeScenarios, TestCase):
    DGGS = "isea3h"

    def test_step_is_two_and_an_odd_gap_stops_short(self):
        self.assertEqual(self.centre.COMPACTION_STEP, 2)
        cells = self.centre._polyfill_polygon(REGION, self.res)
        out = self.centre._tree_compact(cells, self.res - 3)
        self.assertEqual(min(self.centre.get_resolution(c) for c in out), self.res - 2)


class TestGNOSISGrid(DGGALGridScenarios, TestCase):
    DGGS = "gnosis"

    def test_pole_zone_is_a_valid_polygon_and_children_vary(self):
        pole = self.centre._cell_at(0.0, 89.9, 3)
        self.assertTrue(self.centre.cell_to_polygon(pole).is_valid)
        self.assertEqual(len(self.centre.children_at_res(pole, 4)), 3)
        equator = self.centre._cell_at(0.0, 0.0, 3)
        self.assertEqual(len(self.centre.children_at_res(equator, 4)), 4)
