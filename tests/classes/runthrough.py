import json

import pandas as pd
import pyarrow.parquet as pq

import vector2dggs.constants as const
from vector2dggs.commands import (
    a5,
    geohash,
    gnosis,
    h3,
    healpix,
    isea3h,
    isea4r,
    isea7h,
    isea9r,
    rhp,
    s2,
)
from vector2dggs.indexerfactory import indexer_instance

from ..data.datapaths import (
    TEST_FILE_PATH,
    TEST_LAYER_NAME,
    TEST_LINESTRING_FILE_PATH,
    TEST_LINESTRING_LAYER_NAME,
    TEST_POINT_FILE_PATH,
    TEST_POINT_LAYER_NAME,
)
from .base import TestRunthrough, skip_unless_backend

POLYGON = (TEST_FILE_PATH, TEST_LAYER_NAME, "LCDB_UID", "Name_2018")
LINESTRING = (
    TEST_LINESTRING_FILE_PATH,
    TEST_LINESTRING_LAYER_NAME,
    "t50_fid",
    "elevation",
)
POINT = (TEST_POINT_FILE_PATH, TEST_POINT_LAYER_NAME, "t50_fid", "elevation")


class RunthroughScenarios:
    """
    The 20 CLI smoke scenarios, shared by every backend. Subclasses set the
    command and per-backend resolutions; every scenario asserts on the output.
    """

    DGGS: str
    COMMAND: staticmethod
    POLYGON_RES: str
    LINE_RES: str  # also used for point inputs
    # fine enough that cells actually fit inside these small features;
    # at POLYGON_RES none do, and within is legitimately empty
    WITHIN_RES: str
    # False: the compaction scenarios assert -co is rejected, then skip
    COMPACTS = True

    @classmethod
    def setUpClass(cls):
        skip_unless_backend(cls.DGGS)
        super().setUpClass()

    # -- helpers -----------------------------------------------------------

    def _run(self, dataset, res, *extra):
        if "-co" in extra and not self.COMPACTS:
            with self.assertRaisesRegex(ValueError, "--compact is not supported"):
                self._invoke(dataset, res, *extra)
            self.skipTest(f"{self.DGGS} rejects --compact")
        self._invoke(dataset, res, *extra)

    def _invoke(self, dataset, res, *extra):
        path, layer, _, _ = dataset
        self.COMMAND(
            [
                path,
                str(self.output_path),
                "--layer",
                layer,
                "-r",
                res,
                "-t",
                "1",
                *extra,
            ],
            standalone_mode=False,
        )

    def _assert_output(self, res, id_col="fid", attr_col=None, geo=None, compact=False):
        files = sorted(self.output_path.rglob("*.parquet"))
        self.assertTrue(files, "no parquet output written")

        df = pd.read_parquet(self.output_path)
        self.assertGreater(len(df), 0, "output has no rows")

        dggs_col = f"{self.DGGS}_{int(res):02}"
        parent_res = const.DEFAULT_DGGS_PARENT_RES[self.DGGS](int(res))
        parent_col = f"{self.DGGS}_{parent_res:02}"
        self.assertEqual(df.index.name, dggs_col)
        self.assertIn(id_col, df.columns)
        if attr_col is not None:
            self.assertIn(attr_col, df.columns)

        indexer = indexer_instance(self.DGGS)
        resolutions = {indexer.get_resolution(c) for c in df.index}
        if compact:
            self.assertTrue(all(parent_res <= r <= int(res) for r in resolutions))
        else:
            self.assertEqual(resolutions, {int(res)})

        # hive partition dirs carry the parent cell
        partition_dirs = [d for d in self.output_path.iterdir() if d.is_dir()]
        self.assertTrue(
            all(d.name.startswith(f"{parent_col}=") for d in partition_dirs)
        )

        # One row per (feature, cell), in every scenario. A feature indexed
        # as several geometries - bisected, split, or multipart - fills each
        # independently, and anything but a centre-point test can emit the
        # same cell from more than one of them; the merge step is what
        # collapses those.
        pairs = df.reset_index()[[dggs_col, id_col]]
        self.assertEqual(
            len(pairs),
            len(pairs.drop_duplicates()),
            "duplicate (feature, cell) rows in output",
        )

        if geo is not None:
            table = pq.read_table(files[0])
            meta = table.schema.metadata or {}
            self.assertIn(b"geo", meta, "GeoParquet metadata missing")
            geo_meta = json.loads(meta[b"geo"])
            geom_types = geo_meta["columns"]["geometry"].get("geometry_types", [])
            expected = "Point" if geo == "point" else "Polygon"
            self.assertTrue(all(t == expected for t in geom_types), geom_types)

    # -- polygon input -----------------------------------------------------

    def test_run(self):
        self._run(POLYGON, self.POLYGON_RES)
        self._assert_output(self.POLYGON_RES)

    def test_run_overwrite(self):
        self._run(POLYGON, self.POLYGON_RES)
        self._run(POLYGON, self.POLYGON_RES, "-o")
        self._assert_output(self.POLYGON_RES)

    def test_bisection_invariance(self):
        """Bisection must be invisible: identical (cell, feature) sets with
        and without cutting. The uncut arm uses the library parameter, since
        the CLI no longer exposes a cutting knob."""
        import tempfile

        from vector2dggs import common

        self._run(POLYGON, self.POLYGON_RES)
        cut = pd.read_parquet(self.output_path)
        with tempfile.TemporaryDirectory() as d:
            common.index(
                self.DGGS,
                POLYGON[0],
                f"{d}/uncut.pq",
                int(self.POLYGON_RES),
                None,
                False,
                1,
                cut_threshold=0.0,
                layer=POLYGON[1],
                compact=False,
            )
            uncut = pd.read_parquet(f"{d}/uncut.pq")
        self.assertEqual(
            set(zip(cut.index, cut["fid"], strict=True)),
            set(zip(uncut.index, uncut["fid"], strict=True)),
        )

    def test_bisection_invariance_intersects(self):
        """
        As test_bisection_invariance, for intersects mode. Cutting a feature up
        is only free for centre containment, where each cell centre lands in
        exactly one piece; a cell's *area* can meet several pieces, so this
        arm additionally depends on the merge step collapsing the repeats.
        """
        import tempfile

        from vector2dggs import common

        self._run(POLYGON, self.POLYGON_RES, "-m", "intersects")
        cut = pd.read_parquet(self.output_path)
        with tempfile.TemporaryDirectory() as d:
            common.index(
                self.DGGS,
                POLYGON[0],
                f"{d}/uncut.pq",
                int(self.POLYGON_RES),
                None,
                False,
                1,
                cut_threshold=0.0,
                layer=POLYGON[1],
                compact=False,
                mode="intersects",
            )
            uncut = pd.read_parquet(f"{d}/uncut.pq")
        self.assertEqual(
            set(zip(cut.index, cut["fid"], strict=True)),
            set(zip(uncut.index, uncut["fid"], strict=True)),
        )

    def test_bisection_invariance_within(self):
        """
        Cutting must stay invisible in within mode too - the case it
        breaks outright if the mode is asked of the backend per piece,
        since a cell wholly inside a feature is wholly inside none of the
        pieces the cut lines pass through.
        """
        import tempfile

        from vector2dggs import common
        from vector2dggs.indexerfactory import indexer_instance

        if (
            const.ContainmentMode.WITHIN
            not in indexer_instance(self.DGGS).SUPPORTED_MODES
        ):
            self.skipTest(f"{self.DGGS} has no wholly-within test")

        self._run(POLYGON, self.WITHIN_RES, "-m", "within", "-id", POLYGON[2])
        cut = pd.read_parquet(self.output_path)
        self.assertGreater(len(cut), 0)
        with tempfile.TemporaryDirectory() as d:
            common.index(
                self.DGGS,
                POLYGON[0],
                f"{d}/uncut.pq",
                int(self.WITHIN_RES),
                None,
                False,
                1,
                cut_threshold=0.0,
                id_field=POLYGON[2],
                layer=POLYGON[1],
                mode="within",
            )
            uncut = pd.read_parquet(f"{d}/uncut.pq")
        self.assertEqual(
            set(zip(cut.index, cut[POLYGON[2]], strict=True)),
            set(zip(uncut.index, uncut[POLYGON[2]], strict=True)),
        )

    def test_compaction(self):
        self._run(POLYGON, self.POLYGON_RES, "-co", "-id", POLYGON[2])
        self._assert_output(self.POLYGON_RES, id_col=POLYGON[2], compact=True)

    def test_mode_intersects(self):
        """
        CLI wiring for -m/--mode, end to end. The mode's own contract is
        pinned per backend in containment_mode.py; what this adds is that
        the flag survives the trip through the process pool to polyfill,
        where a mode set on the CLI but dropped in the pipeline would
        otherwise pass every test by quietly indexing in centre mode.
        """
        self._run(POLYGON, self.POLYGON_RES, "-m", "intersects")
        self._assert_output(self.POLYGON_RES)
        intersects = set(pd.read_parquet(self.output_path).index)

        import tempfile

        from vector2dggs import common

        with tempfile.TemporaryDirectory() as d:
            common.index(
                self.DGGS,
                POLYGON[0],
                f"{d}/centre.pq",
                int(self.POLYGON_RES),
                None,
                False,
                1,
                layer=POLYGON[1],
            )
            centre = set(pd.read_parquet(f"{d}/centre.pq").index)
        self.assertLess(centre, intersects)

    def test_geo_point(self):
        self._run(POLYGON, self.POLYGON_RES, "--geo", "point")
        self._assert_output(self.POLYGON_RES, geo="point")

    def test_geo_point_compact(self):
        self._run(POLYGON, self.POLYGON_RES, "--geo", "point", "-co", "-id", POLYGON[2])
        self._assert_output(
            self.POLYGON_RES, id_col=POLYGON[2], geo="point", compact=True
        )

    def test_geo_polygon(self):
        self._run(POLYGON, self.POLYGON_RES, "--geo", "polygon")
        self._assert_output(self.POLYGON_RES, geo="polygon")

    def test_geo_polygon_compact(self):
        self._run(
            POLYGON, self.POLYGON_RES, "--geo", "polygon", "-co", "-id", POLYGON[2]
        )
        self._assert_output(
            self.POLYGON_RES, id_col=POLYGON[2], geo="polygon", compact=True
        )

    # -- linestring input --------------------------------------------------

    def test_linestring_run(self):
        self._run(LINESTRING, self.LINE_RES)
        self._assert_output(self.LINE_RES)

    def test_linestring_keep_attrs(self):
        self._run(LINESTRING, self.LINE_RES, "-k")
        self._assert_output(self.LINE_RES, attr_col=LINESTRING[3])

    def test_linestring_compaction(self):
        self._run(LINESTRING, self.LINE_RES, "-co", "-id", LINESTRING[2])
        self._assert_output(self.LINE_RES, id_col=LINESTRING[2], compact=True)

    def test_linestring_geo_point(self):
        self._run(LINESTRING, self.LINE_RES, "--geo", "point")
        self._assert_output(self.LINE_RES, geo="point")

    def test_linestring_geo_polygon(self):
        self._run(LINESTRING, self.LINE_RES, "--geo", "polygon")
        self._assert_output(self.LINE_RES, geo="polygon")

    # -- point input -------------------------------------------------------

    def test_point_run(self):
        self._run(POINT, self.LINE_RES)
        self._assert_output(self.LINE_RES)

    def test_point_keep_attrs(self):
        self._run(POINT, self.LINE_RES, "-k")
        self._assert_output(self.LINE_RES, attr_col=POINT[3])

    def test_point_compaction(self):
        self._run(POINT, self.LINE_RES, "-co", "-id", POINT[2])
        self._assert_output(self.LINE_RES, id_col=POINT[2], compact=True)

    def test_point_geo_point(self):
        self._run(POINT, self.LINE_RES, "--geo", "point")
        self._assert_output(self.LINE_RES, geo="point")

    def test_point_geo_polygon(self):
        self._run(POINT, self.LINE_RES, "--geo", "polygon")
        self._assert_output(self.LINE_RES, geo="polygon")


class TestH3(RunthroughScenarios, TestRunthrough):
    DGGS = "h3"
    COMMAND = staticmethod(h3)
    POLYGON_RES = "8"
    LINE_RES = "10"
    WITHIN_RES = "12"


class TestS2(RunthroughScenarios, TestRunthrough):
    DGGS = "s2"
    COMMAND = staticmethod(s2)
    POLYGON_RES = "13"
    LINE_RES = "13"
    WITHIN_RES = "16"


class TestA5(RunthroughScenarios, TestRunthrough):
    DGGS = "a5"
    COMMAND = staticmethod(a5)
    POLYGON_RES = "17"
    LINE_RES = "17"
    WITHIN_RES = "17"


class TestRHP(RunthroughScenarios, TestRunthrough):
    DGGS = "rhp"
    COMMAND = staticmethod(rhp)
    POLYGON_RES = "8"
    LINE_RES = "8"
    WITHIN_RES = "11"


class TestGeohash(RunthroughScenarios, TestRunthrough):
    DGGS = "geohash"
    COMMAND = staticmethod(geohash)
    POLYGON_RES = "6"
    LINE_RES = "6"
    WITHIN_RES = "8"


class TestISEA9R(RunthroughScenarios, TestRunthrough):
    DGGS = "isea9r"
    COMMAND = staticmethod(isea9r)
    POLYGON_RES = "8"
    LINE_RES = "10"
    WITHIN_RES = "12"


class TestHEALPix(RunthroughScenarios, TestRunthrough):
    DGGS = "healpix"
    COMMAND = staticmethod(healpix)
    POLYGON_RES = "13"
    LINE_RES = "15"
    WITHIN_RES = "17"


class TestISEA4R(RunthroughScenarios, TestRunthrough):
    DGGS = "isea4r"
    COMMAND = staticmethod(isea4r)
    POLYGON_RES = "13"
    LINE_RES = "15"
    WITHIN_RES = "17"


class TestGNOSIS(RunthroughScenarios, TestRunthrough):
    DGGS = "gnosis"
    COMMAND = staticmethod(gnosis)
    POLYGON_RES = "13"
    LINE_RES = "15"
    WITHIN_RES = "17"


class TestISEA7H(RunthroughScenarios, TestRunthrough):
    DGGS = "isea7h"
    COMMAND = staticmethod(isea7h)
    COMPACTS = False
    POLYGON_RES = "9"
    LINE_RES = "11"
    WITHIN_RES = "13"


class TestISEA3H(RunthroughScenarios, TestRunthrough):
    DGGS = "isea3h"
    COMMAND = staticmethod(isea3h)
    COMPACTS = False
    POLYGON_RES = "16"
    LINE_RES = "19"
    WITHIN_RES = "22"
