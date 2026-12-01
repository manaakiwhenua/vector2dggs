import logging
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Iterator, Sequence
from importlib.metadata import PackageNotFoundError, version
from typing import Any, Generic, TypeVar

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import shapely
from shapely.geometry import LineString, Point, Polygon
from shapely.geometry.base import BaseGeometry

import vector2dggs.constants as const

# The CLI's own logger (common.LOGGER), named rather than imported: common
# imports this module. Configured by click_log in every process that imports
# common, pool workers included, so warnings raised mid-fill reach the user.
LOGGER = logging.getLogger("vector2dggs.common")

# Unconstrained (not TypeVar("CellId", str, int)), so a subclass genuinely
# accepting either form per-call (e.g. A5, which also reads back its own
# string output as a convenience) can bind VectorIndexer[str | int] - a
# union - which a constrained TypeVar disallows as a binding.
CellId = TypeVar("CellId")


def _installed_version(distribution: str) -> str | None:
    try:
        return version(distribution)
    except PackageNotFoundError:
        return None


def index_keys(index: pd.Index) -> Iterator[tuple[Any, ...]]:
    """Each label as a tuple, one element per level, for Index and MultiIndex alike."""
    return zip(*(index.get_level_values(i) for i in range(index.nlevels)), strict=True)


def as_id_fields(id_field: str | Sequence[str] | None) -> tuple[str, ...]:
    if id_field is None:
        return ()
    return (id_field,) if isinstance(id_field, str) else tuple(id_field)


class ContainmentModeError(ValueError):
    """Raised when a containment mode names one the backend cannot express."""

    pass


class InvalidGeometryError(ValueError):
    """
    Raised by a backend's polygon fill for a geometry it cannot index
    correctly, rather than returning a wrong answer for it (S2 covering the
    whole sphere, rHEALPix silently returning nothing). _geo_to_cells
    skips the geometry with a warning naming its feature.
    """

    pass


class VectorIndexer(ABC, Generic[CellId]):
    """
    Abstract base class and interface for all DGGS indexers. Generic over
    each backend's own working cell-id form (CellId): str for backends with
    no native integer form, str | int for one that also accepts reading
    back its own string output as a convenience (see A5VectorIndexer).
    """

    # Whether this backend's polyfill resolves an antimeridian-crossing
    # geometry itself, so the pipeline need not pre-split one.
    #
    # Despite the name, not a claim that containment is decided on the
    # sphere: H3 decides it in longitude/latitude yet still handles the
    # antimeridian. Only S2 and A5 read edges as great-circle arcs.
    GEODESIC_POLYFILL: bool = False

    # This backend's native cell-id form, worked in unconditionally
    # throughout the pipeline. pa.string() (the default) means cell IDs are
    # already their own canonical string form; a backend with a native
    # integer form (e.g. pa.uint64()) overrides this and cells_to_string
    # below, so -id/--cell-id uint64 can request that form at the output
    # boundary instead of the default one-time string conversion there.
    CELL_ARROW_TYPE: pa.DataType = pa.string()

    # Containment modes (const.ContainmentMode) this backend's polygon fill
    # can express; one its library cannot is rejected by common.check_mode
    # rather than silently substituted. Only polygon filling varies, so
    # linestring and point indexing are identical in every mode.
    SUPPORTED_MODES: frozenset[const.ContainmentMode] = frozenset(const.ContainmentMode)

    # The --grid value a backend with several grids uses by default; None
    # when the backend has exactly one grid.
    GRID_DEFAULT: str | None = None

    # False: common.check_compaction rejects -co for this backend.
    SUPPORTS_COMPACTION: bool = True

    # How a compacted cell expands, written to the output metadata:
    # "children" (every child at each finer level) or "primary-children"
    # (the hexagonal grids' tree, one primary parent per cell).
    COMPACTION_EXPANSION: str = "children"

    # Levels merged per compaction step; the coarsest compacted cell is
    # the finest level reachable from the resolution in whole steps.
    COMPACTION_STEP: int = 1

    # Distribution names of the libraries this backend indexes with, for the
    # output's dataset metadata.
    LIBRARIES: tuple[str, ...] = ()

    def __init__(
        self,
        dggs: str,
        mode: str = const.ContainmentMode.CENTRE.value,
        grid: str | None = None,
    ):
        self.dggs = dggs
        if grid is not None and self.GRID_DEFAULT is None:
            raise ValueError(f"'{dggs}' has one grid; --grid does not apply")
        self.grid_name = grid
        # Not validated here: an indexer is also constructed just to read
        # SUPPORTED_MODES off it. common.check_mode does the rejecting.
        self.mode = const.ContainmentMode(mode)
        # set per call by polyfill(); read by _cells_or_skip
        self._id_cols: tuple[str, ...] = ()

    def grid_metadata(self) -> dict[str, Any]:
        """
        Identity of the grid being indexed to, for the output's dataset
        metadata: its DGGRS codespace URI where one is registered, and the
        grid as asked for. A backend with several grids overrides this.
        """
        return {"codespace": None, "grid": self.grid_name}

    def library_versions(self) -> dict[str, str | None]:
        return {name: _installed_version(name) for name in self.LIBRARIES}

    def cell_area_m2(self, resolution: int) -> float:
        """
        Area of one cell at resolution, for the pipeline's sizing heuristics
        (bisection threshold, line budget, staged-file size). From the
        per-backend tables; a backend whose grids differ overrides this.
        """
        return float(const.DGGS_CELL_AREA_M2_BY_RES[self.dggs](resolution))

    @property
    def max_res(self) -> int:
        """Finest resolution this indexer's grid supports."""
        return const.DGGS_MAX_RES[self.dggs]

    def has_uint64(self) -> bool:
        """
        Whether --cell-id uint64 is available: the backend works natively in
        uint64 (CELL_ARROW_TYPE), or can render its string cells as one.
        """
        return bool(pa.uint64() == self.CELL_ARROW_TYPE)

    def cells_to_uint64(self, cells: Iterable[CellId]) -> np.ndarray:
        """
        Renders cells as uint64 at the output boundary: the mirror of
        cells_to_string for a backend that works in strings but has an
        integer identifier. A uint64-native backend's cells pass through.
        """
        if not self.has_uint64():
            raise NotImplementedError(f"'{self.dggs}' has no integer cell form")
        return np.asarray(list(cells), dtype=np.uint64)

    def cells_to_string(self, cells: Iterable[CellId]) -> list[str]:
        """
        Renders this backend's working cell-id form as its canonical string
        form. The default is a no-op passthrough, since CELL_ARROW_TYPE ==
        string backends already work in that form; a backend overriding
        CELL_ARROW_TYPE overrides this too.
        """
        return [str(c) for c in cells]

    def needs_rendering(self, emit_string: bool) -> bool:
        """
        Whether the requested output form differs from the working form, so
        the output boundary must call cells_to_string / cells_to_uint64. A
        backend whose integer output is not its working integer overrides.
        """
        return emit_string != bool(pa.string() == self.CELL_ARROW_TYPE)

    def check_mode(self, mode: const.ContainmentMode) -> None:
        """
        Reject a mode this backend cannot express, naming the alternatives.

        Worth stating rather than trusting a library to complain: pya5
        accepts an unrecognised containment value and silently applies
        centre containment, so asking for one a backend does not have can
        otherwise return a plausible answer to a different question.
        """
        if mode not in self.SUPPORTED_MODES:
            available = ", ".join(sorted(m.value for m in self.SUPPORTED_MODES))
            raise ContainmentModeError(
                f"--mode {mode.value} is not supported for '{self.dggs}': its "
                f"library offers no equivalent test. Available: {available}."
            )

    def polyfill(
        self,
        df: gpd.GeoDataFrame,
        resolution: int,
        id_col: str | Sequence[str] | None = None,
    ) -> pd.DataFrame:
        """
        Splits df by geometry type, dispatches each non-empty subset to the
        corresponding _polyfill_* implementation, and concatenates the results.

        id_col, if given, names the column(s) holding each row's feature id,
        so a geometry skipped as invalid can be reported by its feature.
        """
        self._id_cols = as_id_fields(id_col)
        # guards the library call itself, not just the CLI: reached through
        # the Python API, an unsupported mode would otherwise surface as a
        # KeyError from a backend's containment lookup
        self.check_mode(self.mode)
        parts = []

        df_polygon = df[df.geom_type == "Polygon"]
        if not df_polygon.empty:
            parts.append(self._polyfill_polygons(df_polygon, resolution))

        df_linestring = df[df.geom_type == "LineString"]
        if not df_linestring.empty:
            parts.append(self._polyfill_linestrings(df_linestring, resolution))

        df_point = df[df.geom_type == "Point"]
        if not df_point.empty:
            parts.append(self._polyfill_points(df_point, resolution))

        return pd.concat(parts) if parts else pd.DataFrame()

    @abstractmethod
    def _polyfill_polygons(
        self, df: gpd.GeoDataFrame, resolution: int
    ) -> pd.DataFrame: ...

    @abstractmethod
    def _polyfill_linestrings(
        self, df: gpd.GeoDataFrame, resolution: int
    ) -> pd.DataFrame: ...

    @abstractmethod
    def _polyfill_points(
        self, df: gpd.GeoDataFrame, resolution: int
    ) -> pd.DataFrame: ...

    @abstractmethod
    def secondary_index(self, df: pd.DataFrame, parent_res: int) -> pd.DataFrame: ...

    @abstractmethod
    def compaction(
        self,
        df: pd.DataFrame,
        res: int,
        col_order: list[str],
        dggs_col: str,
        id_field: str | Sequence[str],
        parent_res: int,
    ) -> pd.DataFrame: ...

    # Instance methods, as a backend with several grids needs the instance;
    # a single-grid backend may implement them as staticmethods.
    @abstractmethod
    def cell_to_point(self, cell: CellId) -> Point: ...

    @abstractmethod
    def cell_to_polygon(self, cell: CellId) -> Polygon: ...

    def cells_to_points(self, cells: Iterable[CellId]) -> Iterable[Point]:
        """
        Batch form of cell_to_point; backends with a vectorised cell-to-
        geometry API override this.
        """
        return [self.cell_to_point(c) for c in cells]

    def cells_to_polygons(self, cells: Iterable[CellId]) -> Iterable[Polygon]:
        """
        Batch form of cell_to_polygon; backends with a vectorised cell-to-
        geometry API override this.
        """
        return [self.cell_to_polygon(c) for c in cells]

    def _cells_to_test_polygons(self, cells: Iterable[CellId]) -> Iterable[Any]:
        """
        Outlines for the containment tests (the line cover). The same as the
        output outlines unless a backend's edges curve enough in
        longitude/latitude to need a finer outline for testing than for
        writing.
        """
        return self.cells_to_polygons(cells)

    @abstractmethod
    def get_resolution(self, cell: CellId) -> int: ...

    @abstractmethod
    def children_at_res(self, cell: CellId, target_res: int) -> Iterable[CellId]: ...

    def _cell_at(self, lon: float, lat: float, resolution: int) -> CellId:
        """
        The cell containing a point. Only _cover_segment calls it.
        """
        raise NotImplementedError

    def _neighbours(self, cell: CellId) -> Iterable[CellId]:
        """
        The cells adjoining one cell, at its own resolution. Must include
        vertex-only neighbours, or _cover_segment's walk dead-ends where a
        line crosses a point at which three or more cells meet.
        """
        raise NotImplementedError

    def _cover_line(self, geom: LineString, resolution: int) -> list[CellId]:
        """
        Every cell a line passes through, for backends whose library has
        no cover of its own (S2 and rHEALPix do, and override _linetrace).

        Not a path: a route of adjacent cells joining the line's ends is
        free to step through a cell the line never enters and to skip one
        it merely clips.
        """
        cells: set[CellId] = set()
        coords = [c[:2] for c in geom.coords]
        for start, end in zip(coords[:-1], coords[1:], strict=True):
            cells |= self._cover_segment(LineString([start, end]), start, resolution)
        return list(cells)

    def _cover_segment(
        self, segment: LineString, start: tuple[float, float], resolution: int
    ) -> set[CellId]:
        """
        Flood fill from the cell holding the segment's first point, keeping
        cells the segment meets and refusing to spread through those it
        does not.

        Complete because the cells a continuous curve passes through are
        connected under cell adjacency; bounded because the fill dies out
        one cell either side of the line, so it costs the line's length
        rather than the area it may enclose.
        """
        seed = self._cell_at(start[0], start[1], resolution)
        # holds the segment's first point, so it needs no test - and must
        # survive one a point exactly on a cell boundary could fail
        found: set[CellId] = {seed}
        seen: set[CellId] = {seed}
        frontier = [seed]
        while frontier:
            # a layer at a time, so the geometry work batches: building
            # cell polygons one by one costs several times the predicate
            # itself, and both vectorise
            candidates = []
            for cell in frontier:
                for neighbour in self._neighbours(cell):
                    if neighbour not in seen:
                        seen.add(neighbour)
                        candidates.append(neighbour)
            if not candidates:
                break
            hits = shapely.intersects(
                np.asarray(self._cells_to_test_polygons(candidates), dtype=object),
                segment,
            )
            frontier = [c for c, hit in zip(candidates, hits, strict=True) if hit]
            found.update(frontier)
        return found

    def _geo_to_cells(
        self,
        df: gpd.GeoDataFrame,
        resolution: int,
        cell_fn: Callable[[Any, int], Iterable[CellId]],
        geom_col: str,
    ) -> pd.DataFrame:
        result = (
            df.assign(
                __cells__=[
                    self._cells_or_skip(cell_fn, geom, resolution, df, pos)
                    for pos, geom in enumerate(df[geom_col])
                ]
            )
            .drop(columns=[geom_col])
            .explode("__cells__")
            .dropna(subset=["__cells__"])
        )
        if pa.string() != self.CELL_ARROW_TYPE:
            # .explode() alone leaves an object column of boxed Python ints;
            # this is the only place a fresh cell-id column gets created
            # from scratch, so it's where the native dtype has to be pinned.
            result = result.astype({"__cells__": "uint64"})
        return result.set_index("__cells__").rename_axis(None)

    def _cells_or_skip(
        self,
        cell_fn: Callable[[Any, int], Iterable[CellId]],
        geom: BaseGeometry,
        resolution: int,
        df: pd.DataFrame,
        pos: int,
    ) -> Iterable[CellId]:
        """
        cell_fn's cells for geom, or none, with a warning, when the backend
        rejects it as invalid. Warned once per geometry rather than per
        feature: after bisection a feature's pieces are filled
        independently, often in different processes, and only the invalid
        piece is lost, so the rest of the feature may still be indexed.
        """
        try:
            return cell_fn(geom, resolution)
        except InvalidGeometryError as e:
            # by position: a frame passed in directly may repeat index labels
            if self._id_cols and all(c in df.columns for c in self._id_cols):
                values = tuple(df[c].iloc[pos] for c in self._id_cols)
                feature = values[0] if len(values) == 1 else values
            else:
                feature = df.index[pos]
            minx, miny, maxx, maxy = geom.bounds
            LOGGER.warning(
                "Feature %s: polygon near (%.6f, %.6f) not indexed: %s. If the "
                "feature has other parts (multipart, or cut by bisection), "
                "those were indexed without it.",
                feature,
                (minx + maxx) / 2,
                (miny + maxy) / 2,
                e,
            )
            return []

    @staticmethod
    def _enforce_resolution_floor(
        cells: Iterable[CellId],
        parent_res: int,
        get_resolution_func: Callable[[CellId], int],
        children_at_res_func: Callable[[CellId, int], Iterable[CellId]],
    ) -> set[CellId]:
        """
        Break up any cell coarser than parent_res into its children at
        parent_res, so that no cell in the result is coarser than parent_res.
        """
        result: set[CellId] = set()
        for cell in cells:
            if get_resolution_func(cell) < parent_res:
                result.update(children_at_res_func(cell, parent_res))
            else:
                result.add(cell)
        return result

    def compaction_common(
        self,
        df: pd.DataFrame,
        res: int,
        id_field: str | Sequence[str],
        col_order: list[str],
        dggs_col: str,
        compact_func: Callable[[Iterable[CellId]], Iterable[CellId]],
        cell_to_child_func: Callable[[CellId, int], CellId],
        parent_res: int,
        get_resolution_func: Callable[[CellId], int],
        children_at_res_func: Callable[[CellId, int], Iterable[CellId]],
    ) -> pd.DataFrame:
        """
        Compacts a dataframe up to a given low resolution (parent_res), from an existing maximum resolution (res).

        Any cell coarser than parent_res produced by compact_func is broken
        back up into its children at parent_res, so the result never contains
        a cell coarser than parent_res.
        """
        df = df.reset_index(drop=False)
        id_cols = list(as_id_fields(id_field))
        # Captured before any construction below, so a fresh pd.Series built
        # from a plain Python list of cell IDs (e.g. parent_for_pair below)
        # can be pinned to it explicitly. Left to inference, pandas picks
        # int64 or uint64 per list based on whether any value exceeds
        # 2**63-1 - inconsistently with the source column, whose dtype this
        # sidesteps entirely - and concatenating mismatched int64/uint64
        # frames silently upcasts the result to float64, corrupting cell IDs.
        cell_dtype = df[dggs_col].dtype

        if df.empty:
            # e.g. an empty partition after a shuffle; the mask logic below
            # misbehaves on empty frames (object-dtype mask)
            return df.set_index(dggs_col)[col_order]

        # keys as tuples whatever the key count: pandas gives scalars for one
        grouped = df.groupby(id_cols)[dggs_col].apply(set)
        feature_cell_groups = dict(zip(index_keys(grouped.index), grouped, strict=True))
        feature_cell_compact = {
            id: set(compact_func(cells)) for id, cells in feature_cell_groups.items()
        }

        feature_cell_compact = {
            id: self._enforce_resolution_floor(
                cells, parent_res, get_resolution_func, children_at_res_func
            )
            for id, cells in feature_cell_compact.items()
        }

        uncompressable = {
            id: feature_cell_groups[id] & feature_cell_compact[id]
            for id in feature_cell_groups
        }
        compressable = {
            id: feature_cell_compact[id] - feature_cell_groups[id]
            for id in feature_cell_groups
        }

        pairs = pd.MultiIndex.from_arrays([*(df[c] for c in id_cols), df[dggs_col]])

        # Rows kept as-is: their (id, cell) survived compaction unchanged
        keep = [(*id, cell) for id, cells in uncompressable.items() for cell in cells]
        keep_mask = pairs.isin(keep) if keep else np.zeros(len(df), dtype=bool)
        uncompressable_df = df[keep_mask].set_index(dggs_col)

        # Rows compressed: one representative child row per compacted cell,
        # with the fine cell replaced by its compacted parent
        compression_mapping = {
            (*id, cell_to_child_func(cell, res)): cell
            for id, cells in compressable.items()
            if cells
            for cell in cells
        }
        if compression_mapping:
            parent_for_pair = pd.Series(
                list(compression_mapping.values()),
                index=pd.MultiIndex.from_tuples(list(compression_mapping.keys())),
                dtype=cell_dtype,
            )
            sel = pairs.isin(parent_for_pair.index)
            compressable_df = (
                df[sel]
                .assign(**{dggs_col: parent_for_pair.reindex(pairs[sel]).to_numpy()})
                .set_index(dggs_col)
            )
        else:
            compressable_df = df.iloc[0:0].set_index(dggs_col)

        return pd.concat([compressable_df, uncompressable_df])[col_order]
