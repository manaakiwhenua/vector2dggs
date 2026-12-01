import contextlib
import io
import json
import logging
import math
import multiprocessing
import shutil
import tempfile
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from pathlib import Path, PurePath
from types import ModuleType
from typing import Any, TypeVar
from uuid import uuid4

import antimeridian
import click
import click_log
import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as pa_ds
import pyarrow.parquet as pq
import pyogrio
import pyproj
import shapely
import shapely.affinity
import sqlalchemy
from shapely.geometry import GeometryCollection, LineString
from shapely.geometry.base import BaseGeometry
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError, NoSuchModuleError
from tqdm import tqdm

import vector2dggs.constants as const
import vector2dggs.indexerfactory as idxfactory
from vector2dggs import __version__
from vector2dggs.indexers.vectorindexer import (
    ContainmentModeError as ContainmentModeError,
)
from vector2dggs.indexers.vectorindexer import (
    VectorIndexer,
    as_id_fields,
    index_keys,
)

from . import katana, spikes

resource: ModuleType | None
try:
    import resource
except ImportError:  # resource is POSIX-only
    resource = None

SQLConnectionType = sqlalchemy.engine.Engine


LOGGER = logging.getLogger(__name__)

# A dataframe-in, same-kind-out helper keeps a GeoDataFrame a GeoDataFrame.
_DF = TypeVar("_DF", bound=pd.DataFrame)
# A batch cells -> geometries callable (VectorIndexer.cells_to_points/polygons).
GeomFn = Callable[[Iterable[Any]], Iterable[BaseGeometry]]
click_log.basic_config(LOGGER)
click_log.ColorFormatter.colors["info"] = {"fg": "green"}


class ParentResolutionException(Exception):
    pass


class IdFieldError(ValueError):
    """Raised when an invalid or missing ID field is provided."""

    pass


class UnknownAttributeError(ValueError):
    """Raised when -ka/--keep_attribute names a column not in the input."""

    pass


class CompactionError(ValueError):
    pass


class CellIdError(ValueError):
    """Raised when --cell-id uint64 is requested for a string-only DGGS."""

    pass


def check_mode(mode: str, indexer: VectorIndexer[Any]) -> None:
    indexer.check_mode(const.ContainmentMode(mode))


def check_cell_id(cell_id: str, indexer: VectorIndexer[Any]) -> None:
    if cell_id == const.CellIdMode.UINT64.value and not indexer.has_uint64():
        raise CellIdError(
            f"--cell-id uint64 is not supported for '{indexer.dggs}': its cell IDs "
            "are strings with no integer form. Only 'string' is available."
        )


def check_compaction(compact: bool, indexer: VectorIndexer[Any]) -> None:
    if compact and not indexer.SUPPORTS_COMPACTION:
        raise CompactionError(
            f"--compact is not supported for '{indexer.dggs}': its cells have "
            "several parents, so there is no compaction rule for it yet"
        )


def check_resolutions(resolution: str | int, parent_res: None | str | int) -> None:
    if parent_res is not None and not int(parent_res) < int(resolution):
        raise ParentResolutionException(
            f"Parent resolution ({parent_res}) must be less than target resolution ({resolution})"
        )


def check_resolution_range(resolution: int, indexer: VectorIndexer[Any]) -> None:
    """The CLI bounds -r by backend; a backend with several grids may be finer."""
    if resolution > indexer.max_res:
        raise ValueError(
            f"Resolution {resolution} exceeds {indexer.max_res}, the finest this "
            f"{indexer.dggs} grid supports"
        )


def check_requested_attributes(
    keep_attribute: tuple[str, ...],
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None,
) -> None:
    if not keep_attribute:
        return
    if layer and con:
        with con.connect() as connection:
            available = set(_db_table(connection, layer).columns.keys())
    else:
        available = set(pyogrio.read_info(str(input_file), layer=layer)["fields"])
    unknown = [c for c in keep_attribute if c not in available]
    if unknown:
        raise UnknownAttributeError(
            f"Unknown attribute(s) for -ka/--keep_attribute: {', '.join(unknown)}. "
            f"Available: {', '.join(sorted(available))}"
        )


# Declared field type -> pandas nullable dtype, for the types whose batch
# dtype otherwise depends on whether the batch happens to contain a NULL
# (string vs null; int/bool vs double). Real, date and datetime fields are
# NULL-stable as read; binary, list and JSON fields are passed through as-is.
_OGR_DECLARED_DTYPES = {
    ("OFTString", "OFSTNone"): "string",
    ("OFTString", "OFSTUUID"): "string",
    ("OFTInteger", "OFSTNone"): "Int32",
    ("OFTInteger", "OFSTInt16"): "Int16",
    ("OFTInteger", "OFSTBoolean"): "boolean",
    ("OFTInteger64", "OFSTNone"): "Int64",
}


def _sql_declared_dtype(sql_type: sqlalchemy.types.TypeEngine[Any]) -> str | None:
    if isinstance(sql_type, sqlalchemy.Boolean):
        return "boolean"
    if isinstance(sql_type, sqlalchemy.BigInteger):
        return "Int64"
    if isinstance(sql_type, sqlalchemy.SmallInteger):
        return "Int16"
    if isinstance(sql_type, sqlalchemy.Integer):
        return "Int32"
    if isinstance(sql_type, sqlalchemy.String):
        return "string"
    return None


def _declared_attribute_dtypes(
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None,
) -> dict[str, str]:
    """
    The layer's declared field types as pandas dtypes, for the fields whose
    read dtype is otherwise decided per batch by whether the batch contains
    a NULL. The declared type decides instead, so every batch of one column
    carries one Arrow type.
    """
    if con is not None and layer:
        with con.connect() as connection:
            columns = _db_table(connection, layer).columns
        dtypes = {c.name: _sql_declared_dtype(c.type) for c in columns}
        return {name: dt for name, dt in dtypes.items() if dt}
    info = pyogrio.read_info(str(input_file), layer=layer)
    return {
        field: _OGR_DECLARED_DTYPES[(ogr_type, subtype)]
        for field, ogr_type, subtype in zip(
            info["fields"], info["ogr_types"], info["ogr_subtypes"], strict=True
        )
        if (ogr_type, subtype) in _OGR_DECLARED_DTYPES
    }


def _fid_column(input_file: Path | str, layer: str | None) -> str | None:
    """
    The name of the file's FID/primary-key slot, e.g. "fid" for a plain
    GPKG, or a dataset-specific name for a Kart working copy that promotes
    its own PK there. Returns None if the format has no FID concept, or
    the file has none set.
    """
    return pyogrio.read_info(str(input_file), layer=layer).get("fid_column") or None


def check_id_field(
    id_fields: Sequence[str],
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None,
) -> None:
    if not id_fields:
        return
    dupes = sorted({f for f in id_fields if id_fields.count(f) > 1})
    if dupes:
        raise IdFieldError(f"Duplicate -id/--id_field: {', '.join(dupes)}")
    if layer and con:
        with con.connect() as connection:
            available = set(_db_table(connection, layer).columns.keys())
    else:
        info = pyogrio.read_info(str(input_file), layer=layer)
        available = set(info["fields"]) | {info.get("fid_column")}
    unknown = [f for f in id_fields if f not in available]
    if unknown:
        raise IdFieldError(
            f"Unknown -id/--id_field: {', '.join(unknown)}. "
            f"Available: {', '.join(sorted(c for c in available if c))}"
        )


def resolve_layer(
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None = None,
) -> str | None:
    """
    When no layer is requested and the input has several, GDAL would silently
    index the first; announce that choice in the tool's own voice and pin the
    layer explicitly so pyogrio's per-call UserWarning never fires.
    """
    if layer is not None or con is not None:
        return layer
    layers = pyogrio.list_layers(str(input_file))
    if len(layers) > 1:
        names = [name for name, _ in layers]
        LOGGER.warning(
            "Input has %d layers: %s. Indexing '%s' (the default). "
            "Pass -l/--layer to choose a different layer.",
            len(names),
            ", ".join(f"'{name}'" for name in names),
            names[0],
        )
        return str(names[0])
    return layer


def resolve_default_id_field(
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None,
) -> tuple[str, ...]:
    """
    When -id/--id_field isn't given, prefer a real internal ID over a
    constructed 0...n sequence: a file's physically-stored FID column, or
    a DB table's primary key (every column of a composite one). Falls back
    to () (the caller's synthetic-sequence path) with a warning when
    neither is available, e.g. Shapefile, or a DB table with no primary key.
    """
    if layer and con:
        with con.connect() as connection:
            pk_cols = list(_db_table(connection, layer).primary_key.columns)
        if pk_cols:
            return tuple(c.name for c in pk_cols)
    else:
        fid_col = _fid_column(input_file, layer)
        if fid_col:
            return (fid_col,)
    LOGGER.warning(
        "No internal ID found (no physically-stored FID column, or no "
        "primary key); using a constructed 0...n index tied "
        "to row position in the read order, which won't match a different "
        "export/copy of this data. Pass -id/--id_field to use a specific "
        "field instead."
    )
    return ()


def validate_compression(ctx: click.Context, param: click.Parameter, value: str) -> str:
    """
    Click callback that fails fast on an unsupported Parquet compression
    codec, by asking pyarrow directly (an in-memory, zero-row write) rather
    than maintaining a hardcoded codec list that could drift from what the
    installed pyarrow actually supports.
    """
    try:
        pq.write_table(pa.table({"_": [0]}), pa.BufferOutputStream(), compression=value)
    except Exception as e:
        raise click.BadParameter(
            f"'{value}' is not a supported Parquet compression codec: {e}"
        ) from e
    return value


def db_conn_and_input_path(
    vector_input: str | Path,
) -> tuple[SQLConnectionType | None, str | Path]:
    if Path(vector_input).exists():
        return (None, Path(vector_input))

    try:
        url = make_url(str(vector_input))
        url.get_dialect()
    except (ArgumentError, NoSuchModuleError):
        pass
    else:
        try:
            return (sqlalchemy.create_engine(url), vector_input)
        except ModuleNotFoundError as e:
            raise ImportError(
                f"Database input requires the '{e.name}' driver; for "
                "PostgreSQL/PostGIS: pip install vector2dggs[postgres]"
            ) from e

    # Remote URI or GDAL virtual path: raises DataSourceError if GDAL can't open it
    pyogrio.read_info(str(vector_input))
    return (None, str(vector_input))


def resolve_output_path(output_directory: str | Path, overwrite: bool) -> Path:
    output_directory = Path(output_directory)
    if output_directory.exists() and not overwrite:
        raise FileExistsError(
            f"{output_directory} already exists; if you want to overwrite this, use the -o/--overwrite flag"
        )
    return output_directory


def _commit_output(staging: Path, output_directory: Path, overwrite: bool) -> Path:
    """
    Move the staged run into place. The previous output (if any) is renamed
    aside before the swap and only deleted afterwards, so no crash window
    destroys data; each placement is a single same-filesystem rename.

    overwrite is re-checked here: validation at run start doesn't authorise
    replacing a directory that appeared during the run.
    """
    if output_directory.exists():
        if not overwrite:
            raise FileExistsError(
                f"{output_directory} was created while this run was in progress; "
                "not replacing it without -o/--overwrite"
            )
        LOGGER.warning(f"Overwriting the contents of {output_directory}")
        replaced = output_directory.parent / f".{output_directory.name}.replaced"
        if replaced.exists():
            shutil.rmtree(replaced)
        output_directory.rename(replaced)
        staging.rename(output_directory)
        shutil.rmtree(replaced)
    else:
        staging.rename(output_directory)
    return output_directory


def drop_condition(
    df: _DF,
    drop_index: pd.Index,
    log_statement: str,
    warning_threshold: float = 0.01,
) -> _DF:
    LOGGER.debug(log_statement)
    _before = len(df)
    df = df.drop(drop_index)
    _after = len(df)
    _diff = _before - _after
    if _diff:
        log_method = (
            LOGGER.info
            if (_diff / float(_before)) < warning_threshold
            else LOGGER.warning
        )
        log_method(f"Dropped {_diff} rows ({_diff/float(_before)*100:.2f}%)")
    return df


def get_parent_res(dggs: str, parent_res: None | str | int, resolution: int) -> int:
    """
    Uses a parent resolution,
    OR,
    Given a target resolution, returns our recommended parent resolution.

    Used for intermediate re-partioning.
    """
    if dggs not in const.DEFAULT_DGGS_PARENT_RES:
        raise RuntimeError(
            "Unknown dggs {dggs}) -  must be one of [ {options} ]".format(
                dggs=dggs, options=", ".join(const.DEFAULT_DGGS_PARENT_RES.keys())
            )
        )
    return (
        int(parent_res)
        if parent_res is not None
        else const.DEFAULT_DGGS_PARENT_RES[dggs](resolution)
    )


def raise_rlimit_nofile() -> None:
    """Raise the soft RLIMIT_NOFILE to the hard limit (POSIX; no-op elsewhere)."""
    if resource is None:
        return
    try:
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != hard:
            resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
            LOGGER.debug("Raised RLIMIT_NOFILE soft limit from %s to %s", soft, hard)
    except (ValueError, OSError) as e:
        LOGGER.debug("Could not raise RLIMIT_NOFILE: %s", e)


def write_partition(
    partition_df: pd.DataFrame,
    geo_serialisation_method: GeomFn | None,
    output_dir: Path,
    partition_col: str,
    dggs_col: str,
    compression: str,
    indexer: VectorIndexer[Any],
    cell_id: str,
    compact: bool,
    metadata: dict[str, Any] | None = None,
) -> int:
    """
    Hive-partitioned parquet write of one dataframe; GeoParquet when
    geo_serialisation_method (cell -> shapely geometry) is given.

    May mutate partition_df in place (columns added/retyped, rows dropped,
    row order changed) -- callers that need the original afterward must
    copy it themselves first.
    """
    if partition_df.empty:
        return 0

    if (
        partition_col not in partition_df.columns
        and partition_df.index.name == partition_col
    ):
        partition_df = partition_df.reset_index(drop=False)

    if partition_col not in partition_df.columns:
        raise KeyError(
            f"Could not find partition column '{partition_col}' in partition write step"
        )

    # Build shapely geometries for this dask partition.
    # Drop rows with null DGGS cell IDs to avoid serialisation failures.
    cell_ids = (
        partition_df[dggs_col]
        if dggs_col in partition_df.columns
        else partition_df.index.to_series(index=partition_df.index)
    )
    valid_cell_mask = pd.notna(cell_ids)
    if not bool(valid_cell_mask.any()):
        return 0
    if not bool(valid_cell_mask.all()):
        partition_df = partition_df.loc[valid_cell_mask]
        cell_ids = cell_ids.loc[valid_cell_mask]

    # Geometry is built from the working (native, for capable backends) cell
    # form, before any string conversion below.
    if geo_serialisation_method is not None:
        partition_df["geometry"] = shapely.to_wkb(
            np.asarray(geo_serialisation_method(cell_ids.to_numpy())), hex=False
        )

    # The parent/partition column decides the hive directory name, created
    # permanently by this write - even under compaction, the later merge
    # step only rewrites file contents within an existing directory, never
    # directory names - so it always follows the final requested cell_id
    # mode, regardless of compact.
    emit_string = cell_id == const.CellIdMode.STRING.value
    render = indexer.cells_to_string if emit_string else indexer.cells_to_uint64
    if indexer.needs_rendering(emit_string):
        partition_df[partition_col] = render(partition_df[partition_col])
    partition_arrow_type = pa.string() if emit_string else pa.uint64()
    partition_df[partition_col] = partition_df[partition_col].astype(
        "string" if emit_string else "uint64"
    )

    # The fine cell column/index defers to the merge step under compaction
    # (mirroring geo_serialisation_method's own compact-gating in _polyfill):
    # compaction needs the native form to correctly group sibling cells, so
    # no conversion happens here when compacting.
    if not compact and indexer.needs_rendering(emit_string):
        if dggs_col in partition_df.columns:
            partition_df[dggs_col] = render(partition_df[dggs_col])
        else:
            partition_df.index = pd.Index(
                render(partition_df.index), name=partition_df.index.name
            )

    # sorted by partition value: one file per parent cell, no writer churn.
    # Sorting the native form when possible (rather than after string
    # conversion) is a cheap numeric sort instead of a string one; either
    # achieves the same churn-avoidance property, which only needs equal
    # values to end up contiguous, not any particular relative order.
    partition_df.sort_values(partition_col, kind="stable", inplace=True)

    table = pa.Table.from_pandas(partition_df, preserve_index=True)
    if geo_serialisation_method is not None:
        table = _with_geoparquet_metadata(table)
    if metadata is not None:
        table = _with_dataset_metadata(table, metadata)

    # Explicitly type the partition column - never let PyArrow infer it from
    # the directory name text, which would misread e.g. a numeric-looking
    # geohash ("204") or a decimal uint64 parent id as some other type.
    partitioning = pa_ds.partitioning(
        pa.schema([(partition_col, partition_arrow_type)]), flavor="hive"
    )
    pq.write_to_dataset(
        table,
        root_path=str(output_dir),
        partitioning=partitioning,
        compression=compression,
        basename_template=f"part.{{i}}-{uuid4().hex}.parquet",
        use_threads=True,
        max_open_files=const.MAX_OPEN_FILES_PER_TASK,
        # pyarrow's default max_partitions (1024) is a safety valve; this
        # batch's true partition count is known, so pass it exactly
        max_partitions=max(1, int(partition_df[partition_col].nunique())),
    )

    return int(len(partition_df.index) > 0)


def _dataset_metadata(
    indexer: VectorIndexer[Any],
    resolution: int,
    parent_res: int,
    mode: str,
    compact: bool,
    cell_id: str,
) -> dict[str, Any]:
    """
    What the output's cell IDs mean, written as the Parquet schema metadata
    key "dggrs" in every file: the grid (its DGGRS codespace URI where one
    is registered), the resolutions, how cells were chosen, and the
    versions that produced them. An identifier is only meaningful with its
    grid, and nothing else in the dataset says which grid that is.
    """
    return {
        "dggs": indexer.dggs,
        "cell_column": f"{indexer.dggs}_{resolution:02}",
        "parent_column": f"{indexer.dggs}_{parent_res:02}",
        "resolution": resolution,
        "parent_resolution": parent_res,
        "mode": mode,
        "compact": compact,
        "compaction": (
            {"expansion": indexer.COMPACTION_EXPANSION, "step": indexer.COMPACTION_STEP}
            if compact
            else None
        ),
        "cell_id": cell_id,
        **indexer.grid_metadata(),
        "libraries": indexer.library_versions(),
        "vector2dggs": __version__,
    }


def _with_dataset_metadata(table: pa.Table, metadata: dict[str, Any]) -> pa.Table:
    """The "dggrs" schema key, and the grid on each cell column's field."""
    field_meta = {
        "dggrs": metadata["codespace"] or metadata["grid"] or metadata["dggs"],
        "dggs": metadata["dggs"],
    }
    fields = []
    for field in table.schema:
        if field.name in (metadata["cell_column"], metadata["parent_column"]):
            res = metadata[
                (
                    "resolution"
                    if field.name == metadata["cell_column"]
                    else "parent_resolution"
                )
            ]
            field = field.with_metadata({**field_meta, "resolution": str(res)})
        fields.append(field)
    schema = pa.schema(
        fields,
        metadata={
            **(table.schema.metadata or {}),
            b"dggrs": json.dumps(metadata).encode("utf-8"),
        },
    )
    return table.cast(schema)


def _with_geoparquet_metadata(table: pa.Table) -> pa.Table:
    """Binary-typed geometry column plus GeoParquet 1.1.0 metadata."""
    geom_idx = table.schema.get_field_index("geometry")
    if not (
        pa.types.is_binary(table.field(geom_idx).type)
        or pa.types.is_large_binary(table.field(geom_idx).type)
    ):
        geom_array = pa.array(table.column(geom_idx).to_pylist(), type=pa.binary())
        table = table.set_column(geom_idx, "geometry", geom_array)

    geoms = shapely.from_wkb(table.column(geom_idx).to_numpy(zero_copy_only=False))
    valid = pd.notna(geoms)
    if valid.any():
        valid[valid] &= ~shapely.is_empty(geoms[valid])
    col_meta = {
        "encoding": "WKB",
        "crs": pyproj.CRS.from_epsg(4326).to_json_dict(),
    }
    if valid.any():
        bounds = np.atleast_2d(np.asarray(shapely.bounds(geoms[valid])))
        bounds = bounds[~np.isnan(bounds).any(axis=1)]
        if len(bounds):
            col_meta["bbox"] = [
                float(bounds[:, 0].min()),
                float(bounds[:, 1].min()),
                float(bounds[:, 2].max()),
                float(bounds[:, 3].max()),
            ]
        col_meta["geometry_types"] = sorted({g.geom_type for g in geoms[valid]})

    geo_meta = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": col_meta},
    }
    return table.replace_schema_metadata(
        {**(table.schema.metadata or {}), b"geo": json.dumps(geo_meta).encode("utf-8")}
    )


def _geom_fn(indexer: VectorIndexer[Any], geo: str) -> GeomFn | None:
    """Returns a batch cells -> geometries callable, or None."""
    if geo == const.GeoOutputMode.NONE.value:
        return None
    if geo == const.GeoOutputMode.POINT.value:
        return indexer.cells_to_points
    if geo == const.GeoOutputMode.POLYGON.value:
        return indexer.cells_to_polygons
    raise ValueError(
        f"Unknown geo output mode '{geo}'. Expected one of {const.GEOM_TYPES}."
    )


def _ids_in(table: pa.Table, id_fields: tuple[str, ...]) -> set[tuple[Any, ...]]:
    """The distinct feature ids a merged partition actually contains, as tuples."""
    if any(c not in table.column_names for c in id_fields):
        return set()
    distinct = table.select(list(id_fields)).group_by(list(id_fields)).aggregate([])
    return set(zip(*(distinct.column(c).to_pylist() for c in id_fields), strict=True))


def _drop_duplicate_cells(
    table: pa.Table, id_fields: tuple[str, ...], dggs_col: str
) -> pa.Table:
    """
    Enforce the one-row-per-(feature, cell) contract, keeping the first of
    each group and leaving row order otherwise untouched.

    A feature reaches polyfill as several geometries whenever it was split
    upstream - bisected, cut at a vertex, or exploded from a multipart -
    and each is indexed independently. Centre containment stays unique for
    free, a cell's centre falling in exactly one piece, but an area test
    does not: a cell straddling a cut meets both pieces and is emitted by
    both (~2.7% of rows on a bisected fixture).

    Lossless, because such duplicates are exact: attributes belong to the
    feature and the geometry to the cell, so every column agrees.
    """
    if table.num_rows < 2:
        return table
    keys = [*id_fields, dggs_col]
    if any(c not in table.column_names for c in keys):
        return table

    edged = const.EDGE_COLUMN in table.column_names
    positions = pa.array(np.arange(table.num_rows, dtype=np.int64))
    keyed = table.select(keys + ([const.EDGE_COLUMN] if edged else [])).append_column(
        "__row__", positions
    )
    aggregations = [("__row__", "min")]
    if edged:
        aggregations.append((const.EDGE_COLUMN, "any"))
    groups = keyed.group_by(keys).aggregate(aggregations)
    if edged:
        # a cell the boundary passes through is not within the feature
        groups = groups.filter(
            pc.equal(groups.column(f"{const.EDGE_COLUMN}_any"), False)
        )
    elif groups.num_rows == table.num_rows:
        return table

    keep = groups.column("__row___min").combine_chunks()
    # group_by does not preserve input order; restore it so the write stays
    # sorted by partition value as write_partition arranged it
    kept = table.take(keep.take(pc.array_sort_indices(keep)))
    return kept.drop_columns([const.EDGE_COLUMN]) if edged else kept


def _cell_column_encoding(schema: pa.Schema, cell_col: str) -> dict[str, Any]:
    """pyarrow writer options that delta-encode the cell ID column.

    Sorted cell IDs step by small regular increments (or share long prefixes,
    as strings), which DELTA_BINARY_PACKED / DELTA_BYTE_ARRAY store in a few
    bits each; the default encoding stores them whole. Naming an encoding
    requires dictionary encoding to be listed per column, so every other leaf
    column is named, keeping the default for all of them.
    """
    buf = io.BytesIO()
    pq.write_table(schema.empty_table(), buf)
    leaves = pq.ParquetFile(buf).schema
    others = [
        leaves.column(i).path
        for i in range(len(leaves))
        if leaves.column(i).path != cell_col
    ]
    integer = pa.types.is_integer(schema.field(cell_col).type)
    return {
        "use_dictionary": others,
        "column_encoding": {
            cell_col: "DELTA_BINARY_PACKED" if integer else "DELTA_BYTE_ARRAY"
        },
    }


def _merge_partition_files(
    partition_dir: Path,
    compression: str,
    dggs_col: str,
    id_fields: tuple[str, ...],
    indexer: VectorIndexer[Any] | None = None,
    resolution: int | None = None,
    parent_res: int | None = None,
    geo: str | None = None,
    cell_id: str = const.CellIdMode.STRING.value,
    metadata: dict[str, Any] | None = None,
) -> tuple[int, set[tuple[Any, ...]]]:
    """
    Merges all Parquet files within a single hive partition directory into one
    file, sorted by cell ID with the cell column delta-encoded, dropping any
    duplicate (feature, cell) rows and returning how many were dropped
    together with the feature ids that survived. Preserves and correctly aggregates GeoParquet 'geo' metadata
    (bbox, geometry_types) if present. When a compactor is given, the merged
    rows are compacted here — the hive write already routes a parent cell's
    every row into this directory, and the resolution floor stops compaction
    crossing a parent boundary, so each directory is a complete, independent
    unit — and cell geometries are (re)generated for the compacted cells. Peak
    memory is bounded to one parent cell's data at a time.

    Deduplication belongs here because a cell and its duplicates share a
    parent, so the hive write has already gathered them into this one
    directory.
    """
    compacting = indexer is not None
    files = sorted(partition_dir.glob("*.parquet"))
    if not files:
        return 0, set()

    # partitioning=None: don't hive-parse the file's own path into a column
    tables = [pq.read_table(f, partitioning=None) for f in files]

    # Aggregate 'geo' metadata across files if present (GeoParquet)
    all_bboxes = []
    all_geometry_types = set()
    base_geo_meta = None
    for t in tables:
        raw = (t.schema.metadata or {}).get(b"geo")
        if raw:
            geo_info = json.loads(raw)
            if base_geo_meta is None:
                base_geo_meta = geo_info
            col = geo_info.get("columns", {}).get("geometry", {})
            if "bbox" in col:
                all_bboxes.append(col["bbox"])
            all_geometry_types.update(col.get("geometry_types", []))

    # Build a unified schema: for each field, prefer the wider/safer variant so
    # that all partitions (which may disagree) can be cast cleanly without
    # loss - large_string over string, and uint64 over int64 (a non-negative
    # int64 value always fits losslessly in uint64, not vice versa; pyarrow's
    # own "permissive" unification silently picks int64 for this exact
    # mismatch, which would corrupt a genuine uint64 cell ID above 2**63-1).
    per_field_types: dict[str, set[pa.DataType]] = {}
    for t in tables:
        for field in t.schema:
            per_field_types.setdefault(field.name, set()).add(field.type)

    unified_schema = tables[0].schema
    for t in tables[1:]:
        unified_schema = pa.unify_schemas(
            [unified_schema, t.schema], promote_options="permissive"
        )
    unified_fields = []
    for field in unified_schema:
        seen = per_field_types.get(field.name, set())
        if pa.types.is_string(field.type):
            unified_fields.append(field.with_type(pa.large_utf8()))
        elif {pa.int64(), pa.uint64()} <= seen:
            unified_fields.append(field.with_type(pa.uint64()))
        else:
            unified_fields.append(field)
    unified_schema = pa.schema(unified_fields, metadata=unified_schema.metadata)

    tables = [t.cast(unified_schema) for t in tables]
    table = pa.concat_tables(tables)

    resolved = _drop_duplicate_cells(table, id_fields, dggs_col)
    dropped = table.num_rows - resolved.num_rows
    table = resolved

    if base_geo_meta is not None:
        col_meta = base_geo_meta["columns"]["geometry"].copy()
        if all_bboxes:
            col_meta["bbox"] = [
                min(b[0] for b in all_bboxes),
                min(b[1] for b in all_bboxes),
                max(b[2] for b in all_bboxes),
                max(b[3] for b in all_bboxes),
            ]
        if all_geometry_types:
            col_meta["geometry_types"] = sorted(all_geometry_types)
        base_geo_meta["columns"]["geometry"] = col_meta
        new_meta = {
            **(table.schema.metadata or {}),
            b"geo": json.dumps(base_geo_meta).encode("utf-8"),
        }
        table = table.replace_schema_metadata(new_meta)

    if compacting:
        assert (
            indexer and id_fields and resolution is not None and parent_res is not None
        )
        dggs_col = f"{indexer.dggs}_{resolution:02}"
        df = _restore_empty_categories(table.to_pandas())
        df = indexer.compaction(
            df, resolution, list(df.columns), dggs_col, id_fields, parent_res
        )
        geom_fn = _geom_fn(indexer, geo) if geo else None
        if geom_fn is not None:
            df = df.assign(
                geometry=shapely.to_wkb(
                    np.asarray(geom_fn(df.index.to_numpy())), hex=False
                )
            )

        # Compaction and geometry reconstruction both need the working
        # (native, for capable backends) cell form; string output - the
        # final, one-time conversion - only happens here, after both.
        emit_string = cell_id == const.CellIdMode.STRING.value
        if indexer.needs_rendering(emit_string):
            render = indexer.cells_to_string if emit_string else indexer.cells_to_uint64
            # typed explicitly: within can leave a directory with no rows, and
            # an empty rendered index would otherwise be object (Arrow null),
            # which the cell column's delta encoding then rejects
            df.index = pd.Index(
                render(df.index),
                name=df.index.name,
                dtype="string" if emit_string else "uint64",
            )

        table = pa.Table.from_pandas(df, preserve_index=True)
        if geom_fn is not None:
            table = _with_geoparquet_metadata(table)
        # the pandas round trip drops the schema and field metadata the
        # staged files carried; concat and cast above keep it
        if metadata is not None:
            table = _with_dataset_metadata(table, metadata)

    # Cell ID order: the delta-encoded ID column and the compression of every
    # other column both depend on neighbours being adjacent, and neither the
    # staged files nor compaction's output are in any particular order.
    table = table.sort_by(dggs_col)
    merged = partition_dir / f"part.0-{uuid4().hex}.parquet"
    pq.write_table(
        table,
        merged,
        compression=compression,
        **_cell_column_encoding(table.schema, dggs_col),
    )
    for f in files:
        f.unlink()
    return dropped, _ids_in(table, id_fields)


def _write_empty_output(
    output_directory: Path,
    template: gpd.GeoDataFrame,
    indexer: VectorIndexer[Any],
    resolution: int,
    parent_res: int,
    geo: str,
    compression: str,
    cell_id: str,
    metadata: dict[str, Any],
) -> None:
    """
    Write a valid but empty dataset: one zero-row file carrying the schema
    the run would have produced.

    Indexing nothing is a legitimate answer, usually that the resolution is
    too coarse for the input, but publishing an empty directory makes it
    indistinguishable from a failed run and leaves nothing any reader can
    open. `template` is an empty slice of a cleaned input batch, so the id
    and attribute columns keep the types they would have carried.
    """
    emit_string = cell_id == const.CellIdMode.STRING.value or not indexer.has_uint64()
    dggs_col = f"{indexer.dggs}_{resolution:02}"
    parent_col = f"{indexer.dggs}_{parent_res:02}"
    geo_output = geo != const.GeoOutputMode.NONE.value

    empty = pd.DataFrame(
        template.drop(
            columns=[
                c
                for c in ("geometry", const.EDGE_COLUMN, "index")
                if c in template.columns
            ]
        )
    )
    if geo_output:
        empty["geometry"] = pd.Series(dtype="object")
    empty[parent_col] = pd.Series(dtype="str")
    empty[dggs_col] = pd.Series(dtype="str" if emit_string else "uint64")
    empty = empty.set_index(dggs_col)

    table = pa.Table.from_pandas(empty, preserve_index=True)
    # The parent column is a hive key in a populated run, never stored in
    # the file, and a reader rebuilds it from the directory name as a
    # dictionary - whatever --cell-id asked for, since a path is text. An
    # empty run has no directories to rebuild it from, so it is carried as
    # data instead, typed to read back the same way.
    table = table.cast(
        pa.schema(
            [
                (
                    field.with_type(pa.dictionary(pa.int32(), pa.string()))
                    # at resolution 0 the parent is the cell column itself
                    if field.name == parent_col and parent_col != dggs_col
                    else field
                )
                for field in table.schema
            ],
            metadata=table.schema.metadata,
        )
    )
    if geo_output:
        table = _with_geoparquet_metadata(table)
    table = _with_dataset_metadata(table, metadata)
    pq.write_table(
        table,
        output_directory / f"part.0-{uuid4().hex}.parquet",
        compression=compression,
    )


def _merge_output(
    indexer: VectorIndexer[Any],
    output_dir: Path | str,
    resolution: int,
    parent_res: int,
    id_fields: tuple[str, ...],
    compact: bool,
    geo: str,
    compression: str,
    processes: int,
    cell_id: str,
    metadata: dict[str, Any],
) -> set[tuple[Any, ...]]:
    """
    Consolidate each hive partition directory to a single file, returning the
    feature ids present in the output (aggregating
    GeoParquet metadata), compacting per-directory when requested: the hive
    write routes a parent cell's every row into its directory, and the
    resolution floor keeps compaction within one parent, so no shuffle is
    needed and peak memory is one parent cell's data. Directories are
    processed in a process pool: compaction is pure Python, so threads
    would serialise on the GIL.
    """
    dirs = [d for d in sorted(Path(output_dir).iterdir()) if d.is_dir()]
    desc = (
        "Compacting and merging" if compact else "Merging to one file per parent cell"
    )
    dggs_col = f"{indexer.dggs}_{resolution:02}"
    dropped = 0
    written: set[tuple[Any, ...]] = set()
    with ProcessPoolExecutor(
        max_workers=max(1, processes), mp_context=_mp_context()
    ) as executor:
        futures = [
            executor.submit(
                _merge_partition_files,
                d,
                compression,
                dggs_col,
                id_fields,
                indexer=indexer if compact else None,
                resolution=resolution if compact else None,
                parent_res=parent_res if compact else None,
                geo=geo if compact else None,
                cell_id=cell_id,
                metadata=metadata,
            )
            for d in dirs
        ]
        for future in tqdm(as_completed(futures), total=len(futures), desc=desc):
            partition_dropped, partition_ids = future.result()
            dropped += partition_dropped
            written |= partition_ids

    if dropped:
        LOGGER.debug(
            "Dropped %d duplicate (feature, cell) rows emitted by features "
            "indexed as more than one geometry",
            dropped,
        )
    LOGGER.debug("Output writing complete")
    return written


def _polyfill(
    indexer: VectorIndexer[Any],
    pq_in: Path,
    resolution: int,
    parent_res: int,
    output_directory: str,
    compression: str,
    id_fields: tuple[str, ...],
    geo: str,
    compact: bool,
    cell_id: str,
    metadata: dict[str, Any],
) -> None:
    """
    Reads a geoparquet piece file, performs polyfilling (for Polygon),
    linetracing (for LineString), or indexing (for Point), and writes the
    cells hive-partitioned by parent cell directly into the output
    directory.
    """
    # The id fields are already plain columns by this point (_clean_geometries
    # put them there), so no reset_index() here: the staged file's own index
    # is a meaningless post-explode position, and materialising it would leak
    # a stray "index" column into every output row.
    df = _restore_empty_categories(gpd.read_parquet(pq_in))
    if df.empty:
        return

    # DGGS specific conversion
    df = indexer.polyfill(df, resolution, id_col=id_fields)

    if df.empty:
        # e.g. features smaller than a cell at this resolution
        return

    df.index.rename(f"{indexer.dggs}_{resolution:02}", inplace=True)

    # Secondary (parent) index, used for hive partitioning
    df = indexer.secondary_index(df, parent_res)

    # With compaction, geometry is serialised after compacting (merge step)
    geom_fn = None if compact else _geom_fn(indexer, geo)
    write_partition(
        df,
        geom_fn,
        Path(output_directory),
        f"{indexer.dggs}_{parent_res:02}",
        f"{indexer.dggs}_{resolution:02}",
        compression,
        indexer,
        cell_id,
        compact,
        metadata,
    )


def _polyfill_star(args: tuple[Any, ...]) -> None:
    _polyfill(*args)


def _metres_per_unit(crs: pyproj.CRS) -> float:
    axis = crs.axis_info[0]
    # unit_conversion_factor: linear units -> metres, angular -> radians
    return axis.unit_conversion_factor * (
        1 if crs.is_projected else const.EARTH_MEAN_RADIUS_M
    )


def _split_linestring_at_vertices(line: LineString, budget: float) -> list[LineString]:
    """
    Split a LineString at existing vertices whenever cumulative arc length
    exceeds the budget. Vertex-only cuts leave every vertex-to-vertex
    segment untouched, so every backend traces exactly the segments it
    would have traced uncut; the shared vertex's cell appears in both
    pieces, and is collapsed back to one row by _drop_duplicate_cells at
    the merge step, which is what enforces the one-row-per-(feature, cell)
    contract.
    """
    coords = list(line.coords)
    pieces = []
    start, acc = 0, 0.0
    for i in range(1, len(coords) - 1):
        x0, y0 = coords[i - 1][:2]
        x1, y1 = coords[i][:2]
        acc += ((x1 - x0) ** 2 + (y1 - y0) ** 2) ** 0.5
        if acc >= budget:
            pieces.append(LineString(coords[start : i + 1]))
            start, acc = i, 0.0
    pieces.append(LineString(coords[start:]))
    return pieces


def _derive_cut_threshold(
    df: pd.DataFrame,
    cell_area_m2: float,
    cut_threshold: None | float = None,
) -> float:
    # cut_threshold == 0 disables bisection entirely
    if df.crs is None:
        raise ValueError(
            "Input has no CRS, which is required for indexing. "
            "Provide a dataset with a defined CRS."
        )

    if cut_threshold is None:
        metres_per_unit = _metres_per_unit(df.crs)
        cut_threshold_m2 = const.DEFAULT_CUT_CELLS_PER_PIECE * cell_area_m2
        cut_threshold = cut_threshold_m2 / metres_per_unit**2
        LOGGER.debug(
            f"Using default cut_threshold of {cut_threshold} "
            f"({df.crs.axis_info[0].unit_name}^2)"
        )

    return float(cut_threshold)


def _blade_segment(
    indexer: VectorIndexer[Any], resolution: int, cut_crs: pyproj.CRS
) -> float | None:
    """
    Max vertex spacing (in cut CRS units) along bisection cut edges. Needed
    whenever straight cut edges get reinterpreted as curves downstream —
    geodesic backends read them as great circles, and cutting in a projected
    CRS bends them on reprojection — because adjacent pieces carrying
    different vertices along the same cut line then diverge, losing cells
    whose centres fall between the two curves.
    """
    if not (indexer.GEODESIC_POLYFILL or cut_crs.is_projected):
        return None
    eps_m = max(indexer.cell_area_m2(resolution) ** 0.5 / 10, 10.0)
    return float(eps_m / _metres_per_unit(cut_crs))


def bisect_geometry(
    geometry: BaseGeometry, cut_threshold: float, blade_segment: float | None = None
) -> GeometryCollection:
    cuts: list[tuple[bool, float]] = []
    pieces = katana.katana(geometry, cut_threshold, cuts=cuts)
    if blade_segment is not None:
        pieces = [katana.densify_cut_edges(g, cuts, blade_segment) for g in pieces]
    return GeometryCollection(pieces)


def _db_table(con: sqlalchemy.engine.Connection, layer: str) -> sqlalchemy.Table:
    parts = layer.rsplit(".", 1)
    schema, tbl_name = (parts[0], parts[1]) if len(parts) == 2 else (None, parts[0])
    return sqlalchemy.Table(
        tbl_name, sqlalchemy.MetaData(), schema=schema, autoload_with=con
    )


def _feature_count(
    input_file: Path | str, layer: str | None, con: SQLConnectionType | None
) -> int:
    if layer and con:
        with con.connect() as connection:
            tbl = _db_table(connection, layer)
            return connection.execute(
                sqlalchemy.select(sqlalchemy.func.count()).select_from(tbl)
            ).scalar_one()
    return int(pyogrio.read_info(str(input_file), layer=layer)["features"])


def _approx_frame_bytes(df: gpd.GeoDataFrame) -> int:
    """
    In-memory footprint estimate: column data, geometry coordinates, and a
    per-geometry object overhead (which dominates for small geometries).
    """
    coord_bytes = int(shapely.get_num_coordinates(df.geometry.values).sum()) * 16
    return int(df.memory_usage(deep=False).sum()) + coord_bytes + 150 * len(df)


def _next_batch_rows(batch: gpd.GeoDataFrame) -> int:
    bytes_per_row = max(1, _approx_frame_bytes(batch) // max(1, len(batch)))
    return int(
        min(
            const.INGEST_MAX_BATCH_ROWS,
            max(1, const.TARGET_BATCH_BYTES // bytes_per_row),
        )
    )


def _read_batches(
    input_file: Path | str,
    layer: str | None,
    con: SQLConnectionType | None,
    keep_attributes: bool,
    id_fields: tuple[str, ...],
    geom_col: str,
    total: int,
    keep_attribute: tuple[str, ...] = (),
) -> Iterator[gpd.GeoDataFrame]:
    """
    Yield the input in GeoDataFrame batches, so peak memory is bounded by
    the batch size rather than the input size. Row counts adapt to the
    observed bytes-per-feature: a probe batch first, then batches sized to
    const.TARGET_BATCH_BYTES from each previous batch's footprint — so
    vertex-heavy features get proportionally smaller batches.

    Only the columns actually needed (id_fields, geometry, and whichever of
    keep_attributes/keep_attribute apply) are read from the source. When an
    id field names the file's FID/primary-key slot (e.g. Kart working
    copies, which promote the dataset PK there) rather than a regular
    field, it's read via fid_as_index instead of columns=, since a FID
    slot never appears in either.
    """
    rows = max(1, const.INGEST_PROBE_ROWS)
    if layer and con:
        with con.connect() as connection:
            tbl = _db_table(connection, layer)
            if keep_attribute:
                cols = dict.fromkeys([geom_col, *id_fields, *keep_attribute])
                stmt = sqlalchemy.select(*(tbl.c[c] for c in cols))
            elif keep_attributes:
                stmt = tbl.select()
            else:
                stmt = sqlalchemy.select(*(tbl.c[c] for c in (*id_fields, geom_col)))
            # ctid ordering makes OFFSET/LIMIT a stable partition of the table
            stmt = stmt.order_by(sqlalchemy.text("ctid"))
            offset = 0
            while offset < total:
                # coerce_float=False keeps NULL-containing integer columns
                # as exact Python ints rather than detouring through float64,
                # which rounds values above 2**53
                result = gpd.read_postgis(
                    stmt.limit(rows).offset(offset),
                    connection,
                    geom_col=geom_col,
                    coerce_float=False,
                )
                if geom_col != "geometry":
                    result = result.rename_geometry("geometry")
                yield result
                offset += len(result)
                rows = _next_batch_rows(result)
        return
    fid_col = _fid_column(input_file, layer)
    id_is_fid = fid_col is not None and fid_col in id_fields
    regular_ids = [f for f in id_fields if f != fid_col]
    if keep_attribute:
        columns = list(dict.fromkeys([*keep_attribute, *regular_ids]))
    elif keep_attributes:
        columns = None
    else:
        columns = regular_ids
    offset = 0
    while offset < total:
        # The arrow read path types every column from the layer's declared
        # schema (an all-NULL window is typed like any other) and returns
        # NULL-containing integer columns exactly, with no float64 detour
        batch = gpd.read_file(
            input_file,
            layer=layer,
            skip_features=offset,
            max_features=rows,
            columns=columns,
            fid_as_index=id_is_fid,
            use_arrow=True,
            arrow_to_pandas_kwargs={"types_mapper": pd.ArrowDtype},
        )
        # list- and struct-typed attributes stay per-batch typed: pandas
        # cannot rebuild a nested ArrowDtype from staged-file metadata
        nested = [
            c
            for c in batch.columns
            if isinstance(batch[c].dtype, pd.ArrowDtype)
            and pa.types.is_nested(batch[c].dtype.pyarrow_dtype)
        ]
        if nested:
            batch = batch.astype(dict.fromkeys(nested, object))
        if id_is_fid:
            batch = batch.rename_axis(fid_col).reset_index()
        yield batch
        offset += len(batch)
        rows = _next_batch_rows(batch)


def _restore_empty_categories(df: _DF) -> _DF:
    """
    Parquet round-trips an all-NULL string attribute as a categorical with
    empty object-dtype categories, which pyarrow re-types as Arrow null on
    the next write; only the declared-string path produces empty
    categoricals, so give them back their string dtype.
    """
    for c in df.columns:
        dtype = df[c].dtype
        if isinstance(dtype, pd.CategoricalDtype) and not len(dtype.categories):
            df[c] = df[c].astype(
                pd.CategoricalDtype(categories=pd.Index([], dtype="string"))
            )
    return df


def _dictionary_encode_attributes(
    df: gpd.GeoDataFrame, declared_dtypes: dict[str, str] | None = None
) -> gpd.GeoDataFrame:
    """
    Cast string attribute columns (object-dtype or pandas' newer StringDtype)
    to pandas' category dtype.

    Attribute values are attached once per input feature here, then
    duplicated onto every cell that feature explodes into by polyfill() --
    so a column's distinct-value count is bounded by feature count, while
    its row count downstream is bounded by (much larger) cell count.
    Dictionary encoding turns that duplication into small integer codes
    referencing one shared dictionary instead of independent string copies.
    This is preserved through the rest of the pipeline (explode, boolean
    subsetting, Arrow conversion) as long as frames built from genuinely
    different sources are combined via pyarrow rather than pandas -- pandas'
    own concat silently drops dictionary encoding when inputs don't share
    the same categories object.
    """
    geom_col = df.geometry.name
    # The declared type, not the batch's NULL pattern, decides the dtype: an
    # all-NULL batch otherwise types a string column as Arrow null, and any
    # NULL in a batch sends its int/bool columns through float64
    declared = {
        c: dt
        for c, dt in (declared_dtypes or {}).items()
        if c in df.columns and c != geom_col and df[c].dtype != dt
    }
    if declared:
        df = df.astype(declared)
    string_cols = [
        c for c in df.columns if c != geom_col and pd.api.types.is_string_dtype(df[c])
    ]
    if string_cols:
        df = df.astype(dict.fromkeys(string_cols, "category"))
    return df


def _prepare_dataframe(
    df: gpd.GeoDataFrame,
    id_fields: tuple[str, ...],
    keep_attributes: bool,
    keep_attribute: tuple[str, ...] = (),
    fid_offset: int = 0,
    declared_dtypes: dict[str, str] | None = None,
) -> gpd.GeoDataFrame:
    if id_fields:
        df = df.set_index(list(id_fields))
    else:
        df = df.reset_index(drop=True)
        df.index = pd.RangeIndex(fid_offset, fid_offset + len(df), name="fid")
    if keep_attribute:
        df = df.loc[:, [c for c in keep_attribute if c in df.columns] + ["geometry"]]
        df = _dictionary_encode_attributes(df, declared_dtypes)
    elif keep_attributes:
        df = _dictionary_encode_attributes(df, declared_dtypes)
    else:
        df = df.loc[:, ["geometry"]]
    return df


def _drop_spikes(df: gpd.GeoDataFrame, tolerance_m: float) -> gpd.GeoDataFrame:
    """
    Remove spikes narrower than tolerance_m from every polygonal feature
    (see spikes.drop_spikes), logging each feature changed.

    Done on whole features, before bisection could cut through a sliver,
    and before _add_boundary_rows, so that WITHIN's boundary is the one
    actually filled. Coordinates are still in the input's own CRS.
    """
    polygonal = df.geometry.geom_type.isin(("Polygon", "MultiPolygon")).to_numpy()
    if not polygonal.any():
        return df
    geographic = not df.crs.is_projected
    metres_per_unit = _metres_per_unit(df.crs)
    geometry = df.geometry.copy()
    features, vertices = 0, 0
    for pos in np.flatnonzero(polygonal):
        cleaned, removed = spikes.drop_spikes(
            geometry.iloc[pos], tolerance_m, geographic, metres_per_unit
        )
        if removed:
            LOGGER.debug(
                "Feature %s: removed %d spike vertices", df.index[pos], removed
            )
            geometry.iloc[pos] = cleaned
            features += 1
            vertices += removed
    if features:
        LOGGER.info(
            "--drop-spikes removed %d vertices from %d features", vertices, features
        )
    return df.set_geometry(geometry)


def _add_boundary_rows(df: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """
    Append each polygonal feature's boundary as its own linework row,
    marked with const.EDGE_COLUMN, so WITHIN can be computed as the
    intersecting cells minus the cells the boundary passes through.

    Taken here, before bisection, so the boundary is the feature's own and
    never includes a cut edge; from then on it is an ordinary line, split
    by the same budget as any other and traced by the same cover. Holes
    count: a cell straddling one is not within the feature either, and
    Polygon.boundary returns the interior rings along with the exterior.
    """
    polygonal = df.geometry.geom_type.isin(("Polygon", "MultiPolygon")).to_numpy()
    df = df.assign(**{const.EDGE_COLUMN: False})
    if not polygonal.any():
        return df
    edges = df[polygonal].copy()
    edges["geometry"] = edges.geometry.boundary
    edges[const.EDGE_COLUMN] = True
    return gpd.GeoDataFrame(pd.concat([df, edges]), geometry="geometry", crs=df.crs)


def _run_bisection(
    df: gpd.GeoDataFrame,
    cut_threshold: None | float,
    processes: int,
    blade_segment: None | float = None,
    line_budget: None | float = None,
    pbar: tqdm | None = None,
) -> gpd.GeoDataFrame:
    """
    Geometry-type-aware bisection: polygonal features are cut by katana when
    their bbox area exceeds cut_threshold; linestrings are split at existing
    vertices when their arc length exceeds line_budget; points pass through.
    cut_threshold == 0 disables all bisection.

    pbar, if given, is a shared bar whose total grows by this call's
    oversized-feature count; otherwise a local bar is created and closed.
    """
    LOGGER.debug("Bisecting large geometries")
    if cut_threshold is not None and cut_threshold > 0:
        geom_type = df.geometry.geom_type
        geometry_loc = df.columns.get_loc("geometry")

        if line_budget is not None and line_budget > 0:
            line_mask = geom_type.isin(("LineString", "MultiLineString")).to_numpy()
            # planar CRS-unit length, same units as line_budget; shapely
            # directly, as GeoSeries.length warns on geographic CRSs
            lengths = shapely.length(df.geometry.values)
            for pos in np.flatnonzero(line_mask & (lengths > line_budget)):
                g = df.geometry.iloc[pos]
                parts = g.geoms if g.geom_type == "MultiLineString" else [g]
                pieces = [
                    piece
                    for part in parts
                    for piece in _split_linestring_at_vertices(part, line_budget)
                ]
                df.iloc[pos, geometry_loc] = GeometryCollection(pieces)

        # katana's own early exit is exactly this bbox-area check; computing
        # it vectorized upfront (rather than dispatching every row to the
        # thread pool regardless) skips that overhead for features that
        # don't need bisecting at all.
        bounds = df.geometry.bounds
        bbox_area = (bounds["maxx"] - bounds["minx"]) * (
            bounds["maxy"] - bounds["miny"]
        )
        polygonal = geom_type.isin(
            ("Polygon", "MultiPolygon", "GeometryCollection")
        ).to_numpy()
        # Positions (not index labels) of oversized rows: the index is the
        # user-supplied id_field, which is not guaranteed to be unique, and
        # label-based assignment would write one feature's result into every
        # row sharing that label.
        oversized_positions = np.flatnonzero(
            polygonal & (bbox_area.to_numpy() > cut_threshold)
        )
        LOGGER.debug(
            "%d of %d features exceed the bisection area threshold",
            len(oversized_positions),
            len(df),
        )
        if len(oversized_positions):
            owns_pbar = pbar is None
            active_pbar: tqdm = (
                pbar
                if pbar is not None
                else tqdm(total=len(oversized_positions), desc="Bisection")
            )
            if not owns_pbar:
                active_pbar.total = (active_pbar.total or 0) + len(oversized_positions)
                active_pbar.refresh()
            try:
                with ThreadPoolExecutor(max_workers=max(1, processes)) as executor:
                    futures = [
                        (
                            pos,
                            executor.submit(
                                bisect_geometry,
                                df.geometry.iloc[pos],
                                cut_threshold,
                                blade_segment,
                            ),
                        )
                        for pos in oversized_positions
                    ]
                    for pos, future in futures:
                        df.iloc[pos, geometry_loc] = future.result()
                        active_pbar.update(1)
            finally:
                if owns_pbar:
                    active_pbar.close()
    else:
        LOGGER.debug("No bisection applied to input.")
    return df


def _crosses_antimeridian(geom: BaseGeometry) -> bool:
    """
    Heuristically detect whether a geometry's naive bounding box suggests it
    spans the antimeridian: a geometry that genuinely crosses it produces an
    implausibly wide (> 180 degree) longitude span, since its vertices sit
    close to -180 and +180 rather than wrapping through the boundary.
    """
    if geom is None or geom.is_empty:
        return False
    minx, _, maxx, _ = geom.bounds
    return bool((maxx - minx) > 180)


def _fix_antimeridian_crossing(geom: BaseGeometry) -> BaseGeometry:
    """
    Split a geometry that spans the antimeridian into the equivalent
    correctly-wound multi-part geometry. Geometries that don't actually
    cross the antimeridian are returned unchanged.
    """
    if geom is None or geom.is_empty:
        return geom
    if geom.geom_type == "GeometryCollection":
        return GeometryCollection([_fix_antimeridian_crossing(g) for g in geom.geoms])
    if not _crosses_antimeridian(geom):
        return geom
    if geom.geom_type == "Polygon":
        return antimeridian.fix_polygon(geom)
    elif geom.geom_type == "MultiPolygon":
        return antimeridian.fix_multi_polygon(geom)
    elif geom.geom_type == "LineString":
        return antimeridian.fix_line_string(geom, great_circle=True)
    elif geom.geom_type == "MultiLineString":
        return antimeridian.fix_multi_line_string(geom, great_circle=True)
    return geom


def _normalise_longitudes(df: gpd.GeoDataFrame) -> tuple[gpd.GeoDataFrame, bool]:
    """
    Shift geometries stored with longitudes beyond +/-180 (e.g. the Chatham
    Islands at 183 degrees E) back into range. Geometries straddling 180 are
    wrapped coordinate-wise, leaving a genuine antimeridian crossing for
    downstream handling. Returns (df, whether any straddlers were wrapped).
    """
    if df.crs is None or not df.crs.is_geographic:
        raise ValueError("_normalise_longitudes requires a geographic CRS")
    bounds = df.geometry.bounds
    east = bounds["minx"] >= 180
    west = bounds["maxx"] <= -180
    straddle = ~east & ~west & ((bounds["maxx"] > 180) | (bounds["minx"] < -180))
    n = int(east.sum() + west.sum() + straddle.sum())
    if n:
        LOGGER.info("Normalising longitudes for %d features stored beyond +/-180", n)
    for mask, xoff in ((east, -360), (west, 360)):
        if mask.any():
            df.loc[mask, "geometry"] = df.loc[mask, "geometry"].apply(
                lambda g, xoff=xoff: shapely.affinity.translate(g, xoff=xoff)
            )
    if straddle.any():
        df.loc[straddle, "geometry"] = df.loc[straddle, "geometry"].apply(
            lambda g: shapely.transform(
                g, lambda c: np.column_stack((((c[:, 0] + 180) % 360) - 180, c[:, 1]))
            )
        )
    return df, bool(straddle.any())


def _remove_repeated_points(geoms: np.ndarray) -> np.ndarray:
    """
    shapely.remove_repeated_points at const.REPEATED_POINT_TOLERANCE_DEG,
    except that a polygon smaller than the tolerance (whose rings would
    collapse, which GEOS refuses) is kept as it is: one geometry like that,
    e.g. a sliver left by bisection, must not fail the whole batch.
    """
    try:
        return np.asarray(
            shapely.remove_repeated_points(geoms, const.REPEATED_POINT_TOLERANCE_DEG)
        )
    except shapely.errors.GEOSException:
        out = geoms.copy()
        for i, geom in enumerate(geoms):
            with contextlib.suppress(shapely.errors.GEOSException):
                out[i] = shapely.remove_repeated_points(
                    geom, const.REPEATED_POINT_TOLERANCE_DEG
                )
        return out


def _force_2d(df: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    # Z/M ordinates break bisection and several backends (#231), drop them
    geoms = df.geometry.values
    if shapely.has_z(geoms).any() or shapely.has_m(geoms).any():
        df[df.geometry.name] = shapely.force_2d(geoms)  # Vectorised
    return df


def _clean_geometries(
    df: gpd.GeoDataFrame, indexer: VectorIndexer[Any]
) -> gpd.GeoDataFrame:
    LOGGER.debug("Exploding geometry collections and multipolygons")
    # Correct antimeridian-crossing artifacts when the source coordinates were
    # unambiguous (projected CRS, or unwrapped longitudes), and only for
    # backends whose polyfill isn't already geodesic.
    was_projected = df.crs is not None and not df.crs.is_geographic
    df = df.to_crs(4326)
    # Near-duplicate vertices left by reprojection (or bisection) make a
    # ring self-intersecting for shapely, so rHEALPix refuses it, and an
    # invalid loop for S2 (#224). Merging them changes nothing a geometry
    # means; points are unaffected.
    df["geometry"] = _remove_repeated_points(df.geometry.values)
    df, had_unwrapped_crossing = _normalise_longitudes(df)
    if (was_projected or had_unwrapped_crossing) and not indexer.GEODESIC_POLYFILL:
        LOGGER.debug("Correcting antimeridian-crossing geometries")
        df["geometry"] = df.geometry.apply(_fix_antimeridian_crossing)
    df = (
        df.explode(index_parts=False).explode(  # Explode from GeometryCollection
            index_parts=False
        )  # Explode multipolygons to polygons
    ).reset_index()
    df = drop_condition(
        df,
        df[df.geometry.is_empty | df.geometry.isna()].index,
        "Considering empty or null geometries",
    )
    df = drop_condition(
        df,
        df[
            (df.geometry.geom_type != "Polygon")
            & (df.geometry.geom_type != "LineString")
            & (df.geometry.geom_type != "Point")
        ].index,
        "Considering unsupported geometries",
    )
    return df


def _staged_file_chunks(
    batch: gpd.GeoDataFrame, cell_area_m2: float, max_rows: int
) -> Iterator[tuple[int, int]]:
    """
    Yield (start, end) row-position ranges bundling batch into successive
    staged files (and therefore _polyfill() worker tasks), so that no one
    file's estimated total cell output much exceeds
    const.MAX_CELLS_PER_STAGED_FILE, in addition to the max_rows backstop.

    Per-row cell counts are estimated from bounding-box area -- the same
    approximation bisection itself uses to size cut pieces -- converting
    degrees to an approximate metre scale when the CRS is geographic. This
    is only a heuristic bound: an exact count would mean running polyfill
    itself, which is the expensive step this is sizing work for.
    """
    bounds = batch.geometry.bounds
    bbox_area = (bounds["maxx"] - bounds["minx"]) * (bounds["maxy"] - bounds["miny"])
    if batch.crs is not None and batch.crs.is_geographic:
        axis = batch.crs.axis_info[0]
        metres_per_unit = axis.unit_conversion_factor * const.EARTH_MEAN_RADIUS_M
        bbox_area = bbox_area * metres_per_unit**2
    est_cells = np.maximum(1.0, bbox_area.to_numpy() / cell_area_m2)

    start = 0
    running = 0.0
    for i, cells in enumerate(est_cells):
        if i > start and (
            running + cells > const.MAX_CELLS_PER_STAGED_FILE or i - start >= max_rows
        ):
            yield start, i
            start = i
            running = 0.0
        running += cells
    if start < len(est_cells):
        yield start, len(est_cells)


def _mp_context() -> multiprocessing.context.BaseContext:
    """Never fork: the parent is multi-threaded by the time the pool starts."""
    methods = multiprocessing.get_all_start_methods()
    return multiprocessing.get_context(
        "forkserver" if "forkserver" in methods else "spawn"
    )


def _run_dggs_indexing(
    indexer: VectorIndexer[Any],
    filepaths: list[Path],
    resolution: int,
    parent_res: int,
    output_dir: str,
    compression: str,
    processes: int,
    id_fields: tuple[str, ...],
    geo: str,
    compact: bool,
    cell_id: str,
    metadata: dict[str, Any],
) -> None:
    LOGGER.debug("DGGS indexing by spatial partitions with resolution: %d", resolution)
    args = [
        (
            indexer,
            filepath,
            resolution,
            parent_res,
            output_dir,
            compression,
            id_fields,
            geo,
            compact,
            cell_id,
            metadata,
        )
        for filepath in filepaths
    ]
    with ProcessPoolExecutor(
        max_workers=max(1, processes), mp_context=_mp_context()
    ) as executor:
        futures = {executor.submit(_polyfill_star, arg): arg for arg in args}
        for future in tqdm(
            as_completed(futures), total=len(futures), desc="DGGS indexing"
        ):
            try:
                future.result()
            except Exception as e:
                LOGGER.error(f"Task failed with {e}")
                raise e


def index(
    dggs: str,
    input_file: Path | str,
    output_directory: Path | str,
    resolution: int,
    parent_res: None | str | int,
    keep_attributes: bool,
    processes: int,
    *,
    cut_threshold: None | float = None,
    compression: str = "snappy",
    id_field: str | Sequence[str] | None = None,
    con: SQLConnectionType | None = None,
    layer: str | None = None,
    geom_col: str = "geom",
    geo: str = const.GeoOutputMode.NONE.value,
    overwrite: bool = False,
    compact: bool = False,
    keep_attribute: tuple[str, ...] = (),
    cell_id: str = const.CellIdMode.STRING.value,
    mode: str = const.ContainmentMode.CENTRE.value,
    drop_spikes: float | None = None,
    grid: str | None = None,
) -> Path | str:
    """
    Performs multi-threaded DGGS indexing on geometries (including multipart and collections).

    The run is staged in a sibling directory and only moved into place on
    success, so a failed run never destroys previous output (with overwrite)
    nor leaves a half-written target behind.
    """
    layer = resolve_layer(input_file, layer, con)
    output_directory = resolve_output_path(output_directory, overwrite)
    staging = output_directory.parent / f".{output_directory.name}.staging"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    try:
        _index(
            dggs,
            input_file,
            staging,
            resolution,
            parent_res,
            keep_attributes,
            cut_threshold,
            processes,
            compression,
            as_id_fields(id_field),
            con,
            layer,
            geom_col,
            geo,
            compact,
            keep_attribute,
            cell_id,
            mode,
            drop_spikes,
            grid,
        )
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return _commit_output(staging, output_directory, overwrite)


def _index(
    dggs: str,
    input_file: Path | str,
    output_directory: Path,
    resolution: int,
    parent_res: None | str | int,
    keep_attributes: bool,
    cut_threshold: None | float,
    processes: int,
    compression: str,
    id_fields: tuple[str, ...],
    con: SQLConnectionType | None,
    layer: str | None,
    geom_col: str,
    geo: str,
    compact: bool,
    keep_attribute: tuple[str, ...] = (),
    cell_id: str = const.CellIdMode.STRING.value,
    mode: str = const.ContainmentMode.CENTRE.value,
    drop_spikes: float | None = None,
    grid: str | None = None,
) -> None:
    id_fields = id_fields or resolve_default_id_field(input_file, layer, con)
    output_ids = id_fields or ("fid",)  # the synthetic index's column name
    indexer = idxfactory.indexer_instance(dggs, mode, grid)
    check_cell_id(cell_id, indexer)
    check_mode(mode, indexer)
    check_resolution_range(resolution, indexer)
    check_compaction(compact, indexer)
    cell_area_m2 = indexer.cell_area_m2(resolution)
    # WITHIN is never asked of a backend, whose answer would be per-piece:
    # a cell wholly inside a feature need not be wholly inside any one
    # piece it was cut into. The pipeline composes it instead, filling the
    # intersecting cells and subtracting those the feature's own boundary
    # passes through (_add_boundary_rows, _drop_duplicate_cells), which
    # survives cutting because neither term is taken from a piece.
    subtracting = indexer.mode == const.ContainmentMode.WITHIN
    fill_indexer = (
        idxfactory.indexer_instance(dggs, const.ContainmentMode.INTERSECTS.value, grid)
        if subtracting
        else indexer
    )
    parent_res = get_parent_res(dggs, parent_res, resolution)
    short = (resolution - parent_res) % indexer.COMPACTION_STEP
    if compact and short:
        LOGGER.warning(
            "%s compacts %d levels at a time: with -r %d -pr %d the coarsest "
            "compacted cell is level %d, not %d",
            dggs,
            indexer.COMPACTION_STEP,
            resolution,
            parent_res,
            parent_res + short,
            parent_res,
        )
    metadata = _dataset_metadata(
        indexer, resolution, parent_res, mode, compact, cell_id
    )

    total = _feature_count(input_file, layer, con)
    if total == 0:
        LOGGER.warning(
            "Input contained 0 features (layer=%s). Nothing to index; exiting.",
            layer if layer else "<default>",
        )
        return

    # a handful of staged files per worker balances the pool; row count is
    # a backstop cap, but _staged_file_chunks additionally bounds files by
    # estimated cell output, since row count alone isn't a safe proxy for
    # worker memory (see const.MAX_CELLS_PER_STAGED_FILE)
    rows_per_file = min(
        const.STAGED_FILE_MAX_ROWS,
        max(
            1,
            math.ceil(total / (const.STAGED_FILES_PER_WORKER * max(1, processes))),
        ),
    )

    features_in: set[tuple[Any, ...]] = set()
    declared_dtypes = (
        _declared_attribute_dtypes(input_file, layer, con)
        if keep_attributes or keep_attribute
        else {}
    )
    blade_segment: float | None = None
    line_budget: float | None = None
    # an empty slice of the first cleaned batch, kept so that a run which
    # indexes nothing can still write that run's schema (_write_empty_output)
    template: gpd.GeoDataFrame | None = None

    with tempfile.TemporaryDirectory(suffix=".parquet") as tmpdir:
        fid_offset = 0
        part = 0
        pbar = tqdm(total=total, desc="Ingesting", unit="feature")
        bisection_pbar = tqdm(total=0, desc="Bisection", unit="feature")
        for batch in _read_batches(
            input_file,
            layer,
            con,
            keep_attributes,
            id_fields,
            geom_col,
            total,
            keep_attribute,
        ):
            pbar.update(len(batch))
            cut_threshold = _derive_cut_threshold(batch, cell_area_m2, cut_threshold)
            batch = _prepare_dataframe(
                batch,
                id_fields,
                keep_attributes,
                keep_attribute,
                fid_offset=fid_offset,
                declared_dtypes=declared_dtypes,
            )
            fid_offset += len(batch)
            features_in.update(index_keys(batch.index))
            batch = _force_2d(batch)
            if line_budget is None:
                blade_segment = _blade_segment(indexer, resolution, batch.crs)
                # linestrings cross roughly one cell per edge-length travelled
                line_budget = (
                    const.DEFAULT_CUT_CELLS_PER_PIECE
                    * cell_area_m2**0.5
                    / _metres_per_unit(batch.crs)
                )
            if drop_spikes:
                batch = _drop_spikes(batch, drop_spikes)
            if subtracting:
                batch = _add_boundary_rows(batch)
            batch = _run_bisection(
                batch,
                cut_threshold,
                processes,
                blade_segment,
                line_budget=line_budget,
                pbar=bisection_pbar,
            )
            batch = _clean_geometries(batch, indexer)
            if template is None:
                template = batch.iloc[:0].copy()
            for start, end in _staged_file_chunks(batch, cell_area_m2, rows_per_file):
                batch.iloc[start:end].to_parquet(
                    PurePath(tmpdir, f"part-{part:06}.parquet")
                )
                part += 1
        pbar.close()
        if bisection_pbar.n == 0:  # nothing bisected: don't leave an empty bar
            bisection_pbar.leave = False
        bisection_pbar.close()
        filepaths = [f.absolute() for f in Path(tmpdir).glob("*")]

        _run_dggs_indexing(
            fill_indexer,
            filepaths,
            resolution,
            parent_res,
            str(output_directory),
            compression,
            processes,
            output_ids,
            geo,
            compact,
            cell_id,
            metadata,
        )
        if not any(d.is_dir() for d in Path(output_directory).iterdir()):
            LOGGER.warning(
                "No features were indexed (resolution %s may be too coarse for "
                "the input, or its geometries were skipped as invalid: see any "
                "warnings above); writing an empty dataset.",
                resolution,
            )
            if template is not None:
                _write_empty_output(
                    Path(output_directory),
                    template,
                    indexer,
                    resolution,
                    parent_res,
                    geo,
                    compression,
                    cell_id,
                    metadata,
                )
            return

        # Counted from what the merge actually wrote, not from what the fill
        # produced: under WITHIN a feature's boundary rows produce cells of
        # their own, and every one of them may be subtracted again here, so
        # a fill-time count would report a feature as indexed that has no
        # cell in the output.
        indexed_ids = _merge_output(
            indexer,
            output_directory,
            resolution,
            parent_res,
            output_ids,
            compact,
            geo,
            compression,
            processes,
            cell_id,
            metadata,
        )
        dropped = features_in - indexed_ids
        if dropped:
            LOGGER.warning(
                "%d of %d features produced no cells at resolution %s and were "
                "omitted: too small for it%s, or skipped as invalid (see any "
                "warnings above)",
                len(dropped),
                len(features_in),
                resolution,
                (
                    ""
                    if indexer.mode == const.ContainmentMode.INTERSECTS
                    else " (--mode intersects indexes every feature, however small)"
                ),
            )
