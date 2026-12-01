import re
import tempfile
from pathlib import Path

import click
import click_log

import vector2dggs.common as common
import vector2dggs.constants as const
import vector2dggs.indexerfactory as idxfactory
from vector2dggs import __version__


def make_dggs_command(
    dggs_key: str,
    command_name: str,
    display_name: str,
    min_res: int,
    max_res: int,
    int_cells: bool = False,
    modes: tuple[str, ...] = const.CONTAINMENT_MODES,
    grid_default: str | None = None,
    res_note: str = "",
    parent_res_note: str = "",
) -> click.Command:
    res_range = click.IntRange(min_res, max_res)

    def _validate_grid(ctx: click.Context, param: click.Parameter, value: str) -> str:
        if value.startswith(("http://", "https://")) or re.match(
            const.RHP_GRID_SPEC, value
        ):
            return value
        raise click.BadParameter(
            f"'{value}' is neither a DGGRS URI nor a "
            "<north><south><N_side>[@<lon_0>] spec (N_side 2 or 3) such as 113 "
            "or 123@50"
        )

    # Only backends with several grids get the option
    grid_option = (
        click.option(
            "--grid",
            required=False,
            default=grid_default,
            type=str,
            callback=_validate_grid,
            metavar="URI|SPEC",
            help=(
                f"{display_name} grid to index to: a registered DGGRS URI (the "
                "default is the OGC-registered grid), or <north square><south "
                "square><N_side>[@<central meridian>], e.g. 003 for the "
                "central meridian at 0, 113, or 123@50 (N_side 2 or 3). Grids "
                "name different cells, so output is only meaningful with its "
                "grid."
            ),
        )
        if grid_default
        else (lambda command: command)
    )

    @click.command(name=command_name, context_settings={"show_default": True})
    @click_log.simple_verbosity_option(common.LOGGER)
    @click.argument("vector_input", required=True, type=click.Path(), nargs=1)
    @click.argument("output_directory", required=True, type=click.Path(), nargs=1)
    @click.option(
        "-r",
        "--resolution",
        required=True,
        type=res_range,
        help=f"{display_name} resolution to index{res_note}",
        nargs=1,
    )
    @click.option(
        "-pr",
        "--parent_res",
        required=False,
        type=res_range,
        help=f"{display_name} parent resolution for the output partition. Defaults to resolution - 6{res_note}{parent_res_note}",
    )
    @click.option(
        "-id",
        "--id_field",
        multiple=True,
        default=const.DEFAULTS["id"],
        type=str,
        help="Field to use as an ID; repeat for a composite ID (one output column per field, in the order given). Defaults to the input's own internal ID if it has one (e.g. a GPKG's FID column, or a DB table's primary key, every column of a composite key), otherwise falls back to a constructed 0...n index on the original feature order.",
    )
    @click.option(
        "-k",
        "--keep_attributes",
        is_flag=True,
        show_default=True,
        default=const.DEFAULTS["k"],
        help=f"Retain attributes in output. The default is to create an output that only includes {display_name} cell ID and the ID given by the -id field (or the default index ID).",
    )
    @click.option(
        "-ka",
        "--keep_attribute",
        multiple=True,
        default=(),
        type=str,
        help="Retain only this attribute in output; repeat for multiple. Takes precedence over -k/--keep_attributes.",
    )
    @click.option(
        "-p",
        "--processes",
        "-t",
        "--threads",
        "processes",
        required=False,
        default=const.DEFAULTS["t"],
        show_default="CPU count - 1, capped by available memory",
        type=click.IntRange(min=1),
        help="Number of parallel workers: process pools for indexing and for merging/compaction, and the thread pool for bisection.",
        nargs=1,
    )
    @click.option(
        "-cp",
        "--compression",
        required=False,
        default=const.DEFAULTS["cp"],
        type=str,
        callback=common.validate_compression,
        help="Compression method to use for the output Parquet files. Options include 'snappy', 'gzip', 'brotli', 'lz4', 'zstd', etc. Use 'none' for no compression.",
        nargs=1,
    )
    @click.option(
        "-lyr",
        "--layer",
        required=False,
        default=const.DEFAULTS["lyr"],
        type=str,
        help="Name of the layer or table to read when using an input that supports layers or tables",
        nargs=1,
    )
    @click.option(
        "-g",
        "--geom_col",
        required=False,
        default=const.DEFAULTS["g"],
        type=str,
        help="Column name to use when using a spatial database connection as input",
        nargs=1,
    )
    @click.option(
        "--geo",
        required=False,
        default=const.DEFAULTS["geo"],
        type=click.Choice(const.GEOM_TYPES),
        help="Select geometry encoding for the output: 'none' for regular Parquet (no GeoParquet metadata), or 'point'/'polygon' to write GeoParquet (v1.1.0) with the corresponding geometry type.",
        nargs=1,
    )
    @click.option(
        "--cell-id",
        required=False,
        default=const.DEFAULTS["cell_id"],
        type=click.Choice(
            const.CELL_ID_MODES if int_cells else [const.CellIdMode.STRING.value]
        ),
        help=(
            "Cell ID output form: 'string' (default) or 'uint64' (unsigned 64-bit "
            "integer; e.g. for DuckDB interop)."
            if int_cells
            else f"Cell ID output form. {display_name} cell IDs are strings with no "
            "integer form, so only 'string' is available."
        ),
        nargs=1,
    )
    @click.option(
        "-m",
        "--mode",
        required=False,
        default=const.DEFAULTS["mode"],
        type=click.Choice(modes),
        help=(
            "How a polygon's cells are chosen, named for the DE-9IM predicate "
            "each applies: 'centre' takes each cell whose centre point falls "
            "inside the feature; 'intersects' takes every cell whose area meets "
            "the feature, covering it completely, so a feature smaller than a "
            "cell still produces one (rasterio's all_touched); 'within' takes "
            "only cells whose area lies wholly inside it."
            + (
                ""
                if const.ContainmentMode.WITHIN.value in modes
                else f" ('within' is unavailable for {display_name}.)"
            )
            + " Linestrings and points are indexed the same way in every mode."
        ),
        nargs=1,
    )
    @grid_option
    @click.option(
        "--drop-spikes",
        "drop_spikes",
        required=False,
        default=const.DEFAULTS["drop_spikes"],
        type=click.FloatRange(min=0, min_open=True),
        metavar="METRES",
        help=(
            "Remove polygon spikes - where a ring runs out and back along "
            "almost the same line - narrower than this many metres, before "
            "indexing. Off by default, as it changes the input geometry. "
            "A spike is harmless to a planar reading of a polygon, but where "
            "edges are read as great-circle arcs (S2) the ring can cross "
            "itself, and the polygon is then skipped with a warning."
        ),
    )
    @click.option(
        "--tempdir",
        default=const.DEFAULTS["tempdir"],
        show_default="system temp dir",
        type=click.Path(),
        help="Temporary data is created during the execution of this program. This parameter allows you to control where this data will be written.",
    )
    @click.option(
        "-co",
        "--compact",
        is_flag=True,
        help=f"Compact the {display_name} cells up to the parent resolution, grouping by id_field (explicit, auto-detected, or the default 0...n sequence).",
    )
    @click.option("-o", "--overwrite", is_flag=True)
    @click.version_option(version=__version__)
    def command(
        vector_input: str | Path,
        output_directory: str | Path,
        resolution: int,
        parent_res: int | None,
        id_field: tuple[str, ...],
        keep_attributes: bool,
        keep_attribute: tuple[str, ...],
        processes: int,
        compression: str,
        layer: str | None,
        geom_col: str,
        geo: str,
        cell_id: str,
        mode: str,
        drop_spikes: float | None,
        tempdir: str | Path,
        compact: bool,
        overwrite: bool,
        grid: str | None = None,
    ) -> None:
        tempfile.tempdir = str(tempdir) if tempdir is not None else tempfile.tempdir
        common.raise_rlimit_nofile()

        common.check_resolutions(resolution, parent_res)

        geo = const.GeoOutputMode(geo).value
        cell_id = const.CellIdMode(cell_id).value
        mode = const.ContainmentMode(mode).value

        # -r's range is the backend's widest grid; the chosen grid may stop
        # sooner. Both are checked here, before any output is created.
        try:
            indexer = idxfactory.indexer_instance(dggs_key, mode, grid)
        except ValueError as e:
            raise click.BadParameter(str(e), param_hint="--grid") from e
        try:
            common.check_resolution_range(resolution, indexer)
        except ValueError as e:
            raise click.BadParameter(str(e), param_hint="-r/--resolution") from e
        try:
            common.check_compaction(compact, indexer)
        except ValueError as e:
            raise click.BadParameter(str(e), param_hint="-co/--compact") from e

        con, vector_input = common.db_conn_and_input_path(vector_input)
        layer = common.resolve_layer(vector_input, layer, con)
        output_directory = common.resolve_output_path(output_directory, overwrite)
        common.check_requested_attributes(keep_attribute, vector_input, layer, con)
        common.check_id_field(id_field, vector_input, layer, con)

        common.index(
            dggs_key,
            vector_input,
            output_directory,
            resolution,
            parent_res,
            keep_attributes,
            processes,
            compression=compression,
            id_field=id_field,
            con=con,
            layer=layer,
            geom_col=geom_col,
            geo=geo,
            overwrite=overwrite,
            compact=compact,
            keep_attribute=keep_attribute,
            cell_id=cell_id,
            mode=mode,
            drop_spikes=drop_spikes,
            grid=grid,
        )

    command.help = (
        f"Ingest a vector dataset and index it to the {display_name} DGGS.\n\n"
        "VECTOR_INPUT is the path to input vector geospatial data.\n"
        "OUTPUT_DIRECTORY should be a directory, not a file or database table, "
        "as it will instead be the write location for an Apache Parquet data store."
    )

    return command
