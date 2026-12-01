"""
Every DGGS command, from one table: a plain Click command each (`h3`, `rhp`,
..., `isea9r`), built by cli_factory.make_dggs_command with that backend's
own options. cli.py registers COMMANDS; tests import the commands by name.
"""

from typing import Any

import vector2dggs.constants as const
from vector2dggs.cli_factory import make_dggs_command

# 3H compacts two levels at a time, so an odd gap stops one level short
_THREE_H: dict[str, Any] = {
    "int_cells": True,
    "parent_res_note": ". --compact merges two levels at a time, so with an odd gap to --resolution the coarsest compacted cell is one level finer than this",
}

_SPECS: tuple[tuple[str, str, int, int, dict[str, Any]], ...] = (
    ("h3", "H3", const.MIN_H3, const.MAX_H3, {"int_cells": True}),
    (
        "rhp",
        "rHEALPix",
        const.MIN_RHP,
        const.MAX_RHP,
        {
            "int_cells": True,
            "grid_default": const.RHP_DEFAULT_GRID,
            "res_note": " (up to 15 for an N_side 3 grid, the default; 24 for N_side 2: see --grid)",
        },
    ),
    ("s2", "S2", const.MIN_S2, const.MAX_S2, {"int_cells": True}),
    (
        "a5",
        "A5",
        const.MIN_A5,
        const.MAX_A5,
        {
            "int_cells": True,
            # pya5 has no wholly-within test; see A5VectorIndexer.SUPPORTED_MODES
            "modes": (
                const.ContainmentMode.CENTRE.value,
                const.ContainmentMode.INTERSECTS.value,
            ),
        },
    ),
    ("geohash", "Geohash", const.MIN_GEOHASH, const.MAX_GEOHASH, {}),
    # DGGAL grids
    ("isea4r", "ISEA4R", 0, const.MAX_ISEA4R, {"int_cells": True}),
    ("ivea4r", "IVEA4R", 0, const.MAX_IVEA4R, {"int_cells": True}),
    ("rtea4r", "RTEA4R", 0, const.MAX_RTEA4R, {"int_cells": True}),
    ("isea9r", "ISEA9R", 0, const.MAX_ISEA9R, {"int_cells": True}),
    ("ivea9r", "IVEA9R", 0, const.MAX_IVEA9R, {"int_cells": True}),
    ("rtea9r", "RTEA9R", 0, const.MAX_RTEA9R, {"int_cells": True}),
    ("healpix", "HEALPix", 0, const.MAX_HEALPIX, {"int_cells": True}),
    ("gnosis", "GNOSIS Global Grid", 0, const.MAX_GNOSIS, {"int_cells": True}),
    ("isea7h", "ISEA7H", 0, const.MAX_ISEA7H, {"int_cells": True}),
    ("ivea7h", "IVEA7H", 0, const.MAX_IVEA7H, {"int_cells": True}),
    ("rtea7h", "RTEA7H", 0, const.MAX_RTEA7H, {"int_cells": True}),
    ("isea7h_z7", "ISEA7H_Z7", 0, const.MAX_ISEA7H_Z7, {"int_cells": True}),
    ("ivea7h_z7", "IVEA7H_Z7", 0, const.MAX_IVEA7H_Z7, {"int_cells": True}),
    ("rtea7h_z7", "RTEA7H_Z7", 0, const.MAX_RTEA7H_Z7, {"int_cells": True}),
    ("isea3h", "ISEA3H", 0, const.MAX_ISEA3H, _THREE_H),
    ("ivea3h", "IVEA3H", 0, const.MAX_IVEA3H, _THREE_H),
    ("rtea3h", "RTEA3H", 0, const.MAX_RTEA3H, _THREE_H),
)

(
    h3,
    rhp,
    s2,
    a5,
    geohash,
    isea4r,
    ivea4r,
    rtea4r,
    isea9r,
    ivea9r,
    rtea9r,
    healpix,
    gnosis,
    isea7h,
    ivea7h,
    rtea7h,
    isea7h_z7,
    ivea7h_z7,
    rtea7h_z7,
    isea3h,
    ivea3h,
    rtea3h,
) = (
    make_dggs_command(key, key, display, min_res, max_res, **options)
    for key, display, min_res, max_res, options in _SPECS
)

COMMANDS = (
    h3,
    rhp,
    s2,
    a5,
    geohash,
    isea4r,
    ivea4r,
    rtea4r,
    isea9r,
    ivea9r,
    rtea9r,
    healpix,
    gnosis,
    isea7h,
    ivea7h,
    rtea7h,
    isea7h_z7,
    ivea7h_z7,
    rtea7h_z7,
    isea3h,
    ivea3h,
    rtea3h,
)
