import multiprocessing
from enum import StrEnum, unique
from math import radians

MIN_H3, MAX_H3 = 0, 15
# N_side 2's maximum; N_side 3 stops at 15, enforced per grid by the indexer
MIN_RHP, MAX_RHP = 0, 24
# rhp indexes to a registered DGGRS by URI (default: OGC rHEALPix), or to a
# WGS84 grid from a parameter spec matching RHP_GRID_SPEC: north square,
# south square, N_side (2 or 3, the two with index strings), optional
# central meridian, e.g. 003, 113, 123@50.
# The OGC grid is 003@50.
RHP_DEFAULT_GRID = "https://www.opengis.net/def/dggrs/OGC/1.0/rHEALPix"
RHP_GRID_SPEC = r"^(?P<north>[0-3])(?P<south>[0-3])(?P<n_side>[23])(?:@(?P<lon_0>-?[0-9]+(?:\.[0-9]+)?))?$"
MIN_S2, MAX_S2 = 0, 30
MIN_GEOHASH, MAX_GEOHASH = 1, 12
MIN_A5, MAX_A5 = 0, 30
# DGGAL grids: getMaxDGGRSZoneLevel
MIN_ISEA4R, MAX_ISEA4R = 0, 25
MIN_IVEA4R, MAX_IVEA4R = 0, 25
MIN_RTEA4R, MAX_RTEA4R = 0, 25
MIN_ISEA9R, MAX_ISEA9R = 0, 16
MIN_IVEA9R, MAX_IVEA9R = 0, 16
MIN_RTEA9R, MAX_RTEA9R = 0, 16
MIN_HEALPIX, MAX_HEALPIX = 0, 26
MIN_GNOSIS, MAX_GNOSIS = 0, 28
MIN_ISEA7H, MAX_ISEA7H = 0, 19
MIN_IVEA7H, MAX_IVEA7H = 0, 19
MIN_RTEA7H, MAX_RTEA7H = 0, 19
MIN_ISEA7H_Z7, MAX_ISEA7H_Z7 = 0, 19
MIN_IVEA7H_Z7, MAX_IVEA7H_Z7 = 0, 19
MIN_RTEA7H_Z7, MAX_RTEA7H_Z7 = 0, 19
MIN_ISEA3H, MAX_ISEA3H = 0, 33
MIN_IVEA3H, MAX_IVEA3H = 0, 33
MIN_RTEA3H, MAX_RTEA3H = 0, 33
DGGS_MAX_RES = {
    "h3": MAX_H3,
    "rhp": MAX_RHP,
    "s2": MAX_S2,
    "geohash": MAX_GEOHASH,
    "a5": MAX_A5,
    "isea4r": MAX_ISEA4R,
    "ivea4r": MAX_IVEA4R,
    "rtea4r": MAX_RTEA4R,
    "isea9r": MAX_ISEA9R,
    "ivea9r": MAX_IVEA9R,
    "rtea9r": MAX_RTEA9R,
    "healpix": MAX_HEALPIX,
    "gnosis": MAX_GNOSIS,
    "isea7h": MAX_ISEA7H,
    "ivea7h": MAX_IVEA7H,
    "rtea7h": MAX_RTEA7H,
    "isea7h_z7": MAX_ISEA7H_Z7,
    "ivea7h_z7": MAX_IVEA7H_Z7,
    "rtea7h_z7": MAX_RTEA7H_Z7,
    "isea3h": MAX_ISEA3H,
    "ivea3h": MAX_IVEA3H,
    "rtea3h": MAX_RTEA3H,
}

EARTH_MEAN_RADIUS_M = 6_371_008.8
EARTH_AUTHALIC_RADIUS_M = 6_371_007.180918  # WGS84; equal-area grids' sphere

# Metres per degree of latitude/longitude on a sphere of the above radius.
# For cheap scale estimates on geometries already in EPSG:4326 (everything
# downstream of common._clean_geometries).
METRES_PER_DEGREE = radians(1) * EARTH_MEAN_RADIUS_M

# Vertices closer than this (degrees, about 0.1 mm) are treated as one.
# Reprojection leaves near-duplicates 1e-14 degrees apart, which make a
# ring self-intersecting for shapely or an invalid loop for S2 (#224).
REPEATED_POINT_TOLERANCE_DEG = 1e-9

# max_open_files per pq.write_to_dataset call. Rows are written sorted by
# partition column, so a small pool cannot fragment output; a small fixed
# value keeps total FD use safe under any concurrency and rlimit.
MAX_OPEN_FILES_PER_TASK = 64


@unique
class GeoOutputMode(StrEnum):
    NONE = "none"
    POINT = "point"
    POLYGON = "polygon"


GEOM_TYPES = tuple(mode.value for mode in GeoOutputMode)


@unique
class CellIdMode(StrEnum):
    STRING = "string"
    UINT64 = "uint64"


CELL_ID_MODES = tuple(mode.value for mode in CellIdMode)


@unique
class ContainmentMode(StrEnum):
    """
    Which cells a polygon contributes, named for the DE-9IM predicate each
    applies between the cell and the feature.

    - CENTRE (the default): the cell's centre point falls inside the
      feature - each backend's own centre (rHEALPix's nucleus, the geohash
      box's midpoint). No DE-9IM name, because it relates a point derived
      from the cell rather than the cell, which is also why it is the one
      mode unaffected by how a cell's extent is modelled.
    - INTERSECTS: the cell's area meets the feature anywhere, so the cells
      cover the feature completely and a feature smaller than a cell still
      produces one. Not called "touched" (rasterio's name for it): DE-9IM's
      `touches` is a different relation, boundaries meeting while interiors
      stay disjoint.
    - WITHIN: `within` (T*F**F***) - the cell's area lies wholly inside the
      feature, its boundary permitted to run along the feature's.

    INTERSECTS and WITHIN are decided against each backend's own model of a
    cell's extent and of the feature's edges: H3 and geohash read both as
    straight in longitude/latitude, S2 and A5 as great-circle arcs, and a
    rHEALPix cell is exact in its own projection but sampled at the poles.
    So membership near a feature's boundary is backend specific - the
    planar and spherical readings of one long edge can diverge by far more
    than a cell (~170 km for a 40-degree edge at 60N).
    """

    CENTRE = "centre"
    INTERSECTS = "intersects"
    WITHIN = "within"


CONTAINMENT_MODES = tuple(mode.value for mode in ContainmentMode)

# Marks the rows carrying a feature's boundary linework rather than its
# area, in WITHIN mode. Never reaches the output: the merge subtracts the
# cells it marks and drops the column.
EDGE_COLUMN = "__edge__"

DEFAULT_DGGS_PARENT_RES = {
    "h3": lambda resolution: max(MIN_H3, (resolution - DEFAULT_PARENT_OFFSET)),
    "rhp": lambda resolution: max(MIN_RHP, (resolution - DEFAULT_PARENT_OFFSET)),
    "geohash": lambda resolution: max(
        MIN_GEOHASH, (resolution - DEFAULT_PARENT_OFFSET)
    ),
    "s2": lambda resolution: max(MIN_S2, (resolution - DEFAULT_PARENT_OFFSET)),
    "a5": lambda resolution: max(MIN_A5, (resolution - DEFAULT_PARENT_OFFSET)),
    "isea4r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "ivea4r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "rtea4r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "isea9r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "ivea9r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "rtea9r": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "healpix": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "gnosis": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "isea7h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "ivea7h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "rtea7h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "isea7h_z7": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "ivea7h_z7": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "rtea7h_z7": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "isea3h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "ivea3h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
    "rtea3h": lambda resolution: max(0, resolution - DEFAULT_PARENT_OFFSET),
}

DEFAULT_PARENT_OFFSET = 6

# http://s2geometry.io/resources/s2cell_statistics.html
S2_CELLS_MAX_AREA_M2_BY_LEVEL = {
    0: 85011012.19 * 1e6,
    1: 21252753.05 * 1e6,
    2: 6026521.16 * 1e6,
    3: 1646455.50 * 1e6,
    4: 413918.15 * 1e6,
    5: 104297.91 * 1e6,
    6: 26113.30 * 1e6,
    7: 6529.09 * 1e6,
    8: 1632.45 * 1e6,
    9: 408.12 * 1e6,
    10: 102.03 * 1e6,
    11: 25.51 * 1e6,
    12: 6.38 * 1e6,
    13: 1.59 * 1e6,
    14: 0.40 * 1e6,
    15: 99638.93,
    16: 24909.73,
    17: 6227.43,
    18: 1556.86,
    19: 389.22,
    20: 97.30,
    21: 24.33,
    22: 6.08,
    23: 1.52,
    24: 0.38,
    25: 950.23 * 1e-4,
    26: 237.56 * 1e-4,
    27: 59.39 * 1e-4,
    28: 14.85 * 1e-4,
    29: 3.71 * 1e-4,
    30: 0.93 * 1e-4,
}

# https://h3geo.org/docs/core-library/restable/
H3_CELLS_MAX_AREA_KM2_BY_LEVEL = {
    0: 4977807.027442012,
    1: 729486.875275344,
    2: 104599.807218925,
    3: 14950.773301379,
    4: 2135.986983965,
    5: 305.144308779,
    6: 43.592111685,
    7: 6.227445905,
    8: 0.889635157,
    9: 0.127090737,
    10: 0.018155820,
    11: 0.002593689,
    12: 0.000370527,
    13: 0.000052932,
    14: 0.000007562,
    15: 0.000001080,
}

# Planar (projected) areas, ~18% above the ellipsoidal ones the rhp indexer
# now reports through cell_area_m2; kept for tests and the other tables' shape
RHP_CELLS_AREA_KM2_BY_LEVEL = {
    0: 100151150.62856922,
    1: 11127905.62539658,
    2: 1236433.9583773974,
    3: 137381.55093082195,
    4: 15264.616770091328,
    5: 1696.0685300101482,
    6: 188.4520588900164,
    7: 20.939117654446267,
    8: 2.326568628271808,
    9: 0.25850762536353417,
    10: 0.02872306948483713,
    11: 0.003191452164981904,
    12: 0.0003546057961091004,
    13: 3.940064401212227 * 1e-5,
    14: 4.377849334680252 * 1e-6,
    15: 4.864277038533613 * 1e-7,
}

# https://github.com/felixpalmer/a5
A5_CELL_AREA_M2_BY_LEVEL = {
    0: 42505468731619.93,
    1: 8501093746323.985,
    2: 2125273436580.9963,
    3: 531318359145.2491,
    4: 132829589786.31227,
    5: 33207397446.578068,
    6: 8301849361.644517,
    7: 2075462340.4111292,
    8: 518865585.1027823,
    9: 129716396.27569558,
    10: 32429099.068923894,
    11: 8107274.767230974,
    12: 2026818.6918077434,
    13: 506704.67295193585,
    14: 126676.16823798396,
    15: 31669.04205949599,
    16: 7917.260514873998,
    17: 1979.3151287184994,
    18: 494.82878217962485,
    19: 123.70719554490621,
    20: 30.926798886226553,
    21: 7.731699721556638,
    22: 1.9329249303891596,
    23: 0.4832312325972899,
    24: 0.12080780814932247,
    25: 0.03020195203733062,
    26: 0.007550488009332655,
    27: 0.0018876220023331637,
    28: 0.0004719055005832909,
    29: 0.00011797637514582273,
    30: 2.9494093786455682e-05,
}

# https://www.movable-type.co.uk/scripts/geohash.html
GEOHASH_MAX_CELL_AREA_KM2_BY_LEVEL = {
    1: 5000 * 5000,
    2: 1250 * 625,
    3: 156 * 156,
    4: 39.1 * 19.5,
    5: 4.89 * 4.89,
    6: 1.22 * 0.61,
    7: 153 * 153 / 1e6,
    8: 38.2 * 19.1 / 1e6,
    9: 4.77 * 4.77 / 1e6,
    10: 1.19 * 0.596 / 1e6,
    11: 149 * 149 / 1e9,
    12: 37.2 * 18.6 / 1e9,
}

DGGS_CELL_AREA_M2_BY_RES = {
    "s2": lambda res: S2_CELLS_MAX_AREA_M2_BY_LEVEL[res],
    "h3": lambda res: H3_CELLS_MAX_AREA_KM2_BY_LEVEL[res] * 1e6,
    "rhp": lambda res: RHP_CELLS_AREA_KM2_BY_LEVEL[res] * 1e6,
    "geohash": lambda res: GEOHASH_MAX_CELL_AREA_KM2_BY_LEVEL[res] * 1e6,
    "a5": lambda res: A5_CELL_AREA_M2_BY_LEVEL[res],
}


# Ingest batching bounds the memory of the read -> bisect -> clean front
# half. Batch size adapts to the observed bytes-per-feature of the previous
# batch, targeting this many raw-frame bytes per batch. The front half
# holds several transient copies of a batch (read buffers, bisection,
# cleaning), so peak memory runs a small multiple of this target.
TARGET_BATCH_BYTES = 64 * 2**20
INGEST_PROBE_ROWS = 10_000
INGEST_MAX_BATCH_ROWS = 1_000_000

# Staged worker files per worker across a run (load-balance sweet spot);
# file row count is derived from the feature count and clamped.
STAGED_FILES_PER_WORKER = 5
STAGED_FILE_MAX_ROWS = 5000

# Backstop on estimated total cell output (from bounding-box area) bundled
# into one staged file, hence one _polyfill() worker task. Row count alone
# is not a safe proxy: bisection targets ~DEFAULT_CUT_CELLS_PER_PIECE cells
# per piece, but a run of similarly large/complex features stored
# contiguously in the source (e.g. one land-cover class) can otherwise
# concentrate thousands of near-maximum-size pieces in a single task.
MAX_CELLS_PER_STAGED_FILE = 500_000


# Default bisection granularity: pieces sized to roughly this many cells of
# the target resolution. Benchmarked on national-scale coastline data: flat
# optimum between ~2k and ~10k, degrading sharply below ~500 (per-piece
# overhead) and above ~25k (load imbalance; per-cell tests against
# high-vertex geometries).
DEFAULT_CUT_CELLS_PER_PIECE = 5000


def DEFAULT_AREA_THRESHOLD_M2(dggs: str, resolution: int) -> float:
    return DEFAULT_CUT_CELLS_PER_PIECE * DGGS_CELL_AREA_M2_BY_RES[dggs](resolution)


# Conservative per-worker memory reservation for the default --threads cap.
# Deliberately not tuned to the lightest case (bare cell indexing uses far
# less) nor tailored per dataset/resolution/--keep_attributes -- it's a
# single default meant to keep concurrency from overcommitting a
# memory-thin machine without needlessly throttling a well-provisioned one.
# Set well above the measured per-worker peak RSS (~122MB import baseline +
# up to ~370MB task data, so ~490MB, on a fine-resolution --keep_attributes
# run): available memory is sampled once at startup and this default holds
# for the whole run, so it needs headroom for other processes on the same
# machine growing in the meantime, not just this run's own peak.
RESERVED_MB_PER_WORKER = 768

# Only this fraction of currently-available memory is treated as usable for
# the --threads cap above, for the same reason: a live reading taken once
# at startup, held for a run that can last many minutes, on a machine other
# processes also use.
AVAILABLE_MEMORY_BUDGET_FRACTION = 0.7


def _available_memory_mb(meminfo_path: str = "/proc/meminfo") -> int | None:
    """
    Currently available system memory in MB, from /proc/meminfo's
    MemAvailable (already accounts for reclaimable cache, unlike raw
    "free"). Returns None if it can't be determined (non-Linux, or a
    missing/malformed file), so callers can fall back to a CPU-only default.
    """
    try:
        with open(meminfo_path) as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


def default_threads() -> int:
    """
    CPU count - 1, further capped by a budget of available memory /
    RESERVED_MB_PER_WORKER when available memory can be determined, so a
    memory-thin machine doesn't overcommit concurrency by CPU count alone.
    """
    cpu_based = max(1, multiprocessing.cpu_count() - 1)
    available_mb = _available_memory_mb()
    if available_mb is None:
        return cpu_based
    budget_mb = available_mb * AVAILABLE_MEMORY_BUDGET_FRACTION
    return max(1, min(cpu_based, int(budget_mb // RESERVED_MB_PER_WORKER)))


DEFAULTS = {
    "id": (),
    "k": False,
    "t": default_threads(),
    "cp": "snappy",
    "lyr": None,
    "g": "geom",
    "tempdir": None,
    "geo": GeoOutputMode.NONE.value,
    "cell_id": CellIdMode.STRING.value,
    "mode": ContainmentMode.CENTRE.value,
    "drop_spikes": None,
    "grid": None,
}
