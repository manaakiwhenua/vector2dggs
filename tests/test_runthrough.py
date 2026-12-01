# Aggregates the test classes under tests/classes/ for pytest discovery.
# Imports are optional: a module whose backend extra is not installed is
# omitted rather than failing collection (see also skip_unless_backend).
# ruff: noqa: E402
import contextlib
import importlib
import pathlib
import unittest

with contextlib.suppress(ImportError):
    from .classes.antimeridian import TestAntimeridian as TestAntimeridian
with contextlib.suppress(ImportError):
    from .classes.antimeridian import (
        TestUnwrappedLongitudes as TestUnwrappedLongitudes,
    )
with contextlib.suppress(ImportError):
    from .classes.bisection import TestBisection as TestBisection
with contextlib.suppress(ImportError):
    from .classes.bisection import (
        TestBisectionPreparation as TestBisectionPreparation,
    )
with contextlib.suppress(ImportError):
    from .classes.bisection import TestDroppedFeatureReport as TestDroppedFeatureReport
with contextlib.suppress(ImportError):
    from .classes.bisection import TestGeodesicCutEdges as TestGeodesicCutEdges
with contextlib.suppress(ImportError):
    from .classes.bisection import (
        TestLinestringBisection as TestLinestringBisection,
    )
with contextlib.suppress(ImportError):
    from .classes.bisection import (
        TestSharedBisectionProgress as TestSharedBisectionProgress,
    )
with contextlib.suppress(ImportError):
    from .classes.cell_id_mode import TestA5CellIdUint64 as TestA5CellIdUint64
with contextlib.suppress(ImportError):
    from .classes.cell_id_mode import TestH3CellIdUint64 as TestH3CellIdUint64
with contextlib.suppress(ImportError):
    from .classes.cell_id_mode import TestRhpCellIdUint64 as TestRhpCellIdUint64
with contextlib.suppress(ImportError):
    from .classes.cell_id_mode import TestS2CellIdUint64 as TestS2CellIdUint64
with contextlib.suppress(ImportError):
    from .classes.cell_id_mode import (
        TestS2Face5CellIdSurvivesRoundTrip as TestS2Face5CellIdSurvivesRoundTrip,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction import TestA5CompactionBounds as TestA5CompactionBounds
with contextlib.suppress(ImportError):
    from .classes.compaction import (
        TestCompactionCommonDtypeSafety as TestCompactionCommonDtypeSafety,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction import (
        TestCompactionCommonCompositeKey as TestCompactionCommonCompositeKey,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction import (
        TestGeohashCompactionBounds as TestGeohashCompactionBounds,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction import TestH3CompactionBounds as TestH3CompactionBounds
with contextlib.suppress(ImportError):
    from .classes.compaction import TestRHPCompactionBounds as TestRHPCompactionBounds
with contextlib.suppress(ImportError):
    from .classes.compaction import TestS2CompactionBounds as TestS2CompactionBounds
with contextlib.suppress(ImportError):
    from .classes.common_units import TestAvailableMemoryMb as TestAvailableMemoryMb
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestCheckRequestedAttributes as TestCheckRequestedAttributes,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import TestCommitOutput as TestCommitOutput
with contextlib.suppress(ImportError):
    from .classes.common_units import TestCompositeIdKeys as TestCompositeIdKeys
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestDictionaryEncodeAttributes as TestDictionaryEncodeAttributes,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import TestDefaultThreads as TestDefaultThreads
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestDropDuplicateCells as TestDropDuplicateCells,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestMergePartitionFilesDeduplication as TestMergePartitionFilesDeduplication,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import TestDropCondition as TestDropCondition
with contextlib.suppress(ImportError):
    from .classes.common_units import TestFidColumnIdField as TestFidColumnIdField
with contextlib.suppress(ImportError):
    from .classes.common_units import TestGetParentRes as TestGetParentRes
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestDeclaredAttributeDtypes as TestDeclaredAttributeDtypes,
    )
    from .classes.common_units import TestStagedFileChunks as TestStagedFileChunks
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestPrepareDataframeKeepAttribute as TestPrepareDataframeKeepAttribute,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestReadBatchesColumnSelection as TestReadBatchesColumnSelection,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestMergePartitionFilesDtypeSafety as TestMergePartitionFilesDtypeSafety,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestResolveDefaultIdFieldNoFid as TestResolveDefaultIdFieldNoFid,
    )
with contextlib.suppress(ImportError):
    from .classes.common_units import (
        TestWritePartitionGuards as TestWritePartitionGuards,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction_pipeline import (
        TestCompactionAcrossPartitions as TestCompactionAcrossPartitions,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction_pipeline import (
        TestCompactionEmptyPartition as TestCompactionEmptyPartition,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction_pipeline import (
        TestCompositeIdCompaction as TestCompositeIdCompaction,
    )
with contextlib.suppress(ImportError):
    from .classes.compaction_pipeline import (
        TestWithinCompactionEmptyPartition as TestWithinCompactionEmptyPartition,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestA5ContainmentMode as TestA5ContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestA5WithinUnsupported as TestA5WithinUnsupported,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestGeohashContainmentMode as TestGeohashContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestH3ContainmentMode as TestH3ContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestRHPContainmentMode as TestRHPContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestS2ContainmentMode as TestS2ContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.degenerate_rings import (
        TestDegenerateRingsPipeline as TestDegenerateRingsPipeline,
    )
with contextlib.suppress(ImportError):
    from .classes.degenerate_rings import TestDropSpikes as TestDropSpikes
with contextlib.suppress(ImportError):
    from .classes.degenerate_rings import (
        TestRHPInvalidGeometry as TestRHPInvalidGeometry,
    )
with contextlib.suppress(ImportError):
    from .classes.degenerate_rings import TestS2DegenerateRings as TestS2DegenerateRings
with contextlib.suppress(ImportError):
    from .classes.degenerate_rings import (
        TestSubToleranceGeometry as TestSubToleranceGeometry,
    )
with contextlib.suppress(ImportError):
    from .classes.dataset_metadata import TestDatasetMetadata as TestDatasetMetadata
with contextlib.suppress(ImportError):
    from .classes.empty_output import TestEmptyOutput as TestEmptyOutput
with contextlib.suppress(ImportError):
    from .classes.empty_output import (
        TestEmptyOutputSchemaMatchesPopulated as TestEmptyOutputSchemaMatchesPopulated,
    )
with contextlib.suppress(ImportError):
    from .classes.errors import TestErrors as TestErrors
with contextlib.suppress(ImportError):
    from .classes.errors import (
        TestIndexCompactionDefaults as TestIndexCompactionDefaults,
    )
with contextlib.suppress(ImportError):
    from .classes.errors import TestOverwriteRequired as TestOverwriteRequired
with contextlib.suppress(ImportError):
    from .classes.errors import TestStagedOutput as TestStagedOutput
with contextlib.suppress(ImportError):
    from .classes.geometry_3d import Test3DInput as Test3DInput
with contextlib.suppress(ImportError):
    from .classes.geometry_3d import TestForce2D as TestForce2D
with contextlib.suppress(ImportError):
    from .classes.batch_geometry import TestBatchCellGeometry as TestBatchCellGeometry
    from .classes.batch_geometry import TestBatchPointIndexing as TestBatchPointIndexing
    from .classes.ingest import TestBatchedIngest as TestBatchedIngest
    from .classes.ingest import TestDefaultLayer as TestDefaultLayer
with contextlib.suppress(ImportError):
    from .classes.input_dispatch import TestInputDispatch as TestInputDispatch
with contextlib.suppress(ImportError):
    from .classes.katana import TestKatana as TestKatana
with contextlib.suppress(ImportError):
    from .classes.line_cover import TestLineCover as TestLineCover
with contextlib.suppress(ImportError):
    from .classes.line_cover import (
        TestWithinIsIntersectsMinusCover as TestWithinIsIntersectsMinusCover,
    )
with contextlib.suppress(ImportError):
    from .classes.line_cover import (
        TestH3CoverAgainstH3 as TestH3CoverAgainstH3,
    )
with contextlib.suppress(ImportError):
    from .classes.linetrace import TestEmptyTraces as TestEmptyTraces
with contextlib.suppress(ImportError):
    from .classes.linetrace import (
        TestLinetraceSetSemantics as TestLinetraceSetSemantics,
    )
with contextlib.suppress(ImportError):
    from .classes.output_order import TestOutputOrder as TestOutputOrder
with contextlib.suppress(ImportError):
    from .classes.output_validation import (
        TestAttributeSchemaConsistency as TestAttributeSchemaConsistency,
    )
    from .classes.output_validation import TestOutputValidation as TestOutputValidation
with contextlib.suppress(ImportError):
    from .classes.polyfill_contract import (
        TestPolyfillTokenContract as TestPolyfillTokenContract,
    )
with contextlib.suppress(ImportError):
    from .classes.postgis import TestPostGIS as TestPostGIS
with contextlib.suppress(ImportError):
    from .classes.readme_help import TestReadmeHelp as TestReadmeHelp
with contextlib.suppress(ImportError):
    from .classes.rhp_grid import TestRhpGridGeometry as TestRhpGridGeometry
with contextlib.suppress(ImportError):
    from .classes.rhp_grid import TestRhpGridOption as TestRhpGridOption
with contextlib.suppress(ImportError):
    from .classes.rhp_grid import TestRhpNSideTwo as TestRhpNSideTwo
with contextlib.suppress(ImportError):
    from .classes.rhp_fill import TestRHPFillEquivalence as TestRHPFillEquivalence
with contextlib.suppress(ImportError):
    from .classes.rhp_fill import TestRHPFillMinRes as TestRHPFillMinRes
with contextlib.suppress(ImportError):
    from .classes.rhp_fill import TestRHPFillPerformance as TestRHPFillPerformance
with contextlib.suppress(ImportError):
    from .classes.write_limits import TestProcessPoolContext as TestProcessPoolContext
with contextlib.suppress(ImportError):
    from .classes.write_limits import TestRaiseRlimitNofile as TestRaiseRlimitNofile
with contextlib.suppress(ImportError):
    from .classes.write_limits import TestSortedHiveWrite as TestSortedHiveWrite
with contextlib.suppress(ImportError):
    from .classes.runthrough import TestA5 as TestA5
    from .classes.runthrough import TestGeohash as TestGeohash
    from .classes.runthrough import TestH3 as TestH3
    from .classes.runthrough import TestRHP as TestRHP
    from .classes.runthrough import TestS2 as TestS2
with contextlib.suppress(ImportError):
    from .classes.runthrough import TestGNOSIS as TestGNOSIS
    from .classes.runthrough import TestHEALPix as TestHEALPix
    from .classes.runthrough import TestISEA3H as TestISEA3H
    from .classes.runthrough import TestISEA4R as TestISEA4R
    from .classes.runthrough import TestISEA7H as TestISEA7H
    from .classes.runthrough import TestISEA9R as TestISEA9R
with contextlib.suppress(ImportError):
    from .classes.containment_mode import (
        TestGNOSISContainmentMode as TestGNOSISContainmentMode,
    )
    from .classes.containment_mode import (
        TestHEALPixContainmentMode as TestHEALPixContainmentMode,
    )
    from .classes.containment_mode import (
        TestISEA3HContainmentMode as TestISEA3HContainmentMode,
    )
    from .classes.containment_mode import (
        TestISEA7HContainmentMode as TestISEA7HContainmentMode,
    )
    from .classes.containment_mode import (
        TestISEA9RContainmentMode as TestISEA9RContainmentMode,
    )
with contextlib.suppress(ImportError):
    from .classes.dggal import TestGNOSISGrid as TestGNOSISGrid
    from .classes.dggal import TestHEALPixGrid as TestHEALPixGrid
    from .classes.dggal import TestISEA3HGrid as TestISEA3HGrid
    from .classes.dggal import TestISEA4RGrid as TestISEA4RGrid
    from .classes.dggal import TestISEA7HGrid as TestISEA7HGrid
    from .classes.dggal import TestISEA7HZ7Grid as TestISEA7HZ7Grid
    from .classes.dggal import TestISEA9RGrid as TestISEA9RGrid


class TestAggregatorCompleteness(unittest.TestCase):
    """A test class that isn't imported above is silently never collected."""

    def test_every_test_class_is_aggregated(self):
        classes_dir = pathlib.Path(__file__).parent / "classes"
        missing = []
        for mod_file in sorted(classes_dir.glob("*.py")):
            if mod_file.name == "__init__.py":
                continue
            name = f"{__package__}.classes.{mod_file.stem}"
            try:
                mod = importlib.import_module(name)
            except ImportError:  # optional backend not installed
                continue
            for attr, val in vars(mod).items():
                if (
                    isinstance(val, type)
                    and issubclass(val, unittest.TestCase)
                    and val.__module__ == name
                    and any(m.startswith("test") for m in vars(val))
                    and attr not in globals()
                ):
                    missing.append(f"{mod_file.name}: {attr}")
        self.assertFalse(missing, f"not aggregated: {missing}")
