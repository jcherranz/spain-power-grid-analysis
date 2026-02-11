"""CLI interface for power_grid."""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime

from power_grid.logging_config import setup_logging


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="power_grid",
        description="Spain power grid analysis using OpenStreetMap data",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging")
    parser.add_argument("--cache-dir", default=None, help="Directory for API response cache")
    parser.add_argument(
        "--format",
        choices=["excel", "csv", "geojson", "markdown", "all"],
        default="all",
        help="Output format (default: all)",
    )
    parser.add_argument("--output-dir", default="outputs", help="Output directory (default: outputs)")

    sub = parser.add_subparsers(dest="command")

    # Region subcommand
    region_p = sub.add_parser("region", help="Scan a region for power infrastructure")
    region_group = region_p.add_mutually_exclusive_group(required=True)
    region_group.add_argument("--name", choices=["madrid", "barcelona", "spain"], help="Named region")
    region_group.add_argument("--bbox", help="Custom bbox: south,west,north,east")

    # Substation subcommand
    sub_p = sub.add_parser("substation", help="Analyze connections for a specific substation")
    sub_p.add_argument("osm_id", type=int, help="OSM way ID of the substation")
    sub_p.add_argument("--max-depth", type=int, default=10, help="Max BFS trace depth (default: 10)")
    sub_p.add_argument("--radius", type=float, default=10.0, help="Proximity search radius in km (default: 10)")
    sub_p.add_argument("--report", action="store_true", help="Generate investment report")

    # Ingest subcommand
    ingest_p = sub.add_parser("ingest", help="Download and cache registry data")
    ingest_p.add_argument(
        "source",
        choices=["electra", "ppm"],
        help="Data source: electra (MITECO registry) or ppm (powerplantmatching)",
    )

    # Screen subcommand
    screen_p = sub.add_parser("screen", help="Screen a region for DC-suitable substations")
    screen_group = screen_p.add_mutually_exclusive_group(required=True)
    screen_group.add_argument("--name", choices=["madrid", "barcelona", "spain"], help="Named region")
    screen_group.add_argument("--bbox", help="Custom bbox: south,west,north,east")
    screen_p.add_argument(
        "--min-voltage", type=float, default=220000,
        help="Minimum voltage in V (default: 220000)",
    )
    screen_p.add_argument("--top", type=int, default=20, help="Top N substations to show (default: 20)")

    # Validate subcommand
    validate_p = sub.add_parser("validate", help="Validate data against REE aggregates")
    validate_p.add_argument(
        "--region", default="spain",
        help="Region to validate (default: spain)",
    )
    validate_p.add_argument("--year", type=int, default=None, help="Year for REE data (default: current)")

    return parser


def cmd_region(args: argparse.Namespace) -> None:
    from power_grid.analyzers.region import (
        NAMED_REGIONS,
        analyze_proximity_connections,
        scan_region,
    )
    from power_grid.export import save_all, save_csv, save_excel, save_geojson
    from power_grid.models import BBox
    from power_grid.overpass import OverpassClient

    logger = setup_logging(verbose=args.verbose, log_dir="logs")
    logger.info("=" * 60)
    logger.info("Region Analysis")
    logger.info("=" * 60)

    if args.name:
        bbox = NAMED_REGIONS[args.name]
        region_label = args.name
    else:
        bbox = BBox.from_string(args.bbox)
        region_label = "custom"

    start = time.time()
    client = OverpassClient(cache_dir=args.cache_dir)
    plants, substations = scan_region(client, bbox)

    if not plants and not substations:
        logger.error("No infrastructure found in region")
        return

    connections = analyze_proximity_connections(plants, substations)

    summary = {
        "analysis_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "region": region_label,
        "bbox": str(bbox),
        "total_plants": len(plants),
        "total_substations": len(substations),
        "likely_connections": sum(1 for c in connections if c.likelihood == "Yes"),
        "maybe_connections": sum(1 for c in connections if c.likelihood == "Maybe"),
        "runtime_seconds": round(time.time() - start, 2),
    }

    prefix = f"region_{region_label}"
    fmt = args.format
    out = args.output_dir

    if fmt == "all":
        save_all(connections, out, prefix, summary)
    elif fmt == "excel":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_excel(connections, os.path.join(out, f"{prefix}_{ts}.xlsx"), summary)
    elif fmt == "csv":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_csv(connections, os.path.join(out, f"{prefix}_{ts}.csv"))
    elif fmt == "geojson":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_geojson(connections, os.path.join(out, f"{prefix}_{ts}.geojson"))

    logger.info("=" * 60)
    logger.info("Analysis Complete!")
    logger.info("Plants found: %d", len(plants))
    logger.info("Substations found: %d", len(substations))
    logger.info("Likely connections: %d", summary["likely_connections"])
    logger.info("Runtime: %.2f seconds", summary["runtime_seconds"])
    logger.info("=" * 60)


def cmd_substation(args: argparse.Namespace) -> None:
    from power_grid.analyzers.substation import analyze_substation
    from power_grid.export import save_all, save_csv, save_excel, save_geojson
    from power_grid.overpass import OverpassClient
    from power_grid.validation import assign_confidence_tiers

    logger = setup_logging(verbose=args.verbose, log_dir="logs")
    logger.info("=" * 60)
    logger.info("Substation Analysis — OSM ID: %d", args.osm_id)
    logger.info("=" * 60)

    start = time.time()
    client = OverpassClient(cache_dir=args.cache_dir)
    connections = analyze_substation(
        client,
        args.osm_id,
        max_depth=args.max_depth,
        proximity_radius_km=args.radius,
    )

    # Try to enrich with registry data if available
    connections = _try_enrich(connections, args.cache_dir)

    # Assign confidence tiers
    connections = assign_confidence_tiers(connections)

    summary = {
        "analysis_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "substation_osm_id": args.osm_id,
        "total_connections": len(connections),
        "by_member": sum(1 for c in connections if c.method == "substation_member"),
        "by_line_trace": sum(1 for c in connections if c.method == "line_trace"),
        "by_network_bfs": sum(1 for c in connections if c.method == "network_bfs"),
        "by_proximity": sum(1 for c in connections if c.method == "proximity"),
        "runtime_seconds": round(time.time() - start, 2),
    }

    prefix = f"substation_{args.osm_id}"
    fmt = args.format
    out = args.output_dir

    if getattr(args, "report", False):
        _save_report(connections, args, out, prefix)
    elif fmt == "all":
        save_all(connections, out, prefix, summary)
    elif fmt == "excel":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_excel(connections, os.path.join(out, f"{prefix}_{ts}.xlsx"), summary)
    elif fmt == "csv":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_csv(connections, os.path.join(out, f"{prefix}_{ts}.csv"))
    elif fmt == "geojson":
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        save_geojson(connections, os.path.join(out, f"{prefix}_{ts}.geojson"))

    logger.info("=" * 60)
    logger.info("Substation Analysis Complete!")
    logger.info("Total connections: %d", len(connections))
    logger.info("Runtime: %.2f seconds", summary["runtime_seconds"])
    logger.info("=" * 60)


def _save_report(
    connections: list,
    args: argparse.Namespace,
    out: str,
    prefix: str,
) -> None:
    """Save investment report in requested format."""
    from power_grid.report import save_report_excel, save_report_markdown

    os.makedirs(out, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    fmt = args.format

    # Extract substation from first connection, if available
    substation = connections[0].substation if connections else None
    if substation is None:
        return

    if fmt in ("all", "excel"):
        save_report_excel(
            substation, connections,
            os.path.join(out, f"{prefix}_report_{ts}.xlsx"),
        )
    if fmt in ("all", "markdown"):
        save_report_markdown(
            substation, connections,
            os.path.join(out, f"{prefix}_report_{ts}.md"),
        )


def _try_enrich(connections: list, cache_dir: str | None) -> list:
    """Try to enrich connections with cached registry data."""
    import logging

    from power_grid.ingest.electra import parse_electra_csv
    from power_grid.resolve import enrich_connections

    logger = logging.getLogger("power_grid")

    # Check for cached Electra data
    electra_path = os.path.join(cache_dir or "cache", "electra_produccion.csv")
    if os.path.exists(electra_path):
        logger.info("Enriching with cached Electra registry")
        registry = parse_electra_csv(electra_path)
        if registry:
            connections = enrich_connections(connections, registry)

    return connections


def cmd_ingest(args: argparse.Namespace) -> None:
    logger = setup_logging(verbose=args.verbose, log_dir="logs")
    cache = args.cache_dir or "cache"

    if args.source == "electra":
        from power_grid.ingest.electra import load_electra_registry

        logger.info("Ingesting Electra/MITECO registry...")
        plants = load_electra_registry(cache_dir=cache)
        logger.info("Loaded %d plants from Electra registry", len(plants))
    elif args.source == "ppm":
        from power_grid.ingest.powerplantmatching_source import load_ppm_spain

        logger.info("Ingesting powerplantmatching dataset...")
        plants = load_ppm_spain(cache_dir=cache)
        logger.info("Loaded %d Spain plants from powerplantmatching", len(plants))


def cmd_screen(args: argparse.Namespace) -> None:
    from power_grid.analyzers.region import NAMED_REGIONS
    from power_grid.analyzers.screening import screen_region, scores_to_rows
    from power_grid.export import save_csv, save_excel
    from power_grid.models import BBox
    from power_grid.overpass import OverpassClient

    logger = setup_logging(verbose=args.verbose, log_dir="logs")
    logger.info("=" * 60)
    logger.info("Regional Screening for Data Center Suitability")
    logger.info("=" * 60)

    if args.name:
        bbox = NAMED_REGIONS[args.name]
        region_label = args.name
    else:
        bbox = BBox.from_string(args.bbox)
        region_label = "custom"

    start = time.time()
    client = OverpassClient(cache_dir=args.cache_dir)

    scores = screen_region(
        client, bbox,
        min_voltage=args.min_voltage,
        max_substations=args.top,
    )

    if not scores:
        logger.error("No qualifying substations found")
        return

    # Print ranked list to console
    logger.info("=" * 60)
    logger.info("Top %d Substations for Data Center Development", len(scores))
    logger.info("=" * 60)
    for s in scores:
        logger.info(
            "#%d  %s  |  %.0f MW  |  %.0f%% renewable  |  %.0f kV  |  score: %.3f",
            s.rank, s.substation.name, s.total_mw,
            s.renewable_ratio * 100, s.max_voltage_kv,
            s.composite_score,
        )

    # Export
    import pandas as pd

    rows = scores_to_rows(scores)
    out = args.output_dir
    os.makedirs(out, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    prefix = f"screening_{region_label}"

    fmt = args.format
    if fmt in ("all", "csv"):
        path = os.path.join(out, f"{prefix}_{ts}.csv")
        pd.DataFrame(rows).to_csv(path, index=False)
        logger.info("CSV saved: %s", path)
    if fmt in ("all", "excel"):
        path = os.path.join(out, f"{prefix}_{ts}.xlsx")
        pd.DataFrame(rows).to_excel(path, index=False)
        logger.info("Excel saved: %s", path)

    runtime = round(time.time() - start, 2)
    logger.info("Screening complete in %.2f seconds", runtime)


def cmd_validate(args: argparse.Namespace) -> None:
    from power_grid.ingest.electra import parse_electra_csv
    from power_grid.ingest.redata import get_installed_capacity
    from power_grid.validation import calculate_coverage, render_coverage_markdown

    logger = setup_logging(verbose=args.verbose, log_dir="logs")
    logger.info("=" * 60)
    logger.info("Data Validation — Region: %s", args.region)
    logger.info("=" * 60)

    # Load our registry data
    cache = args.cache_dir or "cache"
    electra_path = os.path.join(cache, "electra_produccion.csv")
    if not os.path.exists(electra_path):
        logger.error(
            "Electra registry not found. Run 'power_grid ingest electra' first."
        )
        return

    registry = parse_electra_csv(electra_path)
    logger.info("Loaded %d plants from Electra registry", len(registry))

    # Get REE reference data
    ree_capacity = get_installed_capacity(year=args.year)
    if not ree_capacity:
        logger.error("Failed to get REE reference data")
        return

    # Calculate coverage
    report = calculate_coverage(registry, ree_capacity, region=args.region)

    # Render and save
    md = render_coverage_markdown(report)
    print(md)

    out = args.output_dir
    os.makedirs(out, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = os.path.join(out, f"validation_{args.region}_{ts}.md")
    with open(path, "w") as f:
        f.write(md)
    logger.info("Validation report saved: %s", path)


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)

    if not args.command:
        parser.print_help()
        sys.exit(1)

    if args.command == "region":
        cmd_region(args)
    elif args.command == "substation":
        cmd_substation(args)
    elif args.command == "ingest":
        cmd_ingest(args)
    elif args.command == "screen":
        cmd_screen(args)
    elif args.command == "validate":
        cmd_validate(args)
