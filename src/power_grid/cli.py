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
        choices=["excel", "csv", "geojson", "all"],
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
    logger.info("Substation Analysis Complete!")
    logger.info("Total connections: %d", len(connections))
    logger.info("Runtime: %.2f seconds", summary["runtime_seconds"])
    logger.info("=" * 60)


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
