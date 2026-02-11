"""Tests for power_grid.cli."""

import pytest

from power_grid.cli import build_parser


class TestBuildParser:
    def test_region_name(self):
        parser = build_parser()
        args = parser.parse_args(["region", "--name", "madrid"])
        assert args.command == "region"
        assert args.name == "madrid"

    def test_region_bbox(self):
        parser = build_parser()
        args = parser.parse_args(["region", "--bbox", "40.3,-3.8,40.5,-3.6"])
        assert args.command == "region"
        assert args.bbox == "40.3,-3.8,40.5,-3.6"

    def test_region_requires_name_or_bbox(self):
        parser = build_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["region"])

    def test_substation(self):
        parser = build_parser()
        args = parser.parse_args(["substation", "170140947"])
        assert args.command == "substation"
        assert args.osm_id == 170140947
        assert args.max_depth == 10
        assert args.radius == 10.0

    def test_substation_with_options(self):
        parser = build_parser()
        args = parser.parse_args(["substation", "123", "--max-depth", "15", "--radius", "20"])
        assert args.max_depth == 15
        assert args.radius == 20.0

    def test_global_options(self):
        parser = build_parser()
        args = parser.parse_args(["-v", "--cache-dir", "cache/", "--format", "geojson", "region", "--name", "madrid"])
        assert args.verbose is True
        assert args.cache_dir == "cache/"
        assert args.format == "geojson"

    def test_no_command(self):
        parser = build_parser()
        args = parser.parse_args([])
        assert args.command is None

    def test_default_format(self):
        parser = build_parser()
        args = parser.parse_args(["region", "--name", "madrid"])
        assert args.format == "all"
