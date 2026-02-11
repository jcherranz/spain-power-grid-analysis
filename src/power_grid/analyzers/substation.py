"""Unified substation analyzer.

Combines three connection detection methods from the original scripts:
1. Relation membership — substation is member of a plant relation
2. Power line tracing with BFS — follow connected lines through network
3. Proximity search — find plants within a radius

Deduplication with priority: membership > line_trace > network_bfs > proximity.
"""

from __future__ import annotations

import logging
import time
from collections import deque

from power_grid.geo import center_of_nodes, haversine_km
from power_grid.models import Connection, Coordinates, Plant, Substation
from power_grid.overpass import OverpassClient

logger = logging.getLogger("power_grid")


def analyze_substation(
    client: OverpassClient,
    osm_id: int,
    max_depth: int = 10,
    proximity_radius_km: float = 10.0,
) -> list[Connection]:
    """Run all analysis methods on a substation and return deduplicated connections."""
    sub_info = _get_substation_details(client, osm_id)
    if not sub_info:
        logger.error("Substation %d not found", osm_id)
        return []

    substation = sub_info["substation"]
    logger.info("Analyzing substation: %s (ID: %d)", substation.name, osm_id)

    # Method 1: Membership search
    member_conns = _find_member_plants(client, osm_id, substation)
    logger.info("Membership search found %d plants", len(member_conns))

    # Method 2: Line tracing + BFS
    trace_conns = _trace_connected_plants(
        client, osm_id, sub_info, substation, max_depth
    )
    logger.info("Line tracing found %d plants", len(trace_conns))

    # Method 3: Proximity
    prox_conns = _find_nearby_plants(client, sub_info, substation, proximity_radius_km)
    logger.info("Proximity search found %d plants", len(prox_conns))

    # Combine and deduplicate
    all_conns = member_conns + trace_conns + prox_conns
    unique = _deduplicate(all_conns)
    logger.info("Total unique connections: %d", len(unique))
    return unique


def _get_substation_details(client: OverpassClient, osm_id: int) -> dict | None:
    """Fetch substation geometry with node coordinates."""
    query = f"""
    [out:json][timeout:30];
    (
      way({osm_id});
      node(w);
    );
    out body;
    """
    data = client.query(query)
    if not data:
        return None

    sub_element = None
    nodes: dict[int, dict] = {}

    for elem in data["elements"]:
        if elem["type"] == "node":
            nodes[elem["id"]] = elem
        elif elem["type"] == "way" and elem["id"] == osm_id:
            sub_element = elem

    if not sub_element:
        return None

    # Collect node coordinates
    node_coords = []
    for node_id in sub_element.get("nodes", []):
        if node_id in nodes:
            n = nodes[node_id]
            if "lat" in n and "lon" in n:
                node_coords.append({"id": node_id, "lat": n["lat"], "lon": n["lon"]})

    center = center_of_nodes(node_coords) if node_coords else None

    tags = sub_element.get("tags", {})
    substation = Substation(
        osm_id=osm_id,
        osm_type="way",
        name=tags.get("name", "Unnamed Substation"),
        operator=tags.get("operator", ""),
        voltage=tags.get("voltage", ""),
        substation_type=tags.get("substation", ""),
        coords=center,
    )

    return {
        "substation": substation,
        "element": sub_element,
        "node_coords": node_coords,
        "node_ids": set(sub_element.get("nodes", [])),
        "center": center,
    }


# ── Method 1: Membership ──────────────────────────────────────────────

def _find_member_plants(
    client: OverpassClient, osm_id: int, substation: Substation
) -> list[Connection]:
    """Find plant relations that list this substation as a member."""
    query = f"""
    [out:json][timeout:60];
    (
      relation["power"="plant"](bw:{osm_id});
      >;
    );
    out body;
    """
    data = client.query(query)
    if not data:
        return []

    connections: list[Connection] = []
    for elem in data["elements"]:
        if elem["type"] != "relation" or elem.get("tags", {}).get("power") != "plant":
            continue

        member_role = ""
        is_member = False
        for member in elem.get("members", []):
            if member.get("ref") == osm_id:
                is_member = True
                member_role = member.get("role", "")
                break

        if not is_member:
            continue

        plant = Plant.from_osm_element(elem)
        dist = _distance_or_zero(plant, substation)

        connections.append(
            Connection(
                plant=plant,
                substation=substation,
                distance_km=dist,
                method="substation_member",
                member_role=member_role,
            )
        )
        logger.info("  Member: %s (role=%s)", plant.name, member_role)

    return connections


# ── Method 2: Line tracing + BFS ──────────────────────────────────────

def _trace_connected_plants(
    client: OverpassClient,
    osm_id: int,
    sub_info: dict,
    substation: Substation,
    max_depth: int,
) -> list[Connection]:
    """Find connected lines, then BFS through the network to find plants."""
    connected_lines = _find_connected_lines(client, sub_info)
    logger.info("Found %d directly connected power lines", len(connected_lines))

    plants_found: list[Connection] = []
    traced_lines: set[int] = set()

    for line_id in connected_lines:
        if line_id in traced_lines:
            continue
        new_plants = _bfs_trace(client, line_id, traced_lines, substation, max_depth)
        plants_found.extend(new_plants)

    return plants_found


def _find_connected_lines(client: OverpassClient, sub_info: dict) -> list[int]:
    """Find power lines connected to the substation via shared nodes or proximity."""
    node_coords = sub_info["node_coords"]
    if not node_coords:
        return []

    lats = [n["lat"] for n in node_coords]
    lons = [n["lon"] for n in node_coords]
    buffer = 0.005  # ~500m
    bbox = f"{min(lats)-buffer},{min(lons)-buffer},{max(lats)+buffer},{max(lons)+buffer}"

    query = f"""
    [out:json][timeout:120];
    (
      way["power"~"line|minor_line|cable"]({bbox});
      node(w);
    );
    out body;
    """
    data = client.query(query)
    if not data:
        return []

    sub_node_ids = sub_info["node_ids"]
    all_nodes: dict[int, dict] = {}
    power_lines: list[dict] = []

    for elem in data["elements"]:
        if elem["type"] == "node":
            all_nodes[elem["id"]] = elem
        elif elem["type"] == "way" and elem.get("tags", {}).get("power") in (
            "line", "minor_line", "cable"
        ):
            power_lines.append(elem)

    connected: list[int] = []
    connected_set: set[int] = set()

    for line in power_lines:
        line_nodes = set(line.get("nodes", []))

        # Direct node connection
        if line_nodes & sub_node_ids:
            connected.append(line["id"])
            connected_set.add(line["id"])
            continue

        # Endpoint near substation (<100m)
        endpoints = [line.get("nodes", [None])[0], line.get("nodes", [None])[-1]]
        for ep in endpoints:
            if ep and ep in all_nodes and line["id"] not in connected_set:
                node = all_nodes[ep]
                if _min_distance_to_nodes(node, node_coords) < 0.1:
                    connected.append(line["id"])
                    connected_set.add(line["id"])
                    break

        # Any node passing near (<50m)
        if line["id"] not in connected_set:
            for nid in line.get("nodes", []):
                if nid in all_nodes:
                    if _min_distance_to_nodes(all_nodes[nid], node_coords) < 0.05:
                        connected.append(line["id"])
                        connected_set.add(line["id"])
                        break

    return connected


def _bfs_trace(
    client: OverpassClient,
    start_line_id: int,
    traced_lines: set[int],
    substation: Substation,
    max_depth: int,
) -> list[Connection]:
    """BFS through the power network starting from a line to find plants."""
    plants_found: list[Connection] = []
    queue: deque[int] = deque([start_line_id])
    traced_lines.add(start_line_id)

    depth = 0

    while queue and depth < max_depth:
        batch_size = len(queue)
        depth += 1
        batch_ids = [queue.popleft() for _ in range(batch_size)]

        line_list = ",".join(map(str, batch_ids))
        query = f"""
        [out:json][timeout:180];
        (
          way(id:{line_list});
          node(w);
          way(bn);
          relation(bn);
          >;
        );
        out body;
        """
        data = client.query(query)
        if not data:
            continue

        for elem in data["elements"]:
            tags = elem.get("tags", {})
            power = tags.get("power")
            etype = elem.get("type")

            if power == "plant":
                plant = Plant.from_osm_element(elem)
                dist = _distance_or_zero(plant, substation)
                method = "line_trace" if depth <= 1 else "network_bfs"
                plants_found.append(
                    Connection(
                        plant=plant,
                        substation=substation,
                        distance_km=dist,
                        method=method,
                        trace_depth=depth,
                    )
                )
                logger.info("    Trace depth %d: %s", depth, plant.name)

            elif etype == "way" and power in ("line", "minor_line", "cable"):
                if elem["id"] not in traced_lines:
                    traced_lines.add(elem["id"])
                    queue.append(elem["id"])

            elif etype == "way" and power == "substation":
                # Intermediate substation — add its connected lines to the queue
                sub_nodes = set(elem.get("nodes", []))
                for other in data["elements"]:
                    if (
                        other.get("type") == "way"
                        and other.get("tags", {}).get("power") in ("line", "minor_line", "cable")
                        and set(other.get("nodes", [])) & sub_nodes
                        and other["id"] not in traced_lines
                    ):
                        traced_lines.add(other["id"])
                        queue.append(other["id"])

        time.sleep(0.3)

    return plants_found


# ── Method 3: Proximity ───────────────────────────────────────────────

def _find_nearby_plants(
    client: OverpassClient,
    sub_info: dict,
    substation: Substation,
    radius_km: float,
) -> list[Connection]:
    """Find plants within radius of the substation center."""
    center = sub_info["center"]
    if not center:
        return []

    radius_m = int(radius_km * 1000)
    query = f"""
    [out:json][timeout:120];
    (
      way["power"="plant"](around:{radius_m},{center.lat},{center.lon});
      relation["power"="plant"](around:{radius_m},{center.lat},{center.lon});
      >;
    );
    out body;
    """
    data = client.query(query)
    if not data:
        return []

    connections: list[Connection] = []
    for elem in data["elements"]:
        if elem.get("tags", {}).get("power") != "plant":
            continue

        plant = Plant.from_osm_element(elem)
        dist = _distance_or_zero(plant, substation)

        if dist < 3:
            likelihood = "likely"
        else:
            likelihood = "possible"

        connections.append(
            Connection(
                plant=plant,
                substation=substation,
                distance_km=dist,
                method="proximity",
                likelihood=likelihood,
            )
        )
        logger.info("  Nearby: %s (%.1f km) - %s", plant.name, dist, likelihood)

    return connections


# ── Helpers ────────────────────────────────────────────────────────────

def _distance_or_zero(plant: Plant, substation: Substation) -> float:
    if plant.coords and substation.coords:
        return round(
            haversine_km(
                plant.coords.lat, plant.coords.lon,
                substation.coords.lat, substation.coords.lon,
            ),
            2,
        )
    return 0.0


def _min_distance_to_nodes(node: dict, target_nodes: list[dict]) -> float:
    """Min distance from a node to a list of node dicts, in km."""
    if "lat" not in node or "lon" not in node:
        return float("inf")
    min_d = float("inf")
    for tn in target_nodes:
        if "lat" in tn and "lon" in tn:
            d = haversine_km(node["lat"], node["lon"], tn["lat"], tn["lon"])
            if d < min_d:
                min_d = d
    return min_d


METHOD_PRIORITY = {
    "substation_member": 1,
    "line_trace": 2,
    "network_bfs": 3,
    "proximity": 4,
}


def _deduplicate(connections: list[Connection]) -> list[Connection]:
    """Keep highest-priority method per plant, then shortest trace depth."""
    best: dict[tuple[int, str], Connection] = {}

    for conn in connections:
        key = (conn.plant.osm_id, conn.plant.osm_type)
        if key not in best:
            best[key] = conn
        else:
            existing = best[key]
            ep = METHOD_PRIORITY.get(existing.method, 99)
            np = METHOD_PRIORITY.get(conn.method, 99)
            if np < ep:
                best[key] = conn
            elif np == ep and conn.method in ("line_trace", "network_bfs"):
                if (conn.trace_depth or 999) < (existing.trace_depth or 999):
                    best[key] = conn

    return list(best.values())
