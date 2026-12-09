# Copyright 2026 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
OpenLineage lineage store for Feast.

Provides CRUD operations for OpenLineage events, jobs, datasets, runs,
and lineage edges using SQLAlchemy Core, consistent with Feast's SQL registry.
"""

import json
import logging
import time
from typing import Any, Dict, List, Optional

from sqlalchemy import create_engine, func, or_, select
from sqlalchemy.engine import Engine

from feast.openlineage.models import OL_TABLES, ol_metadata

logger = logging.getLogger(__name__)


class OpenLineageStore:
    """
    Storage layer for OpenLineage lineage data.

    Stores events, jobs, datasets, runs, and lineage graph edges
    in PostgreSQL (or SQLite for dev/testing).
    """

    def __init__(
        self, engine: Optional[Engine] = None, connection_string: Optional[str] = None
    ):
        if engine:
            self._engine = engine
        elif connection_string:
            self._engine = create_engine(connection_string)
        else:
            raise ValueError("Either engine or connection_string must be provided")

    def initialize(self):
        ol_metadata.create_all(self._engine)
        self._migrate_schema()
        logger.info("OpenLineage store tables created/verified")

    def _migrate_schema(self):
        """Add columns introduced after the initial schema.

        ``create_all`` only creates missing *tables*; it does not add
        columns to tables that already exist.  This method inspects the
        live schema and issues ``ALTER TABLE … ADD COLUMN`` for any
        missing columns so that upgrades are non-destructive.
        """
        from sqlalchemy import inspect as sa_inspect
        from sqlalchemy import text

        inspector = sa_inspect(self._engine)

        migrations: List[tuple] = [
            # (table_name, column_name, column_type_sql)
            ("openlineage_datasets", "owner_name", "VARCHAR(512)"),
            ("openlineage_datasets", "owner_type", "VARCHAR(100)"),
            ("openlineage_datasets", "lifecycle_state", "VARCHAR(50)"),
            ("openlineage_datasets", "current_version", "INTEGER"),
            ("openlineage_runs", "parent_run_id", "VARCHAR(255)"),
            ("openlineage_runs", "root_run_id", "VARCHAR(255)"),
        ]

        for table_name, col_name, col_type in migrations:
            if not inspector.has_table(table_name):
                continue
            existing_cols = {c["name"] for c in inspector.get_columns(table_name)}
            if col_name not in existing_cols:
                try:
                    with self._engine.begin() as conn:
                        conn.execute(
                            text(
                                f"ALTER TABLE {table_name} "
                                f"ADD COLUMN {col_name} {col_type}"
                            )
                        )
                    logger.info(f"Migrated: added {col_name} to {table_name}")
                except Exception as e:
                    logger.warning(
                        f"Migration skipped for {table_name}.{col_name}: {e}"
                    )

    @property
    def engine(self) -> Engine:
        return self._engine

    def store_event(self, event_id: str, event_data: Dict[str, Any]):
        now = int(time.time() * 1000)

        event_type = _classify_event_type(event_data)

        job = event_data.get("job", {})
        run = event_data.get("run", {})
        dataset = event_data.get("dataset", {})

        if job:
            ns = job.get("namespace", "")
            name = job.get("name", "")
        elif dataset:
            ns = dataset.get("namespace", "")
            name = dataset.get("name", "")
        else:
            ns = ""
            name = ""

        row = {
            "event_id": event_id,
            "event_type": event_type,
            "event_time": _parse_timestamp(event_data.get("eventTime", "")),
            "producer": event_data.get("producer"),
            "job_namespace": ns,
            "job_name": name,
            "run_id": run.get("runId") if run else None,
            "event_json": json.dumps(event_data),
            "created_at": now,
        }

        tbl = OL_TABLES["events"]
        with self._engine.begin() as conn:
            conn.execute(tbl.insert().values(**row))

    def upsert_job(
        self,
        namespace: str,
        name: str,
        job_data: Dict[str, Any],
        producer: Optional[str] = None,
    ):
        now = int(time.time() * 1000)
        facets = job_data.get("facets", {})
        job_type = None
        # Prefer Feast semantic kind over generic OL jobType processingType.
        if "feast_jobKind" in facets:
            kind = facets["feast_jobKind"]
            if isinstance(kind, dict):
                job_type = kind.get("kind")
        if not job_type and "jobType" in facets:
            jt = facets["jobType"]
            job_type = jt.get("processingType", jt.get("integration"))

        description = None
        if "documentation" in facets:
            description = facets["documentation"].get("description")

        tbl = OL_TABLES["jobs"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.job_namespace == namespace,
                    tbl.c.job_name == name,
                )
            ).first()

            if existing:
                update_vals = {
                    "job_type": job_type or existing.job_type,
                    "description": description or existing.description,
                    "facets_json": json.dumps(facets)
                    if facets
                    else existing.facets_json,
                    "updated_at": now,
                }
                if producer:
                    update_vals["producer"] = producer
                conn.execute(
                    tbl.update()
                    .where(tbl.c.job_namespace == namespace, tbl.c.job_name == name)
                    .values(**update_vals)
                )
            else:
                conn.execute(
                    tbl.insert().values(
                        job_namespace=namespace,
                        job_name=name,
                        job_type=job_type,
                        producer=producer,
                        description=description,
                        facets_json=json.dumps(facets) if facets else None,
                        updated_at=now,
                    )
                )

    def upsert_dataset(
        self,
        namespace: str,
        name: str,
        facets: Optional[Dict[str, Any]] = None,
        feast_mapping: Optional[Dict[str, str]] = None,
        producer: Optional[str] = None,
    ):
        now = int(time.time() * 1000)
        facets = facets or {}

        schema_json = None
        if "schema" in facets:
            schema_json = json.dumps(facets["schema"])

        description = None
        if "documentation" in facets:
            description = facets["documentation"].get("description")

        source_type = None
        if "dataSource" in facets:
            source_type = facets["dataSource"].get("name")

        # Extract ownership facet (first owner as primary)
        owner_name = None
        owner_type = None
        ownership = facets.get("ownership", {})
        if isinstance(ownership, dict):
            owners = ownership.get("owners", [])
            if owners and isinstance(owners, list) and len(owners) > 0:
                owner_name = owners[0].get("name")
                owner_type = owners[0].get("type")

        # Extract lifecycle state
        lifecycle_state = None
        lsc = facets.get("lifecycleStateChange", {})
        if isinstance(lsc, dict) and lsc.get("lifecycleStateChange"):
            lifecycle_state = lsc["lifecycleStateChange"]

        feast_obj_type = feast_mapping.get("type") if feast_mapping else None
        feast_obj_name = feast_mapping.get("name") if feast_mapping else None
        feast_project = feast_mapping.get("project") if feast_mapping else None

        tbl = OL_TABLES["datasets"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == namespace,
                    tbl.c.dataset_name == name,
                )
            ).first()

            values: Dict[str, Any] = {
                "updated_at": now,
            }
            if producer:
                values["producer"] = producer

            # Preserve richer metadata when a later event (e.g. materialize)
            # re-touches the dataset without facets.
            if facets:
                values["facets_json"] = json.dumps(facets)
                if source_type is not None:
                    values["source_type"] = source_type
                if description is not None:
                    values["description"] = description
                if schema_json is not None:
                    values["schema_json"] = schema_json
            elif not existing:
                values["facets_json"] = None
                values["source_type"] = source_type
                values["description"] = description
                values["schema_json"] = schema_json

            if owner_name:
                values["owner_name"] = owner_name
                values["owner_type"] = owner_type
            if lifecycle_state:
                values["lifecycle_state"] = lifecycle_state

            if feast_obj_type and feast_obj_type != "unknown":
                values["feast_object_type"] = feast_obj_type
                if feast_obj_name:
                    values["feast_object_name"] = feast_obj_name
                if feast_project:
                    values["feast_project"] = feast_project
            elif not existing:
                # First sighting with no resolvable Feast type
                values["feast_object_type"] = feast_obj_type
                values["feast_object_name"] = feast_obj_name
                values["feast_project"] = feast_project

            if existing:
                conn.execute(
                    tbl.update()
                    .where(
                        tbl.c.dataset_namespace == namespace,
                        tbl.c.dataset_name == name,
                    )
                    .values(**values)
                )
            else:
                values["dataset_namespace"] = namespace
                values["dataset_name"] = name
                conn.execute(tbl.insert().values(**values))

        # Persist all owners from OwnershipDatasetFacet
        if isinstance(ownership, dict):
            owners = ownership.get("owners", [])
            if owners:
                self._upsert_dataset_owners(namespace, name, owners)

    def upsert_run(
        self,
        run_id: str,
        job_namespace: str,
        job_name: str,
        state: str,
        facets: Optional[Dict] = None,
        parent_run_id: Optional[str] = None,
        root_run_id: Optional[str] = None,
    ):
        now = int(time.time() * 1000)
        tbl = OL_TABLES["runs"]

        with self._engine.begin() as conn:
            existing = conn.execute(select(tbl).where(tbl.c.run_id == run_id)).first()

            if existing:
                update_vals: Dict[str, Any] = {"state": state, "updated_at": now}
                if state in ("COMPLETE", "FAIL", "ABORT"):
                    update_vals["ended_at"] = now
                if facets:
                    update_vals["facets_json"] = json.dumps(facets)
                if parent_run_id:
                    update_vals["parent_run_id"] = parent_run_id
                if root_run_id:
                    update_vals["root_run_id"] = root_run_id
                conn.execute(
                    tbl.update().where(tbl.c.run_id == run_id).values(**update_vals)
                )
            else:
                conn.execute(
                    tbl.insert().values(
                        run_id=run_id,
                        job_namespace=job_namespace,
                        job_name=job_name,
                        state=state,
                        started_at=now if state == "START" else None,
                        ended_at=now
                        if state in ("COMPLETE", "FAIL", "ABORT")
                        else None,
                        facets_json=json.dumps(facets) if facets else None,
                        parent_run_id=parent_run_id,
                        root_run_id=root_run_id,
                        updated_at=now,
                    )
                )

            tbl_jobs = OL_TABLES["jobs"]
            conn.execute(
                tbl_jobs.update()
                .where(
                    tbl_jobs.c.job_namespace == job_namespace,
                    tbl_jobs.c.job_name == job_name,
                )
                .values(latest_run_id=run_id, updated_at=now)
            )

    def store_run_io(
        self,
        run_id: str,
        dataset_namespace: str,
        dataset_name: str,
        io_type: str,
        facets: Optional[Dict] = None,
    ):
        tbl = OL_TABLES["run_io"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.run_id == run_id,
                    tbl.c.dataset_namespace == dataset_namespace,
                    tbl.c.dataset_name == dataset_name,
                    tbl.c.io_type == io_type,
                )
            ).first()

            if not existing:
                conn.execute(
                    tbl.insert().values(
                        run_id=run_id,
                        dataset_namespace=dataset_namespace,
                        dataset_name=dataset_name,
                        io_type=io_type,
                        facets_json=json.dumps(facets) if facets else None,
                    )
                )

    def upsert_lineage_edge(
        self,
        source_type: str,
        source_namespace: str,
        source_name: str,
        target_type: str,
        target_namespace: str,
        target_name: str,
        edge_type: Optional[str] = None,
    ):
        now = int(time.time() * 1000)
        tbl = OL_TABLES["lineage_edges"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.source_type == source_type,
                    tbl.c.source_namespace == source_namespace,
                    tbl.c.source_name == source_name,
                    tbl.c.target_type == target_type,
                    tbl.c.target_namespace == target_namespace,
                    tbl.c.target_name == target_name,
                )
            ).first()

            if existing:
                conn.execute(
                    tbl.update()
                    .where(
                        tbl.c.source_type == source_type,
                        tbl.c.source_namespace == source_namespace,
                        tbl.c.source_name == source_name,
                        tbl.c.target_type == target_type,
                        tbl.c.target_namespace == target_namespace,
                        tbl.c.target_name == target_name,
                    )
                    .values(edge_type=edge_type, updated_at=now)
                )
            else:
                conn.execute(
                    tbl.insert().values(
                        source_type=source_type,
                        source_namespace=source_namespace,
                        source_name=source_name,
                        target_type=target_type,
                        target_namespace=target_namespace,
                        target_name=target_name,
                        edge_type=edge_type,
                        updated_at=now,
                    )
                )

    # ── Query methods ──

    def get_events(
        self,
        namespace: Optional[str] = None,
        job_name: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
        namespaces: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        tbl = OL_TABLES["events"]
        query = (
            select(tbl).order_by(tbl.c.event_time.desc()).limit(limit).offset(offset)
        )

        if namespace:
            query = query.where(tbl.c.job_namespace == namespace)
        elif namespaces is not None:
            query = query.where(tbl.c.job_namespace.in_(namespaces))
        if job_name:
            query = query.where(tbl.c.job_name == job_name)

        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(row._mapping) for row in rows]

    def count_events(
        self,
        namespace: Optional[str] = None,
        job_name: Optional[str] = None,
        namespaces: Optional[List[str]] = None,
    ) -> int:
        tbl = OL_TABLES["events"]
        query = select(func.count()).select_from(tbl)
        if namespace:
            query = query.where(tbl.c.job_namespace == namespace)
        elif namespaces is not None:
            query = query.where(tbl.c.job_namespace.in_(namespaces))
        if job_name:
            query = query.where(tbl.c.job_name == job_name)
        with self._engine.connect() as conn:
            return conn.execute(query).scalar() or 0

    @staticmethod
    def _apply_job_filters(
        query,
        tbl,
        namespaces: Optional[List[str]],
        search: Optional[str],
        exclude_unknown: bool,
    ):
        """Apply namespace, search, and hidden-job filters shared by
        ``get_jobs`` and ``count_jobs`` so a paginated listing and its total
        are computed over the same rows."""
        if namespaces is not None:
            query = query.where(tbl.c.job_namespace.in_(namespaces))
        if exclude_unknown:
            # Spark OpenLineage emits a bootstrap START with job name "unknown"
            # before spark.app.name resolves; hide those stub jobs.
            query = query.where(func.lower(tbl.c.job_name) != "unknown")
        if search:
            like = f"%{search.lower()}%"
            query = query.where(
                or_(
                    func.lower(tbl.c.job_name).like(like),
                    func.lower(tbl.c.job_namespace).like(like),
                    func.lower(func.coalesce(tbl.c.producer, "")).like(like),
                    func.lower(func.coalesce(tbl.c.job_type, "")).like(like),
                )
            )
        return query

    def get_jobs(
        self,
        namespaces: Optional[List[str]] = None,
        limit: int = 0,
        offset: int = 0,
        search: Optional[str] = None,
        exclude_unknown: bool = False,
    ) -> List[Dict[str, Any]]:
        tbl = OL_TABLES["jobs"]
        query = select(tbl).order_by(tbl.c.updated_at.desc())
        query = self._apply_job_filters(query, tbl, namespaces, search, exclude_unknown)
        if limit > 0:
            query = query.limit(limit).offset(offset)

        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(row._mapping) for row in rows]

    def count_jobs(
        self,
        namespaces: Optional[List[str]] = None,
        search: Optional[str] = None,
        exclude_unknown: bool = False,
    ) -> int:
        tbl = OL_TABLES["jobs"]
        query = select(func.count()).select_from(tbl)
        query = self._apply_job_filters(query, tbl, namespaces, search, exclude_unknown)
        with self._engine.connect() as conn:
            return conn.execute(query).scalar() or 0

    def get_datasets(
        self,
        namespaces: Optional[List[str]] = None,
        limit: int = 0,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        tbl = OL_TABLES["datasets"]
        query = select(tbl).order_by(tbl.c.updated_at.desc())
        if namespaces is not None:
            query = query.where(tbl.c.dataset_namespace.in_(namespaces))
        if limit > 0:
            query = query.limit(limit).offset(offset)

        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(row._mapping) for row in rows]

    def count_datasets(self, namespaces: Optional[List[str]] = None) -> int:
        tbl = OL_TABLES["datasets"]
        query = select(func.count()).select_from(tbl)
        if namespaces is not None:
            query = query.where(tbl.c.dataset_namespace.in_(namespaces))
        with self._engine.connect() as conn:
            return conn.execute(query).scalar() or 0

    def get_lineage_graph(
        self,
        node_type: str,
        namespace: str,
        name: str,
        depth: int = 10,
        direction: str = "both",
        allowed_namespaces: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        Get the lineage graph for a node, traversing upstream and/or downstream.

        Returns a dict with 'nodes' and 'edges' suitable for UI rendering.
        """
        nodes: Dict[str, Dict[str, Any]] = {}
        edges: List[Dict[str, Any]] = []

        tbl = OL_TABLES["lineage_edges"]

        with self._engine.connect() as conn:
            if direction in ("both", "downstream"):
                self._traverse(
                    conn,
                    tbl,
                    node_type,
                    namespace,
                    name,
                    depth,
                    "downstream",
                    nodes,
                    edges,
                    allowed_namespaces,
                )
            if direction in ("both", "upstream"):
                self._traverse(
                    conn,
                    tbl,
                    node_type,
                    namespace,
                    name,
                    depth,
                    "upstream",
                    nodes,
                    edges,
                    allowed_namespaces,
                )

        root_key = f"{node_type}:{namespace}:{name}"
        if root_key not in nodes:
            nodes[root_key] = {
                "type": node_type,
                "namespace": namespace,
                "name": name,
            }

        return {
            "nodes": list(nodes.values()),
            "edges": edges,
        }

    def _traverse(
        self,
        conn,
        tbl,
        node_type: str,
        namespace: str,
        name: str,
        depth: int,
        direction: str,
        nodes: Dict[str, Dict],
        edges: List[Dict],
        allowed_namespaces: Optional[List[str]],
    ):
        visited = set()
        queue = [(node_type, namespace, name, 0)]

        while queue:
            n_type, n_ns, n_name, d = queue.pop(0)
            key = f"{n_type}:{n_ns}:{n_name}"

            if key in visited or d > depth:
                continue
            visited.add(key)

            if direction == "downstream":
                query = select(tbl).where(
                    tbl.c.source_type == n_type,
                    tbl.c.source_namespace == n_ns,
                    tbl.c.source_name == n_name,
                )
            else:
                query = select(tbl).where(
                    tbl.c.target_type == n_type,
                    tbl.c.target_namespace == n_ns,
                    tbl.c.target_name == n_name,
                )

            rows = conn.execute(query).fetchall()
            for row in rows:
                r = row._mapping
                src_key = (
                    f"{r['source_type']}:{r['source_namespace']}:{r['source_name']}"
                )
                tgt_key = (
                    f"{r['target_type']}:{r['target_namespace']}:{r['target_name']}"
                )

                if allowed_namespaces is not None:
                    if (
                        r["source_namespace"] not in allowed_namespaces
                        or r["target_namespace"] not in allowed_namespaces
                    ):
                        continue

                edge = {
                    "source_type": r["source_type"],
                    "source_namespace": r["source_namespace"],
                    "source_name": r["source_name"],
                    "target_type": r["target_type"],
                    "target_namespace": r["target_namespace"],
                    "target_name": r["target_name"],
                    "edge_type": r.get("edge_type"),
                }
                if edge not in edges:
                    edges.append(edge)

                for node_key, nt, ns, nn in [
                    (
                        src_key,
                        r["source_type"],
                        r["source_namespace"],
                        r["source_name"],
                    ),
                    (
                        tgt_key,
                        r["target_type"],
                        r["target_namespace"],
                        r["target_name"],
                    ),
                ]:
                    if node_key not in nodes:
                        nodes[node_key] = {
                            "type": nt,
                            "namespace": ns,
                            "name": nn,
                        }

                if direction == "downstream":
                    next_key = tgt_key
                    next_type = r["target_type"]
                    next_ns = r["target_namespace"]
                    next_name = r["target_name"]
                else:
                    next_key = src_key
                    next_type = r["source_type"]
                    next_ns = r["source_namespace"]
                    next_name = r["source_name"]

                if next_key not in visited:
                    queue.append((next_type, next_ns, next_name, d + 1))

    def upsert_dataset_symlink(
        self,
        dataset_namespace: str,
        dataset_name: str,
        linked_namespace: str,
        linked_name: str,
        link_type: str = "symlink",
    ):
        """Store a symlink between two dataset identifiers (bidirectional lookup)."""
        now = int(time.time() * 1000)
        tbl = OL_TABLES["dataset_symlinks"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == dataset_namespace,
                    tbl.c.dataset_name == dataset_name,
                    tbl.c.linked_namespace == linked_namespace,
                    tbl.c.linked_name == linked_name,
                )
            ).first()
            if existing:
                conn.execute(
                    tbl.update()
                    .where(
                        tbl.c.dataset_namespace == dataset_namespace,
                        tbl.c.dataset_name == dataset_name,
                        tbl.c.linked_namespace == linked_namespace,
                        tbl.c.linked_name == linked_name,
                    )
                    .values(link_type=link_type, updated_at=now)
                )
            else:
                conn.execute(
                    tbl.insert().values(
                        dataset_namespace=dataset_namespace,
                        dataset_name=dataset_name,
                        linked_namespace=linked_namespace,
                        linked_name=linked_name,
                        link_type=link_type,
                        updated_at=now,
                    )
                )

    def get_dataset_aliases(self, namespace: str, name: str) -> List[Dict[str, str]]:
        """Get all known aliases for a dataset (both directions)."""
        tbl = OL_TABLES["dataset_symlinks"]
        results = []
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == namespace,
                    tbl.c.dataset_name == name,
                )
            ).fetchall()
            for r in rows:
                results.append(
                    {
                        "namespace": r._mapping["linked_namespace"],
                        "name": r._mapping["linked_name"],
                        "link_type": r._mapping["link_type"],
                    }
                )

            rows = conn.execute(
                select(tbl).where(
                    tbl.c.linked_namespace == namespace,
                    tbl.c.linked_name == name,
                )
            ).fetchall()
            for r in rows:
                results.append(
                    {
                        "namespace": r._mapping["dataset_namespace"],
                        "name": r._mapping["dataset_name"],
                        "link_type": r._mapping["link_type"],
                    }
                )
        return results

    def find_datasets_by_uri(self, uri: str) -> List[Dict[str, str]]:
        """Find all datasets whose dataSource facet contains the given URI."""
        tbl = OL_TABLES["datasets"]
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(
                    tbl.c.dataset_namespace, tbl.c.dataset_name, tbl.c.facets_json
                ).where(tbl.c.facets_json.isnot(None))
            ).fetchall()

            matches = []
            for r in rows:
                try:
                    facets = json.loads(r._mapping["facets_json"])
                    ds_uri = facets.get("dataSource", {}).get("uri", "")
                    if ds_uri and ds_uri == uri:
                        matches.append(
                            {
                                "namespace": r._mapping["dataset_namespace"],
                                "name": r._mapping["dataset_name"],
                            }
                        )
                except (json.JSONDecodeError, AttributeError):
                    pass
            return matches

    def get_all_symlinks(self) -> List[Dict[str, Any]]:
        """Get all dataset symlinks."""
        tbl = OL_TABLES["dataset_symlinks"]
        with self._engine.connect() as conn:
            rows = conn.execute(select(tbl)).fetchall()
            return [dict(r._mapping) for r in rows]

    # ── Dataset versioning ──

    _VERSION_MAX_RETRIES = 3

    def create_dataset_version(
        self,
        namespace: str,
        name: str,
        run_id: Optional[str] = None,
        schema_json: Optional[str] = None,
        facets_json: Optional[str] = None,
    ) -> int:
        """Create a new version snapshot for a dataset.

        Uses optimistic locking with retry: if two concurrent workers
        read the same max-version and collide on the unique constraint,
        the loser retries with the updated max.

        Returns the new version number.
        """
        now = int(time.time() * 1000)
        tbl = OL_TABLES["dataset_versions"]
        tbl_ds = OL_TABLES["datasets"]

        for attempt in range(self._VERSION_MAX_RETRIES):
            try:
                with self._engine.begin() as conn:
                    max_ver = conn.execute(
                        select(func.max(tbl.c.version)).where(
                            tbl.c.dataset_namespace == namespace,
                            tbl.c.dataset_name == name,
                        )
                    ).scalar()
                    new_version = (max_ver or 0) + 1

                    conn.execute(
                        tbl.insert().values(
                            dataset_namespace=namespace,
                            dataset_name=name,
                            version=new_version,
                            created_by_run_id=run_id,
                            schema_json=schema_json,
                            facets_json=facets_json,
                            created_at=now,
                        )
                    )

                    conn.execute(
                        tbl_ds.update()
                        .where(
                            tbl_ds.c.dataset_namespace == namespace,
                            tbl_ds.c.dataset_name == name,
                        )
                        .values(current_version=new_version, updated_at=now)
                    )

                return new_version
            except Exception as e:
                if attempt < self._VERSION_MAX_RETRIES - 1 and (
                    "unique" in str(e).lower()
                    or "duplicate" in str(e).lower()
                    or "constraint" in str(e).lower()
                ):
                    logger.info(
                        f"Version conflict for {namespace}/{name}, "
                        f"retrying ({attempt + 1}/{self._VERSION_MAX_RETRIES})"
                    )
                    continue
                raise

        raise RuntimeError(
            f"Failed to create version for {namespace}/{name} "
            f"after {self._VERSION_MAX_RETRIES} attempts"
        )

    def get_dataset_versions(
        self,
        namespace: str,
        name: str,
        limit: int = 50,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Get version history for a dataset."""
        tbl = OL_TABLES["dataset_versions"]
        query = (
            select(tbl)
            .where(
                tbl.c.dataset_namespace == namespace,
                tbl.c.dataset_name == name,
            )
            .order_by(tbl.c.version.desc())
            .limit(limit)
            .offset(offset)
        )
        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(r._mapping) for r in rows]

    def count_dataset_versions(self, namespace: str, name: str) -> int:
        """Return the total number of versions for a dataset."""
        tbl = OL_TABLES["dataset_versions"]
        with self._engine.connect() as conn:
            return (
                conn.execute(
                    select(func.count())
                    .select_from(tbl)
                    .where(
                        tbl.c.dataset_namespace == namespace,
                        tbl.c.dataset_name == name,
                    )
                ).scalar()
                or 0
            )

    def get_dataset_version(
        self,
        namespace: str,
        name: str,
        version: int,
    ) -> Optional[Dict[str, Any]]:
        """Get a specific dataset version."""
        tbl = OL_TABLES["dataset_versions"]
        with self._engine.connect() as conn:
            row = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == namespace,
                    tbl.c.dataset_name == name,
                    tbl.c.version == version,
                )
            ).first()
            return dict(row._mapping) if row else None

    # ── Column-level lineage ──

    def upsert_column_lineage(
        self,
        dataset_namespace: str,
        dataset_name: str,
        output_field: str,
        input_namespace: str,
        input_name: str,
        input_field: str,
        transformation_type: Optional[str] = None,
        transformation_description: Optional[str] = None,
        transformations_json: Optional[str] = None,
        run_id: Optional[str] = None,
    ):
        """Store a column-level lineage mapping.

        ``transformation_type`` and ``transformation_description`` hold
        the primary (first) transformation for quick filtering.
        ``transformations_json`` stores the full list so no detail is lost.
        """
        now = int(time.time() * 1000)
        tbl = OL_TABLES["column_lineage"]
        with self._engine.begin() as conn:
            existing = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == dataset_namespace,
                    tbl.c.dataset_name == dataset_name,
                    tbl.c.output_field == output_field,
                    tbl.c.input_namespace == input_namespace,
                    tbl.c.input_name == input_name,
                    tbl.c.input_field == input_field,
                )
            ).first()

            if existing:
                conn.execute(
                    tbl.update()
                    .where(
                        tbl.c.dataset_namespace == dataset_namespace,
                        tbl.c.dataset_name == dataset_name,
                        tbl.c.output_field == output_field,
                        tbl.c.input_namespace == input_namespace,
                        tbl.c.input_name == input_name,
                        tbl.c.input_field == input_field,
                    )
                    .values(
                        transformation_type=transformation_type,
                        transformation_description=transformation_description,
                        transformations_json=transformations_json,
                        run_id=run_id,
                        updated_at=now,
                    )
                )
            else:
                conn.execute(
                    tbl.insert().values(
                        dataset_namespace=dataset_namespace,
                        dataset_name=dataset_name,
                        output_field=output_field,
                        input_namespace=input_namespace,
                        input_name=input_name,
                        input_field=input_field,
                        transformation_type=transformation_type,
                        transformation_description=transformation_description,
                        transformations_json=transformations_json,
                        run_id=run_id,
                        updated_at=now,
                    )
                )

    def get_column_lineage(
        self,
        namespace: str,
        name: str,
        direction: str = "both",
    ) -> List[Dict[str, Any]]:
        """Get column-level lineage for a dataset.

        direction: "upstream" (inputs to this dataset), "downstream"
            (where this dataset's fields go), or "both".
        """
        tbl = OL_TABLES["column_lineage"]
        results = []

        with self._engine.connect() as conn:
            if direction in ("both", "upstream"):
                rows = conn.execute(
                    select(tbl).where(
                        tbl.c.dataset_namespace == namespace,
                        tbl.c.dataset_name == name,
                    )
                ).fetchall()
                for r in rows:
                    entry = dict(r._mapping)
                    entry["direction"] = "upstream"
                    results.append(entry)

            if direction in ("both", "downstream"):
                rows = conn.execute(
                    select(tbl).where(
                        tbl.c.input_namespace == namespace,
                        tbl.c.input_name == name,
                    )
                ).fetchall()
                for r in rows:
                    entry = dict(r._mapping)
                    entry["direction"] = "downstream"
                    results.append(entry)

        return results

    # ── Dataset ownership ──

    def _upsert_dataset_owners(
        self,
        namespace: str,
        name: str,
        owners: List[Dict[str, str]],
    ):
        """Persist all owners from an OwnershipDatasetFacet."""
        now = int(time.time() * 1000)
        tbl = OL_TABLES["dataset_ownership"]

        with self._engine.begin() as conn:
            for owner in owners:
                o_name = owner.get("name", "")
                o_type = owner.get("type", "")
                if not o_name:
                    continue

                existing = conn.execute(
                    select(tbl).where(
                        tbl.c.dataset_namespace == namespace,
                        tbl.c.dataset_name == name,
                        tbl.c.owner_name == o_name,
                    )
                ).first()

                if existing:
                    conn.execute(
                        tbl.update()
                        .where(
                            tbl.c.dataset_namespace == namespace,
                            tbl.c.dataset_name == name,
                            tbl.c.owner_name == o_name,
                        )
                        .values(owner_type=o_type, updated_at=now)
                    )
                else:
                    conn.execute(
                        tbl.insert().values(
                            dataset_namespace=namespace,
                            dataset_name=name,
                            owner_name=o_name,
                            owner_type=o_type,
                            updated_at=now,
                        )
                    )

    def get_dataset_owners(
        self,
        namespace: str,
        name: str,
    ) -> List[Dict[str, str]]:
        """Get all owners for a dataset."""
        tbl = OL_TABLES["dataset_ownership"]
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(tbl).where(
                    tbl.c.dataset_namespace == namespace,
                    tbl.c.dataset_name == name,
                )
            ).fetchall()
            return [
                {"name": r._mapping["owner_name"], "type": r._mapping["owner_type"]}
                for r in rows
            ]

    # ── Execution hierarchy ──

    def get_child_runs(
        self,
        parent_run_id: str,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Get all child runs of a given parent run."""
        tbl = OL_TABLES["runs"]
        with self._engine.connect() as conn:
            rows = conn.execute(
                select(tbl)
                .where(tbl.c.parent_run_id == parent_run_id)
                .order_by(tbl.c.updated_at.desc())
                .limit(limit)
            ).fetchall()
            return [dict(r._mapping) for r in rows]

    def get_run_tree(self, run_id: str) -> List[Dict[str, Any]]:
        """Get all runs in an execution tree (sharing the same root).

        If *run_id* is a child run, its ``root_run_id`` is resolved
        first so the entire tree is returned, not just the child.
        """
        tbl = OL_TABLES["runs"]
        with self._engine.connect() as conn:
            # Resolve the actual root: if the given run has a root_run_id,
            # use that; otherwise treat the given run as the root itself.
            row = conn.execute(
                select(tbl.c.root_run_id).where(tbl.c.run_id == run_id)
            ).first()
            resolved_root = (
                row._mapping["root_run_id"]
                if row and row._mapping.get("root_run_id")
                else run_id
            )

            rows = conn.execute(
                select(tbl)
                .where(
                    (tbl.c.root_run_id == resolved_root)
                    | (tbl.c.run_id == resolved_root)
                )
                .order_by(tbl.c.started_at.asc().nulls_last())
            ).fetchall()
            return [dict(r._mapping) for r in rows]

    # ── Assurance level (computed) ──

    def compute_assurance_level(
        self,
        namespace: str,
        name: str,
    ) -> Dict[str, Any]:
        """Compute the assurance level for a dataset based on facet presence.

        Levels (cumulative):
          - Linked: dataset is in the lineage graph
          - Observed: has source evidence (dataSource URI, ETag, hash, etc.)
          - Reproducible: inputs+outputs have immutable identifiers or
            version snapshots sufficient to reconstruct the run
        """
        tbl_ds = OL_TABLES["datasets"]
        tbl_ver = OL_TABLES["dataset_versions"]
        tbl_edges = OL_TABLES["lineage_edges"]

        result: Dict[str, Any] = {
            "namespace": namespace,
            "name": name,
            "level": "none",
            "details": {},
        }

        with self._engine.connect() as conn:
            ds_row = conn.execute(
                select(tbl_ds).where(
                    tbl_ds.c.dataset_namespace == namespace,
                    tbl_ds.c.dataset_name == name,
                )
            ).first()
            if not ds_row:
                return result

            # Level 1: Linked — exists in the graph
            has_edges = conn.execute(
                select(func.count())
                .select_from(tbl_edges)
                .where(
                    (
                        (tbl_edges.c.source_namespace == namespace)
                        & (tbl_edges.c.source_name == name)
                    )
                    | (
                        (tbl_edges.c.target_namespace == namespace)
                        & (tbl_edges.c.target_name == name)
                    )
                )
            ).scalar()

            if has_edges and has_edges > 0:
                result["level"] = "linked"
                result["details"]["edge_count"] = has_edges
            else:
                return result

            # Level 2: Observed — has source evidence
            facets = _safe_parse_json(ds_row._mapping.get("facets_json"))
            has_source_evidence = False
            evidence_indicators = []
            if facets:
                if facets.get("dataSource", {}).get("uri"):
                    has_source_evidence = True
                    evidence_indicators.append("dataSource.uri")
                if facets.get("storage", {}).get("storageLayer"):
                    has_source_evidence = True
                    evidence_indicators.append("storage")
                for key in ("dataQualityMetrics", "dataQualityAssertions"):
                    if key in facets:
                        has_source_evidence = True
                        evidence_indicators.append(key)

            if has_source_evidence:
                result["level"] = "observed"
                result["details"]["evidence"] = evidence_indicators

            # Level 3: Reproducible — has versioned snapshots
            version_count = conn.execute(
                select(func.count())
                .select_from(tbl_ver)
                .where(
                    tbl_ver.c.dataset_namespace == namespace,
                    tbl_ver.c.dataset_name == name,
                )
            ).scalar()

            if version_count and version_count > 0:
                has_schema = ds_row._mapping.get("schema_json") is not None
                if has_source_evidence and has_schema:
                    result["level"] = "reproducible"
                    result["details"]["version_count"] = version_count

        return result

    # ── Cleanup methods ──

    def delete_dataset(self, namespace: str, name: str):
        """Delete a specific dataset and its related edges, runs, and jobs."""
        with self._engine.begin() as conn:
            tbl_edges = OL_TABLES["lineage_edges"]
            conn.execute(
                tbl_edges.delete().where(
                    (
                        (tbl_edges.c.source_namespace == namespace)
                        & (tbl_edges.c.source_name == name)
                    )
                    | (
                        (tbl_edges.c.target_namespace == namespace)
                        & (tbl_edges.c.target_name == name)
                    )
                )
            )

            tbl_sym = OL_TABLES["dataset_symlinks"]
            conn.execute(
                tbl_sym.delete().where(
                    (
                        (tbl_sym.c.dataset_namespace == namespace)
                        & (tbl_sym.c.dataset_name == name)
                    )
                    | (
                        (tbl_sym.c.linked_namespace == namespace)
                        & (tbl_sym.c.linked_name == name)
                    )
                )
            )

            tbl_rio = OL_TABLES["run_io"]
            conn.execute(
                tbl_rio.delete().where(
                    (tbl_rio.c.dataset_namespace == namespace)
                    & (tbl_rio.c.dataset_name == name)
                )
            )

            # Clean extended tables
            tbl_ver = OL_TABLES["dataset_versions"]
            conn.execute(
                tbl_ver.delete().where(
                    (tbl_ver.c.dataset_namespace == namespace)
                    & (tbl_ver.c.dataset_name == name)
                )
            )
            tbl_cl = OL_TABLES["column_lineage"]
            conn.execute(
                tbl_cl.delete().where(
                    (
                        (tbl_cl.c.dataset_namespace == namespace)
                        & (tbl_cl.c.dataset_name == name)
                    )
                    | (
                        (tbl_cl.c.input_namespace == namespace)
                        & (tbl_cl.c.input_name == name)
                    )
                )
            )
            tbl_own = OL_TABLES["dataset_ownership"]
            conn.execute(
                tbl_own.delete().where(
                    (tbl_own.c.dataset_namespace == namespace)
                    & (tbl_own.c.dataset_name == name)
                )
            )

            tbl_ds = OL_TABLES["datasets"]
            conn.execute(
                tbl_ds.delete().where(
                    (tbl_ds.c.dataset_namespace == namespace)
                    & (tbl_ds.c.dataset_name == name)
                )
            )

        logger.info(f"Deleted OL dataset: {namespace}/{name}")

    def delete_job(self, namespace: str, name: str):
        """Delete a specific job and its related runs, events, and edges."""
        with self._engine.begin() as conn:
            tbl_runs = OL_TABLES["runs"]
            run_ids_q = select(tbl_runs.c.run_id).where(
                (tbl_runs.c.job_namespace == namespace) & (tbl_runs.c.job_name == name)
            )
            run_ids = [r[0] for r in conn.execute(run_ids_q).fetchall()]
            if run_ids:
                tbl_rio = OL_TABLES["run_io"]
                conn.execute(tbl_rio.delete().where(tbl_rio.c.run_id.in_(run_ids)))
                conn.execute(tbl_runs.delete().where(tbl_runs.c.run_id.in_(run_ids)))

            tbl_ev = OL_TABLES["events"]
            conn.execute(
                tbl_ev.delete().where(
                    (tbl_ev.c.job_namespace == namespace) & (tbl_ev.c.job_name == name)
                )
            )

            tbl_edges = OL_TABLES["lineage_edges"]
            conn.execute(
                tbl_edges.delete().where(
                    (
                        (tbl_edges.c.source_namespace == namespace)
                        & (tbl_edges.c.source_name == name)
                    )
                    | (
                        (tbl_edges.c.target_namespace == namespace)
                        & (tbl_edges.c.target_name == name)
                    )
                )
            )

            tbl_jobs = OL_TABLES["jobs"]
            conn.execute(
                tbl_jobs.delete().where(
                    (tbl_jobs.c.job_namespace == namespace)
                    & (tbl_jobs.c.job_name == name)
                )
            )

        logger.info(f"Deleted OL job: {namespace}/{name}")

    def purge_all(self):
        """Delete all data from all OpenLineage tables."""
        table_order = [
            "column_lineage",
            "dataset_ownership",
            "dataset_versions",
            "run_io",
            "runs",
            "lineage_edges",
            "dataset_symlinks",
            "events",
            "datasets",
            "jobs",
        ]
        with self._engine.begin() as conn:
            for tbl_name in table_order:
                conn.execute(OL_TABLES[tbl_name].delete())
        logger.info("Purged all OpenLineage data")

    def purge_namespace(self, namespace: str):
        """Delete all data associated with a specific namespace."""
        with self._engine.begin() as conn:
            tbl_runs = OL_TABLES["runs"]
            run_ids_q = select(tbl_runs.c.run_id).where(
                tbl_runs.c.job_namespace == namespace
            )
            run_ids = [r[0] for r in conn.execute(run_ids_q).fetchall()]
            if run_ids:
                tbl_rio = OL_TABLES["run_io"]
                conn.execute(tbl_rio.delete().where(tbl_rio.c.run_id.in_(run_ids)))
                conn.execute(tbl_runs.delete().where(tbl_runs.c.run_id.in_(run_ids)))

            tbl_ev = OL_TABLES["events"]
            conn.execute(tbl_ev.delete().where(tbl_ev.c.job_namespace == namespace))

            tbl_edges = OL_TABLES["lineage_edges"]
            conn.execute(
                tbl_edges.delete().where(
                    (tbl_edges.c.source_namespace == namespace)
                    | (tbl_edges.c.target_namespace == namespace)
                )
            )

            tbl_sym = OL_TABLES["dataset_symlinks"]
            conn.execute(
                tbl_sym.delete().where(
                    (tbl_sym.c.dataset_namespace == namespace)
                    | (tbl_sym.c.linked_namespace == namespace)
                )
            )

            # Purge extended tables for this namespace
            tbl_ver = OL_TABLES["dataset_versions"]
            conn.execute(
                tbl_ver.delete().where(tbl_ver.c.dataset_namespace == namespace)
            )
            tbl_cl = OL_TABLES["column_lineage"]
            conn.execute(
                tbl_cl.delete().where(
                    (tbl_cl.c.dataset_namespace == namespace)
                    | (tbl_cl.c.input_namespace == namespace)
                )
            )
            tbl_own = OL_TABLES["dataset_ownership"]
            conn.execute(
                tbl_own.delete().where(tbl_own.c.dataset_namespace == namespace)
            )

            tbl_ds = OL_TABLES["datasets"]
            conn.execute(tbl_ds.delete().where(tbl_ds.c.dataset_namespace == namespace))

            tbl_jobs = OL_TABLES["jobs"]
            conn.execute(tbl_jobs.delete().where(tbl_jobs.c.job_namespace == namespace))

        logger.info(f"Purged OpenLineage data for namespace: {namespace}")

    # ── Run query methods ──

    def get_runs(
        self,
        job_namespace: Optional[str] = None,
        job_name: Optional[str] = None,
        limit: int = 50,
        offset: int = 0,
        namespaces: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Get runs, optionally filtered by job and/or RBAC-allowed namespaces."""
        tbl = OL_TABLES["runs"]
        query = (
            select(tbl).order_by(tbl.c.updated_at.desc()).limit(limit).offset(offset)
        )
        if job_namespace:
            query = query.where(tbl.c.job_namespace == job_namespace)
        if job_name:
            query = query.where(tbl.c.job_name == job_name)
        if namespaces is not None:
            query = query.where(tbl.c.job_namespace.in_(namespaces))
        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(row._mapping) for row in rows]

    def get_run_detail(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Get a single run with its I/O datasets."""
        tbl_runs = OL_TABLES["runs"]
        tbl_rio = OL_TABLES["run_io"]
        with self._engine.connect() as conn:
            run_row = conn.execute(
                select(tbl_runs).where(tbl_runs.c.run_id == run_id)
            ).first()
            if not run_row:
                return None
            run = dict(run_row._mapping)

            io_rows = conn.execute(
                select(tbl_rio).where(tbl_rio.c.run_id == run_id)
            ).fetchall()
            run["inputs"] = []
            run["outputs"] = []
            for io_row in io_rows:
                io = dict(io_row._mapping)
                entry = {
                    "namespace": io["dataset_namespace"],
                    "name": io["dataset_name"],
                    "facets": _safe_parse_json(io.get("facets_json")),
                }
                if io["io_type"] == "INPUT":
                    run["inputs"].append(entry)
                else:
                    run["outputs"].append(entry)
            run["facets"] = _safe_parse_json(run.pop("facets_json", None))
            return run

    def prune_expired(self, retention_days: int) -> Dict[str, int]:
        """Delete events and runs older than *retention_days*.

        Preserves the current-state tables (jobs, datasets, edges, symlinks)
        since they represent the latest graph structure, not historical data.

        Returns a dict with counts of deleted rows per table.
        """
        if retention_days <= 0:
            return {}

        cutoff_ms = int((time.time() - retention_days * 86400) * 1000)
        deleted: Dict[str, int] = {}

        with self._engine.begin() as conn:
            # 1. Find expired runs
            tbl_runs = OL_TABLES["runs"]
            expired_runs_q = select(tbl_runs.c.run_id).where(
                tbl_runs.c.updated_at < cutoff_ms
            )
            expired_run_ids = [r[0] for r in conn.execute(expired_runs_q).fetchall()]

            # 2. Delete run_io for expired runs
            if expired_run_ids:
                tbl_rio = OL_TABLES["run_io"]
                result = conn.execute(
                    tbl_rio.delete().where(tbl_rio.c.run_id.in_(expired_run_ids))
                )
                deleted["run_io"] = result.rowcount

                # 3. Delete the expired runs
                result = conn.execute(
                    tbl_runs.delete().where(tbl_runs.c.run_id.in_(expired_run_ids))
                )
                deleted["runs"] = result.rowcount
            else:
                deleted["run_io"] = 0
                deleted["runs"] = 0

            # 4. Delete expired events
            tbl_ev = OL_TABLES["events"]
            result = conn.execute(
                tbl_ev.delete().where(tbl_ev.c.created_at < cutoff_ms)
            )
            deleted["events"] = result.rowcount

            # 5. Delete expired dataset versions
            tbl_ver = OL_TABLES["dataset_versions"]
            result = conn.execute(
                tbl_ver.delete().where(tbl_ver.c.created_at < cutoff_ms)
            )
            deleted["dataset_versions"] = result.rowcount

            # 6. Recompute current_version for datasets whose latest
            #    version row may have been pruned.
            if deleted["dataset_versions"] > 0:
                tbl_ds = OL_TABLES["datasets"]
                ds_rows = conn.execute(
                    select(
                        tbl_ds.c.dataset_namespace,
                        tbl_ds.c.dataset_name,
                    ).where(tbl_ds.c.current_version.isnot(None))
                ).fetchall()
                for ds in ds_rows:
                    ns = ds._mapping["dataset_namespace"]
                    nm = ds._mapping["dataset_name"]
                    max_ver = conn.execute(
                        select(func.max(tbl_ver.c.version)).where(
                            tbl_ver.c.dataset_namespace == ns,
                            tbl_ver.c.dataset_name == nm,
                        )
                    ).scalar()
                    conn.execute(
                        tbl_ds.update()
                        .where(
                            tbl_ds.c.dataset_namespace == ns,
                            tbl_ds.c.dataset_name == nm,
                        )
                        .values(current_version=max_ver)
                    )

        total = sum(deleted.values())
        if total > 0:
            logger.info(
                f"Pruned {total} expired OpenLineage rows "
                f"(retention={retention_days}d): {deleted}"
            )

        return deleted

    def get_retention_stats(self) -> Dict[str, Any]:
        """Return row counts and oldest timestamps for retention monitoring."""
        stats: Dict[str, Any] = {}
        with self._engine.connect() as conn:
            for table_key, label in [
                ("events", "events"),
                ("runs", "runs"),
                ("jobs", "jobs"),
                ("datasets", "datasets"),
            ]:
                tbl = OL_TABLES[table_key]
                count = conn.execute(select(func.count()).select_from(tbl)).scalar()
                stats[label] = {"count": count}

                time_col = (
                    tbl.c.created_at if table_key == "events" else tbl.c.updated_at
                )
                oldest = conn.execute(select(func.min(time_col))).scalar()
                if oldest:
                    stats[label]["oldest_ms"] = oldest

        return stats

    def get_all_namespaces(self) -> List[str]:
        """Return all distinct namespaces present across jobs and datasets."""
        tbl_jobs = OL_TABLES["jobs"]
        tbl_ds = OL_TABLES["datasets"]
        with self._engine.connect() as conn:
            job_ns = conn.execute(
                select(tbl_jobs.c.job_namespace).distinct()
            ).fetchall()
            ds_ns = conn.execute(
                select(tbl_ds.c.dataset_namespace).distinct()
            ).fetchall()
        namespaces: set = set()
        for row in job_ns:
            if row[0]:
                namespaces.add(row[0])
        for row in ds_ns:
            if row[0]:
                namespaces.add(row[0])
        return sorted(namespaces)

    def get_all_lineage_edges(
        self, namespaces: Optional[List[str]] = None
    ) -> List[Dict[str, Any]]:
        tbl = OL_TABLES["lineage_edges"]
        query = select(tbl)
        if namespaces is not None:
            query = query.where(
                tbl.c.source_namespace.in_(namespaces)
                | tbl.c.target_namespace.in_(namespaces)
            )
        with self._engine.connect() as conn:
            rows = conn.execute(query).fetchall()
            return [dict(row._mapping) for row in rows]


def _classify_event_type(event_data: Dict[str, Any]) -> str:
    """Determine the OL event type for storage.

    RunEvent has ``eventType`` (START/COMPLETE/FAIL/…).
    DatasetEvent and JobEvent lack ``eventType``; classify by structure.
    """
    if "eventType" in event_data:
        return event_data["eventType"]
    if "dataset" in event_data and "run" not in event_data and "job" not in event_data:
        return "DATASET"
    if "job" in event_data and "run" not in event_data:
        return "JOB"
    return "UNKNOWN"


def _safe_parse_json(val: Optional[str]) -> Optional[Any]:
    if not val:
        return None
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return None


def _parse_timestamp(ts_str: str) -> int:
    if not ts_str:
        return int(time.time() * 1000)
    try:
        from datetime import datetime

        if ts_str.endswith("Z"):
            ts_str = ts_str[:-1] + "+00:00"
        dt = datetime.fromisoformat(ts_str)
        return int(dt.timestamp() * 1000)
    except (ValueError, TypeError):
        return int(time.time() * 1000)
