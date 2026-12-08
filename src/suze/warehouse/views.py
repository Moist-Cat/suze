from suze.warehouse.app import ViewSpec
from suze.warehouse.registry import get_app, iter_apps


def _ref_parts(ref: str) -> tuple[str, str]:
    if "/" in ref:
        app, name = ref.split("/", 1)
        return app, name
    # Shorthand: search all apps for a unique pipeline with this name.
    hits = []
    for app in iter_apps():
        if ref in app.satellites:
            hits.append((app.name, ref))
    if len(hits) != 1:
        raise ValueError(
            f"Ambiguous or unknown pipeline reference {ref!r}; "
            f"use 'app_name/pipeline_name'. Candidates: {hits}"
        )
    return hits[0]


def build_view_sql(owner_app, view: ViewSpec) -> str:
    deps: list[tuple[str, str, object]] = []
    for ref in view.depends_on:
        app_name, pipe_name = _ref_parts(ref)
        app = get_app(app_name)
        spec = app.satellites[pipe_name]
        deps.append((app_name, pipe_name, spec))

    required = {_ref_parts(r) for r in view.required_sources}
    priority = {
        field: [_ref_parts(r) for r in refs]
        for field, refs in view.field_priority.items()
    }

    core_fields = list(owner_app.schema.model_fields.keys())
    other_core = core_fields  # names carried by every satellite

    select = ["e.id AS id"]
    for field in core_fields:
        if field == "id":
            continue
        order = priority.get(field, [(a, p) for a, p, _ in deps])
        exprs = [
            f"s_{a}_{p}.{field}"
            for (a, p) in order
            if (a, p) in {(a, p) for a, p, _ in deps}
        ]
        if not exprs:
            continue
        select.append(f"COALESCE({', '.join(exprs)}) AS {field}")

    # Non-core fields: alias by field name. Collisions across satellites
    # are impossible by construction (register_pipeline rejects them).
    for app_name, pipe_name, spec in deps:
        for field in spec.model.model_fields:
            if field in core_fields:
                continue
            select.append(f"s_{app_name}_{pipe_name}.{field} AS {field}")

    from_parts = ["FROM entities e"]
    for app_name, pipe_name, spec in deps:
        jt = "JOIN" if (app_name, pipe_name) in required else "LEFT JOIN"
        from_parts.append(
            f"{jt} {spec.table} s_{app_name}_{pipe_name} "
            f"ON s_{app_name}_{pipe_name}.entity_id = e.id "
            f"AND s_{app_name}_{pipe_name}.valid_to IS NULL "
            f"AND s_{app_name}_{pipe_name}.quarantined IS false"
        )

    return (
        f"CREATE OR REPLACE VIEW {view.table_name} AS\n"
        f"SELECT\n  " + ",\n  ".join(select) + "\n" + "\n".join(from_parts) + ";"
    )


def sync_views(warehouse, *, dry_run: bool = False) -> list[str]:
    applied: list[str] = []
    for app in iter_apps():
        for view in app.views.values():
            sql = build_view_sql(app, view)
            applied.append(sql)
            if not dry_run:
                warehouse.create_or_replace_view(f"v_{app.name}_{view.name}", sql)
    return applied
