def _to_dict(model):
    """Best-effort conversion of a model instance to a plain dict."""
    if hasattr(model, "model_dump"):  # pydantic v2
        return model.model_dump()
    if hasattr(model, "dict"):  # pydantic v1
        return model.dict()
    if hasattr(model, "__dict__"):
        return {k: v for k, v in vars(model).items() if not k.startswith("_")}
    return dict(model)


def _clip(value, max_len=80):
    """repr() a value and truncate it if it's too long."""
    s = repr(value)
    if max_len and len(s) > max_len:
        s = s[: max_len - 3] + "..."
    return s


def diff_models(old, new, *, max_value_len=80, max_fields=20, exclude=()):
    """
    Compare two model instances and return a list of human-readable
    change lines like: 'name: "old" -> "new"'.

    Only fields whose values differ are reported. Values that are too
    long are clipped to `max_value_len`. If more than `max_fields`
    fields changed, the remainder is summarized.
    """
    old_d = _to_dict(old)
    new_d = _to_dict(new)

    keys = (set(old_d) | set(new_d)) - set(exclude)

    changes = []
    for k in sorted(keys):
        ov = old_d.get(k)
        nv = new_d.get(k)
        if ov != nv:
            changes.append((k, ov, nv))

    if not changes:
        return []

    lines = []
    for k, ov, nv in changes[:max_fields]:
        lines.append(f"  {k}: {_clip(ov, max_value_len)} -> {_clip(nv, max_value_len)}")

    hidden = len(changes) - len(lines)
    if hidden > 0:
        lines.append(f"  ... and {hidden} more field(s) changed")

    return lines
