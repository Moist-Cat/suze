from __future__ import annotations
import json
from collections import defaultdict
from typing import Any, Iterable, Iterator, Optional

from ns.renderers import Renderer, DefaultRenderer


class NamingError(ValueError):
    """Raised when a naming convention is violated."""


class NameRegistry:
    """Single source of truth for names, categories, edges and target renderers."""

    def __init__(self, name: str = "root") -> None:
        self.name = name
        self.categories: dict[str, set[str]] = defaultdict(set)
        self.edges: set[tuple[str, str]] = set()
        self._roots: dict[str, "Name"] = {}
        self._all: list["Name"] = []
        self._renderers: dict[str, Renderer] = {}
        self.register_renderer("default", DefaultRenderer())

    # -- renderers ------------------------------------------------------
    def register_renderer(self, target: str, renderer: Renderer) -> None:
        self._renderers[target] = renderer
        # invalidate cached renders for this target only
        for n in self._all:
            n._render_cache.pop(target, None)

    def get_renderer(self, target: str) -> Renderer:
        try:
            return self._renderers[target]
        except KeyError:
            raise KeyError(
                f"No renderer for target {target!r}. "
                f"Available: {sorted(self._renderers)}"
            )

    def renderers(self) -> dict[str, Renderer]:
        return dict(self._renderers)

    # -- registration (called by Name.__init__) -------------------------
    def register(self, node: "Name") -> None:
        self.categories[node.category].add(node.name)
        self._all.append(node)
        if node.parent is None:
            self._roots[node.name] = node

    def register_edge(self, parent_cat: str, child_cat: str) -> None:
        self.edges.add((parent_cat, child_cat))

    def root(self, name: str, category: str, **kwargs: Any) -> "Name":
        return Name(name, category, registry=self, **kwargs)

    # -- federation -----------------------------------------------------
    def absorb(self, other: "NameRegistry") -> None:
        """Merge another registry's metadata. Renderers are added if absent."""
        for key, names in other.categories.items():
            self.categories[key] |= names
        self.edges |= other.edges
        for root in other._roots.values():
            self._roots.setdefault(root.name, root)
        self._all.extend(other._all)
        for target, renderer in other._renderers.items():
            self._renderers.setdefault(target, renderer)

    # -- introspection --------------------------------------------------
    def roots(self) -> Iterator["Name"]:
        return iter(self._roots.values())

    def walk(self) -> Iterator["Name"]:
        return iter(self._all)

    def resolve(self, path: str, separator: str = ".") -> "Name":
        parts = path.split(separator)
        node = self._roots.get(parts[0])
        if node is None:
            raise KeyError(f"No root {parts[0]!r} in registry {self.name!r}")
        for part in parts[1:]:
            try:
                node = node.children[part]
            except KeyError:
                raise KeyError(f"{node.render()!r} has no child {part!r}")
        return node

    def validate(self, target: str) -> list[tuple["Name", list[str]]]:
        """All violations against one target's renderer."""
        renderer = self.get_renderer(target)
        out = []
        for n in self._all:
            errs = renderer.validate(n.segments, category=n.category)
            if errs:
                out.append((n, errs))
        return out

    def check_collisions(self, target: str) -> dict[str, list["Name"]]:
        """Names that render identically under target (e.g. '-' vs '_')."""
        groups: dict[str, list["Name"]] = defaultdict(list)
        for n in self._all:
            groups[n.render(target)].append(n)
        return {k: v for k, v in groups.items() if len(v) > 1}

    def snapshot(self, targets: Iterable[str] | None = None) -> dict[str, dict]:
        """{target: {logical_path: rendered}} for docs/config generation."""
        if targets is None:
            targets = list(self._renderers)
        out: dict[str, dict] = {t: {} for t in targets}
        for n in self._all:
            key = ".".join(n.segments)
            for t in targets:
                out[t][key] = n.render(t)
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "categories": {k: sorted(v) for k, v in self.categories.items()},
            "edges": sorted(self.edges),
            "names": [n.to_dict() for n in self._all],
            "renderers": sorted(self._renderers),
        }

    def to_json(self, **kwargs: Any) -> str:
        return json.dumps(self.to_dict(), **kwargs)


class Name:
    """
    Immutable hierarchical identifier with per-target rendering.

    Identity = ``segments`` (tuple of local names). Presentation = whatever
    the registered target renderer produces. ``str(name)`` uses the
    ``default`` renderer for drop-in compatibility with string literals.
    """

    __slots__ = (
        "name", "category", "parent", "registry", "description",
        "verbose_name", "owner", "children", "segments", "_render_cache",
    )

    def __init__(
        self,
        name: str,
        category: str,
        *,
        parent: Optional["Name"] = None,
        registry: Optional[NameRegistry] = None,
        description: str = "",
        verbose_name: Optional[str] = None,
        owner: str = "",
    ) -> None:
        if not name:
            raise NamingError("Name must not be empty")
        if not category:
            raise NamingError("Category must not be empty")
        if "." in name:
            raise NamingError(f"Name {name!r} must not contain '.'")
        if "." in category:
            raise NamingError(f"Category {category!r} must not contain '.'")

        if registry is None:
            registry = parent.registry if parent is not None else NameRegistry()
        self.registry = registry

        self.name = name
        self.category = category
        self.parent = parent
        self.description = description
        self.verbose_name = verbose_name or name
        self.owner = owner
        self.children: dict[str, "Name"] = {}
        self._render_cache: dict[str, str] = {}
        self.segments: tuple[str, ...] = (
            parent.segments + (name,) if parent is not None else (name,)
        )

        self.registry.register(self)
        if parent is not None:
            self.registry.register_edge(parent.category, self.category)
            parent.children[name] = self

    # -- rendering ------------------------------------------------------
    def render(self, target: str | Renderer = "default") -> str:
        if isinstance(target, Renderer):
            return target.render(self.segments, category=self.category)
        if target in self._render_cache:
            return self._render_cache[target]
        renderer = self.registry.get_renderer(target)
        v = renderer.render(self.segments, category=self.category)
        self._render_cache[target] = v
        return v

    @property
    def v(self) -> str:
        return self.render("default")

    def __str__(self) -> str:
        return self.render("default")

    def __format__(self, spec: str) -> str:
        return format(self.render("default"), spec)

    def __repr__(self) -> str:
        return f"Name({self.render('default')!r}, category={self.category!r})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Name):
            return self.segments == other.segments and self.category == other.category
        if isinstance(other, str):
            return self.render("default") == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash((self.segments, self.category))

    def __add__(self, other: str) -> str:
        return self.render("default") + other

    def __radd__(self, other: str) -> str:
        return other + self.render("default")

    # -- context and isolation -----------------------------------------
    @property
    def path(self) -> tuple["Name", ...]:
        out: list[Name] = []
        node: Optional[Name] = self
        while node is not None:
            out.append(node)
            node = node.parent
        out.reverse()
        return tuple(out)

    def ancestors(self) -> Iterator["Name"]:
        yield from self.path[:-1]

    def context(self, target: str | Renderer = "default") -> dict[str, str]:
        """{category: rendered} for the whole ancestry; deepest wins."""
        ctx: dict[str, str] = {}
        for node in self.path:
            ctx[node.category] = node.render(target)
        return ctx

    # -- derivation -----------------------------------------------------
    def derive(
        self,
        name: str,
        category: str | None = None,
        *,
        description: str = "",
        verbose_name: Optional[str] = None,
        owner: str = "",
        on_conflict: str = "error",
        auto_create: bool = False,
    ) -> "Name":
        if category is None:
            # inherit
            category = self.category

        if "." in name:
            if not auto_create:
                raise NamingError(
                    f"Derived name {name!r} contains '.'; pass auto_create=True"
                )
            head, _, rest = name.partition(".")
            mid = self.derive(head, category="namespace", on_conflict=on_conflict)
            return mid.derive(
                rest, category=category, description=description,
                verbose_name=verbose_name, owner=owner,
                on_conflict=on_conflict, auto_create=True,
            )

        if name in self.children:
            existing = self.children[name]
            if on_conflict == "error":
                raise NamingError(
                    f"{self.render()}: child {name!r} derived twice "
                    f"(existing category={existing.category!r})"
                )
            if on_conflict in ("return", "warn"):
                if on_conflict == "warn":
                    print(
                        f"WARNING: {self.render()}: child {name!r} "
                        f"derived twice; returning existing"
                    )
                return existing
            raise NamingError(f"Unknown on_conflict policy {on_conflict!r}")

        return Name(
            name, category, parent=self, registry=self.registry,
            description=description, verbose_name=verbose_name, owner=owner,
        )

    # -- child access ---------------------------------------------------
    def __getattr__(self, item: str) -> "Name":
        if item.startswith("_"):
            raise AttributeError(item)
        try:
            children = object.__getattribute__(self, "children")
        except AttributeError:
            raise AttributeError(item)
        if item in children:
            return children[item]
        raise AttributeError(
            f"{object.__getattribute__(self, 'segments')!r} has no child {item!r}. "
            f"Derive it first with .derive({item!r}, category=...)."
        )

    def __getitem__(self, key: str) -> "Name":
        if not isinstance(key, str):
            raise TypeError("Use str(name)[i] for character access")
        try:
            return self.children[key]
        except KeyError:
            raise KeyError(f"{self.render()!r} has no child {key!r}")

    # -- subtree --------------------------------------------------------
    def walk(self) -> Iterator["Name"]:
        yield self
        for child in self.children.values():
            yield from child.walk()

    # -- serialization --------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        return {
            "segments": list(self.segments),
            "default": self.render("default"),
            "category": self.category,
            "description": self.description,
            "verbose_name": self.verbose_name,
            "owner": self.owner,
        }

    def tree(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "description": self.description,
            "children": {c.name: c.tree() for c in self.children.values()},
        }
