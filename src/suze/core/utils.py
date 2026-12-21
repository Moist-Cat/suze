import importlib
from collections import defaultdict

# this is used during configuration so no logging


class NameRegistry:
    """
    Associates categories with names
    """

    def __init__(self, name=""):
        self.name = name
        self.categories = defaultdict(set)
        self.edges = set()

    def register(self, name, category):
        self.categories[category].add(name)

    def register_edge(self, left, right):
        self.edges.add((left, right))

    def absorb(self, registry):
        # disjoint
        for key, names in registry.categories:
            if key not in self.categories:
                self.categories[key] = names
            else:
                self.categories[key] |= names
        self.edges.update(registry.edges)


class Name:
    """
    Maintaining consistent naming across systems is harder than it looks.
    This class helps to maintain a hierarchy of names.
    """

    def __init__(
        self,
        name,
        category,
        separator=".",
        registry=None,
        parent=None,
        verbose_name=None,
        description="",
        transform=None,
        lazy=False,
        permissive=False,
        auto_derive=False,
    ):
        assert separator not in name, f"Remove {separator} from {name}"
        assert separator not in category, f"Remove {separator} from {category}"

        if registry is None:
            registry = NameRegistry("root")
        self.registry = registry

        self.registry.register(name, category)

        self.name = name
        self.category = category
        self.separator = separator
        self.verbose_name = verbose_name or name
        self.description = description
        self.parent = parent
        self.transform = transform
        self.lazy = lazy
        self.permissive = permissive
        self.auto_derive = auto_derive

        self.tail = []
        self.category_tail = []
        if parent is not None:
            # not done when absorbing
            self.registry.register_edge(parent.category, self.category)

            self.tail = parent.get_tail()
            self.category_tail = parent.get_category_tail()

            if not self.lazy:
                if parent.separator != self.separator:
                    self.tail.replace(parent.separator, self.separator)

        self.children = {}
        if not self.lazy and self.transform:
            self.tail = self.transform(self.tail)

    def get_tail(self):
        if self.lazy:
            return self.tail + [name]

        # build once
        if isinstance(self.tail, list):
            self.tail = self.separator.join(self.tail)
            if self.transform is not None:
                self.tail = self.transform(self.tail)

        sep = self.separator if self.tail else ""
        name = self.name
        if self.transform is not None:
            # self.name is immutable
            name = self.transform(name)
            assert (
                self.separator not in self.name
            ), f"({self.name}, {self.separator}) Transformations would add the separator to the name"
        return self.tail + sep + name

    def get_category_tail(self):
        if self.lazy:
            return self.category_tail + self.category

        if isinstance(self.category_tail, list):
            self.category_tail = self.separator.join(self.category_tail)

        sep = self.separator if self.category_tail else ""
        return self.category_tail + sep + self.category

    def derive(
        self,
        name,
        category="namespace",
        separator=None,
        transform=None,
        permissive=None,
        auto_derive=None,
        on_conflict="error",
    ):
        names = name.split(self.separator, maxsplit=1)
        if len(names) >= 2:
            name, tail = names
        else:
            tail = None

        if permissive is None:
            permissive = self.permissive
        if auto_derive is None:
            auto_derive = auto_derive
        if separator is None:
            separator = self.separator

        if tail and not permissive:
            raise ValueError(f"Derivations can not contain {separator}")

        # not permissive => auto_derive
        # auto_derive => permissive
        assert (
            not auto_derive or permissive
        ), "It is impossive to auto derive if permissive mode is not set"

        if name in self.children and not permissive:
            msg = f"({self.tail=} {self.name}): {name} derived twice."
            if on_conflict == "error":
                raise ValueError(msg)
            elif on_conflict == "warn":
                print(msg)
            # skip

        if transform is not None and self.transform is not None:
            # compose in order
            transform = lambda arg: transform(self.transform(arg))
        elif self.transform is not None:
            transform = self.transform

        child = Name(
            name,
            category,
            separator=separator,
            registry=self.registry,
            parent=self,
            transform=transform,
            lazy=self.lazy,
            permissive=permissive,
            auto_derive=auto_derive,
        )
        self.children[child.name] = child
        return child

    def walk(self, parents, full=False):
        """
        Return leaf nodes under :parents:.
        If :full:, also yield non-leaf nodes
        """
        root = self

        while parents:
            root = self.children[parents.pop()]

        queue = [root]
        while queue:
            node = queue.pop()
            if not node.children or full:
                yield node
            for child in node.children.values():
                queue.append(child)

    def absorb(self, name: "Name"):
        self.registry.absorb(name.registry)

        self.children[name.name] = name
        name.parent = self

        name.attach(self)

    def attach(self, parent):
        assert parent.transform is None, "Absorbing transformations is not supported"

        for node in self.walk(self):
            node.tail = parent.tail + node.tail

            node.lazy = False

    @property
    def v(self):
        return str(self)

    def __str__(self):
        if self.lazy:
            raise RuntimeError(f"{name} is lazy. Absob it before using the value.")
        return self.get_tail()

    __ref__ = __str__
