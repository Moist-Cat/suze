import contextlib
from typing import Iterator
from suze.warehouse.app import Application


_apps: dict[str, Application] = {}


def register_app(app: Application) -> Application:
    if app.name in _apps and _apps[app.name] is not app:
        raise ValueError(f"Application {app.name!r} already registered")
    _apps[app.name] = app
    return app


def unregister_app(name: str) -> None:
    _apps.pop(name, None)


def get_app(name: str) -> Application:
    try:
        return _apps[name]
    except KeyError:
        raise LookupError(
            f"No app registered as {name!r}. Imported modules must call "
            f"Application(...) at module scope; check `warehouse.entry`."
        ) from None


def iter_apps() -> Iterator[Application]:
    return iter(_apps.values())


def iter_satellites() -> Iterator[tuple[Application, str]]:
    for app in _apps.values():
        for name in app.satellites:
            yield app, name


@contextlib.contextmanager
def isolated_registry():
    """Save/restore the app registry around a block (for tests).

    Without this, a test that constructs ``Application("foo")`` leaks into
    every subsequent test in the process and ``register_app`` raises
    "already registered" on the second one.
    """
    snapshot = dict(_apps)
    _apps.clear()
    try:
        yield
    finally:
        _apps.clear()
        _apps.update(snapshot)
