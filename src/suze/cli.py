"""`suze` CLI entry point."""

import json
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Iterator

import typer

from suze.management.client import Client, default_socket
from suze.management.daemon import main as daemon_main
from suze.management.protocol import RemoteError
from suze.meta.freeze import freeze
from suze.warehouse.cli import app as warehouse_app


@dataclass
class CliState:
    socket: Path | None
    json_output: bool


app = typer.Typer(
    name="suze",
    help="suze management CLI",
    no_args_is_help=True,
)
app.add_typer(warehouse_app, name="warehouse")


# ---- global options ------------------------------------------------------


@app.callback()
def main_callback(
    ctx: typer.Context,
    socket: Path = typer.Option(None, "--socket", help="Path to daemon socket"),
    json_output: bool = typer.Option(False, "--json", help="Output JSON"),
):
    ctx.obj = CliState(socket=socket, json_output=json_output)


# ---- client plumbing -----------------------------------------------------


@contextmanager
def _client_ctx(ctx: typer.Context) -> Iterator[Client]:
    """Yield a connected Client; translate errors into typer exits."""
    state: CliState = ctx.obj
    client = Client(socket_path=state.socket or default_socket())
    try:
        yield client
    except RemoteError as e:
        typer.echo(f"error: {e.message}", err=True)
        raise typer.Exit(1)
    except ConnectionError as e:
        typer.echo(f"error: {e}", err=True)
        raise typer.Exit(3)


# ---- formatting ----------------------------------------------------------


def _fmt_table(rows: list[list[str]], headers: list[str]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))
    sep = "  ".join("-" * widths[i] for i in range(len(headers)))
    body = "\n".join(
        "  ".join(c.ljust(widths[i]) for i, c in enumerate(row)) for row in rows
    )
    return f"{line}\n{sep}\n{body}"


def _print_json(obj) -> None:
    typer.echo(json.dumps(obj, indent=2, default=str))


def _print_list(data: dict) -> None:
    rows = []
    for pid, s in sorted(data["pipelines"].items()):
        p = s["progress"]
        rows.append(
            [
                pid,
                s["status"],
                f"{p['completed']}/{p['total']}",
                str(p["failed"]),
                s["error"] or "",
            ]
        )
    if rows:
        typer.echo("Pipelines:")
        typer.echo(_fmt_table(rows, ["ID", "STATUS", "DONE", "FAIL", "ERROR"]))
    sched = []
    for pid, s in sorted(data["coordinator"].items()):
        sched.append(
            [
                pid,
                "on" if s["enabled"] else "off",
                s["last_status"] or "-",
            ]
        )
    if sched:
        typer.echo("\nCoordinator:")
        typer.echo(_fmt_table(sched, ["ID", "ENABLED", "LAST"]))


# ---- commands ------------------------------------------------------------


def _do_list(ctx: typer.Context) -> None:
    with _client_ctx(ctx) as client:
        data = client.call("list")
    if ctx.obj.json_output:
        _print_json(data)
    else:
        _print_list(data)


@app.command("list")
def list_(ctx: typer.Context):
    """List pipelines and coordinator state."""
    _do_list(ctx)


@app.command("ps", hidden=True)
def ps_(ctx: typer.Context):
    """Alias for `list`."""
    _do_list(ctx)


@app.command()
def status(
    ctx: typer.Context,
    pipeline_id: str | None = typer.Argument(
        None, help="Pipeline ID (omit to list all)"
    ),
):
    """Show status of one pipeline, or list all."""
    if not pipeline_id:
        _do_list(ctx)
        return
    with _client_ctx(ctx) as client:
        data = client.call("status", pipeline_id=pipeline_id)
    if ctx.obj.json_output:
        _print_json(data)
    else:
        for k, v in data.items():
            typer.echo(f"{k}: {v}")


class ViewFormat(str, Enum):
    mermaid = "mermaid"
    graphviz = "graphviz"


@app.command()
def view(
    ctx: typer.Context,
    pipeline_id: str,
    format: ViewFormat = typer.Option(ViewFormat.mermaid, "--format"),
):
    """Render a pipeline's execution graph."""
    with _client_ctx(ctx) as client:
        data = client.call("view", pipeline_id=pipeline_id, format=format.value)
    typer.echo(data["content"])


def _simple_command(action: str):
    def _run(ctx: typer.Context, pipeline_id: str):
        with _client_ctx(ctx) as client:
            result = client.call(action, pipeline_id=pipeline_id)
        if ctx.obj.json_output:
            _print_json(result)
        else:
            typer.echo(f"{action}: {result}")

    _run.__name__ = action
    _run.__doc__ = f"Send `{action}` to a pipeline."
    return _run


for _action in ("pause", "resume", "cancel", "trigger", "enable", "disable"):
    app.command(_action)(_simple_command(_action))


@app.command()
def report(ctx: typer.Context):
    """Print a daemon report."""
    with _client_ctx(ctx) as client:
        result = client.call("report")
    _print_json(result)


@app.command()
def shutdown(ctx: typer.Context):
    """Shut down the daemon."""
    with _client_ctx(ctx) as client:
        result = client.call("shutdown")
    _print_json(result)


@app.command("freeze")
def freeze_cmd(
    config: list[str] = typer.Option(..., "--config", help="Config file (repeatable)"),
):
    """Print optional dependencies required by entry points."""
    typer.echo("\n".join(freeze(config)))


@app.command()
def daemon(
    config: list[str] = typer.Option(..., "--config", help="Config file (repeatable)"),
):
    """Run the daemon in the foreground (use systemd in prod)."""
    code = daemon_main(config)
    if code:
        raise typer.Exit(int(code))


# ---- entry point ---------------------------------------------------------


def main(argv=None) -> int:
    try:
        app(args=argv)
        return 0
    except SystemExit as e:
        return int(e.code or 0)


if __name__ == "__main__":
    sys.exit(main())
