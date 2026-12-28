"""Commands: tend, measure, fetch, study, serve."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

app = typer.Typer(no_args_is_help=True, add_completion=False)
COSTS = Path("results/cost.json")


@app.command()
def tend(
    folder: Annotated[Path, typer.Argument(help="Folder with catalog.db and the tables.")],
    table: Annotated[str, typer.Argument(help="For example shop.orders")],
    queries: Annotated[Path, typer.Argument(help="CSV or Parquet with a `time` column, in UTC.")],
    delay: Annotated[float, typer.Option(help="Which measured store delay to use.")] = 0.1,
) -> None:
    """Merge the files of one Iceberg table that its queries have paid for."""
    import json

    import duckdb

    from .measure import cost_from
    from .worker import local_catalog
    from .worker import tend as run

    if not (folder / "catalog.db").exists():
        typer.echo(f"error: no catalog.db in {folder}", err=True)
        raise typer.Exit(1)
    measured = json.loads(COSTS.read_text(encoding="utf-8"))["delays"]
    cost = cost_from(min(measured, key=lambda m: abs(m["delay"] - delay)))
    reader = "read_csv_auto" if queries.suffix == ".csv" else "read_parquet"
    times = duckdb.execute(
        f"SELECT epoch(time::TIMESTAMP) FROM {reader}(?)", [str(queries)]
    ).fetchall()
    merges = run(local_catalog(folder).load_table(table), cost, [t for (t,) in times])
    for m in merges:
        what = "merged" if m.new else "left alone, as they changed meanwhile:"
        typer.echo(f"{what} {m.files} files, {m.megabytes:.1f} MB, {m.seconds:.1f} s")
    if not merges:
        typer.echo("nothing to do: the queries have not paid for a merge yet")


@app.command()
def measure(out: Path = COSTS) -> None:
    """Measure opening and merging on real Iceberg tables behind a slow store (4 minutes)."""
    from .measure import run

    r = run(out)
    for d in r["delays"]:
        typer.echo(f"{d['delay']} s delay: open {d['open'] * 1000:.1f} ms, merge {d['fixed']} s "
                   f"+ {d['per_mb'] * 1000:.0f} ms per MB")  # fmt: skip
    for x in r["rehearsal"]:
        typer.echo(str(x))


@app.command()
def fetch() -> None:
    """Get the needed columns of 74 clusters from Amazon's public Redset trace."""
    from .trace import fetch as get

    typer.echo(get(Path("data/redset.parquet"), "serverless", 100_000, 10_500_000))
    typer.echo(get(Path("data/unseen.parquet"), "provisioned", 100_000, 10_000_000))


@app.command()
def study(out: Path = Path("web/public/study.json"), workers: int = 7) -> None:
    """Replay the real workloads under every rule (2 minutes)."""
    from .study import run

    r = run(Path("data/redset.parquet"), Path("data/unseen.parquet"), COSTS, out, workers)
    for s in r["settings"]:
        low, high = s["saved_range"]
        typer.echo(f"{s['trace']}, {s['mb']} MB writes, {s['delay']} s delay: {s['saved']:.1%} "
                   f"cheaper than {s['tuned']} ({low:.0%} to {high:.0%}), "
                   f"in {s['cheaper_in']} of {len(s['clusters'])} clusters")  # fmt: skip
    typer.echo(f"worst against the best in hindsight: {r['near_best']['worst'][-1]}")


@app.command()
def serve(port: int = 8806, folder: Path = Path("web/dist")) -> None:
    """Open the built website on this computer only."""
    from functools import partial
    from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

    if not (folder / "index.html").exists():
        typer.echo(f"error: {folder} is not built. Run: npm --prefix web run build", err=True)
        raise typer.Exit(1)
    typer.echo(f"http://127.0.0.1:{port}")
    handler = partial(SimpleHTTPRequestHandler, directory=folder)
    ThreadingHTTPServer(("127.0.0.1", port), handler).serve_forever()


if __name__ == "__main__":
    app()
