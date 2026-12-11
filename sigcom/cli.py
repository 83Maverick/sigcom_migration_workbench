#!/usr/bin/env python3
"""Sigcom Migration Workbench - move data between any source and target system.

    python -m sigcom serve [--port 8765]           open the web UI (connections, mappings, runs)
    python -m sigcom connections [--test NAME]     list configured connections / test one
    python -m sigcom validate [--remote]           check mappings, sources (and target metadata)
    python -m sigcom plan                          show load order and dependencies
    python -m sigcom run --dry-run                 transform only, write output CSVs
    python -m sigcom run [--objects a,b] [--resume] [--yes]
    python -m sigcom reconcile                     compare source / xref / target counts
    python -m sigcom export-xref                   source ID -> target ID CSV
    python -m sigcom export-loaders [--run ID]     write load-ready CSVs
    python -m sigcom success-report [--run ID]     read loaded records back from the target
    python -m sigcom error-report [--run ID]       write the target's error responses to CSV
"""
from __future__ import annotations

import argparse
import importlib
import logging
import sys
from datetime import datetime
from pathlib import Path

from sigcom import TOOL_NAME, __version__
from sigcom.config import load_mappings, load_settings
from sigcom.connectors import connector_catalog
from sigcom.errors import ConfigError, ConnectorError
from sigcom.hub import ConnectionHub, load_plugins
from sigcom.ids import normalize_key
from sigcom.loader import LoadAborted
from sigcom.loader_export import export_loader_files
from sigcom.pipeline import MigrationPipeline, select_objects
from sigcom.reports import export_target_errors, export_target_success
from sigcom.transformer import passes_filters
from sigcom.xref import XrefStore

EXIT_OK, EXIT_DATA_ERRORS, EXIT_CONFIG, EXIT_ABORTED = 0, 1, 2, 3
log = logging.getLogger("sigcom")


def setup_logging(verbose: bool, log_file: Path | None = None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(level=logging.DEBUG if verbose else logging.INFO, handlers=handlers,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s", force=True)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def load_project(settings_path: str, need_mappings: bool = True):
    settings = load_settings(settings_path)
    sys.path.insert(0, str(Path.cwd()))
    for module in settings.run.custom_transform_modules:  # registers @register transforms
        importlib.import_module(module)
    load_plugins(settings)                                # registers custom connectors
    return settings, (load_mappings(settings.run.mapping_dir) if need_mappings else [])


# ----------------------------------------------------------------------------- commands

def cmd_serve(args) -> int:
    from sigcom.web.server import serve
    serve(args.settings, host=args.host, port=args.port, open_browser=not args.no_browser)
    return EXIT_OK


def cmd_connections(args) -> int:
    settings, _ = load_project(args.settings, need_mappings=False)
    hub = ConnectionHub(settings)
    names = [args.test] if args.test else sorted(settings.connections)
    if not names:
        print("No connections configured. Add them in the web UI (python -m sigcom serve) "
              "or under 'connections:' in the settings file.")
        return EXIT_OK
    worst = EXIT_OK
    types = {c["type"]: c for c in connector_catalog()}
    for name in names:
        cfg = settings.connections.get(name)
        if cfg is None:
            raise ConfigError(f"Unknown connection '{name}'")
        kinds = "/".join(types.get(cfg.type, {}).get("kinds", []))
        role = ("default source " if name == settings.default_source else "") + \
               ("default target" if name == settings.default_target else "")
        line = f"{name:<22} {cfg.type:<12} {kinds:<14} {role.strip():<26}"
        if args.test:
            try:
                print(f"{line} OK  - {hub.get(name).test()}")
            except (ConnectorError, ConfigError) as exc:
                print(f"{line} FAILED - {exc}")
                worst = EXIT_CONFIG
        else:
            print(line)
    hub.close()
    return worst


def cmd_validate(args) -> int:
    from sigcom.validation import validate_local, validate_remote

    settings, mappings = load_project(args.settings)
    hub = ConnectionHub(settings)
    objects = select_objects(mappings, args.objects)
    errors, warnings = validate_local(settings, hub, objects)
    if args.remote:
        r_errors, r_warnings = validate_remote(hub.target_for, objects)
        errors += r_errors
        warnings += r_warnings
    hub.close()
    for w in warnings:
        log.warning(w)
    for e in errors:
        log.error(e)
    log.info("Validation finished: %d object(s), %d error(s), %d warning(s)",
             len(objects), len(errors), len(warnings))
    return EXIT_CONFIG if errors else EXIT_OK


def cmd_plan(args) -> int:
    settings, mappings = load_project(args.settings)
    hub = ConnectionHub(settings)
    print(f"{'#':<3} {'Mapping':<18} {'Order':<6} {'Operation':<9} {'Source':<34} {'Target':<34} Depends on")
    for i, obj in enumerate(select_objects(mappings, args.objects), 1):
        deps = sorted({f"{f.lookup.object}{' (deferred)' if f.lookup.deferred else ''}"
                       for f in obj.fields if f.lookup})
        src = f"{hub.source_name(obj)}:{obj.source_object}"
        tgt = f"{hub.target_name(obj) or '?'}:{obj.target_object}"
        print(f"{i:<3} {obj.name:<18} {obj.load_order:<6} {obj.operation:<9} {src[:33]:<34} {tgt[:33]:<34} "
              f"{', '.join(deps) or '-'}")
    return EXIT_OK


def cmd_run(args) -> int:
    settings, mappings = load_project(args.settings)
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S") + ("_dryrun" if args.dry_run else "")
    setup_logging(args.verbose, Path(settings.run.output_dir) / run_id / "migration.log")
    selected = select_objects(mappings, args.objects)
    objects = [o.name for o in selected]

    if not args.dry_run and not args.yes:
        hub = ConnectionHub(settings)
        targets = sorted({hub.target_name(o) for o in selected})
        print(f"\nLIVE LOAD into {', '.join(targets)}\nObjects: {', '.join(objects)}")
        if input("Type 'yes' to continue: ").strip().lower() != "yes":
            print("Cancelled.")
            return EXIT_OK

    pipeline = MigrationPipeline(settings, mappings, dry_run=args.dry_run, only=objects,
                                 resume=args.resume, run_id=run_id)
    try:
        stats = pipeline.execute()
    except LoadAborted as exc:
        log.error("%s", exc)
        return EXIT_ABORTED
    return EXIT_DATA_ERRORS if any(s.has_errors for s in stats) else EXIT_OK


def cmd_reconcile(args) -> int:
    settings, mappings = load_project(args.settings)
    xref = XrefStore(settings.run.xref_db)
    hub = ConnectionHub(settings)
    print(f"{'Mapping':<20} {'Target object':<24} {'Source*':>9} {'Xref':>9} {'In target':>10}  Note")
    worst = EXIT_OK
    for obj in select_objects(mappings, args.objects):
        try:
            src = hub.source_for(obj).open(obj.source_object)
            key = obj.source_key.lower()
            source_count = len({normalize_key(row.get(key), src.normalize_ids)
                                for _, row, err in src.rows()
                                if not err and passes_filters(row, obj.filters)} - {None})
        except (FileNotFoundError, ConnectorError):
            source_count = -1
        mapped = xref.count(obj.name)
        target_count = None
        if not args.offline and hub.target_name(obj):
            try:
                target_count = hub.target_for(obj).count_records(obj.target_object)
            except (ConnectorError, ConfigError) as exc:
                log.warning("[%s] cannot count target records: %s", obj.name, exc)
        note = "" if source_count == mapped else f"{source_count - mapped} not migrated (see *_rejected/*_target_errors)"
        if target_count is not None and target_count < mapped:
            note += " | Target has fewer records than xref!"
            worst = EXIT_DATA_ERRORS
        print(f"{obj.name:<20} {obj.target_object:<24} {source_count:>9} {mapped:>9} "
              f"{'-' if target_count is None else target_count:>10}  {note}")
    print("* distinct source records after filters. 'In target' is the total object count (includes pre-existing records).")
    xref.close()
    hub.close()
    return worst


def cmd_export_xref(args) -> int:
    settings, _ = load_project(args.settings)
    xref = XrefStore(settings.run.xref_db)
    out = Path(args.out or Path(settings.run.output_dir) / "id_crossreference.csv")
    out.parent.mkdir(parents=True, exist_ok=True)
    count = xref.export_csv(out)
    log.info("Exported %d cross-reference rows to %s", count, out)
    xref.close()
    return EXIT_OK


def _run_dir(settings, run: str | None) -> Path:
    if run:
        path = Path(run)
        return path if path.is_absolute() else Path(settings.run.output_dir) / path
    root = Path(settings.run.output_dir)
    runs = [p for p in root.iterdir() if p.is_dir()] if root.exists() else []
    if not runs:
        raise ConfigError(f"No run folders found in {root}")
    return max(runs, key=lambda p: (p.stat().st_mtime, p.name))


def cmd_export_loaders(args) -> int:
    settings, mappings = load_project(args.settings)
    objects = select_objects(mappings, args.objects)
    run_dir = _run_dir(settings, args.run)
    if not run_dir.is_dir():
        raise ConfigError(f"Run folder not found: {run_dir}")
    xref = XrefStore(settings.run.xref_db)
    try:
        files = export_loader_files(settings, objects, run_dir, xref)
    finally:
        xref.close()
    if not files:
        log.warning("No loaded rows found in %s - nothing to export", run_dir)
        return EXIT_DATA_ERRORS
    for path in files:
        print(path)
    return EXIT_OK


def cmd_success_report(args) -> int:
    """Write success reports from the target's own record data (read-back)."""
    settings, mappings = load_project(args.settings)
    objects = select_objects(mappings, args.objects)
    run_dir = _run_dir(settings, args.run)
    if not run_dir.is_dir():
        raise ConfigError(f"Run folder not found: {run_dir}")
    hub = ConnectionHub(settings)
    files = []
    for obj in objects:
        target = hub.target_for(obj)
        target.authenticate()
        files += export_target_success(target, [obj], run_dir)
    hub.close()
    if not files:
        log.warning("No loaded records found in %s - nothing to report", run_dir)
        return EXIT_DATA_ERRORS
    for path in files:
        print(path)
    return EXIT_OK


def cmd_error_report(args) -> int:
    """Write error reports from the target's own responses (no local re-validation)."""
    settings, mappings = load_project(args.settings)
    objects = select_objects(mappings, args.objects)
    run_dir = _run_dir(settings, args.run)
    if not run_dir.is_dir():
        raise ConfigError(f"Run folder not found: {run_dir}")
    files = export_target_errors(objects, run_dir)
    if not files:
        log.info("The target reported no errors for %s - no error report written", run_dir)
        return EXIT_OK
    for path in files:
        print(path)
    return EXIT_OK


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=f"{TOOL_NAME} {__version__}: migrate data between any source and target")
    parser.add_argument("--settings", default="config/sigcom.yaml")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    def objects_arg(p):
        p.add_argument("--objects", type=lambda s: [x.strip() for x in s.split(",") if x.strip()],
                       help="comma-separated mapping names (default: all enabled)")

    p = sub.add_parser("serve", help="start the web UI")
    p.add_argument("--host", default="127.0.0.1", help="bind address (default: local machine only)")
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--no-browser", action="store_true")
    p.set_defaults(func=cmd_serve)

    p = sub.add_parser("connections", help="list or test configured connections")
    p.add_argument("--test", metavar="NAME", help="test one connection")
    p.set_defaults(func=cmd_connections)

    p = sub.add_parser("validate", help="check mappings and sources")
    p.add_argument("--remote", action="store_true", help="also check fields/picklists on the target")
    objects_arg(p)
    p.set_defaults(func=cmd_validate)

    p = sub.add_parser("plan", help="show load order")
    objects_arg(p)
    p.set_defaults(func=cmd_plan)

    p = sub.add_parser("run", help="transform and load")
    p.add_argument("--dry-run", action="store_true", help="transform only, nothing written to the target")
    p.add_argument("--resume", action="store_true", help="skip records already in the xref store")
    p.add_argument("--yes", action="store_true", help="skip the live-load confirmation prompt")
    objects_arg(p)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("reconcile", help="compare source, xref and target counts")
    p.add_argument("--offline", action="store_true", help="skip target count queries")
    objects_arg(p)
    p.set_defaults(func=cmd_reconcile)

    p = sub.add_parser("export-xref", help="export source ID -> target ID map")
    p.add_argument("--out")
    p.set_defaults(func=cmd_export_xref)

    p = sub.add_parser("export-loaders", help="write load-ready CSVs for a run")
    p.add_argument("--run", help="run folder name under output/ (default: latest run)")
    objects_arg(p)
    p.set_defaults(func=cmd_export_loaders)

    p = sub.add_parser("success-report", help="write success reports from target read-back")
    p.add_argument("--run", help="run folder name under output/ (default: latest run)")
    objects_arg(p)
    p.set_defaults(func=cmd_success_report)

    p = sub.add_parser("error-report", help="write error reports from the target's responses")
    p.add_argument("--run", help="run folder name under output/ (default: latest run)")
    objects_arg(p)
    p.set_defaults(func=cmd_error_report)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    setup_logging(args.verbose)
    try:
        return args.func(args)
    except ConfigError as exc:
        log.error("Configuration error: %s", exc)
        return EXIT_CONFIG
    except ConnectorError as exc:
        log.error("Connector error: %s", exc)
        return EXIT_ABORTED
    except KeyboardInterrupt:
        log.warning("Interrupted - re-run with --resume to continue where you stopped")
        return EXIT_ABORTED


if __name__ == "__main__":
    sys.exit(main())
