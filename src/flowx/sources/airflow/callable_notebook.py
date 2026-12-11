"""Render an Airflow PythonOperator callable into a valid, runnable Databricks notebook.

The callable's complete ``def`` is preserved (so early ``return``s stay legal), its
transitive module-level dependencies (helper functions, literal constants, non-Airflow
imports) are carried, and ``op_args`` / ``op_kwargs`` are passed as JSON widgets and
splatted into a call. Airflow/provider imports are dropped (they fail on Databricks);
Airflow variables are rewritten, while Connection-object usage is routed to a placeholder.
"""

from __future__ import annotations

import ast
import builtins
import sys
from collections.abc import Sequence

from flowx.sources.airflow import templating

# Import roots that don't exist on Databricks -- never copy these into the notebook.
_AIRFLOW_IMPORT_ROOTS: frozenset[str] = frozenset({"airflow", "cosmos", "airflow_dbt"})

# Import names of the Python libraries Databricks Runtime 16.4 LTS installs (the "Installed Python
# libraries" table of its release notes), plus pyspark and delta, which the runtime itself provides. A callable
# may import these; any other package outside the standard library was installed on the Airflow worker.
# Namespace packages (``google``, ``azure``, ...) are listed by the full import path each library provides,
# since other libraries in the same namespace are not installed.
RUNTIME_PACKAGES: frozenset[str] = frozenset(
    {
        "annotated_types",
        "asttokens",
        "astunparse",
        "autocommand",
        "azure.core",
        "azure.storage.blob",
        "azure.storage.filedatalake",
        "backports.tarfile",
        "black",
        "blinker",
        "boto3",
        "botocore",
        "cachetools",
        "certifi",
        "cffi",
        "chardet",
        "charset_normalizer",
        "click",
        "cloudpickle",
        "comm",
        "contourpy",
        "cryptography",
        "cycler",
        "Cython",
        "databricks",
        "dateutil",
        "dbus",
        "debugpy",
        "decorator",
        "delta",
        "deprecated",
        "distlib",
        "docstring_to_markdown",
        "executing",
        "facets_overview",
        "filelock",
        "fonttools",
        "gi",
        "git",
        "gitdb",
        "google_crc32c",
        "google.api",
        "google.api_core",
        "google.auth",
        "google.oauth2",
        "google.cloud.client",
        "google.cloud.environment_vars",
        "google.cloud.exceptions",
        "google.cloud.location",
        "google.cloud.storage",
        "google.gapic",
        "google.logging",
        "google.longrunning",
        "google.protobuf",
        "google.resumable_media",
        "google.rpc",
        "google.type",
        "grpc",
        "grpc_status",
        "httplib2",
        "idna",
        "importlib_metadata",
        "importlib_resources",
        "inflect",
        "ipyflow",
        "ipykernel",
        "IPython",
        "ipython_genutils",
        "ipywidgets",
        "isodate",
        "jaraco.context",
        "jaraco.functools",
        "jaraco.text",
        "jedi",
        "jmespath",
        "joblib",
        "jupyter_client",
        "jupyter_core",
        "jwt",
        "kiwisolver",
        "launchpadlib",
        "lazr.restfulclient",
        "lazr.uri",
        "matplotlib",
        "matplotlib_inline",
        "mccabe",
        "mlflow",
        "more_itertools",
        "mypy",
        "mypy_extensions",
        "nest_asyncio",
        "nodeenv",
        "numpy",
        "oauthlib",
        "opentelemetry.attributes",
        "opentelemetry.baggage",
        "opentelemetry.context",
        "opentelemetry.environment_variables",
        "opentelemetry.metrics",
        "opentelemetry.propagate",
        "opentelemetry.propagators",
        "opentelemetry.sdk",
        "opentelemetry.semconv",
        "opentelemetry.trace",
        "opentelemetry.util",
        "opentelemetry.version",
        "packaging",
        "pandas",
        "parso",
        "pathspec",
        "patsy",
        "pexpect",
        "PIL",
        "pip",
        "pkg_resources",
        "platformdirs",
        "plotly",
        "pluggy",
        "prompt_toolkit",
        "proto",
        "psutil",
        "psycopg2",
        "ptyprocess",
        "pure_eval",
        "pyarrow",
        "pyasn1",
        "pyasn1_modules",
        "pyccolo",
        "pycparser",
        "pydantic",
        "pydantic_core",
        "pyflakes",
        "pygments",
        "pylsp",
        "pylsp_jsonrpc",
        "pyodbc",
        "pyparsing",
        "pyright",
        "pyspark",
        "pytoolconfig",
        "pytz",
        "requests",
        "rope",
        "rsa",
        "s3transfer",
        "scipy",
        "seaborn",
        "setuptools",
        "six",
        "sklearn",
        "smmap",
        "sqlparse",
        "stack_data",
        "statsmodels",
        "tenacity",
        "threadpoolctl",
        "tokenize_rt",
        "tomli",
        "tornado",
        "traitlets",
        "typeguard",
        "typing_extensions",
        "ujson",
        "urllib3",
        "virtualenv",
        "wadllib",
        "wcwidth",
        "whatthepatch",
        "wheel",
        "wrapt",
        "yaml",
        "yapf",
        "zipp",
        "zmq",
    }
)


def _enclosing_statements(
    module: ast.Module,
    func: ast.FunctionDef | ast.AsyncFunctionDef,
) -> list[ast.stmt]:
    """Returns safe statements visible from the callable's enclosing function scopes."""
    scopes = [
        node
        for node in ast.walk(module)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.lineno < func.lineno <= (node.end_lineno or node.lineno)
    ]
    visible: list[ast.stmt] = []
    for scope in sorted(scopes, key=lambda node: node.lineno):
        for statement in scope.body:
            if statement.lineno >= func.lineno:
                continue
            if isinstance(statement, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Import, ast.ImportFrom)):
                visible.append(statement)
            elif isinstance(statement, ast.Assign):
                try:
                    ast.literal_eval(statement.value)
                except (ValueError, SyntaxError):
                    continue
                visible.append(statement)
            elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
                try:
                    ast.literal_eval(statement.value)
                except (ValueError, SyntaxError):
                    continue
                visible.append(statement)
    return visible


def _module_symbols(
    module: ast.Module, enclosing_statements: list[ast.stmt]
) -> tuple[dict[str, ast.stmt], dict[str, ast.stmt]]:
    """Returns visible function/class definitions and constant assignments."""
    defs: dict[str, ast.stmt] = {}
    assigns: dict[str, ast.stmt] = {}
    for node in [*module.body, *enclosing_statements]:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defs[node.name] = node
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    assigns[target.id] = node
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            assigns[node.target.id] = node
    return defs, assigns


def _import_bindings(module: ast.Module, enclosing_statements: list[ast.stmt]) -> dict[str, tuple[ast.stmt, str]]:
    """Maps each imported name -> (import stmt, root module) for non-Airflow import filtering."""
    bindings: dict[str, tuple[ast.stmt, str]] = {}
    for node in [*module.body, *enclosing_statements]:
        if isinstance(node, ast.Import):
            for alias in node.names:
                bound = (alias.asname or alias.name).split(".")[0]
                root = alias.name.split(".")[0]
                bindings[bound] = (node, root)
        elif isinstance(node, ast.ImportFrom):
            root = (node.module or "").split(".")[0]
            for alias in node.names:
                bindings[alias.asname or alias.name] = (node, root)
    return bindings


def _names_used(node: ast.AST) -> set[str]:
    """Every bare Name id loaded anywhere in *node*."""
    return {n.id for n in ast.walk(node) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}


def _closure(
    func: ast.FunctionDef | ast.AsyncFunctionDef,
    defs: dict[str, ast.stmt],
    assigns: dict[str, ast.stmt],
) -> tuple[list[str], set[str]]:
    """Returns transitively-referenced module symbols (defs+assigns) in source order, plus all names used.

    Walks the callable, then any helper defs/constants it references, collecting their names
    too (BFS), so a helper that calls another helper is carried.
    """
    ordered: list[str] = []
    seen: set[str] = set()
    all_names: set[str] = set()
    queue = [func.name]
    seen.add(func.name)
    while queue:
        name = queue.pop(0)
        node = func if name == func.name else defs.get(name) or assigns.get(name)
        if node is None:
            continue
        used = _names_used(node)
        all_names |= used
        if name != func.name:
            ordered.append(name)
        for used_name in used:
            if used_name not in seen and (used_name in defs or used_name in assigns):
                seen.add(used_name)
                queue.append(used_name)
    ordered.sort(key=lambda name: (defs.get(name) or assigns[name]).lineno)
    return ordered, all_names


def render_source_closure(func: ast.FunctionDef | ast.AsyncFunctionDef, source: str) -> str:
    """Renders a callable and every statically resolved source dependency it uses.

    Args:
        func: Callable definition whose source closure is required.
        source: Complete DAG module source used to resolve and slice dependencies.

    Returns:
        Source containing referenced imports, helpers, classes, constants, and the callable.
    """
    module = ast.parse(source)
    enclosing_statements = _enclosing_statements(module, func)
    definitions, assignments = _module_symbols(module, enclosing_statements)
    imports = _import_bindings(module, enclosing_statements)
    dependency_names, used_names = _closure(func, definitions, assignments)

    import_nodes: dict[int, ast.stmt] = {}
    for name in used_names:
        binding = imports.get(name)
        if binding is not None:
            import_nodes[id(binding[0])] = binding[0]

    nodes = [
        *sorted(import_nodes.values(), key=lambda node: node.lineno),
        *(definitions.get(name) or assignments[name] for name in dependency_names),
        func,
    ]
    return "\n\n".join(segment for node in nodes if (segment := ast.get_source_segment(source, node)) is not None)


def render_definitions(func: ast.FunctionDef, source: str, *, note: str) -> str:
    """Renders the callable's ``def`` plus its transitive deps as a notebook prelude (no invocation).

    Carried: an ``import json`` line, the non-Airflow imports the callable/helpers use, the
    referenced module-level helpers/constants, and *func* verbatim. Variable/connection access is
    rewritten after callers reject Connection-object usage. The caller appends its own invocation.
    """
    module = ast.parse(source)
    enclosing_statements = _enclosing_statements(module, func)
    defs, assigns = _module_symbols(module, enclosing_statements)
    imports = _import_bindings(module, enclosing_statements)

    dep_names, used_names = _closure(func, defs, assigns)

    lines: list[str] = ["# Databricks notebook source", f"# Migrated from Airflow {note} '{func.name}'.", ""]

    # 1. Carried non-Airflow imports the callable/helpers actually use.
    import_segments: list[str] = []
    emitted_import_nodes: set[int] = set()
    for name in sorted(used_names):
        binding = imports.get(name)
        if binding is None:
            continue
        stmt, root = binding
        if root in _AIRFLOW_IMPORT_ROOTS or id(stmt) in emitted_import_nodes:
            continue
        emitted_import_nodes.add(id(stmt))
        segment = ast.get_source_segment(source, stmt)
        if segment:
            import_segments.append(segment)
    lines.append("import json")
    lines.extend(sorted(import_segments))
    lines.append("")

    # 2. Carried helper defs / constants, in module source order.
    for name in dep_names:
        node = defs.get(name) or assigns.get(name)
        segment = ast.get_source_segment(source, node) if node is not None else None
        if segment:
            lines.append(segment)
            lines.append("")

    # 3. The callable itself, verbatim (keeps early returns valid).
    func_segment = ast.get_source_segment(source, func) or ""
    lines.append(func_segment)
    lines.append("")

    prelude = "\n".join(lines) + "\n"
    # Rewrite Variable.get / BaseHook.get_connection in the emitted definitions.
    variable_binding = imports.get("Variable")
    rewrite_variable = variable_binding is not None and variable_binding[1] in _AIRFLOW_IMPORT_ROOTS
    rewritten, _params, _notes = templating.rewrite_airflow_calls(
        prelude,
        rewrite_variable=rewrite_variable,
    )
    return rewritten


def render(func: ast.FunctionDef, source: str, *, op_args: bool, op_kwargs: bool) -> str:
    """Renders *func* (a PythonOperator callable) as a notebook body.

    Args:
        func: The callable's FunctionDef.
        source: Full DAG module source (for slicing dependency segments).
        op_args / op_kwargs: Whether the operator supplied op_args / op_kwargs (drives the
            JSON-widget call form).

    Returns:
        Notebook source: carried imports + constants + helpers + the ``def`` + a widget-driven call.
    """
    prelude = render_definitions(func, source, note="PythonOperator")

    lines: list[str] = []
    # Widget-driven invocation. op_args/op_kwargs arrive as JSON so lists/dicts survive.
    call_prefix = "result = " if _returns_value(func) else ""
    if op_args:
        lines.append("op_args = json.loads(dbutils.widgets.get('__flowx_op_args'))")
    if op_kwargs:
        lines.append("op_kwargs = json.loads(dbutils.widgets.get('__flowx_op_kwargs'))")
    call_args = ", ".join(filter(None, ["*op_args" if op_args else "", "**op_kwargs" if op_kwargs else ""]))
    lines.append(f"{call_prefix}{func.name}({call_args})")
    if call_prefix:
        lines.append("dbutils.jobs.taskValues.set(key='return_value', value=result)")

    return prelude + "\n".join(lines) + "\n"


def _returns_value(func: ast.FunctionDef) -> bool:
    """True when the callable has a ``return <expr>`` (a value consumed downstream)."""
    for node in ast.walk(func):
        if isinstance(node, ast.Return) and node.value is not None:
            return True
    return False


# Airflow injects execution context (the templated context dict, the task instance ``ti``, XCom)
# into a callable at runtime. flowx runs the callable as a plain notebook with no Airflow runtime,
# so a callable that reads task context or XCom cannot be lowered deterministically.
_TASK_CONTEXT_PARAMS: frozenset[str] = frozenset(
    {
        "conf",
        "dag",
        "dag_run",
        "data_interval_end",
        "data_interval_start",
        "ds",
        "ds_nodash",
        "execution_date",
        "logical_date",
        "macros",
        "params",
        "run_id",
        "task",
        "task_instance",
        "templates_dict",
        "ti",
        "ts",
        "ts_nodash",
        "ts_nodash_with_tz",
        "var",
    }
)
_XCOM_METHODS: frozenset[str] = frozenset({"xcom_pull", "xcom_push"})


def task_context_reason(func: ast.FunctionDef) -> str | None:
    """Returns a short reason if *func* depends on Airflow task context / XCom, else None.

    Detects a ``**context`` / ``**kwargs`` catch-all (Airflow passes the whole templated context
    dict there), a ``ti`` / ``task_instance`` parameter, and ``xcom_pull`` / ``xcom_push`` calls.
    These make the callable unrunnable as a plain notebook, so the caller routes it to a placeholder
    for manual/agentic translation rather than emitting code that fails at runtime.
    """
    args = func.args
    if args.kwarg is not None:
        return f"callable takes **{args.kwarg.arg} (Airflow task context)"
    named = {a.arg for a in (args.posonlyargs + args.args + args.kwonlyargs)}
    hit = sorted(named & _TASK_CONTEXT_PARAMS)
    if hit:
        return f"callable takes the '{hit[0]}' task-instance parameter"
    for node in ast.walk(func):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in _XCOM_METHODS:
            return f"callable calls {node.func.attr}() (XCom)"
    return None


def airflow_runtime_reason(func: ast.FunctionDef, source: str) -> str | None:
    """Returns why a callable requires Airflow runtime behavior that cannot be emitted safely."""
    context_reason = task_context_reason(func)
    if context_reason is not None:
        return context_reason

    module = ast.parse(source)
    enclosing_statements = _enclosing_statements(module, func)
    definitions, assignments = _module_symbols(module, enclosing_statements)
    dependency_names, _ = _closure(func, definitions, assignments)
    closure_nodes = [
        func,
        *(definitions.get(name) or assignments[name] for name in dependency_names),
    ]
    closure_source = "\n".join(filter(None, (ast.get_source_segment(source, node) for node in closure_nodes)))
    connections = sorted(templating.airflow_connection_names(closure_source))
    if connections:
        return f"callable reads Airflow connection '{connections[0]}' as a Connection object"
    import_reason = _airflow_runtime_import_reason(
        module,
        enclosing_statements,
        closure_nodes,
    )
    if import_reason is not None:
        return import_reason
    unavailable = unavailable_imports(module, enclosing_statements, closure_nodes)
    if unavailable:
        return (
            f"callable imports {', '.join(unavailable)}, which Databricks compute does not provide (a package "
            "installed on the Airflow worker, or a module from the Airflow project); add it as a task library "
            "or port it with the callable"
        )
    unresolved_names = _unresolved_closure_names(func, source)
    if unresolved_names:
        return f"captures nonliteral closure '{unresolved_names[0]}'"
    return None


def _is_available(path: str) -> bool:
    """Returns whether an absolute import path is provided by the standard library or the runtime.

    A path is provided when it or one of its parent packages is listed, such as ``google.protobuf`` for
    ``google.protobuf.json_format``, or when it is a namespace that listed packages live in, such as a bare
    ``import google``.
    """
    parts = path.split(".")
    if parts[0] in sys.stdlib_module_names or parts[0] in _AIRFLOW_IMPORT_ROOTS:
        return True
    if any(entry.startswith(f"{path}.") for entry in RUNTIME_PACKAGES):
        return True
    return any(".".join(parts[:length]) in RUNTIME_PACKAGES for length in range(1, len(parts) + 1))


def _imported_paths(statement: ast.stmt, bound_name: str | None = None) -> list[str]:
    """Returns the modules an import statement loads, as absolute dotted paths or ``.``-prefixed relative ones.

    With *bound_name*, only the path of the alias that binds that name is returned.
    """
    paths: list[str] = []
    if isinstance(statement, ast.Import):
        for alias in statement.names:
            if bound_name is None or (alias.asname or alias.name.split(".")[0]) == bound_name:
                paths.append(alias.name)
    elif isinstance(statement, ast.ImportFrom):
        module = statement.module or ""
        for alias in statement.names:
            if bound_name is not None and (alias.asname or alias.name) != bound_name:
                continue
            if statement.level:
                paths.append("." * statement.level + module.split(".")[0])
            else:
                paths.append(f"{module}.{alias.name}" if alias.name != "*" else module)
    return paths


def _reported_name(path: str) -> str:
    """Returns the package to report for an unavailable import path.

    That is the shortest leading part of the path that is not a namespace the runtime partly installs:
    ``snowflake`` for ``snowflake.connector``, but ``google.cloud.bigquery`` for ``google.cloud.bigquery.Client``.
    """
    parts = path.split(".")
    for length in range(1, len(parts) + 1):
        prefix = ".".join(parts[:length])
        if not any(entry.startswith(f"{prefix}.") for entry in RUNTIME_PACKAGES):
            return prefix
    return path


def unavailable_imports(
    module: ast.Module, enclosing_statements: list[ast.stmt], closure_nodes: Sequence[ast.AST]
) -> list[str]:
    """Returns the modules emitted callable code imports that Databricks compute does not have.

    Covers imports inside the callable and its helpers and module-level imports they use. Standard library
    and Databricks Runtime packages are available; a relative import names a module of the Airflow project.
    """
    missing: list[str] = []

    def add(path: str) -> None:
        if path.startswith("."):
            name = path
        elif _is_available(path):
            return
        else:
            name = _reported_name(path)
        if name not in missing:
            missing.append(name)

    for closure_node in closure_nodes:
        for imported in ast.walk(closure_node):
            if isinstance(imported, (ast.Import, ast.ImportFrom)):
                for path in _imported_paths(imported):
                    add(path)
    bindings = _import_bindings(module, enclosing_statements)
    for closure_node in closure_nodes:
        for name in sorted(_names_used(closure_node)):
            if name in bindings:
                for path in _imported_paths(bindings[name][0], name):
                    add(path)
    return missing


def _airflow_runtime_import_reason(
    module: ast.Module,
    enclosing_statements: list[ast.stmt],
    closure_nodes: Sequence[ast.AST],
) -> str | None:
    """Returns why an Airflow-bound name in emitted callable code cannot run without Airflow."""
    for closure_node in closure_nodes:
        for imported in ast.walk(closure_node):
            if isinstance(imported, ast.Import):
                roots = {alias.name.split(".")[0] for alias in imported.names}
            elif isinstance(imported, ast.ImportFrom):
                roots = {(imported.module or "").split(".")[0]}
            else:
                continue
            unavailable = sorted(roots & _AIRFLOW_IMPORT_ROOTS)
            if unavailable:
                return f"callable contains Airflow runtime import {unavailable[0]!r}"
    imports = _import_bindings(module, enclosing_statements)
    decorator_name_ids = {
        id(name)
        for closure_node in closure_nodes
        for function in ast.walk(closure_node)
        if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef))
        for decorator in function.decorator_list
        for name in ast.walk(decorator)
        if isinstance(name, ast.Name)
    }
    loaded_names = [
        name
        for closure_node in closure_nodes
        for name in ast.walk(closure_node)
        if isinstance(name, ast.Name) and isinstance(name.ctx, ast.Load) and id(name) not in decorator_name_ids
    ]
    airflow_names = {
        name.id for name in loaded_names if name.id in imports and imports[name.id][1] in _AIRFLOW_IMPORT_ROOTS
    }
    if "Variable" in airflow_names:
        supported_variable_ids: set[int] = set()
        for closure_node in closure_nodes:
            for call in (node for node in ast.walk(closure_node) if isinstance(node, ast.Call)):
                function = call.func
                if not (
                    isinstance(function, ast.Attribute)
                    and function.attr == "get"
                    and isinstance(function.value, ast.Name)
                    and function.value.id == "Variable"
                ):
                    continue
                supported_variable_ids.add(id(function.value))
                literal_key = (
                    call.args[0].value
                    if len(call.args) == 1
                    and not call.keywords
                    and isinstance(call.args[0], ast.Constant)
                    and isinstance(call.args[0].value, str)
                    else None
                )
                if literal_key is None or not literal_key.isascii() or not literal_key.isidentifier():
                    return "callable calls Variable.get() with a dynamic key or Airflow-only options"
        if any(name.id == "Variable" and id(name) not in supported_variable_ids for name in loaded_names):
            return "callable uses Airflow Variable outside the supported Variable.get('literal_name') form"
        airflow_names.remove("Variable")
    if airflow_names:
        return f"callable uses Airflow runtime import {sorted(airflow_names)[0]!r}"
    return None


def _unresolved_closure_names(func: ast.FunctionDef, source: str) -> list[str]:
    """Returns loaded names that the generated standalone definition cannot resolve."""
    module = ast.parse(source)
    enclosing_statements = _enclosing_statements(module, func)
    definitions, assignments = _module_symbols(module, enclosing_statements)
    imports = _import_bindings(module, enclosing_statements)

    bound = {func.name, *definitions, *assignments, *imports, *dir(builtins), "dbutils", "sc", "spark"}
    for node in ast.walk(func):
        if isinstance(node, ast.arg):
            bound.add(node.arg)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            bound.add(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            bound.add(node.name)
        elif isinstance(node, ast.Import):
            bound.update((alias.asname or alias.name).split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            bound.update(alias.asname or alias.name for alias in node.names)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            bound.add(node.name)

    decorator_names = {name for decorator in func.decorator_list for name in _names_used(decorator)}
    unresolved = _names_used(func) - bound - decorator_names
    return sorted(unresolved)
