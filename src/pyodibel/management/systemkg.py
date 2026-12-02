"""
System Knowledge Graph for PyODIBEL (experimental).

Represents odibel actions and implementations as a knowledge graph,
enabling tracking and querying of system operations, data flows, and
component relationships.

Importing the module always works. :func:`require_kgcore` returns
``KnowledgeGraph`` when ``kgcore`` is installed. ``kgcore`` is a project
dependency on Python 3.12 and is skipped on older interpreters.
"""

try:
    from kgcore.api import KnowledgeGraph
except ImportError:
    KnowledgeGraph = None


def require_kgcore():
    """Return ``kgcore.api.KnowledgeGraph`` or raise an informative ImportError."""
    if KnowledgeGraph is None:
        raise ImportError(
            "pyodibel.management.systemkg requires kgcore (kgcore.api.KnowledgeGraph). "
            "It is a pyodibel dependency on Python 3.12."
        )
    return KnowledgeGraph
