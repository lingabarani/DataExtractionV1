"""Business-stage agents; older supervisor symbols remain lazy compatibility exports."""
from importlib import import_module
import warnings

_LEGACY_EXPORTS = {
    "AgentDecision": "packages.supervisor.base_supervisor",
    "BaseAgent": "packages.supervisor.base_supervisor",
    "BaseSupervisor": "packages.supervisor.base_supervisor",
    "DataQualityAgent": "packages.supervisor.quality_monitor",
    "QualityMonitor": "packages.supervisor.quality_monitor",
    "ResourceManagerAgent": "packages.supervisor.resource_monitor",
    "ResourceMonitor": "packages.supervisor.resource_monitor",
    "tools": "packages.supervisor.tools",
}

__all__ = list(_LEGACY_EXPORTS)


def __getattr__(name: str):
    if name not in _LEGACY_EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    warnings.warn(
        f"packages.agents.{name} is a legacy supervisor export; use packages.supervisor instead.",
        DeprecationWarning,
        stacklevel=2,
    )
    module = import_module(_LEGACY_EXPORTS[name])
    value = module if name == "tools" else getattr(module, name)
    globals()[name] = value
    return value
