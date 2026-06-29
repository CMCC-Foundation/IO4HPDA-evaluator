"""Registry of IO4HPDA extension classes.

Subclasses of IO4HPDATask, IO4HPDAEnvironment and IO4HPDADataLoader are
registered automatically when their defining module is imported, so that
configuration files can reference them by class name.
"""

_registry = {}


def register(cls):
    _registry[cls.__name__] = cls
    return cls


def get_class(name):
    try:
        return _registry[name]
    except KeyError:
        available = ', '.join(sorted(_registry)) or '<none>'
        raise KeyError(
            f"Unknown class '{name}'. Import the module that defines it "
            f"before loading the configuration. Registered classes: {available}"
        ) from None
