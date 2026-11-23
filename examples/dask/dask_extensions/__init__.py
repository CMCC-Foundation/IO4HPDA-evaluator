# Importing these packages registers the Dask classes with IO4HPDA,
# making them resolvable by name from the configuration files.
from . import common
from . import local
from . import fdo
from . import vorticity
from . import lossy_compression
from .common.framework import ESiWACEFramework
