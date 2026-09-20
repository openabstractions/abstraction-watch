"""Alias of ``abstraction.watch``, kept so existing imports keep working."""

import sys

from abstraction import watch as _watch

sys.modules[__name__] = _watch
