"""Run the integrated Ignition CLI in a subprocess.

The repository test suite stubs optional native modules in ``conftest``. A
fresh subprocess does not inherit those stubs, so install the same minimal
stubs before importing the plugin's parent package.
"""

import sys
from unittest.mock import MagicMock

sys.modules.setdefault("libtorrent", MagicMock())
sys.modules.setdefault("sklearn", MagicMock())
sys.modules.setdefault("sklearn.metrics", MagicMock())

from haven_cli.plugins.builtin.ignition_catalog.__main__ import main  # noqa: E402

raise SystemExit(main())
