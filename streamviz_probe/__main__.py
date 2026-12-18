"""Allow ``python -m streamviz_probe ...`` as well as the ``svprobe`` script."""

from .cli import main

raise SystemExit(main())
