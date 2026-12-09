"""``gravelwake.forensic`` 别名入口，实现见 :mod:`gravelwake.forensics`。"""

from .forensics import (
    MAX_FORENSIC_KEYS,
    ForensicServer,
    Winning,
    coerce_keys,
    fingerprint_volume,
    load_keys_file,
    main,
    query_forensics,
    serve_forensic,
)

__all__ = [
    "MAX_FORENSIC_KEYS",
    "ForensicServer",
    "Winning",
    "coerce_keys",
    "fingerprint_volume",
    "load_keys_file",
    "main",
    "query_forensics",
    "serve_forensic",
]


if __name__ == "__main__":
    raise SystemExit(main())
