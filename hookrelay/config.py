import tomllib


def load(path):
    with open(path, "rb") as f:
        sources = tomllib.load(f).get("sources", {})
    for name, src in sources.items():
        if not src.get("secret") or not src.get("destinations"):
            raise ValueError(f"source {name!r} needs a secret and at least one destination")
        src.setdefault("signature_header", "X-Signature")
    return sources
