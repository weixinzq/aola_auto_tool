"""Export the API description without running the application lifespan."""

import json
import sys
from pathlib import Path


def main() -> None:
    project_root = Path(__file__).resolve().parents[1]
    if not __package__:
        # Direct execution starts with scripts/ on the import path.
        sys.path.insert(0, str(project_root))

    from src.interfaces.http import create_app

    destination = project_root / "doc" / "openapi.json"
    schema = create_app().openapi()
    destination.write_text(json.dumps(schema, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
