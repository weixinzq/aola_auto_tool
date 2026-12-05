"""Export the API description without running the application lifespan."""

import json
from pathlib import Path

from src.interfaces.http import create_app


def main() -> None:
    destination = Path(__file__).resolve().parents[1] / "doc" / "openapi.json"
    schema = create_app().openapi()
    destination.write_text(json.dumps(schema, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
