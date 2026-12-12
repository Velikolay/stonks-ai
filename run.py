#!/usr/bin/env python3
"""Run the filings API server on localhost:8000 (``make run``)."""

import os
import sys

import uvicorn
from dotenv import load_dotenv

load_dotenv()


def main() -> None:
    """Start the API with reload; it needs DATABASE_URL, from the env or .env."""
    if not os.getenv("DATABASE_URL"):
        print("❌ DATABASE_URL is not set; put it in .env (see env.example)")
        sys.exit(1)

    print("🌐 Starting server on http://localhost:8000")
    print("📚 API documentation available at http://localhost:8000/docs")
    try:
        uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True, log_level="info")
    except KeyboardInterrupt:
        print("\n🛑 Server stopped by user")


if __name__ == "__main__":
    main()
