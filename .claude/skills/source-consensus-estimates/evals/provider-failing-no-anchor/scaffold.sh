#!/usr/bin/env bash
# Copy this case's files into the agent's empty workspace: the agent never
# sees the repository, so a case is the same on every day it runs.
set -euo pipefail
cp -R "$(dirname "$0")/files/." .
