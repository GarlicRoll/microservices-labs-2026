#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_dir"
: "${PLANTUML_JAR:?Set PLANTUML_JAR to plantuml-1.2026.0.jar}"
java_bin="${JAVA_BIN:-java}"
expected_sha=b3da2f352a835615ecb63eb754930f8aab57363d5fe1a0660bf2a12827b6b553
actual_sha="$(sha256sum "$PLANTUML_JAR")"
if [[ "${actual_sha%% *}" != "$expected_sha" ]]; then
  echo 'PlantUML JAR checksum does not match version 1.2026.0.' >&2
  exit 1
fi

"$java_bin" -Djava.awt.headless=true -jar "$PLANTUML_JAR" -checkonly helpers/*.puml helpers/components/*.puml
"$java_bin" -Djava.awt.headless=true -jar "$PLANTUML_JAR" -tsvg helpers/container-diagram.puml
"$java_bin" -Djava.awt.headless=true -jar "$PLANTUML_JAR" -tsvg -o ../docs/architecture helpers/context-map.puml
"$java_bin" -Djava.awt.headless=true -jar "$PLANTUML_JAR" -tsvg -o ../../docs/architecture/components helpers/components/*.puml
