#!/usr/bin/env bash
set -euo pipefail

work_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
: "${PLANTUML_JAR:?Set PLANTUML_JAR to plantuml-1.2026.0.jar}"
if [[ ! -f "$PLANTUML_JAR" ]]; then
  echo 'PlantUML JAR does not exist.' >&2
  exit 1
fi
jar_path="$(realpath -- "$PLANTUML_JAR")"
java_bin="${JAVA_BIN:-java}"
if [[ "$java_bin" == */* ]]; then
  java_bin="$(realpath -- "$java_bin")"
fi
if ! command -v "$java_bin" >/dev/null 2>&1; then
  echo 'Java is not available; set JAVA_BIN to the Java executable.' >&2
  exit 1
fi
expected_sha=b3da2f352a835615ecb63eb754930f8aab57363d5fe1a0660bf2a12827b6b553
actual_sha="$(sha256sum "$jar_path")"
if [[ "${actual_sha%% *}" != "$expected_sha" ]]; then
  echo 'PlantUML JAR checksum does not match version 1.2026.0.' >&2
  exit 1
fi

inputs=()
if (( $# > 0 )); then
  for name in "$@"; do
    case "$name" in
      sequence|saga|state-machine) name="$name.puml" ;;
      sequence.puml|saga.puml|state-machine.puml) ;;
      *) echo "Unknown diagram: $name" >&2; exit 1 ;;
    esac
    if [[ ! -f "$work_dir/helpers/$name" ]]; then
      echo "Diagram source does not exist: $name" >&2
      exit 1
    fi
    inputs+=("$work_dir/helpers/$name")
  done
else
  shopt -s nullglob
  inputs=("$work_dir"/helpers/*.puml)
  if (( ${#inputs[@]} == 0 )); then
    echo 'No PlantUML sources found in helpers/.' >&2
    exit 1
  fi
fi

mkdir -p "$work_dir/docs/architecture"
"$java_bin" -Djava.awt.headless=true -DPLANTUML_LIMIT_SIZE=16000 -jar "$jar_path" -charset UTF-8 -checkonly "${inputs[@]}"
"$java_bin" -Djava.awt.headless=true -DPLANTUML_LIMIT_SIZE=16000 -jar "$jar_path" -charset UTF-8 -tsvg -o "$work_dir/docs/architecture" "${inputs[@]}"
