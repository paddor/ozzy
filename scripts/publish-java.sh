#!/usr/bin/env bash
# Uploads the JARs that scripts/check-java.sh built to Maven Central.
set -euo pipefail
source "$(dirname "$0")/ozzy_tools.sh"
cd "$ozzy_repo_root"
ozzy_java_build="$CARGO_TARGET_DIR/java"
ozzy_java_platform="linux-$(uname -m)"
ozzy_java_version="$(./scripts/ozzy_cargo metadata --no-deps --format-version 1 --offline | \
    jq -r '.packages[] | select(.name == "ozzy-java") | .version')"
ozzy_pom_version="$(sed -n 's|^  <version>\(.*\)</version>$|\1|p' bindings/java/pom.xml)"
if [[ "$ozzy_pom_version" != "$ozzy_java_version" ]]; then
    echo "pom version $ozzy_pom_version differs from workspace $ozzy_java_version" >&2
    exit 1
fi
if [[ "${GITHUB_REF_TYPE:-}" == tag && "$GITHUB_REF_NAME" != "ozzy-v$ozzy_java_version" ]]; then
    echo "tag $GITHUB_REF_NAME does not release ozzy-java $ozzy_java_version" >&2
    exit 1
fi
ozzy_java_native="$ozzy_java_build/native-resources/io/ozzy/native/$ozzy_java_platform/libozzy_java.so"
if [[ ! -f "$ozzy_java_native" ]]; then
    echo "missing $ozzy_java_native; run OZZY_JAVA_RELEASE=1 scripts/check-java.sh" >&2
    exit 1
fi
mvn -B -ntp -f bindings/java/pom.xml -P release "-Dozzy.buildDir=$ozzy_java_build" \
    "-Dozzy.platform=$ozzy_java_platform" "$@" deploy
