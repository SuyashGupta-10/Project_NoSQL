#!/usr/bin/env bash
# Builds mapreduce/build/logetl-mr.jar (Java 8 bytecode). macOS/Linux/Git-Bash equivalent of build.ps1.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
mkdir -p "$here/lib" "$here/build/classes"
for j in /opt/hadoop/share/hadoop/common/hadoop-common-3.3.6.jar \
         /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-client-core-3.3.6.jar; do
  [ -f "$here/lib/$(basename "$j")" ] || docker cp "logetl-namenode:$j" "$here/lib/"
done
sep=":"; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) sep=";";; esac
cp="$(ls "$here"/lib/*.jar | paste -sd "$sep" -)"
javac --release 8 -nowarn -cp "$cp" -d "$here/build/classes" $(find "$here/src" -name '*.java')
jar_tool="$(command -v jar || echo "$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java.home = //p')/bin/jar")"
"$jar_tool" --create --file "$here/build/logetl-mr.jar" --main-class logetl.mr.Driver -C "$here/build/classes" .
echo "built $here/build/logetl-mr.jar"
