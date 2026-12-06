#!/usr/bin/env bash
# Компиляция и запуск модульных тестов PriorityAwareStickyPartitioner (без Maven/Gradle)
set -euo pipefail
cd "$(dirname "$0")"

CP_LIBS="lib/kafka-clients.jar:lib/slf4j-api.jar"

mkdir -p target/classes target/test-classes

javac -cp "${CP_LIBS}" -d target/classes src/main/java/*.java
javac -cp "${CP_LIBS}:lib/junit-platform-console-standalone.jar:target/classes" \
      -d target/test-classes src/test/java/*.java

java -jar lib/junit-platform-console-standalone.jar execute \
     --class-path "target/classes:target/test-classes:${CP_LIBS}" \
     --scan-class-path target/test-classes \
     --details=tree
