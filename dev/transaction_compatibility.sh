#!/usr/bin/env bash
# Run from the repository with compiled Java classes. The pinned revision
# has identical Java sources and uses the same dependency classpath.
set -euo pipefail
cd "$(dirname "$0")/.."
here="$PWD"
baseline=2f105b26
export CHECKDIR=$(mktemp -d)
trap 'rm -rf -- "$CHECKDIR"' EXIT
git diff --quiet "$baseline" -- '*.java' || { echo 'Java changed. Compile the two revisions separately.' >&2; exit 1; }
mkdir -p "$CHECKDIR/baseline/target"
git archive "$baseline" | tar -x -C "$CHECKDIR/baseline"
cp -a target/classes "$CHECKDIR/baseline/target/"
classpath=$(clojure -Spath -A:test)
for phase in base trial rollback forward; do
  (
    if [[ $phase == base || $phase == rollback ]]; then cd "$CHECKDIR/baseline"; fi
    java -Xmx2500m -XX:ActiveProcessorCount=3 -cp "src:$classpath" clojure.main \
      "$here/dev/transaction_compatibility.clj" "$phase"
  )
done
