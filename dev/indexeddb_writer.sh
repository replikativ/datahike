#!/usr/bin/env bash
# Run with a Konserve checkout whose IndexedDB release closes the native handle.
# Move indexeddb-writer-test into :browser-ci when that release is pinned.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(cd "${1:?Pass the path to a compiled Konserve checkout}" && pwd)
path=$(node -p 'JSON.stringify(process.argv[1])' "$root")
clojure -Sdeps "{:aliases {:idb {:override-deps {org.replikativ/konserve {:local/root $path}}}}}" \
  -J-Xss6m -M:cljs:test:idb -e '
(require (quote [shadow.cljs.devtools.api :as sh]))
(assert (= :done (sh/release :browser-ci
                  {:config-merge [{:output-to "target/indexeddb-writer.js"
                                   :ns-regexp "^datahike[.]test[.]indexeddb-writer-test$"}]})))
(System/exit 0)'
node - <<'JS'
const karma = require('karma')
karma.config.parseConfig(require.resolve('./karma.conf.js'), {files: ['indexeddb-writer.js']},
                         {promiseConfig: true, throwErrors: true})
  .then(config => new karma.Server(config, code => process.exit(code)).start())
  .catch(error => { console.error(error); process.exit(1) })
JS
