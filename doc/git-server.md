# Git repositories on the HTTP server

Experimental. With `:git` in its config, the standalone server serves cataloged
databases to Git clients. A repository is then a Datahike database: its commits,
files, and the definitions in its code and documents can be queried, joined and
subscribed to like other data. [Geschichte](https://github.com/replikativ/geschichte)
speaks the protocol and has to be on the classpath, as with the `:git-server` alias.

```clojure
{:port 4444
 :token "…"
 :system-db {:store {:backend :file :path "/srv/datahike/system"}}
 :git {}}          ; :prefix "/git", :max-pack-bytes, :index? false
```

Create a database as usual and push to it. A database without anything in it
becomes a repository; one with data of another kind is refused.

```console
$ git push http://127.0.0.1:4444/git/notes.git main
```

Git asks for a user name, which does not matter, and a password, which is the
token: what the server otherwise takes as `authorization: token …`, for its own
`:token` and for a `:validator`. The [permissions](http-routes.md) of the database apply:
a `reader` may clone and ask, a `writer` push.

`/git/notes/-/uses?name=…` and others answer questions about history and code; see
Geschichte's `doc/server.md`. Everything else is a query over the attributes in its
`doc/code-search.md`, also from a [thin client](thin-client.md):

```clojure
;; Who changed which definitions, in code and documents
(d/q '[:find ?path ?name ?author
       :where
       [?change :code.change/path ?path]
       [?change :code.change/added ?form]
       [?form :code.form/name ?name]
       [?change :code.change/commit ?commit]
       [?commit :geschichte.commit/author ?author]]
     @conn)
```
