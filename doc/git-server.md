# Git repositories on the HTTP server

**Status: Experimental.** Names and answers may still change.

With `:git` in its config, the standalone server serves cataloged databases to Git
clients. A repository is then a Datahike database: its commits, files, and the
definitions in its code and documents can be queried, joined and subscribed to like
other data. It is meant as a second remote beside the place where you review and
merge: there are no pull requests, web pages or hooks, and no SSH.

[Geschichte](https://github.com/replikativ/geschichte) speaks the protocol and reads
the code, with [Lesart](https://github.com/replikativ/lesart) for other languages
than Clojure. Neither is part of the server's jar, so put them on the classpath:

```clojure
;; deps.edn
{:deps {org.replikativ/datahike-http-server {:mvn/version "RELEASE"}
        org.replikativ/geschichte {:mvn/version "RELEASE"
                                   ;; It is in the server's jar.
                                   :exclusions [org.replikativ/datahike]}
        org.replikativ/lesart {:mvn/version "RELEASE"}}}
```

```clojure
;; server.edn
{:port 4444
 :token "…"
 :system-db {:store {:backend :file :path "/srv/datahike/system"}}
 :create-database {:store {:backend :file :path "/srv/datahike/databases"}}
 :git {}}          ; :prefix "/git", :max-pack-bytes, :index? false
```

```console
$ clojure -M -m datahike.http.main server.edn
$ git push http://127.0.0.1:4444/git/notes.git main
```

The push makes the database `notes`, since `:create-database` says where to keep it.
For that the caller must be allowed to `:create`, as for `create-database`: by the
built-in permissions this is a server admin, such as whoever has the `:token`.
Without a `:store` there, create a database first and push to it. One without
anything in it becomes a repository, and one with data of another kind is refused.

Git asks for a user name, which does not matter, and a password, which is the
token: what the server otherwise takes as `authorization: token …` or, if that is
what the `:validator` expects, as `Bearer …`. The [permissions](http-routes.md) of the database apply:
a `reader` may clone and ask, a `writer` push. Put TLS in front of the server before
others can reach it.

## Queries

A [client](distributed.md) connects by the name and queries as usual. The code is
indexed after a push, which takes a few minutes for thousands of commits the first
time, and well under a second for one more commit.

```clojure
(require '[datahike.http.client :as d])

(defn repository [name]
  (d/connect {:name name
              :remote-peer {:backend :datahike-server :url "http://127.0.0.1:4444" :token "…"}}))

(def library (repository "library"))
(def app (repository "app"))

;; What changed in the library that the app uses, and in which commit?
(d/q '[:find ?time ?var ?message
       :in $app $lib
       :where
       [$app ?ref :code.ref/name "refs/heads/main"]
       [$app ?file :code.file/ref ?ref]
       [$app ?file :code.file/forms ?form]
       [$app ?form :code.form/uses ?var]
       [$lib ?definition :code.form/defines ?var]
       [$lib ?change :code.change/added ?definition]
       [$lib ?change :code.change/commit ?commit]
       [$lib ?commit :geschichte.commit/time ?time]
       [$lib ?commit :geschichte.commit/message ?message]]
     @app @library)
```

The attributes are in Geschichte's
[code search](https://github.com/replikativ/geschichte/blob/main/doc/code-search.md).
Names come from the source text, not from a compiler: a use that only a macro makes
may be missing.

Common questions need no Datalog. `/git/notes/-/uses?name=…` and others answer in
JSON, for scripts and CI: what a branch affects, which tests to run for it, and which
mistakes it adds to Clojure code, like text from a request in an SQL statement. See
Geschichte's [server](https://github.com/replikativ/geschichte/blob/main/doc/server.md).

## Office files

Files of Word, Excel, PowerPoint and LibreOffice are read into the same index: the cells
and formulas of a workbook, the sections of a document, the slides of a presentation.
So the server can tell where a number comes from:

```console
$ curl -H "Authorization: token $TOKEN" \
    'http://127.0.0.1:4444/git/office/-/history?name=budget.xlsx%23Budget!B3'
[{"name": "Budget!B2", "before": null, "after": "20",
  "author": "Ada <ada@example.org>", "message": "Budget", …},
 {"name": "Budget!B3", "before": "20", "after": "25",
  "author": "Grace <grace@example.org>", "message": "Dearer ink", …}]
```

The second commit also inserted a row, so the cell was called `B2` before. `uses` has the
formulas that need a cell, and `diff` the cells, formulas and sections that a commit
changed. In Datalog, all versions of a section and who wrote them:

```clojure
(d/q '[:find ?time ?author ?text
       :in $ ?name
       :where
       [?form :code.form/defines ?name]
       [?form :code.form/text ?text]
       [?change :code.change/added ?form]
       [?change :code.change/commit ?commit]
       [?commit :geschichte.commit/time ?time]
       [?commit :geschichte.commit/author ?author]]
     @office "report.docx#Scope")
```

The author is whoever made the commit; tracked changes in a document do not count. The
smallest part of a document is a section. A file that was renamed begins a new history.
Styles, pictures and macros are not read, and `.doc`, `.xls` and `.ppt` not at all. Of a
workbook with more than 5,000 cells the index has only the formulas and text. See
[Office documents](https://github.com/replikativ/geschichte/blob/main/doc/code-search.md#office-documents).
