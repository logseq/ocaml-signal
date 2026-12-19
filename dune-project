(lang dune 3.17)
(using melange 0.1)

(name ocaml-signal)
(version 0.1.0)

(generate_opam_files true)

(source
 (github logseq/ocaml-signal))

(package
 (name ocaml-signal)
 (maintainers "Tienson Qin <tiensonqin@gmail.com>")
 (authors "Tienson Qin")
 (license MIT)
 (documentation https://github.com/logseq/ocaml-signal)
 (synopsis "A small statically typed incremental runtime for OCaml")
 (description
  "Reactive values, scoped state, lifecycle, effects, switches, and keyed collections.")
 (depends
  (ocaml (= 5.5.2))
  (dune (= 3.24.2))
  (melange (= 7.0.1-55))
  (alcotest :with-test)
  (qcheck-core (and :with-test (>= 0.25)))))
