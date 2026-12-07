(ns ^:ansatz/lean datahike.model.value
  "Datahike values, their total order and their equality key: part 1 of the
  model (README), following the 0.9 design note, section 5.

  Status: DRAFT, not yet loaded into the kernel. Written without a REPL while
  memory was taken by other jobs; the first REPL session will fix syntax and
  recursion details.

  Encodings, chosen so the order needs only Nat arithmetic:
  - A comparison result is `Cmp`: lt | eq | gt.
  - A signed integer is a sign and a magnitude (`SNat`). Zero has one meaning
    whatever its sign bit, which is exactly how -0.0 and 0.0 behave.
  - A finite number is an exact rational `num / den`, with `den > 0` and a
    signed numerator. Every finite double, float, long, bigint, bigdec and
    ratio is such a rational, so numbers of different carriers compare
    numerically.
  - `Num` adds the non-finite values: -inf < finite < +inf < NaN.
  - A number carries its carrier (long 0, double 1, float 2, bigint 3,
    bigdec 4, ratio 5) and a payload: what is stored but does not take part
    in the order or the equality key (the sign of a zero, a bigdec's scale).
  - Strings, keyword and symbol parts are lists of Unicode code points.
  - UUIDs, byte arrays and the encoded bytes of other values are lists of
    unsigned bytes.
  - Tuples are not modelled yet (a nested inductive); they come next.

  The order (design 5.3):
  1. by type rank (`rank`), with gaps for future types;
  2. within a rank:
     - booleans: false < true;
     - numbers: numerically; equal numbers by carrier;
     - instants: seconds, then nanoseconds;
     - strings, keywords, symbols: code points, lexicographically; keywords
       and symbols without a namespace first;
     - uuids, bytes, other: unsigned bytes, lexicographically.

  The equality key is the value without its payload. The intended theorem
  (proof/datahike/proof/value.clj, to come) is
  `vcmp a b = eq  <->  key a = key b`, together with the total-order laws."
  (:require [ansatz.core :as a]))

(a/load-init!)

;; ---------------------------------------------------------------------------
;; Comparison results

(a/inductive Cmp []
  (lt)
  (eq)
  (gt))

(a/defn cmp-nat [x :- Nat, y :- Nat] Cmp
  (if (Nat.blt x y) Cmp.lt (if (Nat.beq x y) Cmp.eq Cmp.gt)))

;; Lexicographic: the first difference decides; a proper prefix sorts first.
(a/defn cmp-then [first :- Cmp, second :- Cmp] Cmp
  (match first (lt) Cmp.lt (eq) second (gt) Cmp.gt))

(a/defn cmp-list [xs :- (List Nat), ys :- (List Nat)] Cmp
  (match xs
    nil (match ys nil Cmp.eq (cons y ys2) Cmp.lt)
    (cons x xs2) (match ys
                   nil Cmp.gt
                   (cons y ys2) (cmp-then (cmp-nat x y) (cmp-list xs2 ys2)))))

;; ---------------------------------------------------------------------------
;; Signed naturals and exact rationals

;; neg = true means negative; a zero magnitude is zero whatever neg says.
(a/structure SNat [] (neg Bool) (mag Nat))

(a/defn snat-zero? [x :- SNat] Bool (Nat.beq (:mag x) 0))

(a/defn cmp-snat [x :- SNat, y :- SNat] Cmp
  (if (Bool.and (snat-zero? x) (snat-zero? y))
    Cmp.eq
    (if (Bool.and (:neg x) (Bool.not (snat-zero? x)))
      ;; x < 0
      (if (Bool.and (:neg y) (Bool.not (snat-zero? y)))
        (cmp-nat (:mag y) (:mag x))           ; both negative: larger magnitude is smaller
        Cmp.lt)
      ;; x >= 0
      (if (Bool.and (:neg y) (Bool.not (snat-zero? y)))
        Cmp.gt
        (cmp-nat (:mag x) (:mag y))))))

;; num / den with den > 0. Compare by cross-multiplication: the denominators
;; are positive, so the signs of the numerators carry over.
(a/structure Rat [] (num SNat) (den Nat))

(a/defn scale [x :- SNat, k :- Nat] SNat (SNat.mk (:neg x) (Nat.mul (:mag x) k)))

(a/defn cmp-rat [x :- Rat, y :- Rat] Cmp
  (cmp-snat (scale (:num x) (:den y)) (scale (:num y) (:den x))))

;; ---------------------------------------------------------------------------
;; Numbers

(a/inductive Num []
  (neginf)
  (fin [r Rat])
  (posinf)
  (nan))

(a/defn num-class [x :- Num] Nat
  (match x (neginf) 0 (fin r) 1 (posinf) 2 (nan) 3))

(a/defn cmp-num [x :- Num, y :- Num] Cmp
  (match x
    (fin r) (match y (fin s) (cmp-rat r s)
                   (neginf) Cmp.gt (posinf) Cmp.lt (nan) Cmp.lt)
    (neginf) (cmp-nat 0 (num-class y))
    (posinf) (cmp-nat 2 (num-class y))
    (nan) (cmp-nat 3 (num-class y))))

;; ---------------------------------------------------------------------------
;; Values

(a/inductive Value []
  (vbool [b Bool])
  (vnum [carrier Nat] [x Num] [payload Nat])
  (vinst [sec SNat] [nanos Nat])
  (vstr [cps (List Nat)])
  (vkw [has-ns Bool] [ns (List Nat)] [name (List Nat)])
  (vsym [has-ns Bool] [ns (List Nat)] [name (List Nat)])
  (vuuid [bytes (List Nat)])
  (vbytes [bytes (List Nat)])
  (vother [encoded (List Nat)]))

;; Type ranks (design 5.3), with gaps for future types.
(a/defn rank [v :- Value] Nat
  (match v
    (vbool b) 10
    (vnum c x p) 20
    (vinst s n) 30
    (vstr cs) 40
    (vkw h n m) 50
    (vsym h n m) 60
    (vuuid bs) 70
    (vbytes bs) 80
    (vother bs) 100))

(a/defn cmp-bool [x :- Bool, y :- Bool] Cmp
  (cmp-nat (if x 1 0) (if y 1 0)))

;; Names without a namespace sort before names with one.
(a/defn cmp-name [h1 :- Bool, ns1 :- (List Nat), n1 :- (List Nat),
                  h2 :- Bool, ns2 :- (List Nat), n2 :- (List Nat)] Cmp
  (cmp-then (cmp-bool h1 h2)
            (cmp-then (cmp-list ns1 ns2) (cmp-list n1 n2))))

;; Within one rank. Called only when both values have the same rank; the
;; fallback arms are unreachable then.
(a/defn cmp-same [v :- Value, w :- Value] Cmp
  (match v
    (vbool b) (match w (vbool c) (cmp-bool b c) (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                     (vkw h n m) Cmp.eq (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vnum c x p) (match w (vnum d y q) (cmp-then (cmp-num x y) (cmp-nat c d))
                        (vbool b) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq (vkw h n m) Cmp.eq
                        (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vinst s n) (match w (vinst t m) (cmp-then (cmp-snat s t) (cmp-nat n m))
                       (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vstr cs) Cmp.eq (vkw h k m) Cmp.eq
                       (vsym h k m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vstr cs) (match w (vstr ds) (cmp-list cs ds)
                     (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vkw h n m) Cmp.eq
                     (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vkw h1 ns1 n1) (match w (vkw h2 ns2 n2) (cmp-name h1 ns1 n1 h2 ns2 n2)
                           (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                           (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vsym h1 ns1 n1) (match w (vsym h2 ns2 n2) (cmp-name h1 ns1 n1 h2 ns2 n2)
                            (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                            (vkw h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vuuid xs) (match w (vuuid ys) (cmp-list xs ys)
                      (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                      (vkw h n m) Cmp.eq (vsym h n m) Cmp.eq (vbytes bs) Cmp.eq (vother bs) Cmp.eq)
    (vbytes xs) (match w (vbytes ys) (cmp-list xs ys)
                       (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                       (vkw h n m) Cmp.eq (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vother bs) Cmp.eq)
    (vother xs) (match w (vother ys) (cmp-list xs ys)
                       (vbool b) Cmp.eq (vnum c x p) Cmp.eq (vinst s n) Cmp.eq (vstr cs) Cmp.eq
                       (vkw h n m) Cmp.eq (vsym h n m) Cmp.eq (vuuid bs) Cmp.eq (vbytes bs) Cmp.eq)))

;; The order on values.
(a/defn vcmp [v :- Value, w :- Value] Cmp
  (cmp-then (cmp-nat (rank v) (rank w)) (cmp-same v w)))

;; A rational in lowest terms, with the sign of zero cleared, so equal
;; rationals have equal representations (1/2 and 2/4, 0 and -0).
(a/defn normalize-rat [r :- Rat] Rat
  (let [m (:mag (:num r))
        g (Nat.gcd m (:den r))]
    (if (Nat.beq m 0)
      (Rat.mk (SNat.mk false 0) 1)
      (Rat.mk (SNat.mk (:neg (:num r)) (Nat.div m g)) (Nat.div (:den r) g)))))

(a/defn key-num [x :- Num] Num
  (match x (fin r) (Num.fin (normalize-rat r)) (neginf) Num.neginf (posinf) Num.posinf (nan) Num.nan))

;; The equality key: the value with its payload cleared and its number in
;; lowest terms. Numbers equal in value and carrier share a key: one NaN, one
;; zero, and decimals of any scale.
(a/defn key [v :- Value] Value
  (match v
    (vnum c x p) (Value.vnum c (key-num x) 0)
    (vbool b) v (vinst s n) (Value.vinst (if (Nat.beq (:mag s) 0) (SNat.mk false 0) s) n)
    (vstr cs) v (vkw h n m) v (vsym h n m) v (vuuid bs) v (vbytes bs) v (vother bs) v))
