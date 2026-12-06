(ns ^:ansatz/lean gcproof.ib
  "The batch invariant I(B) of doc/design/gc-incremental-contract.md
   (sections 5 and 13), kernel-checked by Ansatz.

   Setting. An immutable ghost graph of every object identity ever allocated:
   `edge x y` is 0 (none), 1 (a ref, walked in snapshot mode), 2 (a parent
   edge in snapshot mode) or 3 (a parent edge in ancestry mode), and `born x`
   is its write stamp. Deletion changes physical presence only, never the
   ghost graph, so it cannot hide a counterexample from the reachability
   oracle. Modes: false = snapshot, true = ancestry.

   A trace is indexed from the capture: state 0 is the capture instant, state
   k has root seeds `seedAt k` (heads and registry entries with their modes)
   and durable retention cutoff `hAt k`. `Reach ... (seedAt k) (hAt k) x m`
   is liveness in state k. The batch B is chosen from objects unreachable at
   state 0 and born at or before the sweep cutoff T.

   Hypotheses, each a contract rule:
   - `hmono`: the retention cutoff only advances (section 4);
   - `hseed`: every seed of state k+1 was reachable, in its mode, at some
     state j <= k since the capture (a kept head, a fork or pin from a
     retained source, a handle, a bare ID with its ancestry closure), or is
     staged fresh by the operation landing at k+1. This is the
     edge-introduction rule; withdrawals satisfy it with j = k;
   - `fref`/`fps`/`fpa`: every edge out of a staged object leads to a staged
     object or to something reachable, in the edge's mode, at a state since
     the capture (a new commit's parent is the head it CASed over, or a
     covered source);
   - `hfresh`: staged objects are born after T (the window and the floor of
     section 7: W + D + S < F).

   Refinement obligations, NOT proven here: that the implementation's steps
   satisfy those hypotheses. In particular a witness state j must lie after
   the capture, which intents and the arm guarantee (no capture falls between
   a root operation's validation and its landing), and the capture must be
   coherent (revision rereads, the control record included). The executable
   model in formal/gcmodel exercises exactly those mechanisms.

   Result: `batch-never-reachable`. A batch member is unreachable in every
   state after the capture, so its delete is harmless whenever it lands."
  (:require [ansatz.core :as a]))

(a/load-init!)

;; Parent edges are followed only from an ancestry visit to a commit born at
;; or after the cutoff h.
(a/inductive Reach [edge (=> Nat Nat Nat) born (=> Nat Nat) seed (=> Nat Bool Prop) h Nat]
  :in Prop :indices [x Nat m Bool]
  (root [x Nat] [m Bool] [hs (seed x m)] :where [x m])
  (ref [x Nat] [m Bool] [y Nat] [hx (Reach edge born seed h x m)] [he (= (edge x y) 1)]
    :where [y false])
  (psnap [x Nat] [y Nat] [hx (Reach edge born seed h x true)] [he (= (edge x y) 2)]
    [hb (<= h (born x))] :where [y false])
  (panc [x Nat] [y Nat] [hx (Reach edge born seed h x true)] [he (= (edge x y) 3)]
    [hb (<= h (born x))] :where [y true]))

;; Reachability is the least set containing the seeds and closed under the
;; three edge rules.

(a/theorem reach-closed
  [edge :- (=> Nat Nat Nat), born :- (=> Nat Nat), seed :- (=> Nat Bool Prop), h :- Nat,
   Q :- (=> Nat Bool Prop),
   hs :- (forall [x :- Nat, m :- Bool] (=> (seed x m) (Q x m))),
   href :- (forall [x :- Nat, m :- Bool, y :- Nat] (=> (Q x m) (= (edge x y) 1) (Q y false))),
   hps :- (forall [x :- Nat, y :- Nat] (=> (Q x true) (= (edge x y) 2) (<= h (born x)) (Q y false))),
   hpa :- (forall [x :- Nat, y :- Nat] (=> (Q x true) (= (edge x y) 3) (<= h (born x)) (Q y true))),
   x :- Nat, m :- Bool, r :- (Reach edge born seed h x m)]
  (Q x m)
  (induction r)
  (case' [root x m s]) (exact (hs x m s))
  (case' [ref x m y hx he ih]) (exact (href x m y ih he))
  (case' [psnap x y hx he hb ih]) (exact (hps x y ih he hb))
  (case' [panc x y hx he hb ih]) (exact (hpa x y ih he hb)))

;; Fewer seeds or a later cutoff never reach more.
(a/theorem reach-mono
  [edge :- (=> Nat Nat Nat), born :- (=> Nat Nat), s :- (=> Nat Bool Prop), s2 :- (=> Nat Bool Prop),
   h :- Nat, h2 :- Nat,
   hsub :- (forall [x :- Nat, m :- Bool] (=> (s x m) (s2 x m))),
   hle :- (<= h2 h),
   x :- Nat, m :- Bool, r :- (Reach edge born s h x m)]
  (Reach edge born s2 h2 x m)
  (induction r)
  (case' [root x m hs]) (exact (Reach.root edge born s2 h2 x m (hsub x m hs)))
  (case' [ref x m y hx he ih]) (exact (Reach.ref edge born s2 h2 x m y ih he))
  (case' [psnap x y hx he hb ih]) (exact (Reach.psnap edge born s2 h2 x y ih he (Nat.le_trans hle hb)))
  (case' [panc x y hx he hb ih]) (exact (Reach.panc edge born s2 h2 x y ih he (Nat.le_trans hle hb))))

;; One step: whatever the state after the step reaches was reached at a state
;; since the capture, or is staged fresh by the landing operation.
(a/theorem old-or-fresh
  [edge :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Prop), hAt :- (=> Nat Nat),
   fresh :- (=> Nat Bool Prop), k :- Nat,
   hmono :- (forall [j :- Nat] (=> (<= j k) (<= (hAt j) (hAt (+ k 1))))),
   hseed :- (forall [x :- Nat, m :- Bool]
              (=> (seedAt (+ k 1) x m)
                  (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) x m))))
                      (fresh x m)))),
   fref :- (forall [x :- Nat, m :- Bool, y :- Nat]
             (=> (fresh x m) (= (edge x y) 1)
                 (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                     (fresh y false)))),
   fps :- (forall [x :- Nat, y :- Nat]
            (=> (fresh x true) (= (edge x y) 2) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                    (fresh y false)))),
   fpa :- (forall [x :- Nat, y :- Nat]
            (=> (fresh x true) (= (edge x y) 3) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y true))))
                    (fresh y true)))),
   x :- Nat, m :- Bool, r :- (Reach edge born (seedAt (+ k 1)) (hAt (+ k 1)) x m)]
  (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) x m))))
      (fresh x m))
  (induction r)
  (case' [root x m hs]) (exact (hseed x m hs))
  (case' [ref x m y hx he ih])
  (rcases ih (or [o] [f]))
  (rcases o [j jr])
  (left)
  (apply (Exists.intro j))
  (exact (And.intro (And.left jr) (Reach.ref edge born (seedAt j) (hAt j) x m y (And.right jr) he)))
  (exact (fref x m y f he))
  (case' [psnap x y hx he hb ih])
  (rcases ih (or [o] [f]))
  (rcases o [j jr])
  (left)
  (apply (Exists.intro j))
  (exact (And.intro (And.left jr)
           (Reach.psnap edge born (seedAt j) (hAt j) x y (And.right jr) he (Nat.le_trans (hmono j (And.left jr)) hb))))
  (exact (fps x y f he hb))
  (case' [panc x y hx he hb ih])
  (rcases ih (or [o] [f]))
  (rcases o [j jr])
  (left)
  (apply (Exists.intro j))
  (exact (And.intro (And.left jr)
           (Reach.panc edge born (seedAt j) (hAt j) x y (And.right jr) he (Nat.le_trans (hmono j (And.left jr)) hb))))
  (exact (fpa x y f he hb)))

;; Every state since the capture reaches only what the capture retained or
;; what was born after T.
(a/theorem batch-invariant-upto
  [edge :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Prop), hAt :- (=> Nat Nat),
   freshAt :- (=> Nat Nat Bool Prop), T :- Nat,
   hmono :- (forall [j :- Nat, k :- Nat] (=> (<= j k) (<= (hAt j) (hAt k)))),
   hfresh :- (forall [k :- Nat, x :- Nat, m :- Bool] (=> (freshAt k x m) (< T (born x)))),
   hseed :- (forall [k :- Nat, x :- Nat, m :- Bool]
              (=> (seedAt (+ k 1) x m)
                  (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) x m))))
                      (freshAt k x m)))),
   fref :- (forall [k :- Nat, x :- Nat, m :- Bool, y :- Nat]
             (=> (freshAt k x m) (= (edge x y) 1)
                 (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                     (freshAt k y false)))),
   fps :- (forall [k :- Nat, x :- Nat, y :- Nat]
            (=> (freshAt k x true) (= (edge x y) 2) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                    (freshAt k y false)))),
   fpa :- (forall [k :- Nat, x :- Nat, y :- Nat]
            (=> (freshAt k x true) (= (edge x y) 3) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y true))))
                    (freshAt k y true)))),
   n :- Nat]
  (forall [j :- Nat, x :- Nat, m :- Bool]
    (=> (<= j n) (Reach edge born (seedAt j) (hAt j) x m)
        (Or (Exists Bool (fn [m2 :- Bool] (Reach edge born (seedAt 0) (hAt 0) x m2)))
            (< T (born x)))))
  (induction n)
  (case' [zero])
  (intro j x m hj r)
  (have j0 (= j 0) := (Nat.eq_zero_of_le_zero hj))
  (subst j0)
  (left)
  (apply (Exists.intro m))
  (exact r)
  (case' [succ k ih])
  (intro j x m hj r)
  (rcases (Nat.lt_or_eq_of_le hj) (or [lt] [eq]))
  (exact (ih j x m (Nat.le_of_lt_succ lt) r))
  (subst eq)
  (rcases (old-or-fresh edge born seedAt hAt (freshAt k) k
            (fn [i :- Nat, hi :- (<= i k)] (hmono i (+ k 1) (Nat.le_succ_of_le hi)))
            (hseed k) (fref k) (fps k) (fpa k) x m r)
          (or [o] [f]))
  (rcases o [i ir])
  (exact (ih i x m (And.left ir) (And.right ir)))
  (right)
  (exact (hfresh k x m f)))

;; I(B): a batch member is never reachable again.
(a/theorem batch-never-reachable
  [edge :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Prop), hAt :- (=> Nat Nat),
   freshAt :- (=> Nat Nat Bool Prop), T :- Nat,
   hmono :- (forall [j :- Nat, k :- Nat] (=> (<= j k) (<= (hAt j) (hAt k)))),
   hfresh :- (forall [k :- Nat, x :- Nat, m :- Bool] (=> (freshAt k x m) (< T (born x)))),
   hseed :- (forall [k :- Nat, x :- Nat, m :- Bool]
              (=> (seedAt (+ k 1) x m)
                  (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) x m))))
                      (freshAt k x m)))),
   fref :- (forall [k :- Nat, x :- Nat, m :- Bool, y :- Nat]
             (=> (freshAt k x m) (= (edge x y) 1)
                 (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                     (freshAt k y false)))),
   fps :- (forall [k :- Nat, x :- Nat, y :- Nat]
            (=> (freshAt k x true) (= (edge x y) 2) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y false))))
                    (freshAt k y false)))),
   fpa :- (forall [k :- Nat, x :- Nat, y :- Nat]
            (=> (freshAt k x true) (= (edge x y) 3) (<= (hAt (+ k 1)) (born x))
                (Or (Exists Nat (fn [j :- Nat] (And (<= j k) (Reach edge born (seedAt j) (hAt j) y true))))
                    (freshAt k y true)))),
   x :- Nat,
   unretained :- (forall [m2 :- Bool] (Not (Reach edge born (seedAt 0) (hAt 0) x m2))),
   old :- (<= (born x) T),
   n :- Nat, m :- Bool]
  (Not (Reach edge born (seedAt n) (hAt n) x m))
  (intro r)
  (rcases (batch-invariant-upto edge born seedAt hAt freshAt T hmono hfresh hseed fref fps fpa
            n n x m (Nat.le_refl n) r)
          (or [o] [l]))
  (rcases o [m2 r2])
  (exact (unretained m2 r2))
  (omega))

(println "I(B): all theorems kernel-checked")
