(ns ^:ansatz/lean gcproof.ib-floors
  "I(B) with per-visit cutoffs, edge floors, mode weakening and class II
   leaves: the generalization of `gcproof.ib` that matches the contract's
   section 1a and the model's v11 `reach`.

   A visit is (object, mode, effective cutoff). Seeds carry their own cutoff
   (a branch's window, a head's floor). Walking an ancestry parent edge from a
   commit born at or after the visit's cutoff raises the cutoff to the edge's
   floor `efl x y` (`Nat.max`); snapshot visits carry cutoff 0, which they
   never use. An ancestry visit implies a snapshot visit (`weaken`).

   A witness may dominate rather than match: a snapshot need is met by any
   visit, an ancestry need by an ancestry visit at an earlier or equal cutoff
   (`Dominates`). `OldW k` is a dominating visit at some state j <= k since the
   capture. Targets of edges out of staged objects may also be class II leaves
   (`blob`: blobs have no outgoing edges and are never in a batch), which is
   how a fresh commit's first store-ref to an old blob is covered.

   Hypotheses per step k -> k+1, as in `gcproof.ib`: every seed is old, fresh
   or a blob (`hseed`); every edge out of a staged visit leads to old, fresh or
   a blob, including the weakening (`fref`, `fps`, `fpa`, `fwk`); staged
   objects are born after T (`hfresh`). Continuing seeds whose window advanced
   satisfy `hseed` through domination by their own earlier visit.

   Result: `batch-never-visited`. A class I object not visited at the capture
   and born at or before T is visited in no later state."
  (:require [ansatz.core :as a]))

(a/load-init!)

(a/inductive Visit [edge (=> Nat Nat Nat) efl (=> Nat Nat Nat) born (=> Nat Nat)
                    seed (=> Nat Bool Nat Prop)]
  :in Prop :indices [x Nat m Bool c Nat]
  (root [x Nat] [m Bool] [c Nat] [hs (seed x m c)] :where [x m c])
  (ref [x Nat] [m Bool] [c Nat] [y Nat] [hx (Visit edge efl born seed x m c)]
    [he (= (edge x y) 1)] :where [y false 0])
  (psnap [x Nat] [c Nat] [y Nat] [hx (Visit edge efl born seed x true c)]
    [he (= (edge x y) 2)] [hb (<= c (born x))] :where [y false 0])
  (panc [x Nat] [c Nat] [y Nat] [hx (Visit edge efl born seed x true c)]
    [he (= (edge x y) 3)] [hb (<= c (born x))] :where [y true (Nat.max c (efl x y))])
  (weaken [x Nat] [c Nat] [hx (Visit edge efl born seed x true c)] :where [x false 0]))

(a/theorem dom-max [c2 :- Nat, c :- Nat, f :- Nat, h :- (<= c2 c)]
  (<= (Nat.max c2 f) (Nat.max c f))
  (omega))

(a/inductive Dominates [] :in Prop :indices [m2 Bool c2 Nat m Bool c Nat]
  (snap [m2 Bool] [c2 Nat] [c Nat] :where [m2 c2 false c])
  (anc [c2 Nat] [c Nat] [h (<= c2 c)] :where [true c2 true c]))

(a/inductive OldW [edge (=> Nat Nat Nat) efl (=> Nat Nat Nat) born (=> Nat Nat)
                   seedAt (=> Nat Nat Bool Nat Prop) k Nat]
  :in Prop :indices [y Nat n Bool d Nat]
  (mk [j Nat] [y Nat] [n Bool] [d Nat] [m2 Bool] [c2 Nat] [hj (<= j k)]
      [v (Visit edge efl born (seedAt j) y m2 c2)] [hd (Dominates m2 c2 n d)] :where [y n d]))

(a/theorem old-ref
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), k :- Nat, x :- Nat, m :- Bool, c :- Nat, y :- Nat,
   o :- (OldW edge efl born seedAt k x m c), he :- (= (edge x y) 1)]
  (OldW edge efl born seedAt k y false 0)
  (cases o)
  (case' [mk j m2 c2 hj v hd])
  (exact (OldW.mk edge efl born seedAt k j y false 0 false 0 hj
           (Visit.ref edge efl born (seedAt j) x m2 c2 y v he) (Dominates.snap false 0 0))))

(a/theorem old-psnap
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), k :- Nat, x :- Nat, c :- Nat, y :- Nat,
   o :- (OldW edge efl born seedAt k x true c), he :- (= (edge x y) 2), hb :- (<= c (born x))]
  (OldW edge efl born seedAt k y false 0)
  (cases o)
  (case' [mk j m2 c2 hj v hd])
  (cases hd)
  (case' [anc h])
  (exact (OldW.mk edge efl born seedAt k j y false 0 false 0 hj
           (Visit.psnap edge efl born (seedAt j) x c2 y v he (Nat.le_trans h hb))
           (Dominates.snap false 0 0))))

(a/theorem old-panc
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), k :- Nat, x :- Nat, c :- Nat, y :- Nat,
   o :- (OldW edge efl born seedAt k x true c), he :- (= (edge x y) 3), hb :- (<= c (born x))]
  (OldW edge efl born seedAt k y true (Nat.max c (efl x y)))
  (cases o)
  (case' [mk j m2 c2 hj v hd])
  (cases hd)
  (case' [anc h])
  (exact (OldW.mk edge efl born seedAt k j y true (Nat.max c (efl x y)) true (Nat.max c2 (efl x y)) hj
           (Visit.panc edge efl born (seedAt j) x c2 y v he (Nat.le_trans h hb))
           (Dominates.anc (Nat.max c2 (efl x y)) (Nat.max c (efl x y)) (dom-max c2 c (efl x y) h)))))

(a/theorem old-weaken
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), k :- Nat, x :- Nat, c :- Nat,
   o :- (OldW edge efl born seedAt k x true c)]
  (OldW edge efl born seedAt k x false 0)
  (cases o)
  (case' [mk j m2 c2 hj v hd])
  (exact (OldW.mk edge efl born seedAt k j x false 0 m2 c2 hj v (Dominates.snap m2 c2 0))))

(a/theorem step-cover
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), k :- Nat,
   fresh :- (=> Nat Bool Nat Prop), blob :- (=> Nat Prop),
   hblob :- (forall [y :- Nat, z :- Nat] (=> (blob y) (= (edge y z) 0))),
   hseed :- (forall [x :- Nat, m :- Bool, c :- Nat]
              (=> (seedAt (+ k 1) x m c)
                  (Or (OldW edge efl born seedAt k x m c) (Or (fresh x m c) (blob x))))),
   fref :- (forall [x :- Nat, m :- Bool, c :- Nat, y :- Nat]
             (=> (fresh x m c) (= (edge x y) 1)
                 (Or (OldW edge efl born seedAt k y false 0) (Or (fresh y false 0) (blob y))))),
   fps :- (forall [x :- Nat, c :- Nat, y :- Nat]
            (=> (fresh x true c) (= (edge x y) 2) (<= c (born x))
                (Or (OldW edge efl born seedAt k y false 0) (Or (fresh y false 0) (blob y))))),
   fpa :- (forall [x :- Nat, c :- Nat, y :- Nat]
            (=> (fresh x true c) (= (edge x y) 3) (<= c (born x))
                (Or (OldW edge efl born seedAt k y true (Nat.max c (efl x y)))
                    (Or (fresh y true (Nat.max c (efl x y))) (blob y))))),
   fwk :- (forall [x :- Nat, c :- Nat]
            (=> (fresh x true c)
                (Or (OldW edge efl born seedAt k x false 0) (Or (fresh x false 0) (blob x))))),
   x :- Nat, m :- Bool, c :- Nat, r :- (Visit edge efl born (seedAt (+ k 1)) x m c)]
  (Or (OldW edge efl born seedAt k x m c) (Or (fresh x m c) (blob x)))
  (induction r)
  (case' [root x m c hs]) (exact (hseed x m c hs))
  (case' [ref x m c y hx he ih])
  (rcases ih (or [o] [rest]))
  (left) (exact (old-ref edge efl born seedAt k x m c y o he))
  (rcases rest (or [f] [b]))
  (exact (fref x m c y f he))
  (have h0 (= (edge x y) 0) := (hblob x y b)) (omega)
  (case' [psnap x c y hx he hb ih])
  (rcases ih (or [o] [rest]))
  (left) (exact (old-psnap edge efl born seedAt k x c y o he hb))
  (rcases rest (or [f] [b]))
  (exact (fps x c y f he hb))
  (have h0 (= (edge x y) 0) := (hblob x y b)) (omega)
  (case' [panc x c y hx he hb ih])
  (rcases ih (or [o] [rest]))
  (left) (exact (old-panc edge efl born seedAt k x c y o he hb))
  (rcases rest (or [f] [b]))
  (exact (fpa x c y f he hb))
  (have h0 (= (edge x y) 0) := (hblob x y b)) (omega)
  (case' [weaken x c hx ih])
  (rcases ih (or [o] [rest]))
  (left) (exact (old-weaken edge efl born seedAt k x c o))
  (rcases rest (or [f] [b]))
  (exact (fwk x c f))
  (right) (right) (exact b))

(a/theorem invariant-upto
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), freshAt :- (=> Nat Nat Bool Nat Prop),
   blob :- (=> Nat Prop), T :- Nat,
   hblob :- (forall [y :- Nat, z :- Nat] (=> (blob y) (= (edge y z) 0))),
   hfresh :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat] (=> (freshAt k x m c) (< T (born x)))),
   hseed :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat]
              (=> (seedAt (+ k 1) x m c)
                  (Or (OldW edge efl born seedAt k x m c) (Or (freshAt k x m c) (blob x))))),
   fref :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat, y :- Nat]
             (=> (freshAt k x m c) (= (edge x y) 1)
                 (Or (OldW edge efl born seedAt k y false 0) (Or (freshAt k y false 0) (blob y))))),
   fps :- (forall [k :- Nat, x :- Nat, c :- Nat, y :- Nat]
            (=> (freshAt k x true c) (= (edge x y) 2) (<= c (born x))
                (Or (OldW edge efl born seedAt k y false 0) (Or (freshAt k y false 0) (blob y))))),
   fpa :- (forall [k :- Nat, x :- Nat, c :- Nat, y :- Nat]
            (=> (freshAt k x true c) (= (edge x y) 3) (<= c (born x))
                (Or (OldW edge efl born seedAt k y true (Nat.max c (efl x y)))
                    (Or (freshAt k y true (Nat.max c (efl x y))) (blob y))))),
   fwk :- (forall [k :- Nat, x :- Nat, c :- Nat]
            (=> (freshAt k x true c)
                (Or (OldW edge efl born seedAt k x false 0) (Or (freshAt k x false 0) (blob x))))),
   n :- Nat]
  (forall [j :- Nat, x :- Nat, m :- Bool, c :- Nat]
    (=> (<= j n) (Visit edge efl born (seedAt j) x m c)
        (Or (blob x)
            (Or (Exists Bool (fn [m0 :- Bool] (Exists Nat (fn [c0 :- Nat] (Visit edge efl born (seedAt 0) x m0 c0)))))
                (< T (born x))))))
  (induction n)
  (case' [zero])
  (intro j x m c hj r)
  (have j0 (= j 0) := (Nat.eq_zero_of_le_zero hj))
  (subst j0)
  (right) (left)
  (apply (Exists.intro m))
  (apply (Exists.intro c))
  (exact r)
  (case' [succ k ih])
  (intro j x m c hj r)
  (rcases (Nat.lt_or_eq_of_le hj) (or [lt] [eq]))
  (exact (ih j x m c (Nat.le_of_lt_succ lt) r))
  (subst eq)
  (rcases (step-cover edge efl born seedAt k (freshAt k) blob hblob
            (hseed k) (fref k) (fps k) (fpa k) (fwk k) x m c r)
          (or [o] [rest]))
  (cases o)
  (case' [mk i m2 c2 hi v hd])
  (exact (ih i x m2 c2 hi v))
  (rcases rest (or [f] [b]))
  (right) (right) (exact (hfresh k x m c f))
  (left) (exact b))

(a/theorem batch-never-visited
  [edge :- (=> Nat Nat Nat), efl :- (=> Nat Nat Nat), born :- (=> Nat Nat),
   seedAt :- (=> Nat Nat Bool Nat Prop), freshAt :- (=> Nat Nat Bool Nat Prop),
   blob :- (=> Nat Prop), T :- Nat,
   hblob :- (forall [y :- Nat, z :- Nat] (=> (blob y) (= (edge y z) 0))),
   hfresh :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat] (=> (freshAt k x m c) (< T (born x)))),
   hseed :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat]
              (=> (seedAt (+ k 1) x m c)
                  (Or (OldW edge efl born seedAt k x m c) (Or (freshAt k x m c) (blob x))))),
   fref :- (forall [k :- Nat, x :- Nat, m :- Bool, c :- Nat, y :- Nat]
             (=> (freshAt k x m c) (= (edge x y) 1)
                 (Or (OldW edge efl born seedAt k y false 0) (Or (freshAt k y false 0) (blob y))))),
   fps :- (forall [k :- Nat, x :- Nat, c :- Nat, y :- Nat]
            (=> (freshAt k x true c) (= (edge x y) 2) (<= c (born x))
                (Or (OldW edge efl born seedAt k y false 0) (Or (freshAt k y false 0) (blob y))))),
   fpa :- (forall [k :- Nat, x :- Nat, c :- Nat, y :- Nat]
            (=> (freshAt k x true c) (= (edge x y) 3) (<= c (born x))
                (Or (OldW edge efl born seedAt k y true (Nat.max c (efl x y)))
                    (Or (freshAt k y true (Nat.max c (efl x y))) (blob y))))),
   fwk :- (forall [k :- Nat, x :- Nat, c :- Nat]
            (=> (freshAt k x true c)
                (Or (OldW edge efl born seedAt k x false 0) (Or (freshAt k x false 0) (blob x))))),
   x :- Nat,
   class-one :- (Not (blob x)),
   unretained :- (forall [m0 :- Bool, c0 :- Nat] (Not (Visit edge efl born (seedAt 0) x m0 c0))),
   old :- (<= (born x) T),
   n :- Nat, m :- Bool, c :- Nat]
  (Not (Visit edge efl born (seedAt n) x m c))
  (intro r)
  (rcases (invariant-upto edge efl born seedAt freshAt blob T hblob hfresh hseed fref fps fpa fwk
            n n x m c (Nat.le_refl n) r)
          (or [b] [rest]))
  (exact (class-one b))
  (rcases rest (or [e] [l]))
  (rcases e [m0 e2])
  (rcases e2 [c0 v])
  (exact (unretained m0 c0 v))
  (omega))

(println "I(B) with floors: all theorems kernel-checked")
