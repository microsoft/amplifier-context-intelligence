-- Inner protocol only: assumes the recovery gate below admits the claim.
/- Proposed protocol only, not current RET-1. Run: lean tests/RetentionResume.lean
One serialized writer; committed records survive replacement, without rollback.
A crash before a commit observes its predecessor. No ambiguous record is usable.
Job includes canonical volume identity, not just its path. Validation and claim
run on a background executor after readiness. The unique owner drains before
handoff. Cancellation is acknowledged only after that drain and durable stop.

Project the ledger onto one arbitrary eligible physical generation. pending is
committed before unlink; absent includes a crash before ledger reconciliation.
Unlink requires a fresh identity check under exclusion. No recreation of that
generation, no external writers. Actual enumeration may replay from the start.
The progress argument separately abstracts a finite stable pass, not a promise
of termination under churn, hung storage, starvation or perpetual crashes.
-/
import Lean
namespace RetentionResume
structure Job where
  uuid : Nat
  volume : Nat
  cutoff : Nat
  started : Nat
  expires : Nat
  deriving DecidableEq

inductive Record where
  | ready | legacy | invalid | active (j : Job) | stopped | complete
  deriving DecidableEq
inductive Item where
  | live | pending | absent | settled
  deriving DecidableEq
structure State where
  disk : Record
  owner : Option Job
  item : Item
  unlinks : Nat

def boot (s : State) : State := {s with owner := none}
-- Admission of ordinary HTTP does not inspect disk or wait on a worker.
def startup (s : State) := (true, boot s)
def claim (s : State) (expected : Job) : State :=
  if s.owner = none ∧ s.disk = .active expected then
    {s with owner := some expected} else s

theorem background_only (a b : State) : (startup a).1 = true ∧
    (startup a).1 = (startup b).1 ∧ (startup a).2.owner = none := ⟨rfl, rfl, rfl⟩

theorem exact_recovery (s : State) (j : Job) :
    (claim (boot s) j).owner = some j ↔ s.disk = .active j := by
  simp [claim, boot]; split <;> simp_all

theorem exclusive (s : State) (j k : Job) (h : s.owner = some k) :
    claim s j = s := by simp [claim, h]

-- j is the original READY identity, t the time of the sole explicit admin
-- confirmation. The transition is the durable commit, not its HTTP reply.
inductive Step (j : Job) (t mtime : Nat) : State → State → Prop where
  | confirm (valid : t < j.expires) :
      Step j t mtime ⟨.ready, none, .live, 0⟩ ⟨.active j, some j, .live, 0⟩
  | restart (s) : Step j t mtime s (boot s)
  | acquire (s k) : Step j t mtime s (claim s k)
  | mark (old : mtime < j.cutoff) :
      Step j t mtime ⟨.active j, some j, .live, 0⟩ ⟨.active j, some j, .pending, 0⟩
  | unlink (n) : Step j t mtime ⟨.active j, some j, .pending, n⟩
      ⟨.active j, some j, .absent, n+1⟩
  | reconcile (n) : Step j t mtime ⟨.active j, some j, .absent, n⟩
      ⟨.active j, some j, .settled, n⟩
  | cancel (i n) : Step j t mtime ⟨.active j, some j, i, n⟩ ⟨.stopped, none, i, n⟩
  | finish (n) : Step j t mtime ⟨.active j, some j, .settled, n⟩
      ⟨.complete, none, .settled, n⟩

inductive Path (j : Job) (t m : Nat) (a : State) : State → Prop where
  | refl : Path j t m a a
  | next {b c} : Path j t m a b → Step j t m b c → Path j t m a c

def Safe (j : Job) (t m : Nat) (s : State) : Prop :=
  (∀ k, s.owner = some k → k = j ∧ s.disk = .active j) ∧
  (∀ k, s.disk = .active k → k = j ∧ t < j.expires) ∧
  (s.item ≠ .live → t < j.expires ∧ m < j.cutoff) ∧
  s.unlinks = (if s.item = .absent ∨ s.item = .settled then 1 else 0)

theorem preserve {j t m a b} (h : Safe j t m a) (e : Step j t m a b) : Safe j t m b := by
  cases e with
  | acquire s k =>
    unfold claim; split
    · rename_i p
      exact ⟨by simp; exact ⟨(h.2.1 k p.2).1, p.2.trans (by rw [(h.2.1 k p.2).1])⟩, h.2⟩
    · exact h
  | restart => exact ⟨by simp [boot], h.2⟩
  | _ => simp_all [Safe]

theorem arbitrary_crashes {j t m s}
    (p : Path j t m ⟨.ready, none, .live, 0⟩ s) : Safe j t m s := by
  induction p with
  | refl => simp [Safe]
  | next _ e ih => exact preserve ih e

theorem terminal_absorbs {j t m a b} (closed : a.disk = .stopped ∨ a.disk = .complete)
    (idle : a.owner = none) (p : Path j t m a b) : b = a := by
  induction p with
  | refl => rfl
  | next _ e ih =>
    subst_vars
    cases e <;> rcases closed with h | h <;> simp_all [boot, claim]
    all_goals rw [← h, ← idle]

-- A constructive suffix from every durable cut, even after READY has expired.
theorem can_finish (j : Job) (t m : Nat) (old : m < j.cutoff) (i : Item) (n : Nat)
    (safe : Safe j t m ⟨.active j, none, i, n⟩) :
    Path j t m ⟨.active j, none, i, n⟩ ⟨.complete, none, .settled, 1⟩ := by
  have start : Path j t m ⟨.active j, none, i, n⟩ ⟨.active j, some j, i, n⟩ := by
    simpa [claim] using (Path.next (Path.refl (j := j) (t := t) (m := m)
      (a := ⟨.active j, none, i, n⟩)) (.acquire _ j))
  have count := safe.2.2.2
  cases i <;> simp at count <;> subst n
  · exact ((((start.next (.mark old)).next (.unlink 0)).next (.reconcile 1)).next (.finish 1))
  · exact (((start.next (.unlink 0)).next (.reconcile 1)).next (.finish 1))
  · exact ((start.next (.reconcile 1)).next (.finish 1))
  · exact start.next (.finish 1)

-- For a stable pass of n remaining units, only successful units reduce debt.
-- Replayed enumeration and replacement do not earn progress credit.
def debt : Nat → List Bool → Nat
  | n, [] => n
  | n, ok :: xs => debt (if ok then n-1 else n) xs

def commits : List Bool → Nat
  | [] => 0
  | b :: xs => (if b then 1 else 0) + commits xs

theorem enough_commits (xs : List Bool) (n : Nat) (h : n ≤ commits xs) : debt n xs = 0 := by
  induction xs generalizing n with
  | nil => simp_all [debt, commits]
  | cons b xs ih => cases b <;> simp [debt] <;> apply ih <;> simp [commits] at h <;> omega

-- Refine the inner ownership model with a persisted protocol and UTC seconds.
-- The stamp belongs to this exact job. Assume trusted time and atomic commits.
-- supported lists complete protocol versions, not application releases.
structure Stamp where
  version : Nat
  lastActive : Nat

def week : Nat := 604800

def eligible (d : Stamp) (supported : List Nat) (now : Nat) : Prop :=
  d.version ∈ supported ∧ d.lastActive ≤ now ∧ now ≤ d.lastActive + week

instance (d : Stamp) (vs : List Nat) (now : Nat) : Decidable (eligible d vs now) := by
  unfold eligible
  infer_instance

-- Called after boot. A rejected or uncommitted attempt retains the old stamp.
def recover (s : State) (j : Job) (d : Stamp) (vs : List Nat) (now : Nat)
    (committed : Bool) : State × Stamp :=
  if committed = true ∧ s.disk = .active j ∧ eligible d vs now then
    (claim (boot s) j, {d with lastActive := now})
  else (boot s, d)

theorem recovery_gate (s : State) (j : Job) (d : Stamp) (vs : List Nat)
    (now : Nat) (ok : Bool) :
    (recover s j d vs now ok).1.owner = some j ↔
      ok = true ∧ s.disk = .active j ∧ eligible d vs now := by
  unfold recover
  split
  · rename_i h
    exact iff_of_true ((exact_recovery s j).mpr h.2.1) h
  · simp_all [boot]

theorem no_refresh (s : State) (j : Job) (d : Stamp) (vs : List Nat)
    (now : Nat) (ok : Bool)
    (bad : ok = false ∨ d.version ∉ vs ∨ now < d.lastActive ∨ d.lastActive + week < now) :
    recover s j d vs now ok = (boot s, d) := by
  unfold recover
  apply if_neg
  rintro ⟨hc, _, hv, hl, hu⟩
  rcases bad with h | h | h | h
  · simp_all
  · exact h hv
  · exact Nat.not_lt_of_ge hl h
  · exact Nat.not_lt_of_ge hu h

-- A second compatible reader uses the first commit, not the original start.
theorem repeated_resume (s : State) (j : Job) (d : Stamp) (v w : List Nat)
    (a b : Nat) (active : s.disk = .active j) (first : eligible d v a)
    (supported : d.version ∈ w) (ordered : a ≤ b) (recent : b ≤ a + week) :
    let r := recover s j d v a true
    recover r.1 j r.2 w b true = (claim (boot s) j, {d with lastActive := b}) := by
  have second : eligible {d with lastActive := a} w b := ⟨supported, ordered, recent⟩
  simp [recover, active, first, second, claim, boot]

example : eligible ⟨2, 0⟩ [2] 604800 := by decide
example : ¬ eligible ⟨2, 0⟩ [2] 604801 := by decide
#print axioms recovery_gate
#print axioms no_refresh
#print axioms repeated_resume

-- Legacy interruption is permanent for this job, even across repeated claims.
theorem legacy_interrupted {j t m a b} (legacy : a.disk = .legacy)
    (idle : a.owner = none) (p : Path j t m a b) : b = a := by
  induction p with
  | refl => rfl
  | next _ e ih =>
    subst_vars
    cases e <;> simp_all [boot, claim]
    rw [← legacy, ← idle]

/- One replica, successive lifetimes. A stable ordered inventory with a retained
prefix is a counterexample to restart-from-zero. Each budget counts whole units
that fit after recovery overhead. For saved progress, assume a durable logical
frontier (not a directory offset), advanced only after settling each unit.
Zero budgets include crashes before commit. This does not construct the index. -/
def replay (total : Nat) : List Nat → Bool
  | [] => decide (total = 0)
  | b :: rest => decide (total ≤ b) || replay total rest

def remaining (n : Nat) : List Nat → Nat
  | [] => n
  | b :: rest => remaining (n - b) rest

theorem replay_starves (n : Nat) (pos : 0 < n) (runs : List Nat)
    (short : ∀ b ∈ runs, b < n) : replay n runs = false := by
  induction runs with
  | nil => simp [replay, Nat.ne_of_gt pos]
  | cons b bs ih =>
    have h := short b (by simp)
    simp [replay, Nat.not_le.mpr h, ih (fun x hx => short x (by simp [hx]))]

def capacity : List Nat → Nat
  | [] => 0
  | b :: bs => b + capacity bs

theorem durable_progress (runs : List Nat) (n : Nat) :
    remaining n runs = n - capacity runs := by
  induction runs generalizing n with
  | nil => simp [remaining, capacity]
  | cons b bs ih => simp [remaining, capacity, ih, Nat.sub_sub]

theorem single_replica_gap (n : Nat) (runs : List Nat) (pos : 0 < n)
    (short : ∀ b ∈ runs, b < n) (enough : n ≤ capacity runs) :
    replay n runs = false ∧ remaining n runs = 0 := by
  exact ⟨replay_starves n pos runs short, by rw [durable_progress]; omega⟩

example : replay 30 [12, 0, 12, 6] = false ∧ remaining 30 [12, 0, 12, 6] = 0 := by decide

#print axioms single_replica_gap
#print axioms arbitrary_crashes
#print axioms legacy_interrupted
#print axioms exact_recovery
#print axioms exclusive
#print axioms background_only
#print axioms terminal_absorbs
#print axioms can_finish
#print axioms enough_commits
end RetentionResume
