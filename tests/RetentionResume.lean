-- Inner protocol only: assumes the recovery gate below admits the claim.
/- RET-2 abstract protocol, not runtime authorization or a Python refinement.
Run: lean tests/RetentionResume.lean (Lean 4.8.0, no extra packages).
One serialized writer; committed records survive replacement, without rollback.
A crash before a commit observes its predecessor. No ambiguous record is usable.
Job includes canonical volume identity, not just its path. Validation and claim
run on a background executor after readiness. The unique owner drains before
handoff. Cancellation is acknowledged only after that drain and durable stop.

Project the ledger onto one arbitrary eligible physical generation. pending is
committed before unlink; absent includes a crash before ledger reconciliation.
Unlink requires a fresh identity check under exclusion. No recreation of that
generation, no external writers. Actual enumeration may replay from the start.
The inner progress argument separately abstracts a finite stable pass, not a promise
of termination under churn, hung storage, starvation or perpetual crashes.
The earlier models deliberately idealize attribution of absence. For the RET-2
destructive-path obligations use Sealed below: it permits external removal,
requires positive deletion evidence, and does not promise to settle uncertainty.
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

/- Combined RET-2 abstract protocol model; not runtime authorization.

Unlike the inner debt calculation, this model includes discovery. `names` is a
durable inventory of logical session names; `cursor` is ONLY a volatile root
enumerator. Every open starts again, may use a different order, and must cover a
finite stable root if allowed to finish. Crashes discard the cursor, not names.
`scanned` contains bounded logical units (session, slot, physical generation),
so no step requires a whole large session to fit in one replica lifetime.
Accounting is the cardinality of these deduplicated committed lists, never an
independently advanced counter. A concrete index must additionally establish
complete per-session discovery; there is no trusted directory offset here.

ASSUMPTIONS, not conclusions:
* A finite stable enumeration/candidate universe, or an equivalent snapshot
  boundary. A completed enumeration includes every name in that universe.
* Enough productive time to reach unseen entries AND commit them before the
  ORIGINAL scan deadline. Arbitrarily many short identical prefixes are NOT
  fair discovery. Persisting names and fair CPU admission alone cannot fix this.
* Fair discovery and processing at bounded units, with spare capacity, finite
  I/O, sufficient inventory space and reserved checkpoint headroom. Each lease
  ends at a step; one worker is modeled, not a parallel recovery executor.
* Trusted nondecreasing UTC across replicas, cooperative exclusive ownership,
  non-reused physical generations, and atomic durable commits of progress plus
  accounting. Staging, blocked I/O, failed/ENOSPC writes and precommit crashes
  earn no progress. Uncertain post-replace/fsync outcomes must be revalidated;
  they are not a successful commit or permission to acknowledge.

Theorems concern this transition system, NOT Python refinement, filesystem
enumeration fairness, bytes consumed by an index, latency, or production safety.
In particular `fair_progress` is conditional, not an unconditional termination
claim. RST-1 has a noninterference argument, not a wall-clock bound.
-/
namespace Combined

structure Scope where
  uuid : Nat
  volume : Nat
  cutoff : Nat
  scanDeadline : Nat
  inventoryGeneration : Nat
  deriving DecidableEq

structure Key where
  session : Nat
  slot : Nat
  generation : Nat
  mtime : Nat
  deriving DecidableEq

structure Approval where
  scope : Scope
  readyAt : Nat
  expires : Nat
  confirmedAt : Nat
  deriving DecidableEq

inductive Phase where
  | scanning | ready | approved | cancelled | completed | legacy | invalid
  deriving DecidableEq

structure Durable where
  scope : Scope
  protocol : Nat
  valid : Bool
  phase : Phase
  lastActive : Option Nat
  lastStarted : Option Nat
  readyAt : Nat
  expires : Nat
  approval : Option Approval
  names : List Nat
  rootComplete : Bool
  scanned : List Key
  intent : List Key
  settled : List Key

structure Runtime where
  disk : Durable
  now : Nat
  owner : Bool
  cursor : Option (List Nat)
  httpReady : Bool
  foreground : Nat
  physical : Nat → Nat → Option Nat

structure Environment where
  root : List Nat
  units : List Key
  supported : List Nat
  nameCap : Nat
  trustedClock : Bool
  exclusive : Bool

def add [DecidableEq α] (x : α) (xs : List α) : List α :=
  if x ∈ xs then xs else x :: xs

@[simp] theorem mem_add [DecidableEq α] (x y : α) (xs : List α) :
    x ∈ add y xs ↔ x = y ∨ x ∈ xs := by
  by_cases h : y ∈ xs
  · rw [add, if_pos h]
    constructor
    · exact Or.inr
    · rintro (rfl | hx)
      · exact h
      · exact hx
  · simp [add, h]

def touch (d : Durable) (now : Nat) : Durable := {d with lastActive := some now}

def crash (s : Runtime) : Runtime :=
  {s with owner := false, cursor := none, httpReady := false}

def approvalValid (d : Durable) : Prop :=
  ∃ a, d.approval = some a ∧ a.scope = d.scope ∧
    a.readyAt = d.readyAt ∧ a.expires = d.expires ∧
    a.expires = a.readyAt + 900 ∧
    a.readyAt ≤ a.confirmedAt ∧ a.confirmedAt < a.expires

def recoverablePhase (s : Runtime) : Prop :=
  (s.disk.phase = .scanning ∧ s.now < s.disk.scope.scanDeadline) ∨
  (s.disk.phase = .ready ∧ s.now < s.disk.expires) ∨
  (s.disk.phase = .approved ∧ approvalValid s.disk)

def gate (e : Environment) (s : Runtime) : Prop :=
  s.owner = false ∧ e.exclusive = true ∧ e.trustedClock = true ∧
  s.disk.valid = true ∧ s.disk.protocol ∈ e.supported ∧
  (∃ a, s.disk.lastActive = some a ∧ a ≤ s.now ∧ s.now ≤ a + week) ∧
  recoverablePhase s

def working (s : Runtime) : Prop := s.owner = true

-- One successful recovery transaction records BOTH timestamps before work.
def recovered (s : Runtime) : Runtime :=
  {s with
    disk := {touch s.disk s.now with lastStarted := some s.now},
    owner := true, cursor := none}

def scanOpen (s : Runtime) : Prop :=
  working s ∧ s.disk.phase = .scanning ∧ s.now < s.disk.scope.scanDeadline

def applyOpen (s : Runtime) : Prop :=
  working s ∧ s.disk.phase = .approved ∧ approvalValid s.disk

def allScanned (e : Environment) (s : Runtime) : Prop :=
  s.disk.rootComplete = true ∧ (∀ n ∈ e.root, n ∈ s.disk.names) ∧
    ∀ k ∈ e.units, k ∈ s.disk.scanned

def allSettled (e : Environment) (s : Runtime) : Prop :=
  ∀ k ∈ e.units, k ∈ s.disk.settled

-- Every constructor is a serialized, bounded scheduling opportunity. The
-- no-op explicitly includes blocked recovery/read/stage/fault/yield: such an
-- attempt cannot refresh activity or advance the cursor/accounting.
inductive Transition (e : Environment) : Runtime → Runtime → Prop where
  | wait (s) : Transition e s s
  | crash (s) : Transition e s (crash s)
  | coreReady (s) : Transition e s {s with httpReady := true}
  | foreground (s) (ready : s.httpReady = true) :
      Transition e s {s with foreground := s.foreground + 1}
  | tick (s) (t) (ordered : s.now ≤ t) : Transition e s {s with now := t}
  | replace (s) (session slot generation) :
      Transition e s {s with physical := fun n f =>
        if n = session ∧ f = slot then some generation else s.physical n f}
  | recover (s) (allowed : gate e s) : Transition e s (recovered s)
  | openRoot (s) (order : List Nat) (enabled : scanOpen s)
      (idle : s.cursor = none) (sameRoot : ∀ n, n ∈ e.root ↔ n ∈ order) :
      Transition e s {s with cursor := some order}
  | discover (s) (n rest) (enabled : scanOpen s) (head : s.cursor = some (n :: rest))
      (newName : n ∉ s.disk.names)
      (space : (add n s.disk.names).length ≤ e.nameCap) :
      Transition e s {s with
        disk := touch {s.disk with names := add n s.disk.names} s.now,
        cursor := some rest}
  | skipKnown (s) (n rest) (enabled : scanOpen s)
      (head : s.cursor = some (n :: rest)) (known : n ∈ s.disk.names) :
      Transition e s {s with cursor := some rest}
  | endRoot (s) (enabled : scanOpen s) (atEnd : s.cursor = some [])
      (firstComplete : s.disk.rootComplete = false) :
      Transition e s {s with
        disk := touch {s.disk with rootComplete := true} s.now,
        cursor := none}
  | scanUnit (s) (k) (enabled : scanOpen s)
      (discovered : k.session ∈ s.disk.names) (inScope : k ∈ e.units)
      (newUnit : k ∉ s.disk.scanned) :
      Transition e s {s with
        disk := touch {s.disk with scanned := add k s.disk.scanned} s.now}
  | publishReady (s) (enabled : scanOpen s) (done : allScanned e s) :
      Transition e s {s with disk := touch {s.disk with phase := .ready, readyAt := s.now, expires := s.now + 900} s.now}
  | approve (s) (owned : working s) (ready : s.disk.phase = .ready)
      (window : s.disk.expires = s.disk.readyAt + 900)
      (begun : s.disk.readyAt ≤ s.now) (inTime : s.now < s.disk.expires)
      (authorized : Bool) (explicitAdmin : authorized = true) :
      Transition e s {s with disk := touch {s.disk with
        phase := .approved,
        approval := some ⟨s.disk.scope, s.disk.readyAt, s.disk.expires, s.now⟩} s.now}
  | mark (s) (k) (enabled : applyOpen s) (scanned : k ∈ s.disk.scanned)
      (old : k.mtime < s.disk.scope.cutoff) (newIntent : k ∉ s.disk.intent) :
      Transition e s {s with
        disk := touch {s.disk with intent := add k s.disk.intent} s.now}
  | unlink (s) (k) (enabled : applyOpen s) (intent : k ∈ s.disk.intent)
      (old : k.mtime < s.disk.scope.cutoff)
      (same : s.physical k.session k.slot = some k.generation) :
      -- Physical unlink and durable settlement are NOT one transaction.
      -- Crash here preserves intent and physical absence, but no new count.
      Transition e s {s with physical := fun n f =>
          if n = k.session ∧ f = k.slot then none else s.physical n f}
  | settle (s) (k) (enabled : applyOpen s) (intent : k ∈ s.disk.intent)
      (absent : s.physical k.session k.slot ≠ some k.generation)
      (unsettled : k ∉ s.disk.settled) :
      Transition e s {s with
        disk := touch {s.disk with settled := add k s.disk.settled} s.now}
  | keepYoung (s) (k) (enabled : applyOpen s) (scanned : k ∈ s.disk.scanned)
      (young : s.disk.scope.cutoff ≤ k.mtime) (unsettled : k ∉ s.disk.settled) :
      Transition e s {s with
        disk := touch {s.disk with settled := add k s.disk.settled} s.now}
  -- Ownership here includes draining admitted I/O before the durable fence.
  | cancel (s) (owned : working s)
      (unfinished : s.disk.phase = .scanning ∨ s.disk.phase = .ready ∨
        s.disk.phase = .approved) :
      Transition e s {s with
        disk := touch {s.disk with phase := .cancelled} s.now,
        owner := false, cursor := none}
  | complete (s) (enabled : applyOpen s) (done : allSettled e s) :
      Transition e s {s with
        disk := touch {s.disk with phase := .completed} s.now,
        owner := false, cursor := none}

-- Crash cuts exist before/after discovery, scan, approval, intent, unlink,
-- settlement, recovery refresh, cancellation and final completion alike.
theorem every_commit_has_both_crash_cuts {e a b} (_h : Transition e a b) :
    Transition e a (crash a) ∧ Transition e b (crash b) :=
  ⟨.crash _, .crash _⟩

theorem crash_retains_inventory_and_approval (s : Runtime) :
    (crash s).disk = s.disk ∧ (crash s).cursor = none := ⟨rfl, rfl⟩

theorem frozen_scope {e a b} (h : Transition e a b) :
    b.disk.scope = a.disk.scope := by cases h <;> rfl

theorem recovery_refreshes_only_activity (s : Runtime) :
    (recovered s).disk.lastActive = some s.now ∧
    (recovered s).disk.lastStarted = some s.now ∧
    (recovered s).disk.scope = s.disk.scope ∧
    (recovered s).disk.expires = s.disk.expires ∧
    (recovered s).disk.approval = s.disk.approval := ⟨rfl, rfl, rfl, rfl, rfl⟩

-- Missing/future/untrusted/unsupported activity cannot claim a worker.
theorem gated_recovery {e s} (h : gate e s) :
    e.trustedClock = true ∧ s.disk.protocol ∈ e.supported ∧
      ∃ a, s.disk.lastActive = some a ∧ a ≤ s.now ∧ s.now ≤ a + week :=
  ⟨h.2.2.1, h.2.2.2.2.1, h.2.2.2.2.2.1⟩

-- Apply eligibility is independent of READY expiry after the initial approval.
-- In this RET-2 model, a successful recovery refresh is a new rolling
-- anchor; a wait/read/failure/crash is not. No original deadline is modified.
theorem approved_recovery_rolls_anchor {e s later} (first : gate e s)
    (approved : s.disk.phase = .approved) (approval : approvalValid s.disk)
    (ordered : s.now ≤ later) (recent : later ≤ s.now + week) :
    gate e {crash (recovered s) with now := later} := by
  obtain ⟨_, exclusive, trusted, valid, supported, _, _⟩ := first
  exact ⟨rfl, exclusive, trusted, valid, supported,
    ⟨s.now, rfl, ordered, recent⟩, Or.inr (Or.inr ⟨approved, approval⟩)⟩

-- Protocol safety is conditional on a well-formed starting checkpoint.
def Safe (d : Durable) : Prop :=
  (d.phase = .approved → approvalValid d) ∧
  (d.phase = .scanning ∨ d.phase = .ready → d.approval = none)

theorem safe_step {e a b} (safe : Safe a.disk) (h : Transition e a b) :
    Safe b.disk := by
  cases h with
  | approve _ _ window begun inTime _ _ =>
    exact ⟨fun _ => ⟨_, rfl, rfl, rfl, rfl, window, begun, inTime⟩, by simp [touch]⟩
  | publishReady enabled _ =>
    exact ⟨by simp [touch], fun _ => safe.2 (Or.inl enabled.2.1)⟩
  | cancel => exact ⟨by simp [touch], by simp [touch]⟩
  | complete => exact ⟨by simp [touch], by simp [touch]⟩
  | _ => exact safe

inductive Reach (e : Environment) (a : Runtime) : Runtime → Prop where
  | refl : Reach e a a
  | next {b c} : Reach e a b → Transition e b c → Reach e a c

theorem crash_safe {e a b} (safe : Safe a.disk) (path : Reach e a b) :
    Safe b.disk := by
  induction path with
  | refl => exact safe
  | next _ h ih => exact safe_step ih h

def LedgerSafe (d : Durable) : Prop :=
  (∀ k ∈ d.intent, k ∈ d.scanned ∧ k.mtime < d.scope.cutoff) ∧
  (∀ k ∈ d.settled, k ∈ d.scanned)

theorem ledger_step {e a b} (safe : LedgerSafe a.disk)
    (h : Transition e a b) : LedgerSafe b.disk := by
  cases h <;> simp_all [LedgerSafe, touch, recovered, crash]

theorem ledger_crash_safe {e a b} (safe : LedgerSafe a.disk) (path : Reach e a b) :
    LedgerSafe b.disk := by
  induction path with
  | refl => exact safe
  | next _ h ih => exact ledger_step ih h

-- Only the unlink constructor can remove a physical generation. Replacement
-- changes a generation, never removes one. Fresh equality at the destructive
-- boundary protects replacements even after an intent/crash/recovery cycle.
theorem removal_requires_approval {e a b n slot generation}
    (h : Transition e a b)
    (present : a.physical n slot = some generation)
    (removed : b.physical n slot = none) :
    a.disk.phase = .approved ∧ approvalValid a.disk ∧
      ∃ k ∈ a.disk.intent, k.session = n ∧ k.slot = slot ∧
        k.generation = generation ∧ k.mtime < a.disk.scope.cutoff := by
  cases h with
  | replace session changedSlot newGeneration =>
    dsimp at removed
    split at removed <;> simp_all
  | unlink k enabled intent old same =>
    dsimp at removed
    split at removed
    · rename_i eq
      obtain ⟨rfl, rfl⟩ := eq
      have gen : k.generation = generation :=
        Option.some.inj (same.symm.trans present)
      exact ⟨enabled.2.1, enabled.2.2, k, intent, rfl, rfl, gen, old⟩
    · simp_all
  | _ => simp_all [crash, recovered]

theorem replay_cannot_inflate_accounting (d : Durable) (k : Key)
    (settled : k ∈ d.settled) : (add k d.settled).length = d.settled.length := by
  simp [add, settled]

theorem inventory_monotone {e a b} (h : Transition e a b) :
    (∀ n ∈ a.disk.names, n ∈ b.disk.names) ∧
    (∀ k ∈ a.disk.scanned, k ∈ b.disk.scanned) ∧
    (∀ k ∈ a.disk.settled, k ∈ b.disk.settled) := by
  cases h <;> simp_all [touch, recovered, crash]

-- Cancellation/complete/legacy/invalid never regain a worker or mutate disk.
def closed (p : Phase) : Prop :=
  p = .cancelled ∨ p = .completed ∨ p = .legacy ∨ p = .invalid

theorem closed_disk_unchanged {e a b} (stop : closed a.disk.phase)
    (h : Transition e a b) : b.disk = a.disk := by
  rcases stop with stop | stop | stop | stop <;> cases h <;> try rfl
  all_goals
    simp_all [gate, recoverablePhase, scanOpen, applyOpen, working]

-- RST-1: even a corrupt or blocked checkpoint cannot remove the ordinary
-- readiness/foreground transitions. This does NOT measure contention/latency.
theorem foreground_independent (e : Environment) (s : Runtime) :
    Transition e s {s with httpReady := true} ∧
    Transition e {s with httpReady := true}
      {s with httpReady := true, foreground := s.foreground + 1} :=
  ⟨.coreReady _, .foreground _ rfl⟩

/- A completed finite enumeration suffices, irrespective of the order.
This fold projects ONLY successful discovery commits in one allowed pass.
The implementation still owes time to traverse the prefix, commit new names,
reach EOF and commit endRoot; a finite directory need not fit a short lifetime.
-/
def inventoryPass : List Nat → List Nat → List Nat
  | [], saved => saved
  | n :: rest, saved => inventoryPass rest (add n saved)

theorem pass_membership (order saved : List Nat) (n : Nat) :
    n ∈ inventoryPass order saved ↔ n ∈ order ∨ n ∈ saved := by
  induction order generalizing saved with
  | nil => simp [inventoryPass]
  | cons a rest ih =>
    simp only [inventoryPass, ih, mem_add, List.mem_cons]
    simp [or_assoc, or_left_comm]

theorem complete_enumeration_discovers (e : Environment) (order saved : List Nat)
    (covers : ∀ n ∈ e.root, n ∈ order) :
    ∀ n ∈ e.root, n ∈ inventoryPass order saved :=
  fun n hn => (pass_membership order saved n).mpr (Or.inl (covers n hn))

-- Same remounted order [0,1], time for only its first entry per lifetime.
-- Arbitrarily many restarts with durable deduplication still never discover 1.
def prefixRuns : Nat → List Nat
  | 0 => []
  | n + 1 => inventoryPass ([0, 1].take 1) (prefixRuns n)

theorem prefix_starvation (lifetimes : Nat) : 1 ∉ prefixRuns lifetimes := by
  induction lifetimes with
  | zero => simp [prefixRuns]
  | succ n ih => simpa [prefixRuns, pass_membership] using ih

theorem prefix_dedup_not_fair :
    (∀ n, 1 ∉ prefixRuns n) ∧
    (∀ n, 0 ∈ prefixRuns (n + 1)) := by
  exact ⟨prefix_starvation, by intro n; simp [prefixRuns, pass_membership]⟩

/- Fairness is a premise about the scheduler AND storage, not a consequence of
one dedicated worker. Eventual discovery must include unseen names; processing
fairness must include each finite unit within discovered sessions. The finite
universe then admits a finite common horizon, even with crashes/replays.
-/
def Eventually (p : Nat → Prop) : Prop := ∃ t, p t

theorem finite_horizon (xs : List α) (p : Nat → α → Prop)
    (mono : ∀ i j, i ≤ j → ∀ x, p i x → p j x)
    (fair : ∀ x ∈ xs, Eventually (fun t => p t x)) :
    ∃ t, ∀ x ∈ xs, p t x := by
  induction xs with
  | nil => exact ⟨0, by simp⟩
  | cons x xs ih =>
    obtain ⟨a, ha⟩ := fair x (by simp)
    obtain ⟨b, hb⟩ := ih (fun y hy => fair y (by simp [hy]))
    exact ⟨max a b, by
      intro y hy
      rcases List.mem_cons.mp hy with rfl | hy
      · exact mono a (max a b) (Nat.le_max_left _ _) y ha
      · exact mono b (max a b) (Nat.le_max_right _ _) y (hb y hy)⟩

-- Trace includes all transitions: reboots, blocked I/O, foreground demand,
-- remount reordering, and only subsequently admitted maintenance commits.
def Trace (e : Environment) (run : Nat → Runtime) : Prop :=
  ∀ t, Transition e (run t) (run (t + 1))

theorem trace_membership {e run} (h : Trace e run) (i j : Nat) (le : i ≤ j) :
    (∀ n ∈ (run i).disk.names, n ∈ (run j).disk.names) ∧
    (∀ k ∈ (run i).disk.scanned, k ∈ (run j).disk.scanned) ∧
    (∀ k ∈ (run i).disk.settled, k ∈ (run j).disk.settled) := by
  induction j with
  | zero =>
    have eq : i = 0 := by omega
    subst i
    exact ⟨fun _ hn => hn, fun _ hk => hk, fun _ hk => hk⟩
  | succ j ih =>
    by_cases eq : i = j + 1
    · subst i
      exact ⟨fun _ hn => hn, fun _ hk => hk, fun _ hk => hk⟩
    · have prev := ih (by omega)
      have step := inventory_monotone (h j)
      exact ⟨fun n hn => step.1 n (prev.1 n hn),
        fun k hk => step.2.1 k (prev.2.1 k hk),
        fun k hk => step.2.2 k (prev.2.2 k hk)⟩

theorem fair_progress (e : Environment) (run : Nat → Runtime) (trace : Trace e run)
    (bound : ∀ k ∈ e.units, k.session ∈ e.root)
    (discovery : ∀ n ∈ e.root, Eventually (fun t => n ∈ (run t).disk.names))
    (processing : ∀ k ∈ e.units,
      Eventually (fun t => k.session ∈ (run t).disk.names) →
      Eventually (fun t => k ∈ (run t).disk.scanned)) :
    ∃ horizon, (∀ n ∈ e.root, n ∈ (run horizon).disk.names) ∧
      ∀ k ∈ e.units, k ∈ (run horizon).disk.scanned := by
  obtain ⟨a, ha⟩ := finite_horizon e.root (fun t n => n ∈ (run t).disk.names)
    (fun i j h n hn => (trace_membership trace i j h).1 n hn) discovery
  obtain ⟨b, hb⟩ := finite_horizon e.units (fun t k => k ∈ (run t).disk.scanned)
    (fun i j h k hk => (trace_membership trace i j h).2.1 k hk)
    (fun k hk => processing k hk (discovery k.session (bound k hk)))
  exact ⟨max a b,
    fun n hn => (trace_membership trace a _ (Nat.le_max_left _ _)).1 n (ha n hn),
    fun k hk => (trace_membership trace b _ (Nat.le_max_right _ _)).2.1 k (hb k hk)⟩

-- Fairness alone has no deadline bound. Readiness additionally needs an
-- end-of-enumeration commit and this horizon to fit the ORIGINAL deadline.
theorem ready_with_productive_time (e : Environment) (s : Runtime)
    (owned : working s) (scanning : s.disk.phase = .scanning)
    (time : s.now < s.disk.scope.scanDeadline)
    (eof : s.disk.rootComplete = true)
    (names : ∀ n ∈ e.root, n ∈ s.disk.names)
    (units : ∀ k ∈ e.units, k ∈ s.disk.scanned) :
    Transition e s {s with disk := touch {s.disk with phase := .ready, readyAt := s.now, expires := s.now + 900} s.now} :=
  .publishReady s ⟨owned, scanning, time⟩ ⟨eof, names, units⟩

theorem fair_settlement (e : Environment) (run : Nat → Runtime) (trace : Trace e run)
    (fair : ∀ k ∈ e.units, Eventually (fun t => k ∈ (run t).disk.settled)) :
    ∃ horizon, allSettled e (run horizon) :=
  finite_horizon e.units (fun t k => k ∈ (run t).disk.settled)
    (fun i j h k hk => (trace_membership trace i j h).2.2 k hk) fair

-- Rolling-anchor boundary examples (trusted UTC seconds); apply has no scan
-- deadline or READY-expiry gate after durable approval, only recovery gates.
example : eligible ⟨3, 0⟩ [3] (6 * 86400) ∧
    eligible ⟨3, 6 * 86400⟩ [3] (12 * 86400) := by decide
example : ¬ eligible ⟨3, 0⟩ [3] (12 * 86400) := by decide
example : eligible ⟨3, 100⟩ [3] (100 + week) ∧
    ¬ eligible ⟨3, 100⟩ [3] (101 + week) := by decide

#print axioms crash_safe
#print axioms approved_recovery_rolls_anchor
#print axioms ledger_crash_safe
#print axioms removal_requires_approval
#print axioms replay_cannot_inflate_accounting
#print axioms frozen_scope
#print axioms closed_disk_unchanged
#print axioms foreground_independent
#print axioms complete_enumeration_discovers
#print axioms prefix_dedup_not_fair
#print axioms fair_progress
#print axioms ready_with_productive_time
#print axioms fair_settlement
end Combined

/- Sealed RET-2 destructive-path abstract model (no runtime authorization).

This strengthens, rather than silently reuses, Combined's coarse settlement.
Combined.Transition.settle records disposition, not proof that this job deleted bytes.
Earlier `can_finish`/fair-settlement assumptions must NOT be applied
to an ambiguous post-intent absence. Here unresolved work blocks completion.

Connection: SealSource consumes Combined's completed discovery and exact eligible
key universe; Scope, Key, add, the rolling eligibility predicate and week are
reused. The approval projection below proves the previous approval predicate,
NOT a full simulation of either Python or the earlier destructive transitions.

Assumptions still owed by implementation/storage:
* The seal is an atomic durable publication of a complete, uniquely keyed
  inventory. Building it may take bounded transactions; no seal is usable until
  complete. Its membership, sizes, cutoff and generation never change afterward.
* Every transition is serialized by one background worker. `unlink` tests the
  physical generation AND removes it under the SAME exclusion, with no TOCTOU
  gap. Generations cannot be reused; an inode/stat tuple is not assumed adequate.
* Durable transactions survive replacement without rollback. Failed/staged/
  ENOSPC units are `wait`; uncertain commits require revalidation, not replay.
* `observed` is volatile evidence of our successful generation-guarded unlink.
  `receipts` is durable positive evidence committed from that observation.
  Neither an intent nor a missing file produces a receipt. A crash in the gap
  loses observation and leaves unresolved work. A provider-specific recovery
  proof could extend this model, but is not assumed or manufactured here.
* `effects` is ghost history for proofs, NOT recoverable state or a source of
  evidence. External deletion and replacement can occur between transitions.
* Cancellation commits a fence before acknowledgment. Already performed effects
  may be reconciled afterward; no new intent/unlink is admitted. Cancellation
  remains terminal even while its partial report is refined.

Logical credited bytes are derived from unique sealed rows, not disk free space.
This model proves safety, not guaranteed completion when evidence is lost.
Combined's conditional discovery/fairness and RST-1 latency obligations remain.
-/
namespace Sealed
open Combined (Scope Key add)

structure Candidate where
  key : Key
  logicalBytes : Nat
  deriving DecidableEq

structure Manifest where
  scope : Scope
  members : List Candidate
  deriving DecidableEq

-- The usual no-duplicates predicate, also available without List.Nodup in 4.8.0.
def noDuplicates : List α → Prop
  | [] => True
  | x :: xs => x ∉ xs ∧ noDuplicates xs

def wellFormed (m : Manifest) : Prop :=
  noDuplicates (m.members.map Candidate.key) ∧
    ∀ c ∈ m.members, c.key.mtime < m.scope.cutoff

theorem sealed_rows_unique {m : Manifest} (valid : wellFormed m) :
    noDuplicates m.members := by
  have strip : ∀ xs : List Candidate, noDuplicates (xs.map Candidate.key) →
      noDuplicates xs := by
    intro xs
    induction xs with
    | nil => exact fun _ => True.intro
    | cons x xs ih =>
      intro unique
      exact ⟨fun member => unique.1 (List.mem_map_of_mem (f := Candidate.key) member),
        ih unique.2⟩
  exact strip m.members valid.1

-- Exact membership, not just a subset of a live rescan, is the seal boundary.
def SealSource (e : Combined.Environment) (preview : Combined.Runtime)
    (m : Manifest) : Prop :=
  Combined.allScanned e preview ∧ preview.disk.scope = m.scope ∧
    ∀ k, k ∈ m.members.map Candidate.key ↔
      k ∈ e.units ∧ k.mtime < m.scope.cutoff

structure Authorization where
  manifest : Manifest
  approvedAt : Nat
  startedAt : Nat
  deriving DecidableEq

inductive Phase where
  | building | ready | running | cancelled | completed | legacy | invalid
  deriving DecidableEq

inductive Row where
  | pending | intent | unresolved | deleted | changed | skipped
  deriving DecidableEq

structure Durable where
  scope : Scope
  protocol : Nat
  phase : Phase
  manifest : Option Manifest
  approval : Option Authorization
  readyAt : Nat
  expires : Nat
  lastActive : Nat
  lastStarted : Nat
  rows : Candidate → Row
  receipts : List Candidate

structure State where
  disk : Durable
  now : Nat
  owner : Bool
  physical : Nat → Nat → Option Nat
  observed : List Candidate
  effects : List Candidate

def member (d : Durable) (c : Candidate) : Prop :=
  ∃ m, d.manifest = some m ∧ c ∈ m.members

def approved (d : Durable) : Prop :=
  ∃ m a, d.manifest = some m ∧ d.approval = some a ∧
    a.manifest = m ∧ m.scope = d.scope ∧ wellFormed m ∧
    a.startedAt = a.approvedAt ∧ d.expires = d.readyAt + 900 ∧
    d.readyAt ≤ a.approvedAt ∧ a.approvedAt < d.expires

def active (s : State) : Prop :=
  s.owner = true ∧ s.disk.phase = .running ∧ approved s.disk

-- No worker may unlink after the cancellation fence, but reconciliation may
-- still record evidence of effects which actually preceded that fence.
def reconciling (s : State) : Prop :=
  (s.disk.phase = .running ∨ s.disk.phase = .cancelled) ∧ approved s.disk

def terminal (r : Row) : Prop := r = .deleted ∨ r = .changed ∨ r = .skipped

def update (rows : Candidate → Row) (c : Candidate) (r : Row) : Candidate → Row :=
  fun k => if k = c then r else rows k

def record (s : State) (c : Candidate) (r : Row) : State :=
  {s with disk := {s.disk with rows := update s.disk.rows c r, lastActive := s.now}}

def crash (s : State) : State := {s with owner := false, observed := []}

def removePhysical (s : State) (c : Candidate) : Nat → Nat → Option Nat :=
  fun n f => if n = c.key.session ∧ f = c.key.slot then none else s.physical n f

def unlinked (s : State) (c : Candidate) : State :=
  {s with
    physical := removePhysical s c,
    observed := add c s.observed, effects := add c s.effects}

def recovered (s : State) : State :=
  {s with
    owner := true, observed := [],
    disk := {s.disk with lastActive := s.now, lastStarted := s.now}}

-- A start is committed once. Replaying its lost response observes this exact
-- operation, even past READY expiry, and cannot change state or create a worker.
def replayStart (s : State) (scope : Scope) (m : Manifest) : State × Bool :=
  (s, match s.disk.approval with
    | none => false
    | some a => decide (s.disk.phase = .running ∧ s.disk.scope = scope ∧
        s.disk.manifest = some m ∧ a.manifest = m))

def recoveryGate (e : Combined.Environment) (s : State) : Prop :=
  s.owner = false ∧ e.exclusive = true ∧ e.trustedClock = true ∧
    s.disk.phase = .running ∧ approved s.disk ∧
    eligible ⟨s.disk.protocol, s.disk.lastActive⟩ e.supported s.now

inductive Step (e : Combined.Environment) : State → State → Prop where
  | wait (s) : Step e s s
  | crash (s) : Step e s (crash s)
  | tick (s) (t) (ordered : s.now ≤ t) : Step e s {s with now := t}
  | externalRemove (s c) : Step e s {s with physical := removePhysical s c}
  | replace (s) (session slot generation) :
      Step e s {s with physical := fun n f =>
        if n = session ∧ f = slot then some generation else s.physical n f}
  | publishSeal (s) (m) (preview) (building : s.disk.phase = .building)
      (empty : s.disk.manifest = none) (noApproval : s.disk.approval = none)
      (identity : m.scope = s.disk.scope) (valid : wellFormed m)
      (source : SealSource e preview m) (inTime : s.now < m.scope.scanDeadline) :
      Step e s {s with disk := {s.disk with
        phase := .ready, manifest := some m, readyAt := s.now, expires := s.now + 900}}
  | start (s m) (ready : s.disk.phase = .ready)
      (sealed : s.disk.manifest = some m) (valid : wellFormed m)
      (identity : m.scope = s.disk.scope) (noApproval : s.disk.approval = none)
      (window : s.disk.expires = s.disk.readyAt + 900)
      (begun : s.disk.readyAt ≤ s.now) (inTime : s.now < s.disk.expires)
      (authorized : Bool) (explicitAdmin : authorized = true)
      (qualified : e.exclusive = true) :
      Step e s {s with
        owner := true, disk := {s.disk with
        phase := .running, approval := some ⟨m, s.now, s.now⟩,
        lastActive := s.now, lastStarted := s.now}}
  | replay (s scope m) : Step e s (replayStart s scope m).1
  | recover (s) (allowed : recoveryGate e s) : Step e s (recovered s)
  | mark (s c) (enabled : active s) (sealed : member s.disk c)
      (pending : s.disk.rows c = .pending) :
      Step e s (record s c .intent)
  | unlink (s c) (enabled : active s) (sealed : member s.disk c)
      (intent : s.disk.rows c = .intent)
      (same : s.physical c.key.session c.key.slot = some c.key.generation) :
      Step e s (unlinked s c)
  | receipt (s c) (enabled : reconciling s) (observed : c ∈ s.observed) :
      Step e s {s with disk := {s.disk with
        receipts := add c s.disk.receipts, lastActive := s.now}}
  | settleDeleted (s c) (enabled : reconciling s) (sealed : member s.disk c)
      (inFlight : s.disk.rows c = .intent ∨ s.disk.rows c = .unresolved)
      (proof : c ∈ s.disk.receipts) :
      Step e s (record s c .deleted)
  | unknownAbsence (s c) (enabled : reconciling s) (sealed : member s.disk c)
      (intent : s.disk.rows c = .intent)
      (absent : s.physical c.key.session c.key.slot = none)
      (noObservation : c ∉ s.observed) (noProof : c ∉ s.disk.receipts) :
      Step e s (record s c .unresolved)
  | settleChanged (s c generation) (enabled : reconciling s)
      (sealed : member s.disk c) (unsettled : ¬ terminal (s.disk.rows c))
      (present : s.physical c.key.session c.key.slot = some generation)
      (changed : generation ≠ c.key.generation) :
      Step e s (record s c .changed)
  | skipAbsent (s c) (enabled : reconciling s) (sealed : member s.disk c)
      (beforeIntent : s.disk.rows c = .pending)
      (absent : s.physical c.key.session c.key.slot = none) :
      Step e s (record s c .skipped)
  | cancel (s) (unfinished : s.disk.phase = .building ∨ s.disk.phase = .ready ∨
      s.disk.phase = .running) :
      Step e s {s with
        owner := false,
        disk := {s.disk with phase := .cancelled, lastActive := s.now}}
  | complete (s) (enabled : active s)
      (done : ∀ c, member s.disk c → terminal (s.disk.rows c)) :
      Step e s {s with
        owner := false,
        disk := {s.disk with phase := .completed, lastActive := s.now}}

inductive Reach (e : Combined.Environment) (a : State) : State → Prop where
  | refl : Reach e a a
  | next {b c} : Reach e a b → Step e b c → Reach e a c

theorem crash_cuts {e a b} (_h : Step e a b) :
    Step e a (crash a) ∧ Step e b (crash b) := ⟨.crash _, .crash _⟩

theorem scope_fixed {e a b} (h : Step e a b) : b.disk.scope = a.disk.scope := by
  cases h <;> rfl

theorem seal_fixed_step {e a b m} (sealed : a.disk.manifest = some m)
    (h : Step e a b) : b.disk.manifest = some m := by
  cases h <;> simp_all [record, recovered, crash, unlinked, replayStart]

theorem sealed_membership_never_expands {e a b m} (sealed : a.disk.manifest = some m)
    (path : Reach e a b) : b.disk.manifest = some m := by
  induction path with
  | refl => exact sealed
  | next _ h ih => exact seal_fixed_step ih h

theorem approval_fixed_step {e a b auth} (approved : a.disk.approval = some auth)
    (h : Step e a b) : b.disk.approval = some auth := by
  cases h <;> simp_all [record, recovered, crash, unlinked, replayStart]

-- No phase/owner/row/receipt/activity changes when answering a replay.
theorem replay_is_observation (s : State) (scope : Scope) (m : Manifest) :
    (replayStart s scope m).1 = s := rfl

theorem lost_start_reply {s m auth} (running : s.disk.phase = .running)
    (sealed : s.disk.manifest = some m) (approval : s.disk.approval = some auth)
    (bound : auth.manifest = m) :
    replayStart s s.disk.scope m = (s, true) := by
  simp [replayStart, running, sealed, approval, bound]

theorem missing_approval_cannot_replay {s scope m} (missing : s.disk.approval = none) :
    (replayStart s scope m).2 = false := by simp [replayStart, missing]

def AuthorizationSafe (d : Durable) : Prop :=
  (d.phase = .running → approved d) ∧
    (d.phase = .building ∨ d.phase = .ready → d.approval = none)

theorem authorization_step {e a b} (safe : AuthorizationSafe a.disk)
    (h : Step e a b) : AuthorizationSafe b.disk := by
  cases h with
  | start m _ sealed valid identity _ window begun inTime _ _ _ =>
    exact ⟨fun _ => ⟨m, ⟨m, a.now, a.now⟩, sealed, rfl, rfl,
      identity, valid, rfl, window, begun, inTime⟩, by simp⟩
  | publishSeal => exact ⟨by simp, by simp_all⟩
  | cancel => exact ⟨by simp, by simp⟩
  | complete => exact ⟨by simp, by simp⟩
  | _ => exact safe

theorem approval_survives_arbitrary_crashes {e a b} (safe : AuthorizationSafe a.disk)
    (path : Reach e a b) : AuthorizationSafe b.disk := by
  induction path with
  | refl => exact safe
  | next _ h ih => exact authorization_step ih h

-- Nonpending rows cannot be synthesized outside the sealed membership.
def MembershipSafe (d : Durable) : Prop :=
  ∀ c, d.rows c ≠ .pending → member d c

theorem membership_step {e a b} (safe : MembershipSafe a.disk)
    (h : Step e a b) : MembershipSafe b.disk := by
  cases h <;> simp_all [MembershipSafe, member, record, update, recovered,
    crash, unlinked, replayStart]
  all_goals
    intro c hc
    split at hc <;> simp_all

theorem membership_survives_replacements {e a b} (safe : MembershipSafe a.disk)
    (path : Reach e a b) : MembershipSafe b.disk := by
  induction path with
  | refl => exact safe
  | next _ h ih => exact membership_step ih h

-- Ghost history establishes attribution; it is never consulted by a transition.
def EvidenceSafe (s : State) : Prop :=
  (∀ c ∈ s.observed, c ∈ s.effects) ∧
    (∀ c ∈ s.disk.receipts, c ∈ s.effects) ∧
    (∀ c, s.disk.rows c = .deleted → c ∈ s.disk.receipts)

theorem evidence_record {s c r} (safe : EvidenceSafe s)
    (proof : r = .deleted → c ∈ s.disk.receipts) : EvidenceSafe (record s c r) := by
  refine ⟨safe.1, safe.2.1, ?_⟩
  intro k deleted
  by_cases same : k = c
  · subst k
    exact proof (by simpa [record, update] using deleted)
  · exact safe.2.2 k (by simpa [record, update, same] using deleted)

theorem evidence_step {e a b} (safe : EvidenceSafe a) (h : Step e a b) :
    EvidenceSafe b := by
  cases h
  all_goals first
    | apply evidence_record safe
      intro deleted
      simp_all
    | simp_all [EvidenceSafe, recovered, crash, unlinked, replayStart]

theorem evidence_survives_arbitrary_crashes {e a b} (safe : EvidenceSafe a)
    (path : Reach e a b) : EvidenceSafe b := by
  induction path with
  | refl => exact safe
  | next _ h ih => exact evidence_step ih h

theorem deletion_credit_requires_positive_evidence {s c} (safe : EvidenceSafe s)
    (credited : s.disk.rows c = .deleted) :
    c ∈ s.disk.receipts ∧ c ∈ s.effects :=
  ⟨safe.2.2 c credited, safe.2.1 c (safe.2.2 c credited)⟩

-- Exactly one logical contribution per sealed candidate. Sizes remain part of
-- the immutable approval; no claim is made about physical bytes reclaimed.
def credit (d : Durable) (c : Candidate) : Nat :=
  if d.rows c = .deleted then c.logicalBytes else 0

def logicalBytes (d : Durable) : Nat :=
  match d.manifest with
  | none => 0
  | some m => (m.members.map (credit d)).foldr (· + ·) 0

theorem unresolved_not_credited {d c} (h : d.rows c = .unresolved) :
    credit d c = 0 ∧ ¬ terminal (d.rows c) := by simp [credit, terminal, h]

theorem receipt_replay_idempotent (s : State) (c : Candidate)
    (saved : c ∈ s.disk.receipts) :
    add c s.disk.receipts = s.disk.receipts := by simp [add, saved]

theorem settlement_idempotent (s : State) (c : Candidate) :
    record (record s c .deleted) c .deleted = record s c .deleted := by
  simp only [record]
  congr 2
  funext k
  by_cases same : k = c <;> simp [update, same]

theorem settled_row_fixed {e a b c} (settled : terminal (a.disk.rows c))
    (h : Step e a b) : b.disk.rows c = a.disk.rows c := by
  cases h <;> simp_all [record, update, terminal, recovered, crash, unlinked, replayStart]
  all_goals
    intro same
    subst c
    rcases settled with h | h | h <;> simp_all

theorem settlement_not_recounted {e a b c} (settled : terminal (a.disk.rows c))
    (path : Reach e a b) : b.disk.rows c = a.disk.rows c := by
  induction path with
  | refl => rfl
  | next _ h ih =>
    rw [settled_row_fixed (by simpa [ih] using settled) h, ih]

theorem settled_credit_fixed {e a b c} (settled : terminal (a.disk.rows c))
    (path : Reach e a b) : credit b.disk c = credit a.disk c := by
  simp only [credit, settlement_not_recounted settled path]

-- Cancellation is a terminal admission decision, not a frozen partial report.
theorem cancellation_fence_step {e a b} (cancelled : a.disk.phase = .cancelled)
    (h : Step e a b) : b.disk.phase = .cancelled := by
  cases h <;> simp_all [active, recoveryGate, record, crash, replayStart]

theorem cancelled_never_revives {e a b} (cancelled : a.disk.phase = .cancelled)
    (path : Reach e a b) : b.disk.phase = .cancelled := by
  induction path with
  | refl => exact cancelled
  | next _ h ih => exact cancellation_fence_step ih h

theorem no_unlink_after_cancellation {s : State} (cancelled : s.disk.phase = .cancelled) :
    ¬ active s := by simp [active, cancelled]

-- Other terminal states are equally final; cancellation alone permits later
-- settlement of a pre-fence effect, without changing that terminal phase.
def closed (p : Phase) : Prop :=
  p = .cancelled ∨ p = .completed ∨ p = .legacy ∨ p = .invalid

theorem closed_phase_fixed_step {e a b} (stopped : closed a.disk.phase)
    (h : Step e a b) : b.disk.phase = a.disk.phase := by
  rcases stopped with stopped | stopped | stopped | stopped <;>
    cases h <;> simp_all [active, recoveryGate, record, crash, replayStart]

theorem closed_never_revives {e a b} (stopped : closed a.disk.phase)
    (path : Reach e a b) : b.disk.phase = a.disk.phase := by
  induction path with
  | refl => rfl
  | next _ h ih =>
    rw [closed_phase_fixed_step (by simpa [ih] using stopped) h, ih]

theorem unresolved_blocks_completion {s : State} {c} (sealed : member s.disk c)
    (unknown : s.disk.rows c = .unresolved) :
    ¬ (∀ k, member s.disk k → terminal (s.disk.rows k)) := by
  intro done
  have := done c sealed
  simp_all [terminal]

-- A replacement is tested at unlink itself, not merely when intent was saved.
theorem replacement_cannot_use_old_intent {s : State} {c : Candidate} {generation}
    (present : s.physical c.key.session c.key.slot = some generation)
    (different : generation ≠ c.key.generation) :
    ¬ s.physical c.key.session c.key.slot = some c.key.generation := by
  simp_all

-- Distinguished from externalRemove: only this maintenance transition creates
-- evidence, and its guard binds the approved manifest, intent and generation.
theorem unlink_boundary {s c} (enabled : active s) (sealed : member s.disk c)
    (intent : s.disk.rows c = .intent)
    (same : s.physical c.key.session c.key.slot = some c.key.generation) :
    approved s.disk ∧ member s.disk c ∧ s.disk.rows c = .intent ∧
      s.physical c.key.session c.key.slot = some c.key.generation ∧
      (unlinked s c).disk = s.disk :=
  ⟨enabled.2.2, sealed, intent, same, rfl⟩

theorem removed_location {s c session slot generation}
    (present : s.physical session slot = some generation)
    (absent : removePhysical s c session slot = none) :
    session = c.key.session ∧ slot = c.key.slot := by
  by_cases hit : session = c.key.session ∧ slot = c.key.slot
  · exact hit
  · simp [removePhysical, hit, present] at absent

-- A statement about ALL transitions, not merely the inputs of `unlink`.
-- External actors can remove files without this job's approval, but every
-- maintenance-caused disappearance binds membership, intent and generation.
theorem disappearance_boundary {e a b session slot generation}
    (present : a.physical session slot = some generation)
    (absent : b.physical session slot = none) (h : Step e a b) :
    (∃ c, b = {a with physical := removePhysical a c}) ∨
      (active a ∧ ∃ c, member a.disk c ∧ a.disk.rows c = .intent ∧
        c.key.session = session ∧ c.key.slot = slot ∧
        c.key.generation = generation ∧ b = unlinked a c) := by
  cases h with
  | externalRemove c => exact Or.inl ⟨c, rfl⟩
  | unlink c enabled sealed intent same =>
    have hit := removed_location present absent
    have identity : c.key.generation = generation := by
      rw [hit.1, hit.2] at present
      exact (Option.some.inj (same.symm.trans present))
    exact Or.inr ⟨enabled, c, sealed, intent, hit.1.symm, hit.2.symm, identity, rfl⟩
  | replace n f gen =>
    simp only at absent
    split at absent <;> simp_all
  | _ => simp_all [record, crash, recovered, replayStart]

-- These two post-crash observations are indistinguishable to recovery.
-- Knowing an intent and absence cannot identify which actor removed the file.
def eraseGhost (s : State) : State := {s with effects := []}

theorem absence_cannot_identify_deleter (s : State) (c : Candidate) :
    eraseGhost (crash (unlinked s c)) =
      eraseGhost (crash {s with physical := removePhysical s c}) := rfl

theorem absent_without_receipt_stays_uncredited {e a b c}
    (safe : EvidenceSafe a) (noProof : c ∉ b.disk.receipts)
    (path : Reach e a b) : credit b.disk c = 0 := by
  have hb := evidence_survives_arbitrary_crashes safe path
  have notDeleted : b.disk.rows c ≠ .deleted := fun h => noProof (hb.2.2 c h)
  simp [credit, notDeleted]

-- Concrete crash boundary: unlink succeeded, but its observation was lost before
-- a receipt commit. Even a successful new owner cannot invent deletion credit.
theorem crash_gap_is_unresolved {e s c} (enabled : active s)
    (sealed : member s.disk c) (intent : s.disk.rows c = .intent)
    (noProof : c ∉ s.disk.receipts) :
    let next := recovered (crash (unlinked s c))
    Step e next (record next c .unresolved) ∧
      credit (record next c .unresolved).disk c = 0 := by
  dsimp only
  constructor
  · apply Step.unknownAbsence
    · exact ⟨Or.inl enabled.2.1, enabled.2.2⟩
    · exact sealed
    · exact intent
    · simp [recovered, crash, unlinked, removePhysical]
    · simp [recovered, crash]
    · exact noProof
  · simp [credit, record, update]

-- Reuse the previous rolling gate without adding READY expiry after approval.
theorem recovery_preserves_approval_and_seal (s : State) :
    (recovered s).disk.approval = s.disk.approval ∧
    (recovered s).disk.manifest = s.disk.manifest ∧
    (recovered s).disk.scope = s.disk.scope ∧
    (recovered s).disk.expires = s.disk.expires := ⟨rfl, rfl, rfl, rfl⟩

theorem successful_recovery_rolls_anchor {e s later} (allowed : recoveryGate e s)
    (ordered : s.now ≤ later) (recent : later ≤ s.now + week) :
    recoveryGate e {crash (recovered s) with now := later} := by
  obtain ⟨_, exclusive, trusted, running, approval, supported, _, _⟩ := allowed
  exact ⟨rfl, exclusive, trusted, running, approval, supported, ordered, recent⟩

-- A control-only projection connects stronger sealed approval to Combined.
def priorControl (d : Durable) : Combined.Durable :=
  {scope := d.scope, protocol := d.protocol, valid := true,
    phase := .approved, lastActive := some d.lastActive, lastStarted := some d.lastStarted,
    readyAt := d.readyAt, expires := d.expires,
    approval := d.approval.map (fun a =>
      ⟨a.manifest.scope, d.readyAt, d.expires, a.approvedAt⟩),
    names := [], rootComplete := true, scanned := [], intent := [], settled := []}

theorem sealed_approval_implies_prior_control {d} (valid : approved d) :
    Combined.approvalValid (priorControl d) := by
  obtain ⟨m, a, _, ha, hm, scope, _, _, window, begun, inTime⟩ := valid
  exact ⟨⟨a.manifest.scope, d.readyAt, d.expires, a.approvedAt⟩,
    by simp [priorControl, ha], (congrArg Manifest.scope hm).trans scope,
    rfl, rfl, window, begun, inTime⟩

#print axioms sealed_membership_never_expands
#print axioms sealed_rows_unique
#print axioms approval_survives_arbitrary_crashes
#print axioms lost_start_reply
#print axioms missing_approval_cannot_replay
#print axioms membership_step
#print axioms membership_survives_replacements
#print axioms evidence_survives_arbitrary_crashes
#print axioms deletion_credit_requires_positive_evidence
#print axioms unresolved_not_credited
#print axioms settlement_idempotent
#print axioms settlement_not_recounted
#print axioms settled_credit_fixed
#print axioms cancelled_never_revives
#print axioms closed_never_revives
#print axioms unresolved_blocks_completion
#print axioms replacement_cannot_use_old_intent
#print axioms disappearance_boundary
#print axioms absence_cannot_identify_deleter
#print axioms absent_without_receipt_stays_uncredited
#print axioms crash_gap_is_unresolved
#print axioms successful_recovery_rolls_anchor
#print axioms sealed_approval_implies_prior_control
end Sealed
end RetentionResume
