/- Run with `lean tests/RetentionCheckpoint.lean` (Lean 4.8.0, no packages).

   Model boundary: one cooperating writer per canonical root. Only the
   committed and staging names count toward logical checkpoint bytes.
   The storage contract is atomic replacement, durable after file and
   parent-directory sync; a process crash cannot publish a partial record.
   Theorems do not model provider snapshots, arbitrary disk corruption,
   open deleted inodes, filesystem latency, or completion of a live scan.

   Mapping to retention_service.py:
   truncate/stage: _persist's size check and _write_snapshot's single temp;
   commit: _write_snapshot's replace; recover: _load plus _load_preview;
   readiness: main.lifespan schedules, but does not await, start_recovery.
   A job identity includes UUID, cutoff, scan deadline, and (for a ready
   checkpoint) the original confirmation expiry. A recovered preview may
   discard some progress, but must not mint a new identity or authorize apply.
-/
import Lean

namespace RetentionCheckpoint

def cap : Nat := 1048576

structure Identity where
  uuid : Nat
  cutoff : Nat
  deadline : Nat
  deriving DecidableEq

inductive Phase where
  | scanning
  | ready (expiry : Nat)
  | terminal
  | confirmed
  deriving DecidableEq

structure Record where
  job : Identity
  bytes : Nat
  phase : Phase
  deriving DecidableEq

structure Disk where
  current : Option Record
  tempBytes : Nat

def Disk.bytes (d : Disk) : Nat :=
  (d.current.map Record.bytes).getD 0 + d.tempBytes

def Disk.bounded (d : Disk) : Prop :=
  (d.current.map Record.bytes).getD 0 ≤ cap ∧ d.tempBytes ≤ cap

def empty : Disk := ⟨none, 0⟩

-- Model any short write, completed write, or leftover temp independently of
-- the current record. Commit consumes the temp and changes the current name.
inductive WriteStep : Disk → Disk → Prop where
  | stage (d : Disk) (n : Nat) (within : n ≤ cap) :
      WriteStep d { d with tempBytes := n }
  | commit (d : Disk) (r : Record) (within : r.bytes ≤ cap) :
      WriteStep d ⟨some r, 0⟩
  | crash (d : Disk) : WriteStep d d

inductive Reachable : Disk → Prop where
  | initial : Reachable empty
  | next {before after} : Reachable before → WriteStep before after → Reachable after

theorem step_preserves_bound {a b : Disk} (h : a.bounded) (step : WriteStep a b) :
    b.bounded := by
  cases step with
  | stage _ within => exact ⟨h.1, within⟩
  | commit _ within => exact ⟨within, Nat.zero_le _⟩
  | crash => exact h

theorem space_after_any_number_of_restarts {d : Disk} (h : Reachable d) :
    d.bytes ≤ 2097152 := by
  have hbound : d.bounded := by
    induction h with
    | initial => exact ⟨Nat.zero_le _, Nat.zero_le _⟩
    | next _ step ih => exact step_preserves_bound ih step
  exact Nat.add_le_add hbound.1 hbound.2

inductive RecoverDecision where
  | absent
  | scan (job : Identity)
  | waitForConfirmation (job : Identity) (expiry : Nat)
  | inactive
  deriving DecidableEq

def recover (d : Disk) (now : Nat) (validClockAndRoot : Bool) : RecoverDecision :=
  if validClockAndRoot then
    match d.current with
    | none => .absent
    | some r =>
      match r.phase with
      | .scanning => if now < r.job.deadline then .scan r.job else .inactive
      | .ready expiry =>
        if now < expiry then .waitForConfirmation r.job expiry else .inactive
      | .terminal | .confirmed => .inactive
  else .inactive

theorem partial_write_never_changes_recovery
    (d : Disk) (n now : Nat) (ok : Bool) :
    recover {d with tempBytes := n} now ok = recover d now ok := rfl

theorem committed_scan_resumes_same_job (r : Record) (temp now : Nat)
    (hphase : r.phase = .scanning) (htime : now < r.job.deadline) :
    recover ⟨some r, temp⟩ now true = .scan r.job := by
  simp [recover, hphase, htime]

theorem committed_scan_deadline_is_not_renewed (r : Record) (temp now : Nat)
    (hphase : r.phase = .scanning) (htime : r.job.deadline ≤ now) :
    recover ⟨some r, temp⟩ now true = .inactive := by
  simp [recover, hphase, Nat.not_lt.mpr htime]

theorem ready_preserves_exact_expiry (r : Record) (temp now expiry : Nat)
    (hphase : r.phase = .ready expiry) :
    recover ⟨some r, temp⟩ now true =
      if now < expiry then .waitForConfirmation r.job expiry else .inactive := by
  simp [recover, hphase]

theorem confirmed_work_never_resumes (r : Record) (temp now : Nat) (ok : Bool)
    (hphase : r.phase = .confirmed) :
    recover ⟨some r, temp⟩ now ok = .inactive := by
  cases ok <;> simp [recover, hphase]

-- Core protocol, not a wall-clock or scheduler model. Readiness can advance
-- when ordinary initialization finishes irrespective of retention's result.
inductive Maintenance where
  | pending | badCheckpoint | recovered
  deriving DecidableEq

structure Server where
  ready : Bool
  maintenance : Maintenance

inductive BootStep : Server → Server → Prop where
  | coreReady (s : Server) : BootStep s {s with ready := true}
  | recoveryEnds (s : Server) (result : Maintenance) :
      BootStep s {s with maintenance := result}

theorem startup_can_finish_while_recovery_is_pending (m : Maintenance) :
    BootStep ⟨false, m⟩ ⟨true, m⟩ := .coreReady _

theorem recovery_cannot_revoke_readiness (a b : Server)
    (step : BootStep a b) (h : a.ready = true) : b.ready = true := by
  cases step
  · rfl
  · exact h

end RetentionCheckpoint

#print axioms RetentionCheckpoint.space_after_any_number_of_restarts
#print axioms RetentionCheckpoint.partial_write_never_changes_recovery
#print axioms RetentionCheckpoint.committed_scan_resumes_same_job
#print axioms RetentionCheckpoint.committed_scan_deadline_is_not_renewed
#print axioms RetentionCheckpoint.ready_preserves_exact_expiry
#print axioms RetentionCheckpoint.confirmed_work_never_resumes
#print axioms RetentionCheckpoint.startup_can_finish_while_recovery_is_pending
#print axioms RetentionCheckpoint.recovery_cannot_revoke_readiness