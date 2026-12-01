/- Run with `lean tests/RetentionCheckpoint.lean` (Lean 4.8.0, no packages).

   Model boundary: one cooperating writer per canonical root. Only the
   legacy v1 confirmed and v2 unconfirmed committed/staging names count
   toward logical checkpoint bytes. Each pair has its own size limit.
   Atomic commit below abstracts replacement and successful synchronization;
   it does not establish that a filesystem implements that contract.
   Theorems do not model Python, provider snapshots, arbitrary corruption,
   open deleted inodes, filesystem latency, or completion of a live scan.

   Mapping to retention_service.py:
   stage/commit: the separate confirmed and preview checkpoint writers;
   recover: selection between committed legacy history and preview;
   readiness: main.lifespan schedules, but does not await, start_recovery.
   A job identity includes UUID, cutoff, scan deadline, and (for a ready
   checkpoint) the original confirmation expiry. A recovered preview may
   discard some progress, but must not mint a new identity or authorize apply.
-/
import Lean

namespace RetentionCheckpoint

def confirmedCap : Nat := 65536
def previewCap : Nat := 1048576

structure Identity where
  uuid : Nat
  cutoff : Nat
  deadline : Nat
  deriving DecidableEq

inductive Phase where
  | scanning
  | ready (expiry : Nat)
  | terminal
  deriving DecidableEq

-- An idealized exact-byte fingerprint, not a hash implementation or an
-- injectivity assumption about a cryptographic digest. The bytes stand for
-- the comparison token only; this does not claim they are duplicated on disk.
abbrev Fingerprint := List UInt8

structure ConfirmedRecord where
  job : Identity
  contents : List UInt8
  deriving DecidableEq

structure Record where
  job : Identity
  bytes : Nat
  phase : Phase
  legacyAtAdmission : Option Fingerprint
  deriving DecidableEq

structure Disk where
  confirmed : Option ConfirmedRecord
  confirmedTempBytes : Nat
  preview : Option Record
  previewTempBytes : Nat

def Disk.legacyFingerprint (d : Disk) : Option Fingerprint :=
  d.confirmed.map ConfirmedRecord.contents

def admit (d : Disk) (r : Record) : Record :=
  {r with legacyAtAdmission := d.legacyFingerprint}

theorem admission_captures_exact_legacy_bytes (d : Disk) (r : Record) :
    (admit d r).legacyAtAdmission = d.confirmed.map ConfirmedRecord.contents := rfl

theorem admission_without_legacy_records_none (d : Disk) (r : Record)
    (h : d.confirmed = none) : (admit d r).legacyAtAdmission = none := by
  change d.confirmed.map ConfirmedRecord.contents = none
  rw [h]
  rfl

def Disk.bytes (d : Disk) : Nat :=
  (d.confirmed.map (fun r => r.contents.length)).getD 0 + d.confirmedTempBytes +
    ((d.preview.map Record.bytes).getD 0 + d.previewTempBytes)

def Disk.bounded (d : Disk) : Prop :=
  ((d.confirmed.map (fun r => r.contents.length)).getD 0 ≤ confirmedCap ∧
    d.confirmedTempBytes ≤ confirmedCap) ∧
  ((d.preview.map Record.bytes).getD 0 ≤ previewCap ∧
    d.previewTempBytes ≤ previewCap)

def empty : Disk := ⟨none, 0, none, 0⟩

-- Model any short write, completed write, or leftover temp independently of
-- each committed record. Commit consumes only that format's staging name.
inductive WriteStep : Disk → Disk → Prop where
  | stageConfirmed (d : Disk) (n : Nat) (within : n ≤ confirmedCap) :
      WriteStep d {d with confirmedTempBytes := n}
  | commitConfirmed (d : Disk) (r : ConfirmedRecord)
      (within : r.contents.length ≤ confirmedCap) :
      WriteStep d {d with confirmed := some r, confirmedTempBytes := 0}
  | stagePreview (d : Disk) (n : Nat) (within : n ≤ previewCap) :
      WriteStep d {d with previewTempBytes := n}
  | commitPreview (d : Disk) (r : Record) (within : r.bytes ≤ previewCap) :
      WriteStep d {d with preview := some r, previewTempBytes := 0}
  | crash (d : Disk) : WriteStep d d

inductive Reachable : Disk → Prop where
  | initial : Reachable empty
  | next {before after} : Reachable before → WriteStep before after → Reachable after

theorem step_preserves_bound {a b : Disk} (h : a.bounded) (step : WriteStep a b) :
    b.bounded := by
  cases step with
  | stageConfirmed _ within => exact ⟨⟨h.1.1, within⟩, h.2⟩
  | commitConfirmed _ within => exact ⟨⟨within, Nat.zero_le _⟩, h.2⟩
  | stagePreview _ within => exact ⟨h.1, ⟨h.2.1, within⟩⟩
  | commitPreview _ within => exact ⟨h.1, ⟨within, Nat.zero_le _⟩⟩
  | crash => exact h

theorem space_after_any_number_of_restarts {d : Disk} (h : Reachable d) :
    d.bytes ≤ 2228224 := by
  have hbound : d.bounded := by
    induction h with
    | initial => exact ⟨⟨Nat.zero_le _, Nat.zero_le _⟩, ⟨Nat.zero_le _, Nat.zero_le _⟩⟩
    | next _ step ih => exact step_preserves_bound ih step
  exact Nat.add_le_add (Nat.add_le_add hbound.1.1 hbound.1.2)
    (Nat.add_le_add hbound.2.1 hbound.2.2)

inductive RecoverDecision where
  | absent
  | scan (job : Identity)
  | waitForConfirmation (job : Identity) (expiry : Nat)
  | confirmedHistory (job : Identity)
  | inactive
  deriving DecidableEq

-- Confirmed history is observable but cannot authorize an apply. There is no
-- auto-apply decision in this recovery protocol.
def recoverConfirmed : Option ConfirmedRecord → RecoverDecision
  | none => .absent
  | some r => .confirmedHistory r.job

def recoverPreview (r : Record) (now : Nat) : RecoverDecision :=
  match r.phase with
  | .scanning => if now < r.job.deadline then .scan r.job else .inactive
  | .ready expiry =>
    if now < expiry then .waitForConfirmation r.job expiry else .inactive
  | .terminal => .inactive

abbrev previewEligible (d : Disk) (r : Record) : Prop :=
  d.legacyFingerprint = r.legacyAtAdmission ∧
    (d.confirmed.map (fun c => c.job.uuid)) ≠ some r.job.uuid

theorem admitted_distinct_job_is_eligible (d : Disk) (r : Record)
    (hdistinct : (d.confirmed.map (fun c => c.job.uuid)) ≠ some r.job.uuid) :
    previewEligible d (admit d r) := ⟨rfl, hdistinct⟩

def recover (d : Disk) (now : Nat) (validClockAndRoot : Bool) : RecoverDecision :=
  if validClockAndRoot then
    match d.preview with
    | none => recoverConfirmed d.confirmed
    | some r =>
      if previewEligible d r then recoverPreview r now
      else recoverConfirmed d.confirmed
  else .inactive

theorem partial_write_never_changes_recovery
    (d : Disk) (legacyTemp previewTemp now : Nat) (ok : Bool) :
    recover {d with confirmedTempBytes := legacyTemp, previewTempBytes := previewTemp}
      now ok = recover d now ok := rfl

theorem committed_scan_resumes_same_job (d : Disk) (r : Record) (now : Nat)
    (hcurrent : d.preview = some r) (heligible : previewEligible d r)
    (hphase : r.phase = .scanning) (htime : now < r.job.deadline) :
    recover d now true = .scan r.job := by
  rw [recover, if_pos rfl, hcurrent]
  dsimp only
  rw [if_pos heligible, recoverPreview, hphase]
  exact if_pos htime

theorem committed_scan_deadline_is_not_renewed (d : Disk) (r : Record) (now : Nat)
    (hcurrent : d.preview = some r) (heligible : previewEligible d r)
    (hphase : r.phase = .scanning) (htime : r.job.deadline ≤ now) :
    recover d now true = .inactive := by
  rw [recover, if_pos rfl, hcurrent]
  dsimp only
  rw [if_pos heligible, recoverPreview, hphase]
  exact if_neg (Nat.not_lt.mpr htime)

theorem ready_preserves_exact_expiry (d : Disk) (r : Record) (now expiry : Nat)
    (hcurrent : d.preview = some r) (heligible : previewEligible d r)
    (hphase : r.phase = .ready expiry) :
    recover d now true =
      if now < expiry then .waitForConfirmation r.job expiry else .inactive := by
  rw [recover, if_pos rfl, hcurrent]
  dsimp only
  rw [if_pos heligible, recoverPreview, hphase]

-- Even a matching fingerprint cannot revive a preview of a confirmed UUID.
theorem same_id_confirmed_dominates (d : Disk) (c : ConfirmedRecord) (r : Record)
    (now : Nat) (hc : d.confirmed = some c) (hr : d.preview = some r)
    (hid : c.job.uuid = r.job.uuid) :
    recover d now true = .confirmedHistory c.job := by
  have huuid : (d.confirmed.map (fun c => c.job.uuid)) = some r.job.uuid := by
    rw [hc]
    exact congrArg some hid
  have hno : ¬ previewEligible d r := fun h => h.2 huuid
  rw [recover, if_pos rfl, hr]
  dsimp only
  rw [if_neg hno, hc]
  rfl

-- The byte comparison, not UUID ordering or timestamps, detects legacy writes
-- made after admission (including by a downgraded writer).
theorem stale_preview_yields_confirmed_history
    (d : Disk) (c : ConfirmedRecord) (r : Record) (now : Nat)
    (hc : d.confirmed = some c) (hr : d.preview = some r)
    (hstale : some c.contents ≠ r.legacyAtAdmission) :
    recover d now true = .confirmedHistory c.job := by
  have hf : d.legacyFingerprint = some c.contents := by
    rw [Disk.legacyFingerprint, hc]
    rfl
  have hno : ¬ previewEligible d r := fun h => hstale (hf.symm.trans h.1)
  rw [recover, if_pos rfl, hr]
  dsimp only
  rw [if_neg hno, hc]
  rfl

theorem downgrade_changed_bytes_dominate
    (d : Disk) (old current : ConfirmedRecord) (r : Record) (now : Nat)
    (hc : d.confirmed = some current) (hr : d.preview = some r)
    (hadmission : r.legacyAtAdmission = some old.contents)
    (hchanged : current.contents ≠ old.contents) :
    recover d now true = .confirmedHistory current.job := by
  apply stale_preview_yields_confirmed_history d current r now hc hr
  intro heq
  exact hchanged (Option.some.inj (heq.trans hadmission))

theorem confirmed_work_never_resumes (d : Disk) (c : ConfirmedRecord) (now : Nat)
    (hc : d.confirmed = some c) (hr : d.preview = none) :
    recover d now true = .confirmedHistory c.job := by
  rw [recover, if_pos rfl, hr]
  dsimp only
  rw [hc]
  rfl

-- Cancellation here means a successfully committed terminal v2 replacement,
-- not merely a cancellation request or staged write. It preserves identity.
def cancel (r : Record) : Record := {r with phase := .terminal}

theorem cancellation_is_bounded_commit (d : Disk) (r : Record)
    (within : r.bytes ≤ previewCap) :
    WriteStep d {d with preview := some (cancel r), previewTempBytes := 0} :=
  .commitPreview d (cancel r) within

theorem cancellation_preserves_identity (r : Record) :
    (cancel r).job = r.job ∧
    (cancel r).legacyAtAdmission = r.legacyAtAdmission := ⟨rfl, rfl⟩

theorem durable_cancellation_never_resumes (d : Disk) (r : Record)
    (now : Nat) (ok : Bool) :
    recover {d with preview := some (cancel r), previewTempBytes := 0} now ok =
      if ok then
        if previewEligible d r then .inactive else recoverConfirmed d.confirmed
      else .inactive := rfl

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
#print axioms RetentionCheckpoint.admission_captures_exact_legacy_bytes
#print axioms RetentionCheckpoint.admission_without_legacy_records_none
#print axioms RetentionCheckpoint.admitted_distinct_job_is_eligible
#print axioms RetentionCheckpoint.partial_write_never_changes_recovery
#print axioms RetentionCheckpoint.committed_scan_resumes_same_job
#print axioms RetentionCheckpoint.committed_scan_deadline_is_not_renewed
#print axioms RetentionCheckpoint.ready_preserves_exact_expiry
#print axioms RetentionCheckpoint.same_id_confirmed_dominates
#print axioms RetentionCheckpoint.stale_preview_yields_confirmed_history
#print axioms RetentionCheckpoint.downgrade_changed_bytes_dominate
#print axioms RetentionCheckpoint.confirmed_work_never_resumes
#print axioms RetentionCheckpoint.cancellation_is_bounded_commit
#print axioms RetentionCheckpoint.cancellation_preserves_identity
#print axioms RetentionCheckpoint.durable_cancellation_never_resumes
#print axioms RetentionCheckpoint.startup_can_finish_while_recovery_is_pending
#print axioms RetentionCheckpoint.recovery_cannot_revoke_readiness