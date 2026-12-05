# Learning Lite · PIT at CLE · Week 4
December 5, 2026

**Goal:** One season-long Admin Claim Health report showing how the claims GameLens actually showed users held up. Save evidence before kickoff. After games finish, a daily Python run grades claims using final facts. Report by football week and season, counting each claim once regardless of processing date. Keep coverage gaps visible.

**Verified December 4:** For game 20261001_PIT@CLE, capture capture_62ecbfb862ef9f3ed05a5626 was saved before kickoff. Python inserted 25 distinct pregame claims in GameLens_dev.claim_training_examples. Fresh readback: 25 existing, 0 proposed inserts. LL-3 remains complete; this verifies one LL-4 development insert.

**December 5 checkpoint:** The preview reuses the repository grader. The exported snapshot and 94 facts reproduce 11 validated, 6 not validated, 8 neutral/mixed, 0 unavailable. No game winner was picked. Live grading from the stored dev claims is awaiting the operator run. No grades have been written by the preview.

**Resume:** From the learning-lite repo root run python preview_pit_cle_grades.py. Record the returned counts, prior grades, and whether they match. Investigate discrepancies before writing. On agreement, the next separate step is to persist one game's grades in dev and verify a retry. Later: inventory historical coverage, automate capture/grading, then connect the season report. No production or admin changes at this checkpoint.
