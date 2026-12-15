# Core Version Promotion to `main`

This process promotes selected, independently useful Core changes from a published version branch to `main`. A version branch is a delivery line, not a promotion unit. Never merge the whole version branch into `main` as a shortcut.

## Eligibility

A change is eligible when all of the following are true:

- It provides value to Foundation Core on its own and does not depend on Desktop or a particular application release.
- It preserves public Core contracts, unless a deliberate contract change has been approved and documented.
- Its relevant unit tests pass on the current `main` base, including tests that cover compatibility with existing callers.
- Its Feature, User Story, and Acceptance Criteria links are accurate, and the implementation status and evidence are current.
- The exact commits to promote are identified. Unrelated commits, work in progress, and version-only integration changes are excluded.

If the change was first consumed by a Desktop release, confirm that Desktop has adopted the immutable Core revision and passed its focused checks before preparing a promotion PR. This is additional evidence for coordinated changes, not a requirement for Core-only work.

## Prepare a promotion

1. Record the current `main` and version branch heads.
2. Select only eligible commits. Review their complete diff and ancestry. Do not merge the version branch wholesale.
3. Create a descriptive promotion branch from the current `main` and apply only the selected commits, preserving their order and authorship.
4. Run the relevant Core unit tests and required checks against that branch. Record the exact base, commit list, commands, and results in the PR.
5. Confirm no Desktop pin, identity work, projection work, generated data, or unrelated changes entered the branch.
6. Open a separate PR targeting `main` with the template in `.github/PULL_REQUEST_TEMPLATE/core-promotion.md`.

## Review and merge

The PR must explain why each commit is independently useful to Core, list public contracts affected, summarize test evidence, and link the corresponding ontology records. Resolve review feedback and rerun checks invalidated by changes.

Opening or approving a PR does not authorize merging it. Daniel must explicitly approve each merge to `main`. Do not change repository protection, create tags, trigger deployment, or merge without that approval.

## Initial candidate

The query fixes `31a82a8` and `181a6f6` are candidates for a later promotion review. Before opening a PR, confirm the Desktop has adopted the Core `0.22.0` pin and passed its focused tests, then run the relevant unit tests on current `main`. These commits are not approved for merge by this document.
