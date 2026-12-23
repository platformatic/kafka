# Backport procedure

When asked to backport from `main`, use this procedure on `v2.x` unless a
different maintenance branch is explicitly requested.

1. Check the working tree and registered worktrees. Preserve local changes and
   unrelated branches; do not reset, stash, or overwrite work automatically.
2. Fetch `origin`. Switch to `v2.x`, creating a tracking branch
   from `origin/v2.x` only if needed, then run `git pull --ff-only origin v2.x`.
   Stop if the branch has diverged.
3. Record the fetched `origin/main` and `origin/v2.x` commit IDs and the local
   target HEAD before applying changes.
4. Find all PRs merged into `main` whose changes are not already on the target
   branch. Follow pagination to exhaustion; do not limit the search to changes
   after the latest maintenance release.
5. Exclude PRs labeled `semver-major`, commits marked as breaking changes, and
   changes requiring an incompatible public API or runtime change. Do not exclude
   a backward-compatible feature just because its type is `feat`. Check whether
   each candidate depends on excluded semver-major changes, even when the candidate
   itself has no such label. Report these dependencies before attempting the
   cherry-pick; do not silently adapt or import them. For an incompatible PR
   without the `semver-major` label, warn with its GitHub link and the concrete
   incompatibility or dependency, recommending that it be labeled `semver-major`
   to prevent repeated selection. Do not change GitHub labels without explicit
   authorization.
6. Exclude changes already present on the target branch. Check source commit
   ancestry, cherry-pick trailers, and patch equivalence with `git cherry` or
   stable patch IDs. Check merged PRs targeting both branches to recognize paired
   PRs, even when their commit IDs differ. Compare their actual changes; matching
   titles alone are not sufficient. Record each exclusion and its reason.
7. Order the remaining source commits from oldest to newest by their merge order
   on `main`, preserving dependencies. Cherry-pick in that order with
   `git cherry-pick --no-commit <commit>`. For a merge commit, verify the mainline
   parent before using `--mainline`; for a rebased PR, apply its commits once in
   source order. Record the PR-to-source-commit mapping for the final report.
   Leave the applied changes in the index and working tree without creating commits.
   Do not import an excluded semver-major prerequisite to make a patch apply.
8. Stop on conflicts or an unexpectedly empty cherry-pick. Inspect the base,
   target, and source versions, preserve maintenance-branch compatibility, and
   obtain any required approval before resolving or resuming. Do not blindly
   choose the entire source version, skip changes, or abort unrelated work.
9. Run the relevant lint, type checks, and tests, including integration or memory
   tests when required by the affected code. Verify that every selected commit
   was applied once, in order, and that excluded changes were not introduced.
10. Report the recorded source and target commit IDs, applied PRs and source
    commits, exclusions, missing-label warnings, conflict resolutions, verification
    results, and remaining work. Do not commit, bump versions, tag a release,
    push, or open a PR unless separately and explicitly authorized.
