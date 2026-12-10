# Agent rules

## Development

Run `npm test` before committing runtime changes. Add a regression test for a bug fix. Keep tests on scratch agent directories and non-default ports. Preserve fail-closed permit acquisition, group fairness, local request authentication and the version 3 `/health` schema.

## Releases

Pi installs releases from immutable tags. For an approved release:

1. Bump the patch version with `npm version <x.y.z> --no-git-tag-version` and commit both package files. Use the existing version for the first release.
2. After tests pass, tag the commit `v<x.y.z>` and push `main` and the tag. Do not publish or push without approval.
3. The release workflow creates the GitHub release. Edit its title and notes to describe the user-visible change in plain language. Create the release by hand if the workflow fails.
4. In `~/Repositories/pi-dotfiles`, run `./bin/pi-package-pin pi-gemini-permit-gate v<x.y.z>` and commit and push the new pin in `settings.json`.
5. Check out the tag in the live Pi package directory and reload running sessions.

Documentation and test-only changes do not need a release.
