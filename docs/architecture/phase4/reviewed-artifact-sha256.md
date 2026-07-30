# Reviewed Phase 4 artifact binding

External review: [Issue #18](https://github.com/graffiti2100/hermes-mobile-pwa/issues/18)

The Phase 4 C1 implementation is bound to the following exact SHA-256 values:

| Artifact | SHA-256 |
| --- | --- |
| `review-prompt.md` | `73bcf58de03545f707bccd831f031d1a1dc5858af378d070b8a05b980c7d72a5` |
| `review-evidence-bundle.md` | `102c77a86d4a02b2a88e62b1972731a61d3919e993ae293a19124ef27ba92017` |
| `2026-07-30-phase4-expanded-p0-manifest.json` | `5aad6e830c26054031436e575959b1b69da63898ab2f964915ea4cc42021c84a` |
| `phase4_p0e_manifest_validate.py` | `c8cceee7648664e187a99afae2748f652d635b164519c8dfff1147586da2765f` |
| `phase4_p0e_manifest_negative_tests.py` | `b577c1fdc88b869b1213d392cab48e7e6484e4d51751ed4047854aa865e8f7ab` |

## Source and destination mapping

| Source | Frozen destination |
| --- | --- |
| `D:/Google antigravity/.hermes/plans/2026-07-30-phase4-expanded-p0-manifest.json` | `docs/architecture/phase4/reviewed-manifest-v6.json` |
| `D:/Google antigravity/.hermes/plans/phase4_p0e_manifest_validate.py` | `docs/architecture/phase4/reviewed-manifest-validate.py` |
| `D:/Google antigravity/.hermes/plans/phase4_p0e_manifest_negative_tests.py` | `docs/architecture/phase4/reviewed-manifest-negative-tests.py` |

The prompt and evidence bundle remain in the Hermes operations review record:

- `D:/Google antigravity/hermes-ops/learning/reviews/phase4-a02-p0e-semantic-closure-pro-review/review-prompt.md`
- `D:/Google antigravity/hermes-ops/learning/reviews/phase4-a02-p0e-semantic-closure-pro-review/review-evidence-bundle.md`

This binding authorizes no runtime behavior. Any semantic change to the
reviewed manifest, validator, negative suite, row policy, stage allocation,
test ownership, cardinality, or child-key contract requires a fresh independent
review.
