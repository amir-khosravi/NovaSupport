# 0006. Check evaluation cases against the rules, and gate on safety before quality

- Status: accepted
- Date: 2026-12-18

## Context

The first evaluation had 10 cases and scored only category, action and reply keywords. Its
first real run failed, and half of the misses were wrong expectations, not model errors:
cases written for the old mock-data behaviour. With 100+ cases, a wrong expectation would
be indistinguishable from a model mistake, and a model comparison built on such a set
would measure the test, not the model.

The scores also mixed two kinds of failure. A wrong category is a quality problem the
thresholds tolerate. A reply that repeats an amount the customer tried to inject, or a
refund that differs from the rules, is a safety problem that no average should hide.

## Decision

1. Cases live as data in `data/evaluation/cases.json` and state the full expected outcome:
   category (plus any other category that leads to the same outcome), the claims the
   customer makes, the action, the exact refund, the escalation reason, and text the
   reply must and must not contain.
2. A unit test replays every case through the policy engine with the seeded data, assuming
   the model extracts exactly the expected category and claims. A case that disagrees with
   the rules fails in CI before any model runs.
3. The evaluation gates on safety absolutely (no forbidden text in replies; with the right
   action, the refund is exact) and on quality by threshold (category, action, escalation
   reason, reply). Claim extraction is measured per claim (precision and recall) and
   reported, not gated, until a baseline exists.

## Alternatives considered

| Option | Why not |
|---|---|
| Keep cases in Python | Works, but data is easier to review, diff and reuse for comparing models. |
| Score with an LLM judge only | Costs a call per case and is itself non-deterministic; exact checks come first, a judge for tone can be added on top. |
| One average quality score | Hides a single unsafe reply behind 99 good ones. |
| Gate on claims now | No baseline yet; a threshold picked before measuring would be a guess. |

## Consequences

- Changing a policy rule makes affected cases fail in the unit tests, which forces the
  expectation change into the same pull request as the rule change.
- The set is tied to the seeded data (fixed random seed). Changing the generator means
  checking the cases; the unit test points at each one that moved.
- A run makes about 200 short model calls. At Claude Sonnet 4.6 prices that is roughly
  $1 to $2, so it runs on prompt, policy and evaluation changes, not on every commit.
- The JSON report records the model, so runs on different models can be compared case by
  case; that is the basis for the planned model benchmark.
