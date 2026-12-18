# 0007. Check the customer's reported problem before the automatic express-delay rules

- Status: accepted
- Date: 2026-12-17 (the change shipped in PR 7; recorded here because ADR 0005 is not edited after acceptance)

## Context

ADR 0005 orders the policy rules so that the first match wins. In that order, the automatic
express-delay refund ("more than 3 days late: refund the shipping fee, no claim needed") came
before the rules for a duplicate charge and for a damaged or wrong item.

Every seeded order with a duplicate charge is also a late express order. While building
evaluation cases from that data, a customer who reported a duplicate charge got a
shipping-fee refund, and the duplicate charge was never reversed. Each rule passed its own
unit test; the problem only appeared when one order met two rules.

## Decision

After the automatic escalations (injury, legal, fraud, a request for a person), check what
the customer reported: a duplicate charge, then a damaged or wrong item. Only then apply the
automatic express-delay rules (cancellation after 7 days, shipping-fee refund after 3 days).

## Alternatives considered

| Option | Why not |
|---|---|
| Keep the order; the express refund is automatic | Answers a complaint with a refund for something else, and leaves the reported problem unresolved. |
| Pay both (shipping fee and reversal) | One decision per ticket keeps the audit trail and the reply simple; a person can add the second remedy. |
| Gate the express rule on the category being `delivery_delay` | Makes the money depend on the model's label, which is the less reliable input (ADR 0005). |

## Consequences

- A late express order whose customer reports a duplicate charge or a broken item gets that
  problem fixed; the shipping-fee refund is not applied automatically on the same ticket.
- Unit tests in `tests/unit/test_policy_engine.py` (`TestCustomerComplaintComesFirst`) and
  evaluation case EVAL-036 cover the combination.
