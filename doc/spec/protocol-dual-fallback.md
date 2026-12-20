# DATUM Dual Fallback Coinbaser

## Negotiation

The gateway offers DRS hello bit 0x20 together with the fallback bit 0x10. The pool acks 0x20 only when it also acks 0x10. When 0x20 is acked the 0x11 reply uses the dual format below. When it is not acked the reply stays the single-list fallback format from the fallback coinbaser spec.

## Reply format

header | list0 | 0xFE 0xFE | list1 | 0xFE 0xFE | cutoff

- header is the same as the single-list fallback reply: coinbaser id, prevhash, default minimum, flags.
- list0 is the output list to use when the previous block counts as the pool's.
- list1 is the output list to use when the previous block does not count as the pool's.
- cutoff is a single byte, 0 to 100. It is the percentage of the saved split's outputs that must have been paid by the previous block for that block to count as the pool's.
- The 0xFE 0xFE separator is recognized only where an output's control word would start, not by scanning inside scripts.

A reply that lacks the separators is parsed as a single list.

## Selection

The gateway already reads the previous block and counts how many of the saved split's outputs it paid. When dual fallback is active:

- If the saved split contains the pool script, the previous block counts as the pool's only when the pool script was paid and (matched * 100 / n) >= cutoff.
- If the saved split has no pool script, the previous block counts as the pool's when (matched * 100 / n) >= cutoff.

It then applies the fixed, parts, remainder, and dust rules from the fallback coinbaser spec to the selected list. When dual fallback is not active the gateway keeps its existing majority or pool-script test.

## Defaults

If the pool omits the cutoff byte the gateway uses 50. A cutoff above 100 is treated as 100.
