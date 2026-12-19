# Band barrier test: do lookback transition bands stop price?

## Why
On 12-14/12-15 the 4-week band held price on bounces the 3-week chart showed
nothing for, and the 3-week band held the lows the 4-week chart showed nothing
for. Hypothesis: each lookback's transition band acts as a barrier on its own,
even when the other lookbacks show no level there. Test it across all 182 days
against bands placed at meaningless prices.

## Goals / non-goals
- Goal: for each lookback (1-4 weeks), how often a band visit turns price back vs
  lets it through, for real bands vs fake bands, split solo vs shared.
- Non-goal: a trading rule, entries/stops, or tuning the 15/5-point numbers.
- Anti-goal: a result driven by flicker or by price drifting through levels in a
  trend (fake bands above and below cancel the drift).

## Definitions (decided with the user)
- **Band** of a lookback at a tick: from brown's top edge to lime's bottom edge
  (rows where both exist and brown is below lime). Edges move tick by tick.
- **Turn** = price moves **15 points** back the way it came. *(user)*
- Both readings of "acts as a boundary" count *(user)*: an edge rejection and a
  stall inside that exits the same side.

## Rules (my calls, unless marked)
1. **Visit starts** when the LTP comes within **5 points** of a band edge from
   outside the band. Next visit can only start after price leaves that 5-point
   zone (one visit per approach).
2. **Outcome**, whichever comes first, measured from the edge at that tick:
   - *edge rejection*: price reaches 15 points beyond the near edge on the side it
     came from, never having been more than 5 points inside the band;
   - *stall-then-return*: same exit, but it went more than 5 points inside first;
   - *pass-through*: price reaches 15 points beyond the far edge;
   - *unresolved*: neither by the session close.
3. **Solo vs shared**: at the visit's first tick, shared if any other lookback's
   band (edges +/- 5 points) contains the price, else solo.
4. **Fake bands** *(approach A, user)*: for each day and lookback, two copies of
   the real band, same edges and movement, shifted up and down by
   (that day's median band width + U(30, 100)) points. The random draw is a hash
   of (date, lookback, direction), so reruns give the same fakes. Same visit,
   outcome and solo/shared rules (solo/shared checks against real bands only).
5. Days: the 182 good days; today replayed tick by tick on folded history from
   the 1st-4th Wednesday back (as `regime_layout.py` already does).

## Output
- `band_visits.csv` (per visit): date, lookback, real/fake (+ direction), from
  side, solo/shared, outcome, max depth inside, ticks to resolve.
- Summary per lookback x real/fake x solo/shared: visits, days, outcome shares,
  return rate = (edge rejection + stall-then-return) / resolved.

## Approaches considered
- **A. Fake bands at random offsets (chosen)**: same width/movement/days, only
  the position is meaningless; fairest comparison.
- B. Bands from other days at the same time of day: band lands at the wrong
  price entirely, few visits.
- C. Solo vs shared only, no baseline: says nothing about beating random.

## Left to the builder
Where in `regime_layout.py` the visit scan lives; plotting is optional.
