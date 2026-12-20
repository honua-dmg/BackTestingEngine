# Alignment signals: live + notebook

## Why
The alignment rule (see `app/backtest/align_rule.py`) is a watch-list candidate,
not a proven edge (train/test halves disagree on where the edge lives). The user
wants to see its entries/exits on the live graph and in `all_in_one_v2` to judge
it forward.

## Rule (exactly as backtested)
- Lookbacks: windows from the 1st..4th Wednesday strictly before today.
- Score per tick = #lookbacks with LTP >= lime bottom minus #with LTP <= brown top.
- Signal: score reaches +4 (short) / -4 (long), first time after 30 rows without
  (rows of today only; no signal before row 30).
- Target: the 3-week lookback's lime bottom (short) / brown top (long) at the
  signal; skip if NaN or price already past it at entry.
- Entry at the next row's price. Exit: target, 100 pts against, 3000 rows, or
  end of data. One position at a time; a signal on the exit row is ignored;
  at most 3 trades a day.
- A lookback is **inverted** when lime bottom <= brown top; reported, not filtered.

## Decisions (user)
- Show signals live (delta_graph) and in all_in_one_v2.
- Live adds the four Wednesday windows to lookback_starts.txt's windows.

## My calls
- One pure state machine `AlignRule` used by live, notebook replay and a
  regression test that must reproduce the 85 backtest trades (cap 3, mid fills).
- Live fills drawn at the LTP (live instances keep no bid/ask).
- Events published to Redis stream `{stock}:align`; dashboard prints them.
- Graph: entry triangles (green up = long, red down = short), exit crosses,
  dotted target/stop lines while open, a status line under the plot: score,
  open position, inverted lookbacks.
- Notebook: LOOKBACK_STARTS gets the Wednesday windows merged in; signals are
  replayed over END_DATE and passed to show_static.
