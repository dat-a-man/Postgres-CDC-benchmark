| Setup | Phase | Runs | Rows | Median wall (s) | Range (s) | Median rows/s | Extract / normalize / load (median s) | Load formats |
|---|---|---|---|---|---|---|---|---|
| A: python + INSERT | snapshot | 3 | 1,506,285 | 1201.4 | 746.4–1238.8 | 1,254 | 31.4 / 41.5 / 1127.3 | insert_values, sql |
| B: pyarrow + INSERT | snapshot | 3 | 1,506,285 | 655.3 | 597.6–692.7 | 2,299 | 10.9 / 32.3 / 612.6 | insert_values, sql |
| A: python + INSERT | catchup | 3 | 334,698 | 230.7 | 191.6–254.7 | 1,451 | 13.8 / 10.3 / 197.3 | insert_values, sql |
| B: pyarrow + INSERT | catchup | 3 | 334,698 | 219.3 | 215.2–237.1 | 1,526 | 13.3 / 8.5 / 203.5 | insert_values, sql |
