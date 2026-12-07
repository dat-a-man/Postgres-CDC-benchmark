| Setup | Phase | Runs | Rows | Median wall (s) | Range (s) | Median rows/s | Extract / normalize / load (median s) | Load formats |
|---|---|---|---|---|---|---|---|---|
| A: python + INSERT | snapshot | 3 | 1,506,285 | 1205.7 | 679.8–1279.7 | 1,249 | 37.5 / 45.1 / 1080.1 | insert_values, sql |
| B: pyarrow + INSERT | snapshot | 3 | 1,506,285 | 601.8 | 537.4–679.9 | 2,503 | 13.8 / 25.6 / 560.5 | insert_values, sql |
| C: pyarrow + ADBC parquet | snapshot | 3 | 1,506,285 | 55.6 | 47.7–55.9 | 27,094 | 10.5 / 0.1 / 42.8 | parquet, sql |
| A: python + INSERT | catchup | 3 | 334,698 | 244.3 | 235.3–244.8 | 1,370 | 13.2 / 10.5 / 211.6 | insert_values, sql |
| B: pyarrow + INSERT | catchup | 3 | 334,698 | 210.4 | 206.3–295.1 | 1,591 | 9.0 / 6.6 / 193.8 | insert_values, sql |
| C: pyarrow + ADBC parquet | catchup | 3 | 334,698 | 27.7 | 27.3–28.7 | 12,070 | 11.6 / 0.5 / 15.0 | parquet, sql |
