| Setup | Phase | Runs | Rows | Median time (s) | Median rows/s | Extract / normalize / load (median s) | Load formats |
|---|---|---|---|---|---|---|---|
| A: python + INSERT | snapshot | 3 | 1,506,285 | 1205.7 | 1,249 | 37.5 / 45.1 / 1080.1 | insert_values, sql |
| B: pyarrow + INSERT | snapshot | 3 | 1,506,285 | 601.8 | 2,503 | 13.8 / 25.6 / 560.5 | insert_values, sql |
| C: pyarrow + ADBC parquet | snapshot | 3 | 1,506,285 | 55.6 | 27,094 | 10.5 / 0.1 / 42.8 | parquet, sql |
| A: python + INSERT | catchup | 3 | 334,698 | 244.3 | 1,370 | 13.2 / 10.5 / 211.6 | insert_values, sql |
| B: pyarrow + INSERT | catchup | 3 | 334,698 | 210.4 | 1,591 | 9.0 / 6.6 / 193.8 | insert_values, sql |
| C: pyarrow + ADBC parquet | catchup | 3 | 334,698 | 27.7 | 12,070 | 11.6 / 0.5 / 15.0 | parquet, sql |
