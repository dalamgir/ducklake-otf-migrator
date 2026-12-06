### 1.0-t10000-d0-c20-k10-f1000000-e0-s10000

Spec 1.0, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 0 dropped tables, 20 columns (10 with file stats), 1000000 live + 0 ended files, 10000 snapshots. Generated 11449998 rows in 6 s.

Largest table t1 has 102019 live files; median table t4793 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.2 ms | 0.3 ms |
| commit_read | 200001 | 242.9 ms | 228.9 ms |
| catalog_load_schemas | 1 | 0.2 ms | 0.2 ms |
| catalog_load_tables_approx | 200000 | 1.02 s | 868.9 ms |
| file_list_pruned[largest] | 1 | 257.6 ms | 151.9 ms |
| file_list_all[largest] | 102024 | 186.0 ms | 101.0 ms |
| file_list_pruned[median] | 1 | 234.9 ms | 1.0 ms |
| file_list_all[median] | 26 | 47.1 ms | 0.6 ms |
| commit_one_file | 200001 | 259.3 ms | 208.2 ms |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 10000200 | 1.0 GB |
| ducklake_data_file | 1000010 | 161 MB |
| ducklake_column | 200000 | 19 MB |
| ducklake_table_column_stats | 200000 | 12 MB |
| ducklake_snapshot_changes | 10010 | 1 MB |
| ducklake_snapshot | 10010 | 1 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 20.0 ms, first catalog access 834.0 ms.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102019 | no | 38.0 ms | 903.0 ms |
| median (t4793) | 21 | no | 33.0 ms | 875.0 ms |
| largest (t1) | 102019 | yes | 15.0 ms | 606.0 ms |
| median (t4793) | 21 | yes | 16.0 ms | 349.0 ms |

### 1.1-t10000-d0-c20-k10-f1000000-e0-s10000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 0 dropped tables, 20 columns (10 with file stats), 1000000 live + 0 ended files, 10000 snapshots. Generated 11449998 rows in 8 s.

Largest table t1 has 102019 live files; median table t4793 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.2 ms | 0.3 ms |
| commit_read | 200001 | 203.1 ms | 257.4 ms |
| catalog_load_schemas | 1 | 0.1 ms | 0.2 ms |
| catalog_load_tables_approx | 200000 | 791.3 ms | 857.6 ms |
| file_list_pruned[largest] | 1 | 280.7 ms | 145.2 ms |
| file_list_all[largest] | 102024 | 137.5 ms | 92.8 ms |
| file_list_pruned[median] | 1 | 291.0 ms | 0.7 ms |
| file_list_all[median] | 26 | 48.3 ms | 0.4 ms |
| commit_one_file | 200001 | 281.7 ms | 224.2 ms |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 9999105 | 1.0 GB |
| ducklake_data_file | 1000000 | 170 MB |
| ducklake_column | 200000 | 19 MB |
| ducklake_table_column_stats | 200000 | 15 MB |
| ducklake_snapshot_changes | 10000 | 1 MB |
| ducklake_snapshot | 10000 | 1 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 20.0 ms, first catalog access 849.0 ms.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102019 | no | 38.0 ms | 965.0 ms |
| median (t4793) | 21 | no | 46.0 ms | 792.0 ms |
| largest (t1) | 102019 | yes | 15.0 ms | 651.0 ms |
| median (t4793) | 21 | yes | 17.0 ms | 480.0 ms |

### 1.1-t10000-d50000-c20-k10-f1000000-e0-s10000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 50000 dropped tables, 20 columns (10 with file stats), 1000000 live + 100000 ended files, 10000 snapshots. Generated 14699998 rows in 9 s.

Largest table t1 has 102147 live files; median table t4904 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.2 ms | 0.2 ms |
| commit_read | 1200001 | 1.46 s | 1.14 s |
| catalog_load_schemas | 1 | 0.2 ms | 0.2 ms |
| catalog_load_tables_approx | 200000 | 854.8 ms | 959.2 ms |
| file_list_pruned[largest] | 1 | 317.1 ms | 127.9 ms |
| file_list_all[largest] | 102152 | 91.5 ms | 84.2 ms |
| file_list_pruned[median] | 1 | 261.8 ms | 0.6 ms |
| file_list_all[median] | 26 | 44.2 ms | 0.3 ms |
| commit_one_file | 1200001 | 1.76 s | 1.21 s |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 11000200 | 1.1 GB |
| ducklake_data_file | 1100005 | 187 MB |
| ducklake_column | 1200000 | 120 MB |
| ducklake_table_column_stats | 1200000 | 91 MB |
| ducklake_table | 60000 | 6 MB |
| ducklake_table_stats | 60000 | 4 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 20.0 ms, first catalog access 827.0 ms.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102147 | no | 131.0 ms | 2.96 s |
| median (t4904) | 21 | no | 107.0 ms | 2.69 s |
| largest (t1) | 102147 | yes | 19.0 ms | 2.17 s |
| median (t4904) | 21 | yes | 20.0 ms | 1.96 s |

### 1.1-t10000-d200000-c20-k10-f1000000-e0-s10000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 200000 dropped tables, 20 columns (10 with file stats), 1000000 live + 400000 ended files, 10000 snapshots. Generated 24449998 rows in 18 s.

Largest table t1 has 102283 live files; median table t4760 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.3 ms | 0.4 ms |
| commit_read | 4200001 | 4.33 s | 4.13 s |
| catalog_load_schemas | 1 | 0.2 ms | 0.2 ms |
| catalog_load_tables_approx | 200000 | 817.0 ms | 742.1 ms |
| file_list_pruned[largest] | 1 | 393.0 ms | 127.1 ms |
| file_list_all[largest] | 102288 | 83.0 ms | 85.7 ms |
| file_list_pruned[median] | 1 | 350.9 ms | 0.5 ms |
| file_list_all[median] | 26 | 49.7 ms | 0.3 ms |
| commit_one_file | 4200001 | 4.48 s | 4.40 s |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 14000200 | 1.4 GB |
| ducklake_column | 4200000 | 424 MB |
| ducklake_table_column_stats | 4200000 | 319 MB |
| ducklake_data_file | 1400005 | 240 MB |
| ducklake_table | 210000 | 22 MB |
| ducklake_table_stats | 210000 | 13 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 22.0 ms, first catalog access 1.34 s.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102283 | no | 310.0 ms | 7.44 s |
| median (t4760) | 21 | no | 324.0 ms | 7.34 s |
| largest (t1) | 102283 | yes | 26.0 ms | 6.78 s |
| median (t4760) | 21 | yes | 31.0 ms | 6.46 s |

### 1.1-t10000-d0-c20-k10-f1000000-e4000000-s1000000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 0 dropped tables, 20 columns (10 with file stats), 1000000 live + 4000000 ended files, 1000000 snapshots. Generated 57429998 rows in 41 s.

Largest table t1 has 102287 live files; median table t5109 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.3 ms | 0.3 ms |
| commit_read | 200001 | 263.7 ms | 216.2 ms |
| catalog_load_schemas | 1 | 0.3 ms | 0.1 ms |
| catalog_load_tables_approx | 200000 | 786.7 ms | 901.3 ms |
| file_list_pruned[largest] | 1 | 1.54 s | 602.2 ms |
| file_list_all[largest] | 102292 | 248.0 ms | 270.2 ms |
| file_list_pruned[median] | 1 | 1.22 s | 0.7 ms |
| file_list_all[median] | 26 | 150.3 ms | 0.4 ms |
| commit_one_file | 200001 | 208.9 ms | 295.6 ms |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 49999844 | 5.1 GB |
| ducklake_data_file | 5000005 | 879 MB |
| ducklake_snapshot_changes | 1000000 | 99 MB |
| ducklake_snapshot | 1000000 | 91 MB |
| ducklake_column | 200000 | 19 MB |
| ducklake_table_column_stats | 200000 | 15 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 26.0 ms, first catalog access 1.03 s.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102287 | no | 42.0 ms | 2.21 s |
| median (t5109) | 21 | no | 41.0 ms | 1.98 s |
| largest (t1) | 102287 | yes | 19.0 ms | 1.30 s |
| median (t5109) | 21 | yes | 20.0 ms | 466.0 ms |

### 1.1-t10000-d0-c20-k10-f1000000-e0-s1000000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 0 dropped tables, 20 columns (10 with file stats), 1000000 live + 0 ended files, 1000000 snapshots. Generated 13429998 rows in 10 s.

Largest table t1 has 102287 live files; median table t5109 has 21.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.2 ms | 0.2 ms |
| commit_read | 200001 | 197.5 ms | 207.2 ms |
| catalog_load_schemas | 1 | 0.1 ms | 0.1 ms |
| catalog_load_tables_approx | 200000 | 942.6 ms | 793.4 ms |
| file_list_pruned[largest] | 1 | 374.8 ms | 273.5 ms |
| file_list_all[largest] | 102292 | 209.3 ms | 105.7 ms |
| file_list_pruned[median] | 1 | 296.3 ms | 0.6 ms |
| file_list_all[median] | 26 | 50.6 ms | 0.4 ms |
| commit_one_file | 200001 | 297.7 ms | 232.2 ms |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 10000384 | 1.0 GB |
| ducklake_data_file | 1000000 | 170 MB |
| ducklake_snapshot_changes | 1000000 | 97 MB |
| ducklake_snapshot | 1000010 | 91 MB |
| ducklake_column | 200000 | 19 MB |
| ducklake_table_column_stats | 200000 | 15 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 17.0 ms, first catalog access 791.0 ms.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 102287 | no | 37.0 ms | 873.0 ms |
| median (t5109) | 21 | no | 42.0 ms | 821.0 ms |
| largest (t1) | 102287 | yes | 16.0 ms | 813.0 ms |
| median (t5109) | 21 | yes | 16.0 ms | 426.0 ms |

### 1.1-t10000-d0-c20-k10-f10000000-e0-s10000

Spec 1.1, Postgres 16.15 (Ubuntu 16.15-0ubuntu0.24.04.1), bootstrap Duckdb. 10000 live + 0 dropped tables, 20 columns (10 with file stats), 10000000 live + 0 ended files, 10000 snapshots. Generated 110449998 rows in 84 s.

Largest table t1 has 1022484 live files; median table t4474 has 204.

| Query | rows | p50 as created | p50 with indexes |
|---|---|---|---|
| latest_snapshot | 1 | 0.2 ms | 0.2 ms |
| commit_read | 200001 | 202.9 ms | 205.3 ms |
| catalog_load_schemas | 1 | 0.1 ms | 0.1 ms |
| catalog_load_tables_approx | 200000 | 806.7 ms | 839.6 ms |
| file_list_pruned[largest] | 1 | 2.83 s | 1.14 s |
| file_list_all[largest] | 1022489 | 1.61 s | 891.3 ms |
| file_list_pruned[median] | 1 | 2.38 s | 0.8 ms |
| file_list_all[median] | 209 | 289.7 ms | 0.5 ms |
| commit_one_file | 200001 | 217.8 ms | 200.3 ms |

| Catalog table | rows | size |
|---|---|---|
| ducklake_file_column_stats | 99999320 | 10.1 GB |
| ducklake_data_file | 10000373 | 1.7 GB |
| ducklake_column | 200000 | 19 MB |
| ducklake_table_column_stats | 200000 | 15 MB |
| ducklake_snapshot_changes | 10000 | 1 MB |
| ducklake_snapshot | 10000 | 1 MB |

Through the extension (DuckDB v2.0.0-dev1): attach 23.0 ms, first catalog access 833.0 ms.

| Table | live files | indexes | one-file insert | pruned scan |
|---|---|---|---|---|
| largest (t1) | 1022484 | no | 42.0 ms | 4.48 s |
| median (t4474) | 204 | no | 37.0 ms | 3.34 s |
| largest (t1) | 1022484 | yes | 17.0 ms | 366.0 ms |
| median (t4474) | 204 | yes | 19.0 ms | 381.0 ms |

