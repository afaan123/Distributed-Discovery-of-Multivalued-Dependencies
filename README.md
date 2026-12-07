# DistMVD — Distributed Discovery of Multivalued Dependencies for Fourth Normal Form Analysis

DistMVD discovers all **minimal, non-trivial multivalued dependencies (MVDs)** `X ↠ Y` in a
relational table, using PySpark (RDD API) so that discovery scales across a cluster.

`X ↠ Y` holds on `R(X, Y, Z)`, where `Z = R \ (X ∪ Y)`, iff in every group of tuples sharing an `X`
value the `(Y, Z)` combinations form the full cross product:

```
for every X-group g:   |π_YZ(g)|  ==  |π_Y(g)| · |π_Z(g)|
```

---

## Overview

[![DistMVD overview](figure/overview.png)](figure/overview.pdf)

The figure shows how the components are connected. Steps 1 and 2 run once, steps 3 to 12 repeat at
every level, and steps 13 and 14 run after the last level.

1. The dataset is read from storage as raw records and spread over the configured number of
   partitions.
2. The **Encoder** encodes and packs the records and caches them on the executors; the same packed
   rows feed the FD Profiler, the Sampler, and the Validator.
3. At level 1 the closures are still empty and the **FD Profiler** tests every left-hand side. From
   level 2 on, each left-hand side first inherits the closures of its subsets, and the FD Profiler
   then drops the left-hand sides that are already superkeys and tests only the attributes missing
   from their closure. FD discovery is skipped at a level where most left-hand sides of the level
   before are superkeys.
4. The FDs it finds go back to the **Closure Calculator**, which adds them to the stored closures.
5. The **Candidate Generator** receives the closures and divides the attributes outside each
   left-hand side `X` into `Y` and `Z`. A candidate needs no validation if `X` is a superkey or if
   `X⁺` contains `Y` or `Z`.
6. These candidates are added to the set of discovered MVDs without reading the data.
7. The candidates that remain are sent to the **Validator**.
8. The Validator passes the left-hand sides of these candidates to the **Sampler**.
9. The Sampler counts the rows in every group of those left-hand sides and returns the largest
   groups to the sample pass.
10. The Validator checks the candidates in two passes over the same cached rows: a sample pass and a
    full pass. The sample pass tests the candidates on the sampled groups only. It is cheap, but it
    can only reject: a candidate that fails on one of these groups cannot hold, while a candidate
    that passes may still fail on a group that was not sampled. The sample pass therefore forwards
    the survivors to the full pass. With sampling switched off, the Sampler and the sample pass are
    skipped and every candidate goes to the full pass.
11. The full pass repeats the test over all groups. Unlike the sample pass, it can confirm a
    candidate, because a candidate that holds in every group holds in the relation. It adds the
    confirmed MVDs to the set of discovered MVDs.
12. The set of discovered MVDs goes back to the Candidate Generator at the next level. A candidate
    `X ↠ Y` is dropped if a proper subset of `X` already multidetermines `Y`.
13. After the last level, the whole set of discovered MVDs is passed to the **Minimizer**.
14. The Minimizer drops trivial dependencies and any dependency whose `X` or `Y` can be made
    smaller. What remains is the set of exact minimal non-trivial MVDs.

---

## Code layout

```
Distributed-Discovery-of-Multivalued-Dependencies/
├── figure/
│   └── overview.png             
└── source/
    ├── main/
    │   ├── main.py              # entry point: reads a config, loads the CSV, runs one experiment
    │   ├── mvd.py               # MVDDiscovery: builds the representation, runs the level-wise loop
    │   ├── workers.py           # executor kernels: encoders, packed/encoded/raw rows, FD / group-count / validation emit
    │   ├── packing.py           # bit width and shift arithmetic for packed rows
    │   ├── meta.py              # projection metadata (column shifts) broadcast to executors
    │   ├── fd_discovery.py      # FDDiscovery: distributed FD check for one level
    │   ├── closure.py           # Closure: attribute closures, inheritance, superkey test
    │   ├── candidates.py        # Candidates: candidate generation and the four pruning rules
    │   ├── sampling.py          # Sampling: group counts and the largest-k sample plan
    │   ├── validation.py        # Validation: sample pass, then full pass
    │   ├── minimality.py        # Minimality: dependency basis and minimality filtering
    │   ├── helper.py            # Spark session, partition sizing, candidate kernel, result CSV writer
    │   ├── stats.py             # Stats: accumulators, timings, Spark REST API metrics
    │   └── config/              # one YAML config per dataset
    └── test/                    # pytest suite; conftest.py starts a local Spark session
```

How the files map onto the components in the diagram:

| Diagram component | Steps | Code | Runs on |
| --- | --- | --- | --- |
| dataset → Encoder | 1–2 | `main.py` (`run_experiment`: read, repartition, persist), `workers.py` (`build_value_encoders`, `create_packed_rdd`), `packing.py` | executors |
| FD Profiler | 3 | `fd_discovery.py` (`FDDiscovery`), `workers.py` (`validate_partition_fds_*`), `meta.py` (`prepare_fd_shifts`) | executors |
| Closure Calculator | 3–5 | `closure.py` (`Closure`) | driver |
| Candidate Generator | 5–7, 12 | `candidates.py` (`Candidates`), `helper.py` (`generate_candidates_partition`, `should_prune_by_smaller_lhs`) | executors (over the left-hand sides) |
| Sampler | 8–9 | `sampling.py` (`Sampling`), `workers.py` (`group_count_emit*`), `meta.py` (`build_lhs_count_meta`) | executors (counts) + driver (selection) |
| Validator | 10–11 | `validation.py` (`Validation`), `workers.py` (`validate_emit*`), `meta.py` (`build_validation_meta`) | executors |
| Level loop / discovered MVDs | 3–13 | `mvd.py` (`MVDDiscovery.discovery`) | driver |
| Minimizer → results | 13–14 | `minimality.py` (`Minimality`), `helper.py` (`append_experiment_result`) | driver |

---

## Requirements

* Python 3.8+
* PySpark (the test suite runs with PySpark 4.0.1)
* Java 17
* `pyyaml`; `requests` is optional and only used to read Spark REST API metrics

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install pyspark pyyaml requests pytest
```

On a cluster, every node needs the same Python version with `pyyaml` installed.

---

## Configuration

A config is a list of experiments under `experiments:`. `main.py` runs one entry per call, picked by
a 1-based index. A complete experiment:

```yaml
experiments:

  - name: "experiment_1"

    input:
      path: "dataset.csv"
      delimiter: ","
      header: false
      infer_schema: false

    spark:
      max_partition_mb: 128

      partitions:
        mode: auto
        num_partitions: 1
        shuffle_partitions: 1
        auto:
          num_multiplier: 2
          shuffle_multiplier: 2

    representation:
      encoding: true
      packing: true

    fd:
      enabled: true
      superkey_threshold: 0.80

    sampling:
      enabled: true
      mode: auto
      largest_k: 10
      auto:
        coverage: 0.3
        min_k: 3
        max_k: 20

    pruning:
      fd_pruning:
        enabled: true
      superset_pruning:
        enabled: true
      discovered_mvd_pruning:
        enabled: true
      complement_pruning:
        enabled: true

    output:
      save_csv: true
      output_path: "results/dataset.csv"

    logging:
      print_mvds: true
      print_stats: true
      print_spark_metrics: true
```

| Field | Meaning |
| --- | --- |
| `name` | experiment name, recorded in the result row |
| `input` | `path` (resolved against the working directory), `delimiter`, `header`, `infer_schema` (`false` → all columns read as strings) |
| `spark.max_partition_mb` | sets `spark.sql.files.maxPartitionBytes` |
| `spark.partitions` | `mode: auto \| manual`; `manual` uses `num_partitions` / `shuffle_partitions`, `auto` uses `auto.num_multiplier` / `auto.shuffle_multiplier` × total cores |
| `representation` | `encoding` (dictionary-encode values to ids) and `packing` (bit-pack a row into one integer; needs `encoding`) |
| `fd` | `enabled`, and `superkey_threshold`: skip FD discovery at a level once this fraction of the previous level's left-hand sides are superkeys |
| `sampling` | `enabled`, `mode: auto \| manual`, `largest_k` for `manual`, and `auto.coverage` / `auto.min_k` / `auto.max_k` for `auto` |
| `pruning` | `fd_pruning`, `superset_pruning`, `discovered_mvd_pruning`, `complement_pruning`, each `{ enabled: … }` and independently switchable for ablations |
| `output` | `save_csv` and `output_path`. One row per run is appended and the header is written once. A relative path is resolved against `source/main/`, or against `$MVD_RESULTS_DIR` if set |
| `logging` | `print_mvds`, `print_stats`, `print_spark_metrics` (reads the Spark REST API) |

### Dataset configs

Input CSVs are **not** in the repository. `source/main/config/` holds one config per dataset, named
`<dataset>_r<rows>_c<cols>.yaml`:

| Config | Rows | Cols | Input file |
| --- | ---: | ---: | --- |
| `tpch_partsupp_r800000_c5.yaml` | 800,000 | 5 | `tpch.partsupp_r800000_c5.csv` (delimiter `;`) |
| `pdb_poly_seq_scheme_r17305799_c6.yaml` | 17,305,799 | 6 | `PDB.PDBX_POLY_SEQ_SCHEME_17305799r_6c.csv` |
| `ditag_feature_r3960124_c6.yaml` | 3,960,124 | 6 | `ditag_feature_r3960124r_6c.csv` |
| `tpch_orders_r1500000_c7.yaml` | 1,500,000 | 7 | `tpch.orders_r1500000_c7.csv` (delimiter `;`) |
| `struct_sheet_range_r664128_c8.yaml` | 664,128 | 8 | `struct_sheet_range_r664128_c8.csv` |
| `uniprot_r539165_c8.yaml` | 539,165 | 8 | `uniprot_r539165_c8.csv` |
| `tax_r20000_c10.yaml` | 20,000 | 10 | `Tax_r20000_c10.csv` |
| `tpch_lineitem_r20000_c10.yaml` | 20,000 | 10 | `tpch.lineitem_r20000_c10.csv` |
| `ncvoter_r11000_c11.yaml` | 11,000 | 11 | `ncvoter_r11000_c11.csv` |

Each holds a single experiment, so its index is always `1`. `input.path` is only the file name, so
either run from the folder that holds the CSVs or change it to an absolute path.

---

## Running

### Local

```bash
cd source/main
export JAVA_HOME=$(/usr/libexec/java_home -v 17)   # macOS; set JAVA_HOME yourself elsewhere

python main.py config/tax_r20000_c10.yaml 1
```

### Cluster (Spark standalone)

**Master.** Start the master once, on the master node:

```bash
$SPARK_HOME/sbin/start-master.sh
```

It listens on `spark://<master-host>:7077`; the web UI is at `http://<master-host>:8080`.

**Workers.** On every worker node, start a worker and register it with the master:

```bash
$SPARK_HOME/sbin/start-worker.sh spark://<master-host>:7077
```

Check the master's web UI to see that all workers are listed with their cores and memory.

**Submit.** On the master, ship the `source/main` modules to the executors and submit one
experiment:

```bash
cd source/main
zip -q distmvd.zip *.py

spark-submit \
    --master spark://<master-host>:7077 \
    --py-files distmvd.zip \
    main.py config/tax_r20000_c10.yaml 1
```

The executors read the input file themselves, so the CSV has to exist at the same path on every
node (or on shared storage), and `input.path` must point to that path.

**Stop** the cluster when you are done:

```bash
$SPARK_HOME/sbin/stop-worker.sh     # on each worker
$SPARK_HOME/sbin/stop-master.sh     # on the master
```

---

## Tests

The suite runs on a local Spark session (`local[1]`) that `source/test/conftest.py` starts once per
pytest session; no datasets and no cluster are needed. From the repository root:

```bash
python -m pytest source/test -q                                          # all 113 tests
python -m pytest source/test/unit_test -q                                # one group
python -m pytest source/test/integration_test/test_01_classic_mvd.py -v  # one file
python -m pytest source/test -k complement -v                            # by name
```

| Folder | What it tests |
| --- | --- |
| `unit_test/` | one component at a time: encoding and packing, closure expansion and inheritance, FD and MVD candidate generation, the sample pass, minimality |
| `integration_test/` | 11 hand-built relations run through the whole pipeline and compared with their expected FDs and MVDs (classic MVD, no MVD, FD as MVD, multi-attribute blocks, two blocks, complement pair, superkey, skew, sampling groups, NULLs, complements) |
| `edge_test/` | single row, single column, two columns, all duplicates, all unique, a constant column, NULLs, duplicate rows |
| `negative_test/` | near-miss relations that must not yield an MVD, plus invariants every result must satisfy (no trivial FD or MVD, no redundant left-hand side, disjoint blocks per left-hand side) |

`conftest.py` sets `JAVA_HOME` via `/usr/libexec/java_home -v 17`, which only exists on macOS;
elsewhere set `JAVA_HOME` yourself and remove that lookup.

