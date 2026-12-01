# Benchmarks

This project includes practical, workload-driven benchmark checks comparing:
- `polars_readstat` v0.27.1 (with polars 2.2.0)
- `pandas` 3.1.2
- `pyreadstat` 1.3.8 (using `read_file_multiprocessing` for parallel reads)

These are intended as reproducible engineering checks, not formal microbenchmarks.

## Environment

- CPU: AMD Ryzen 7 8845HS (16 cores)
- RAM: 14 GiB
- OS: Linux Mint 22
- Storage: external SSD
- Last run date: November 30, 2026
- Timing method: Python `time.time()` wall-clock timing; each time is the geometric mean of 3 runs
- Each file is read once before timing, so it is in the OS file cache. A cold first read is slower: Stata's full-file load took 0.78s from a cold cache against about 0.2s warm.
- Each format and library runs in its own process (`BENCH_ENGINES=<library> python test/benchmark.py <format>`), capped at 7 GB of memory with no swap
- SAS with pyreadstat needs about 8 GB: at 7 GB every run was stopped for lack of memory in the row-filter scenarios. Its SAS times are from runs capped at 8 GB, where one of three runs was still stopped in the row-filter scenario, so its two filter columns are the mean of 2 runs.

## Workloads

Each benchmark compares four scenarios:
1. Full file load
2. Column subset
3. Row filter
4. Column subset + row filter

## Datasets

- Stata (`.dta`)
  - Source: IPUMS 2000 5% sample decennial census
  - Rows: 10,000,000 (capped to fit laptop memory)
  - Shape: relatively tall and narrow

- SAS (`.sas7bdat`)
  - Source: ACS 5-year Illinois PUMS
  - Rows: 623,757
  - Shape: shorter and wider

- SPSS (`.sav`)
  - Source: American National Election Studies (ANES) cumulative time-series
  - Rows: 73,745
  - Columns: 1,030
  - File size: ~87 MB

- zsav (`.zsav`)
  - Source: ACS 5-year Illinois PUMS (same data as SAS above, SPSS compressed format)
  - Rows: 623,757
  - Note: pyreadstat excluded — exhausts RAM on this file

## Notes

- Results can vary by machine, disk speed, CPU scaling, and library versions.
- For reruns, use the helper scripts in `scripts/` and tests in `tests/`.

## Results

#### SAS
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 0.45<br>(4.5×) | 0.07<br>(26.4×) | 0.56<br>(5.4×) | 0.05<br>(44.4×) |
| pandas | 2.01 | 1.94 | 2.99 | 2.36 |
| pyreadstat | 5.91<br>(0.3×) | 0.55<br>(3.5×) | 6.94<br>(0.4×) | 2.06<br>(1.1×) |

#### Stata
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 0.18<br>(4.5×) | 0.09<br>(8.2×) | 0.20<br>(4.3×) | 0.11<br>(7.1×) |
| pandas | 0.79 | 0.73 | 0.86 | 0.75 |
| pyreadstat | 4.51<br>(0.2×) | 1.65<br>(0.4×) | 4.66<br>(0.2×) | 1.67<br>(0.5×) |

#### SPSS
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 1.12<br>(43.1×) | 0.16<br>(3.7×) | 0.89<br>(54.3×) | 0.16<br>(3.8×) |
| pandas | 48.22 | 0.59 | 48.23 | 0.59 |
| pyreadstat | 1.88<br>(25.6×) | 0.31<br>(1.9×) | 1.91<br>(25.3×) | 0.31<br>(1.9×) |

#### zsav
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 4.09<br>(4.2×) | 0.91<br>(2.2×) | 3.74<br>(4.6×) | 0.92<br>(2.2×) |
| pandas | 17.14 | 2.03 | 17.15 | 2.03 |
