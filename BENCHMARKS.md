# Benchmarks

This project includes practical, workload-driven benchmark checks comparing:
- `polars_readstat` v0.27.1
- `pandas` 3.0.5 (with polars 1.44.1)
- `pyreadstat` (using `read_file_multiprocessing` for parallel reads); not rerun since May 14, 2026 (v0.17.0), so its rows are from that run and its speedups are relative to that run's pandas times

These are intended as reproducible engineering checks, not formal microbenchmarks.

## Environment

- CPU: AMD Ryzen 7 8845HS (16 cores)
- RAM: 14 GiB
- OS: Linux Mint 22
- Storage: external SSD
- Last run date: November 30, 2026 (pyreadstat: May 14, 2026)
- Timing method: Python `time.time()` wall-clock timing
- Each file is read once before timing, so it is in the OS file cache. A cold first read is slower: Stata's full-file load took 0.78s from a cold cache against 0.20s warm.
- Each format runs in its own process (`python test/benchmark.py <format>`), capped at 7 GB of memory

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
| polars_readstat | 0.50<br>(4.6×) | 0.08<br>(30.1×) | 0.80<br>(4.5×) | 0.06<br>(40.2×) |
| pandas | 2.32 | 2.41 | 3.61 | 2.41 |
| pyreadstat (May 14 run) | 6.76<br>(0.3×) | 1.64<br>(1.2×) | 7.86<br>(0.4×) | 2.18<br>(1.4×) |

#### Stata
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 0.20<br>(6.8×) | 0.11<br>(12.2×) | 0.25<br>(5.8×) | 0.12<br>(11.0×) |
| pandas | 1.35 | 1.34 | 1.44 | 1.32 |
| pyreadstat (May 14 run) | 5.48<br>(0.2×) | 4.57<br>(0.3×) | 5.67<br>(0.2×) | 7.69<br>(0.2×) |

#### SPSS
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 1.29<br>(66.0×) | 0.17<br>(3.8×) | 1.03<br>(83.2×) | 0.17<br>(3.8×) |
| pandas | 85.08 | 0.64 | 85.66 | 0.64 |
| pyreadstat (May 14 run) | 3.06<br>(22.3×) | 1.15<br>(0.5×) | 7.09<br>(9.7×) | 1.23<br>(0.5×) |

#### zsav
all times in seconds (speedup relative to pandas in parenthesis below each)
| Library | Full File | Subset: True | Filter: True | Subset: True, Filter: True |
|---------|------------------------------|-----------------------------|-----------------------------|----------------------------|
| polars_readstat | 4.49<br>(5.3×) | 1.11<br>(2.2×) | 4.68<br>(5.2×) | 1.09<br>(2.3×) |
| pandas | 23.81 | 2.49 | 24.25 | 2.51 |
