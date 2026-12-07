| version | live files | log files read (ckpt) | warm ms (ckpt) | warm ms (ckpt, all columns) | cold ms (ckpt) | log files read (JSON only) | warm ms (JSON only) | cold ms (JSON only) | warm speed-up | delta-rs ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 51 | 51 | 2.37 | 2.54 | 2.91 | 51 | 2.48 | 2.40 | 1.0× | 13.29 |
| 99 | 100 | 1 | 2.60 | 3.09 | 6.01 | 100 | 3.74 | 3.46 | 1.4× | 11.53 |
| 100 | 101 | 2 | 2.71 | 2.82 | 5.80 | 101 | 3.75 | 3.51 | 1.4× | 12.51 |
| 150 | 151 | 52 | 3.65 | 3.90 | 7.03 | 151 | 4.41 | 4.56 | 1.2× | 15.95 |
| 199 | 200 | 1 | 3.10 | 3.56 | 6.21 | 200 | 5.97 | 6.36 | 1.9× | 13.02 |
| 500 | 501 | 2 | 5.45 | 5.67 | 8.52 | 501 | 14.44 | 13.19 | 2.7× | 16.86 |
| 950 | 951 | 52 | 8.95 | 9.23 | 16.47 | 951 | 26.74 | 27.09 | 3.0× | 18.78 |
| 999 | 1000 | 1 | 7.42 | 7.36 | 12.20 | 1000 | 24.80 | 25.71 | 3.3× | 12.03 |

lakecat plan time = list _delta_log + read checkpoint/commits + build the file list (incl. parsing each file's stats JSON). Warm = median of 20 in-process repeats after the first; cold = first. Local filesystem, warm page cache. A checkpoint file counts as one log file read.
