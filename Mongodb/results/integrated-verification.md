# Integrated four-method verification

All eight runs used the same shared execution service and one isolated MySQL 8.0.46 database on Ubuntu WSL. Every run passed the shared Python reference check for metadata, batch statistics, and the three query outputs. Run IDs refer to the verification database.

| Backend | Fixture run ID | Full-data run ID | Full-data runtime |
| --- | ---: | ---: | ---: |
| MongoDB | 1 | 4 | 174.328 s |
| Hive | 2 | 5 | 244.527 s |
| Pig | 8 | 6 | 143.769 s |
| MapReduce | 3 | 7 | 235.025 s |

The full-data runs used both official archives in July-to-August order and a batch size of 50,000. Each read 3,461,613 lines with one malformed line. All produced 70 batches, including a final batch of 11,613, and 295 / 20 / 1,369 Q1 / Q2 / Q3 rows. The three result sets had the same hash, `4894698529`.

Each fixture run used batch size 10 and produced 106 lines, 10 malformed lines, 11 batches, and 21 / 20 / 15 query rows. All four fixture hashes matched at `badc2530e6`. Pig fixture run 8 was submitted through the browser worker.

## Full-data stage timings in seconds

| Backend | Load | Parse | Q1 | Q2 | Q3 | MySQL load |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| MongoDB | 19.361 | 44.794 | 2.327 | 99.806 | 7.898 | 0.141 |
| Hive | 32.341 | 187.739 | 2.739 | 18.803 | 2.817 | 0.087 |
| Pig | 4.417 | 43.197 | 18.022 | 50.231 | 27.741 | 0.161 |
| MapReduce | 30.880 | 52.212 | 39.794 | 68.783 | 43.195 | 0.160 |

These are individual integration measurements. Repeated cross-method trials at multiple batch sizes remain to be collected.

## Browser verification

Headless Chrome rendered the three query charts and batch view using stored MySQL rows, displayed the four-method comparison, and passed the mobile width check. A real Pig fixture survived a browser refresh, emitted all six stage completion events, rejected a duplicate active job, and exported Q3 as CSV. The shared CLI comparator verified the results independently after the UI run.

[Dashboard setup](../../ui/README.md) · [Implementation plan](../../implementation_plan.md)
