# Evaluation: replay ticks, tick=10, threshold=3.0

Events 20000 (positives 540, negatives 19460), ticks 10

| Setting | TP | FP | TN | FN | Precision | Recall | F1 | Accuracy |
|---|---|---|---|---|---|---|---|---|
| All ticks | 538 | 14312 | 5148 | 2 | 0.0362 | 0.9963 | 0.0699 | 0.2843 |
| Excluding tick 1 | 538 | 14312 | 3148 | 2 | 0.0362 | 0.9963 | 0.0699 | 0.2048 |

ROC-AUC (event-level score): 0.2794
Alerts: 14850; of which on edges with no earlier-tick occurrence: 11800

| Tick | TP | FP | TN | FN | Positives |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 2000 | 0 | 0 |
| 2 | 0 | 1649 | 351 | 0 | 0 |
| 3 | 0 | 1782 | 217 | 1 | 1 |
| 4 | 523 | 1176 | 300 | 1 | 524 |
| 5 | 0 | 1723 | 277 | 0 | 0 |
| 6 | 0 | 1732 | 268 | 0 | 0 |
| 7 | 0 | 1563 | 437 | 0 | 0 |
| 8 | 0 | 1586 | 414 | 0 | 0 |
| 9 | 0 | 1630 | 370 | 0 | 0 |
| 10 | 15 | 1471 | 514 | 0 | 15 |
