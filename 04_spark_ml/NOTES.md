# Phase 4 — Predictive modelling with Spark ML

> **One-line summary for the video:** "I built a Spark ML pipeline that cleans,
> encodes and assembles the features and trains a classifier to predict term-deposit
> subscription. I compared four models, tuned the best with cross-validation,
> evaluated with AUC-PR because only 11.5% say yes, and saved the whole pipeline
> so the streaming app can score live clients with identical preprocessing."

---

## 1. Where this phase sits

```
 HDFS bank.csv ─► stratified split ─► train (80%) ──► Pipeline.fit ──► PipelineModel ──► saved to HDFS
                                    └► test (20%) ──► evaluate only                          │
                                                                                             ▼
                                                              Phase 5: streaming app loads it and
                                                              scores every incoming client live
```
EDA (Phase 3) decided the features. This phase turns them into a model, and the
**saved pipeline is the hand-off** to real-time scoring.

## 2. The pipeline, stage by stage

| # | Stage | Input → output | Why |
|---|---|---|---|
| 1 | `SQLTransformer` | raw columns → `balance_capped`, `campaign_capped`, `was_contacted_before`, `pdays_clean` | Outlier capping (1st/99th pct, learned on train) and the `pdays=-1` sentinel fix, **inside** the pipeline so live data gets the same treatment |
| 2 | `StringIndexer` (×9) | `"management"` → `3.0` | Categories to numbers. `handleInvalid="keep"` means an unseen value in live data gets its own index instead of crashing |
| 3 | `OneHotEncoder` (×9) | `3.0` → `[0,0,0,1,0,…]` | So the model doesn't treat category codes as ordered |
| 4 | `VectorAssembler` | 7 numeric + 9 one-hot → **one 60-length vector** | Spark ML models read a single `features` column |
| 5 | Classifier | `features` → `probability`, `prediction` | Tuned Random Forest (200 trees, depth 5, min 5 rows per leaf) |

**Not in the pipeline, on purpose:** the label (`y` → 0/1) and class weights. The saved
model must score clients whose answer is unknown. The notebook proves it by scoring a
made-up client with `y = null` (P(subscribe) = 0.845).

**Not a feature, on purpose:** `duration`. It's only known after the call (leakage, §6).

## 3. Results

| Model | AUC-ROC | **AUC-PR** | Precision | Recall | Accuracy |
|---|---|---|---|---|---|
| **Random Forest** | 0.762 | **0.368** | 0.298 | 0.610 | 0.788 |
| Logistic Regression | 0.742 | 0.348 | 0.219 | 0.581 | 0.712 |
| Gradient-Boosted Trees | 0.724 | 0.342 | 0.255 | 0.562 | 0.759 |
| Decision Tree | 0.676 | 0.301 | 0.163 | 0.619 | 0.588 |
| *Random / always-"no"* | *0.5* | *0.116* | – | – | ***0.884*** |

**Tuned RF on the test set:** AUC-ROC 0.756, AUC-PR 0.356, recall 0.62, precision 0.26.
Confusion matrix (905 clients): 65 of 105 subscribers found, and 188 "wasted" calls out of 800 non-subscribers.

**Business view (gains chart):** calling the **top 20%** of clients ranked by the model
reaches **55%** of all subscribers (×2.8 better than random); the top 30% reaches 64%.
That's how you'd pitch the model to the bank: *same sales, far fewer calls.*

**Top drivers:** `poutcome` 21%, `contact` 19%, `month` 12%. These are exactly the EDA's three strongest signals.

## 4. The ideas you must be able to explain

1. **Why not accuracy?** With 11.5% positives, "always no" scores 88.4%, higher than every
   real model. AUC-PR measures how well the rare "yes" class is ranked.
2. **Class weights** (yes = 4.35, no = 0.57) make both classes count equally in the loss.
   This raises recall at the cost of precision, which is right when a missed customer costs more than a call.
3. **Split first, then learn anything.** Caps, category indexes and weights are computed on train
   only, so nothing about the test set leaks into training.
4. **Stratified split.** `randomSplit` flips a weighted coin per row, so it's approximate. Our first try
   gave 11.9% vs 10.0% positives. A `percent_rank` window per class gives exactly 80/20 within each class.
5. **CrossValidator.** 8 settings × 3 folds = 24 fits on *training* data only; `parallelism=2`
   trains 2 models at once. The test set is used exactly once, at the end.
6. **Pipeline = no training/serving skew.** One saved object contains every transformation,
   so the streaming app can't "forget" to cap outliers or encode a category differently.
7. **Distributed training.** Spark computes the statistics for each tree split *per partition*
   and merges them, the same partial-aggregate → combine pattern seen in the EDA plan.

## 5. Honest findings to say out loud (they make you sound senior, not weak)

- **Tuning didn't improve the test score** (0.368 → 0.356). With 105 test positives, ±0.02 is
  noise. The CV table shows a *consistent* pattern (`minInstancesPerNode=5` beats `=1` in all
  4 pairs), so the tuned model is the principled choice. Choosing by test score would turn the test set into a tuning set.
- **The model ranking changed with the split.** A first (non-stratified) run put GBT on top; the
  stratified run put RF on top. On 4.5k rows, RF/LR/GBT are effectively tied.
- **AUC-PR ≈ 0.36 is a modest absolute number**, but it's 3× random. Without the leaky `duration`
  feature, this dataset is genuinely hard to predict from pre-call information alone.

## 6. The leakage experiment

| | AUC-ROC | AUC-PR | Recall |
|---|---|---|---|
| Without `duration` (deployable) | 0.756 | 0.356 | 0.62 |
| With `duration` (leaky) | **0.889** | **0.530** | 0.82 |

The leaky model *looks* much better, but you only know a call's duration after the call has
ended, so it can't decide whom to call. When you see very high scores reported for this
dataset, check whether `duration` was used. Spotting this is a strong interview signal.

## 7. Problems hit (and what they teach)

| Problem | Root cause | Fix and lesson |
|---|---|---|
| Decision Tree AUC-ROC = **0.465** (worse than random!) | The evaluator used `rawPrediction`, which for a decision tree holds **raw class counts** in the leaf, so big mixed leaves outranked small pure ones | Evaluate on `probability` for all models. *A metric below random means the measurement is wrong, not the model.* |
| Train 11.9% / test 10.0% positives | `randomSplit` is approximate, not stratified | Exact stratified split with a window function |
| Model "saved to the project folder" wasn't there | A path with no scheme goes to the **default FS**, which is HDFS, so it landed in HDFS under `/mnt/c/…` | Always write `hdfs://` or `file://` explicitly |
| Garbled characters (`â†’`) in a chart | A PowerShell edit re-saved a UTF-8 file as Windows-1252 | Repaired the encoding; edit files with UTF-8-aware tools |

## 8. Files

| File | What it is |
|---|---|
| `spark_ml.ipynb` | The notebook, executed, with all outputs (Colab-compatible) |
| `results/metrics.json` | All metrics in machine-readable form (used for the README) |
| `../models/bank_subscription_model/` | Saved `PipelineModel` (repo copy). The live copy is in HDFS at `/models/bank_subscription_model` |
| `../docs/images/ml_*.png` | Model comparison, gains chart, feature importance, leakage, outlier capping |

Re-run: `bash setup/run_notebook.sh 04_spark_ml/spark_ml.ipynb` (≈ 4.5 min).

## 9. For the video (2 min slot: "Predictive Modeling with Spark ML")

**Show:** the pipeline diagram (§3–4 of the notebook) → the model comparison chart → the gains chart → the leakage chart.
**Say:** the problem (who will subscribe?), why AUC-PR and not accuracy, the pipeline stages,
the 4 models and why RF won (but it's close), cross-validation, the gains result
(top 20% → 55% of subscribers), and the duration-leakage lesson.

## 10. Check yourself (likely interview questions)

1. **How does Spark ML differ from scikit-learn?** The API is similar (fit/transform, pipelines), but
   data stays partitioned across executors, and algorithms are rewritten to aggregate statistics per
   partition and merge them, so training scales beyond one machine's memory.
2. **Estimator vs Transformer?** An estimator has `fit()` and learns from data (`StringIndexer`, `RandomForestClassifier`).
   A transformer has `transform()` (`VectorAssembler`, a fitted model). A fitted pipeline is a `PipelineModel`, which is a transformer.
3. **Why one-hot encode after `StringIndexer`?** Indexes imply an order (3 > 1) that categories don't have.
4. **How did you handle imbalance?** Class weights plus imbalance-aware metrics (AUC-PR, recall). The alternatives are under- or over-sampling, or moving the decision threshold.
5. **What is data leakage? Give two examples from this project.** `duration` (a future feature), and computing caps or weights on the full data before splitting.
6. **Why cross-validation instead of one validation split?** It averages over several splits, which gives lower variance in model selection. That matters a lot with only ~420 positive training examples.
7. **How would you improve the model?** Use the full 45k-row dataset, tune the decision threshold to the bank's call-cost vs deposit-value ratio, and try more feature engineering (e.g. days-since-contact buckets) and calibrated probabilities.
