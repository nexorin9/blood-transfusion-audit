# 端到端回归结论

- 命令：`python3 -m pytest tests/test_e2e_chain.py -q --junitxml=../logs/task45-e2e-junit.xml`
- 通过：10 条
- 失败：0 条
- 错误：0 条
- 跳过：0 条
- 用例总数：10 条
- 耗时：1.00 秒

口径：结论数字只来自 pytest 的 JUnit 结果；金标准准确率（precision / recall / 拒判率）只来自 `tests/gold/` 人工标注集（见 `reports/gold-matrix.md`），**不从本文件取**。
