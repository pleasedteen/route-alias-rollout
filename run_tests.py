#!/usr/bin/env python3 -I
"""一条命令跑完所有测试并打印可读结果（目标 80 秒内）。

用法:  python3 -I run_tests.py
"""

import sys
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

if __name__ == "__main__":
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    for module in (
        "test_gateway_core",
        "test_publisher_flow",
        "test_successor",
        "test_faults",
        "test_perf",
        "test_cli_e2e",
    ):
        suite.addTests(loader.loadTestsFromName(module))

    runner = unittest.TextTestRunner(verbosity=2, resultclass=unittest.TextTestResult)
    start = time.perf_counter()
    result = runner.run(suite)
    elapsed = time.perf_counter() - start

    print("\n" + "=" * 68)
    print(f"测试结果: {'全部通过 ✅' if result.wasSuccessful() else '存在失败 ❌'}")
    print(f"运行 {result.testsRun} 个用例，耗时 {elapsed:.1f} 秒（预算 80 秒）")
    if result.failures or result.errors:
        print(f"失败 {len(result.failures)} 个，错误 {len(result.errors)} 个")
    print("=" * 68)
    sys.exit(0 if result.wasSuccessful() else 1)
