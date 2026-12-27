"""tests/ 的路径适配层（src 标准布局版）。

职责：
  1. 把 `code/agent/src/` 放进 sys.path —— `import agent` 找到业务包；
  2. 把 `code/` 放进 sys.path —— `import governance` 找到治理包；
  3. 把 `code/agent/apps/` 放进 sys.path —— 入口模块如 webapp 可导入；
  4. `import agent` 触发 `code/agent/_vendor` 注入（jieba / jsonpatch 等）；
  5. 暴露 HERE=code/agent、ROOT=项目根、CODE=code/、AGENT_PKG=src/agent，
     兼容原有测试的路径断言与静态源码扫描。
"""
from __future__ import annotations

import sys
from pathlib import Path

_TESTS = Path(__file__).resolve().parent       # <root>/tests
ROOT = _TESTS.parent                           # 项目根
CODE = ROOT / "code"                           # <root>/code
HERE = CODE / "agent"                          # <root>/code/agent
SRC = HERE / "src"                             # <root>/code/agent/src
APPS = HERE / "apps"                           # <root>/code/agent/apps
AGENT_PKG = SRC / "agent"                      # <root>/code/agent/src/agent

for _p in (SRC, CODE, ROOT, APPS):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import agent  # noqa: E402,F401  —— 触发 vendor 注入
