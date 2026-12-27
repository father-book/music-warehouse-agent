"""入口专用：把 `src/` 和 `code/` 放进 sys.path，并触发 agent 包的 vendor 注入。

库模块之间用 `from agent.runtime import ...` 的包导入，不需要这个文件。
只有 apps/ 下的三个入口脚本（run / webapp / run_redis）import 它：
从 `code/agent/` 目录直接执行时，`src/` 不在 sys.path 上，`import agent` 会失败。

库模块里不要再 `import _bootstrap`——那会把包导入退回到扁平导入。
"""
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent      # code/agent/apps
_AGENT_HOME = _HERE.parent                   # code/agent
_SRC = _AGENT_HOME / "src"
_CODE = _AGENT_HOME.parent       # code/ 下的 governance 是同仓库治理包

for _p in (_CODE, _SRC):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import agent  # noqa: E402,F401  —— 触发 agent/__init__.py 的 _vendor 注入
