"""音乐数仓问数 Agent（LangGraph 单图）。

子包：
  runtime/    基础设施：配置、网关、传输、护栏、执行面、ETL
  nodes/      图的 11 个节点
  retrieval/  语义层、检索、时间、形态、可信度

`graph.py` / `state.py` 是包级接口；入口脚本在 `apps/`，
它们先 `import _bootstrap` 把 `src/` 放进 sys.path，再 import 本包。

这里只做 `_vendor` 注入，不 import 任何子模块——避免导入包时形成环。
"""
from pathlib import Path
import sys

_HOME = Path(__file__).resolve().parents[2]        # code/agent
_VENDOR = _HOME / "_vendor"
if _VENDOR.exists() and str(_VENDOR) not in sys.path:
    sys.path.append(str(_VENDOR))
# governance 是 code/ 下的同仓库治理包；未安装为 wheel 时保证可直接导入。
_CODE = _HOME.parent
if _CODE.exists() and str(_CODE) not in sys.path:
    sys.path.append(str(_CODE))
