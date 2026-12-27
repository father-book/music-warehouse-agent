# -*- coding: utf-8 -*-
"""把 docs/57 的 markdown 渲染成单文件 HTML（含侧栏目录、打印样式）。"""
import io
import re
import markdown

SRC = "57-面试宝典-离线实时与Agent.md"
OUT = "57-面试宝典.html"

text = io.open(SRC, encoding="utf-8").read()

# 正文里第一个 H1 用作标题，不再重复渲染
lines = text.split("\n")
title = lines[0].lstrip("# ").strip()
body_md = "\n".join(lines[1:])

md = markdown.Markdown(
    extensions=["tables", "fenced_code", "toc", "sane_lists", "attr_list"],
    # 只收 h2/h3：h4 是 85 道单题的标题，全进侧栏会让目录长到 200+ 项，反而不好找
    extension_configs={"toc": {"toc_depth": "2-3", "permalink": False}},
)
body = md.convert(body_md)
toc = md.toc

# 给表格包一层，便于横向滚动
body = body.replace("<table>", '<div class="tw"><table>').replace("</table>", "</table></div>")

# 图例色块：把 🟢🔵🔴 换成带 class 的 span（保留 emoji 本身）
body = body.replace("🟢", '<span class="mk g">🟢</span>')
body = body.replace("🔵", '<span class="mk b">🔵</span>')
body = body.replace("🔴", '<span class="mk r">🔴</span>')

HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
:root{
  --bg:#ffffff; --fg:#1f2328; --muted:#5b6570; --line:#e3e8ee;
  --accent:#0f766e; --accent-soft:#ecfdf5; --code-bg:#f6f8fa;
  --warn:#b45309; --warn-bg:#fffbeb; --quote:#f8fafc;
}
*{box-sizing:border-box}
html{scroll-behavior:smooth}
body{
  margin:0; background:var(--bg); color:var(--fg);
  font-family:"PingFang SC","Microsoft YaHei","Noto Sans SC","Source Han Sans SC",
              -apple-system,"Segoe UI",Roboto,sans-serif;
  font-size:15px; line-height:1.85; -webkit-font-smoothing:antialiased;
}
.wrap{display:flex; align-items:flex-start; max-width:1400px; margin:0 auto;}
/* 侧栏 */
aside{
  position:sticky; top:0; flex:0 0 268px; height:100vh; overflow-y:auto;
  padding:26px 18px 60px 26px; border-right:1px solid var(--line);
  font-size:13px; line-height:1.65;
}
aside .ttl{font-weight:700; font-size:13px; letter-spacing:.06em; color:var(--muted); margin:0 0 12px}
aside ul{list-style:none; margin:0; padding:0}
aside ul ul{padding-left:13px}
aside li{margin:3px 0}
aside a{color:#3d4a56; text-decoration:none; display:block; padding:2px 6px; border-radius:5px}
aside a:hover{background:var(--accent-soft); color:var(--accent)}
aside > ul > li > a{font-weight:600; color:#1f2933}
/* 主体 */
main{flex:1 1 auto; min-width:0; padding:34px 48px 90px; max-width:1000px;}
h1{font-size:26px; line-height:1.4; margin:0 0 6px; letter-spacing:-.01em}
h1+h2{margin-top:0}
h2{
  font-size:19px; margin:46px 0 14px; padding:0 0 8px;
  border-bottom:2px solid var(--accent); display:inline-block;
}
h3{font-size:16.5px; margin:30px 0 10px; color:#111827}
h4{font-size:15px; margin:22px 0 8px; color:#374151}
p{margin:10px 0}
ul,ol{margin:10px 0; padding-left:24px}
li{margin:5px 0}
strong{color:#0b1220}
hr{border:0; border-top:1px dashed var(--line); margin:36px 0}
a{color:var(--accent)}
/* 表格 */
.tw{overflow-x:auto; margin:14px 0; border:1px solid var(--line); border-radius:8px}
table{border-collapse:collapse; width:100%; font-size:13.5px; line-height:1.7}
th,td{padding:8px 11px; text-align:left; vertical-align:top; border-bottom:1px solid var(--line)}
th{background:#f3f6f8; font-weight:600; white-space:nowrap; position:sticky; top:0}
tr:last-child td{border-bottom:0}
tbody tr:nth-child(even){background:#fafbfc}
td code{white-space:nowrap}
/* 代码 */
code{
  background:var(--code-bg); padding:1px 5px; border-radius:4px;
  font-family:"JetBrains Mono",Consolas,"Courier New",monospace; font-size:12.8px;
  color:#0f172a;
}
pre{
  background:#0f172a; color:#e2e8f0; padding:14px 16px; border-radius:8px;
  overflow-x:auto; font-size:12.6px; line-height:1.7; margin:14px 0;
}
pre code{background:none; color:inherit; padding:0; font-size:12.6px}
/* 引用 */
blockquote{
  margin:14px 0; padding:10px 16px; background:var(--quote);
  border-left:3px solid var(--accent); border-radius:0 6px 6px 0; color:#33414e;
}
blockquote p{margin:6px 0}
/* 标记 */
.mk{font-size:13px}
.mk.g{filter:none}
/* 负号/破折号排版 */
td,th{word-break:normal; overflow-wrap:anywhere}
/* 顶栏（窄屏） */
.topbar{display:none}
@media (max-width:1080px){
  aside{display:none}
  main{padding:22px 18px 70px}
  h1{font-size:22px}
  h2{font-size:17.5px}
  body{font-size:14.5px}
}
@media print{
  aside,.topbar{display:none !important}
  main{padding:0; max-width:none}
  body{font-size:10.5pt; line-height:1.6}
  h2{page-break-after:avoid; margin-top:24px}
  h3,h4{page-break-after:avoid}
  table,pre,blockquote{page-break-inside:avoid}
  .tw{border-color:#ccc}
  a{color:inherit; text-decoration:none}
  @page{margin:16mm 14mm}
}
</style>
</head>
<body>
<div class="wrap">
<aside>
  <p class="ttl">目录</p>
  __TOC__
</aside>
<main>
__BODY__
</main>
</div>
</body>
</html>
"""

out = (HTML.replace("__TITLE__", title).replace("__TOC__", toc).replace("__BODY__", body))
io.open(OUT, "w", encoding="utf-8").write(out)
print("written", OUT, len(out), "bytes")
