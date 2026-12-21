# StreamViz 论文逐节评审报告（Section-by-Section Review）

**目标期刊**：SoftwareX（Elsevier, ISSN 2352-7110）
**论文类型**：Original Software Publication（原始软件论文）
**评审方法**：基于 section-review 插件，对比 SoftwareX 近 3 年 7 篇同类论文的实际章节约定（corpus-backed），叠加逻辑/数值核对的独立判断（judgment）。

## 参考语料（corpus）

| 论文 | 年份 | 类型 | 章节结构要点 |
|---|---|---|---|
| quicR (S2352711025002146) | 2025 | Original | Motivation → Software description(5 子节) → Illustrative examples → Impact(含局限) → Conclusions |
| HuReTEx (S2352711026000142) | 2026 | Original | Motivation → Software description → Illustrative example → **Advantages and disadvantages** → Impact → Conclusions |
| CoGenASD (S2352711026000063) | 2026 | Original | Motivation → Software description → Illustrative examples → Impact → **Limitations** → Conclusions |
| ParetoInvest (S2352711025004352) | 2025 | Original | Motivation → Software description(3 子节) → Real-time model → Illustrative example → Impact → Conclusions |
| SPBI (S2352711025001645) | 2025 | Original | Motivation → Software description → Impact → Conclusions and future works |
| topoEEG (S235271102500189X) | 2025 | Original | Motivation → **Related work** → **Comparison** → Software description → Illustrative examples → Impact → Conclusions(含局限) |
| SOLDIER (S2352711023002947) | 2024 | Original | Motivation → Software description → Illustrative examples → Impact → Conclusions |

**语料统计（7 篇全文，无 metadata-only）：**
- 章节骨架：`Motivation and significance → Software description → Illustrative examples → Impact → Conclusions` 在 7/7 篇中一致存在。
- **"To the best of our knowledge" 出现率 = 0%**（7 篇中无一使用）。
- **"In this paper" 出现率 = 0%**（作者用 "We have presented" / "We developed" 替代）。
- **Limitations 独立成节的仅 1/7**（CoGenASD 用 "Despite its merits" 开头）；其余并入 Impact 或 Conclusion。
- Motivation 开篇为**背景/定义式**（"Dams are fundamental…" / "Brain diseases such as epilepsy…"），非 "this paper" 定位式。
- Conclusion 有 43% 用**第一人称**（"We have presented" / "We developed"）开篇。

---

## 逐节对比

### 1. Motivation and significance

**符合点（corpus 有据）：**
- 采用背景式开篇（"A real-time acquisition chain has two ends…"），与 7/7 篇语料的"背景/定义式开篇"约定一致。
- 无 "In this paper" 定位句，与语料 0% 一致。
- 无 "To the best of our knowledge" 标榜句，与语料 0% 一致——这一条稿子做得比很多普通论文好。

**偏离/问题：**

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| Related work 以 bullet 列表嵌入 Motivation，而非独立 Related work 节 | corpus | 低 | 语料中 topoEEG 用独立 "Related work" + "Comparison" 节，HuReTEx/SPBI 则在 Motivation 内逐工具评述。两种写法语料都有，但稿子的 5 条 bullet（PlotJuggler/glScopeClient/Rerun/RViz/Grafana…）篇幅已接近一个独立节，建议评估是否拆出。 |
| "capabilities checked against documentation in November 2026" 的时效声明 | judgment | 低 | 语料中无此先例，且检索日期会随投稿周期快速过期；建议改为"as of submission"或放脚注。 |

### 2. Software description

**符合点（corpus 有据）：**
- 有明确的 "2.1 Architecture" 子节 + 图 1，与 ParetoInvest/SPBI/topoEEG 的 "Software architecture" 子节约定一致。
- 架构图（Fig. 1）作为 Software description 的核心图，与 5/7 篇一致。

**偏离/问题：**

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| 章节组织按"概念"而非"功能"划分（2.2 策略 / 2.3 测量契约 / 2.4 扩展） | corpus | 中 | 语料中 Software description 的子节多为**功能导向**（quicR: 5 功能子节；SPBI: Image processing/Brain segmentation/Fiber tracking；topoEEG: Artifact removal/PSD/TDL/Classification）。稿子的 2.2–2.4 是"设计主张"导向，读者（尤其工程师）更难快速定位"它能干什么"。建议加一个功能映射子节或调整命名。 |
| 缺少 "Software functionalities" 类显式清单 | corpus | 中 | 同上，6/7 篇都有功能列举子节。稿子把功能藏在叙事里，审稿人可能要求补一个功能表。 |
| block 策略的"双稳态"特性未写入正文 | judgment | **高** | README Known limitations 明确写了 block 是 bistable（"要么接近 render budget、要么跳到 ~1s，中位数掩盖双峰性"），但正文 §2.2/§3.2 只字未提。这直接关系到 §3.2 的 2217ms 结果是否可信，是审稿人最可能追问的机制漏洞。 |

### 3. Illustrative examples

**符合点（corpus 有据）：**
- 用两个真实公开数据集（MIT-BIH、GWOSC）+ 一个合成场景，与语料"用真实数据演示"的约定一致（quicR 用真实 RT-QuIC run，SPBI 用多模态 MR，SOLDIER 两个应用例）。
- 明确标注合成场景 `data_status: "synthetic"`，诚实度超过语料平均水平。

**偏离/问题：**

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| 示例节有 5 个子节（3.1–3.5），其中 3.4 是下游检测器、3.5 是"观察者效应" | judgment | 中 | 语料中 Illustrative examples 通常 1–3 个直截了当的演示。稿子的 3.4（outlier detector）和 3.5（observer effect）实质是"方法学讨论/工程教训"，不是"演示用法"。这会让审稿人觉得结构膨胀、主线被稀释。3.5 尤其像应该并入 Limitations 或 Software description 的"工程经验"。 |
| §3.4 的检测器示例与论文核心贡献（buffer policy）的关系需更紧 | judgment | 中 | 作者自己反复声明"不是检测器贡献"，但占用了一个完整子节+图 6+表 3。语料中无先例。建议明确它是"第二个消费者继承策略"的演示（这点作者已写，但位置靠后，可前置一句）。 |

### 4. Impact

**符合点（corpus 有据）：**
- 有 "Who the software is for" + "What counts as evidence" 两段，直接回应 SoftwareX 最看重的"impact/adoption"问题。
- 坦诚声明"尚未被外部采纳"（"None of these exists yet"），这比语料中多数论文更诚实。

**偏离/问题：**

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| "adoption evidence 的升序阶梯" 写法 | judgment | 低 | 语料中无此写法（quicR 用 8 用户复现、SOLDIER 用"preliminary versions applied in different contexts"）。稿子的阶梯式陈述虽清晰，但可能让审稿人更注意"目前一个都没有"这个弱点。这是双刃剑，需作者自行权衡。 |
| 未区分 "Impact" 与 "Limitations" 的边界 | corpus | 中 | 语料中 CoGenASD 有独立 Limitations 节，topoEEG/quicR 把局限并入 Impact 或 Conclusion。稿子把 Limitations 单列为 §6（7 条），这是**最重**的局限处理（语料最多 3–4 条）。7 条 limitations 会让读者对"这是否还是个可用工具"产生疑虑，建议精简或合并。 |

### 5. Conclusions

**符合点（corpus 有据）：**
- 首句 "The contribution of StreamViz is not a scheduler and not a renderer…" 采用**否定式定位**开篇，与语料"总结式开篇"精神一致（虽语料多用正面句）。
- 三个结果句（"Discard count is not… / Back-pressure is not… / zero-loss buffer is not free"）是清晰的可迁移结论。

**偏离/问题：**

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| 结论开篇用"不是 X 不是 Y"的否定句式 | corpus | 低 | 语料 7/7 篇结论均用**正面**句式开篇（"quicR offers a powerful solution…" / "We have presented ParetoInvest…" / "We developed a user-friendly application…"）。稿子的否定式虽有个性，但偏离了期刊的正面收尾惯例，且"不是 scheduler 不是 renderer"这种自我划界对不熟悉背景的读者是负向信息。建议改为正面句 + 保留"the apparatus that makes…"的定位。 |
| 结论未用第一人称 "We…" | corpus | 低 | 语料 43% 用 "We have presented / We developed"。稿子用 "The contribution of StreamViz is…"（第三人称工具名），少了作者主体的收尾。可选优化。 |

### 6. Limitations（稿子独立 §6）

| 问题 | basis | 严重度 | 说明 |
|---|---|---|---|
| 7 条 limitations 数量显著偏多 | corpus | 中 | 语料中唯一独立 Limitations 节（CoGenASD）用 "First/Second/Third/Finally" 共 4 条；其余论文把 1–3 条并入 Impact/Conclusion。7 条编号列表会让编辑/审稿人质疑稿件的成熟度。建议：把 3/4/6（合成场景、检测器非贡献）这类"作者主动声明"合并，把 1/2/5/7（单主机、注入 render cost、两域、泛化性）保留为真正的技术局限，压缩到 4 条以内。 |

---

## 优先处理清单（按严重度）

1. **[高] block 双稳态机制补入正文**（§2.2 或 §3.2）——否则 2217ms 结果可被质疑。
2. **[高] Software description 缺功能导向子节/清单**——补一个 "Software functionalities" 或功能映射表。
3. **[中] Limitations 从 7 条压缩到 ≤4 条**，并评估是否并入 Impact（语料惯例）。
4. **[中] Illustrative examples 的 3.4/3.5 重新定位**——3.5（observer effect）更像工程经验，建议移入 Software description 或 Limitations。
5. **[中] Conclusions 开篇改为正面句式**（语料 7/7 正面收尾）。
6. **[低] Related work 拆节与否**、时效声明措辞、第一人称收尾——润色即可。

## 语料有据 vs 主观判断 的占比说明

- **corpus 有据**：章节骨架、无 "In this paper / To the best of our knowledge"、Motivation 背景式开篇、Software description 功能导向子节、Limitations 的常见处理方式、Conclusion 正面/第一人称收尾——这些都有 7 篇语料的直接支撑。
- **judgment（主观）**：block 双稳态、3.4/3.5 定位、DOI 版本号、数值传播（4.9× vs 4.85×）——这些是逻辑/数值核对，与语料无关。

> 说明：本报告语料基于 7 篇公开可获取的 SoftwareX OA 全文（ScienceDirect），通过章节结构提取建立；无 metadata-only 记录。语料仅作为"观察到的风格证据"，官方 author instructions 优先。
