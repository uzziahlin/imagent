//! v1.45 驾驶舱问题卡共享模型：Claude Code `AskUserQuestion` 的入参解析、
//! 答案条目校验、`ask:` + JSON 文本编解码、控制通道回填用的 `answers` 构造。
//!
//! 全部是纯函数、无 IO——同一份规则服务链路上的四个位置：
//! - 网关出站前：[`parse_questions`] 决定 `approval_request` 帧是否带 `questions`
//!   （解析失败 = 降级通用审批，与飞书问题卡渲染失败即降级同口径）；
//! - 网关入站时：[`parse_answer_entries`] 校验浏览器发来的 `answers` 数组；
//! - 审批回复路由：[`encode_answer_text`] / [`parse_answer_text`] 把结构化答案
//!   装进既有的 `ask:` 文本通道（`PermissionReply::answers`），飞书问题卡的
//!   `ask:<选项>` 回调形态不受影响；
//! - 后端适配层：[`updated_input_answers`] 按 `input.questions` 的顺序拼出
//!   `updatedInput.answers`（Claude Code 以**题面原文**为键读取答案）。
//!
//! 上限只为挡畸形帧：入参解析（[`parse_questions`]）对超长字符串**截断**——
//! 正常的长题面不该因此退回裸 JSON 审批卡；入站答案（[`parse_answer_entries`]）
//! 对超长**判负**——答案由网关自己下发过，回传还超限说明帧可疑。
//!
//! 键序纪律：本仓库 `serde_json` 的 `preserve_order` 特性随构建图变化（整包
//! 二进制里启用、单编 core 时不启用），`serde_json::Map` 的迭代序不可依赖。
//! 凡有字节级契约的产物（[`encode_answer_text`]）一律走 struct 序列化；保序的
//! 键值用 `Vec` 承载（[`updated_input_answers`]）。

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Claude Code 内建提问工具名（`can_use_tool` 控制请求的 `tool_name`）。
pub const QUESTION_TOOL: &str = "AskUserQuestion";

/// 答案摘要的既有前缀（飞书问题卡 P6 的模型可见文案，字面量单一事实源）。
pub const USER_CHOICE_PREFIX: &str = "用户选择：";

/// 一次提问的题数上限。
pub const MAX_QUESTIONS: usize = 8;
/// 单题选项数上限。
pub const MAX_OPTIONS: usize = 16;
/// 单题答案数上限（多选）。
pub const MAX_ANSWERS_PER_QUESTION: usize = 16;
/// `header` 长度上限（`chars()` 计）。
pub const HEADER_MAX_CHARS: usize = 64;
/// 题面长度上限（`chars()` 计）。
pub const QUESTION_MAX_CHARS: usize = 4000;
/// 选项 `label` 长度上限（`chars()` 计）。
pub const LABEL_MAX_CHARS: usize = 300;
/// 选项 `description` 长度上限（`chars()` 计）。
pub const DESCRIPTION_MAX_CHARS: usize = 2000;
/// 单条答案长度上限（`chars()` 计）。
pub const ANSWER_MAX_CHARS: usize = 500;

/// 一个可选项（题面下方的按钮）。`description` 可为空串（键仍输出）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QuestionOption {
    pub label: String,
    pub description: String,
}

/// 一道题。`header` 为短标题（可空）；`question` 是题面，也是答案回填的键。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Question {
    pub header: String,
    pub question: String,
    #[serde(rename = "multiSelect")]
    pub multi_select: bool,
    pub options: Vec<QuestionOption>,
}

/// 一道题的答案条目（浏览器 → 网关 → core → 后端 全程同一形状）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerEntry {
    /// 题面原文，与 [`Question::question`] 精确匹配。
    pub question: String,
    /// 可选，只用于人读摘要。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub header: String,
    /// 单选 1 项，多选 ≥1 项（已去重）。
    pub answers: Vec<String>,
}

/// 按 `chars()` 截断到 `max`（不切字符、不加省略号）；不超长则原样复制。
fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        s.chars().take(max).collect()
    }
}

/// trim 后非空即接受，超长**截断**（入参解析口径）。
fn trimmed_truncated(s: &str, max: usize) -> Option<String> {
    let t = s.trim();
    (!t.is_empty()).then(|| truncate_chars(t, max))
}

/// trim 后非空且不超长才接受（入站答案口径：超长判负）。
fn trimmed_within(s: &str, max: usize) -> Option<String> {
    let t = s.trim();
    (!t.is_empty() && t.chars().count() <= max).then(|| t.to_string())
}

/// 解析 `AskUserQuestion` 的 input JSON 字符串。任一项不合规整体返回 `None`
/// （调用方降级为通用审批）。
///
/// - 顶层须是对象，`questions` 须是长度 1..=[`MAX_QUESTIONS`] 的数组；
/// - 每题 `question` 须是字符串、trim 后非空；`header` 缺失 / 非字符串 → `""`；
///   `multiSelect` 缺省 false、存在须为 bool；`options` 缺省空、存在须是长度
///   ≤ [`MAX_OPTIONS`] 的数组，每项 `label` 须是字符串且 trim 后非空，
///   `description` 缺失 / 非字符串 → `""`；
/// - 字符串 trim 后保存；超出长度上限的**截断**，只有「缺失 / 类型错 /
///   trim 后为空 / 数量超限」才判负。
pub fn parse_questions(input_json: &str) -> Option<Vec<Question>> {
    let v: Value = serde_json::from_str(input_json).ok()?;
    let arr = v.as_object()?.get("questions")?.as_array()?;
    if arr.is_empty() || arr.len() > MAX_QUESTIONS {
        return None;
    }
    arr.iter().map(parse_question).collect()
}

/// 单题解析（规则见 [`parse_questions`]）。
fn parse_question(item: &Value) -> Option<Question> {
    let obj = item.as_object()?;
    let question = trimmed_truncated(obj.get("question")?.as_str()?, QUESTION_MAX_CHARS)?;
    let header = match obj.get("header") {
        Some(Value::String(s)) => truncate_chars(s.trim(), HEADER_MAX_CHARS),
        _ => String::new(),
    };
    let multi_select = match obj.get("multiSelect") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return None,
    };
    let options = match obj.get("options") {
        None => Vec::new(),
        Some(Value::Array(opts)) => {
            if opts.len() > MAX_OPTIONS {
                return None;
            }
            opts.iter()
                .map(|o| {
                    let o = o.as_object()?;
                    let label = trimmed_truncated(o.get("label")?.as_str()?, LABEL_MAX_CHARS)?;
                    let description = match o.get("description") {
                        Some(Value::String(s)) => truncate_chars(s.trim(), DESCRIPTION_MAX_CHARS),
                        _ => String::new(),
                    };
                    Some(QuestionOption { label, description })
                })
                .collect::<Option<Vec<_>>>()?
        }
        Some(_) => return None,
    };
    Some(Question {
        header,
        question,
        multi_select,
        options,
    })
}

/// 校验入站 `answers` 数组（浏览器 `approval_response` 的 `answers`、权限 socket
/// 回复行的 `answers`）。任一项不合规整体返回 `None`。
///
/// - 须是长度 1..=[`MAX_QUESTIONS`] 的数组；各条目的 `question` 互不相同；
/// - 每项 `question` 须是字符串、trim 后非空且 ≤ [`QUESTION_MAX_CHARS`]；
///   `header` 可选，存在须是字符串且 trim 后 ≤ [`HEADER_MAX_CHARS`]；
/// - `answers` 须是长度 1..=[`MAX_ANSWERS_PER_QUESTION`] 的数组，每项字符串
///   trim 后非空且 ≤ [`ANSWER_MAX_CHARS`]，**去重保序**（重复值不判负）。
pub fn parse_answer_entries(v: &Value) -> Option<Vec<AnswerEntry>> {
    let arr = v.as_array()?;
    if arr.is_empty() || arr.len() > MAX_QUESTIONS {
        return None;
    }
    let mut out: Vec<AnswerEntry> = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item.as_object()?;
        let question = trimmed_within(obj.get("question")?.as_str()?, QUESTION_MAX_CHARS)?;
        let header = match obj.get("header") {
            None => String::new(),
            Some(Value::String(s)) => {
                let t = s.trim();
                if t.chars().count() > HEADER_MAX_CHARS {
                    return None;
                }
                t.to_string()
            }
            Some(_) => return None,
        };
        let raw = obj.get("answers")?.as_array()?;
        if raw.is_empty() || raw.len() > MAX_ANSWERS_PER_QUESTION {
            return None;
        }
        let mut answers: Vec<String> = Vec::with_capacity(raw.len());
        for a in raw {
            let a = trimmed_within(a.as_str()?, ANSWER_MAX_CHARS)?;
            if !answers.contains(&a) {
                answers.push(a);
            }
        }
        if out.iter().any(|e| e.question == question) {
            return None;
        }
        out.push(AnswerEntry {
            question,
            header,
            answers,
        });
    }
    Some(out)
}

/// 答案的人读摘要（`用户选择：` 之后的部分，也进 `approval_resolved` 帧）：
/// 单条目 → 答案以「、」连接；多条目 → 每条 `题头=答案`（`header` 非空取之，
/// 否则取题面），以「；」连接。
pub fn answer_summary(entries: &[AnswerEntry]) -> String {
    match entries {
        [one] => one.answers.join("、"),
        _ => entries
            .iter()
            .map(|e| {
                let key = if e.header.is_empty() {
                    &e.question
                } else {
                    &e.header
                };
                format!("{key}={}", e.answers.join("、"))
            })
            .collect::<Vec<_>>()
            .join("；"),
    }
}

/// `ask:` 文本的内层形状：只有一个键 `a`。struct 序列化保证条目键序
/// `question, header, answers`（与 `serde_json::Map` 的迭代序无关）。
#[derive(Serialize)]
struct AnswerEnvelope<'a> {
    a: &'a [AnswerEntry],
}

/// 结构化答案装进既有的 `ask:` 文本通道：
/// `ask:{"a":[{"question":"…","header":"…","answers":["…"]}]}`（紧凑 JSON；
/// `header` 为空时省略键）。[`parse_answer_text`] 的逆运算。
pub fn encode_answer_text(entries: &[AnswerEntry]) -> String {
    // 纯 String / Vec 字段，序列化不可失败；万一失败产出裸 `ask:`，解码侧
    // 判不出结构化形态而回落既有 `ask:<选项>` 分支（fail-closed）。
    let json = serde_json::to_string(&AnswerEnvelope { a: entries }).unwrap_or_default();
    format!("ask:{json}")
}

/// 只认 [`encode_answer_text`] 的形态：`ask:` 后紧跟 `{`、可解析为
/// `{"a":[…]}` 且通过 [`parse_answer_entries`]。其它一律 `None`——调用方回落
/// 既有的 `ask:<选项>` 分支（选项文本本身以 `{` 开头时解析失败，同样回落）。
pub fn parse_answer_text(text: &str) -> Option<Vec<AnswerEntry>> {
    let rest = text.strip_prefix("ask:")?;
    if !rest.starts_with('{') {
        return None;
    }
    let v: Value = serde_json::from_str(rest).ok()?;
    parse_answer_entries(v.get("a")?)
}

/// 按工具 input 里 `questions` 的顺序拼出 `updatedInput.answers`：逐题找
/// `question` 与条目**精确相等**的答案（两侧都比较 trim + 截断到
/// [`QUESTION_MAX_CHARS`] 后的题面——出站对超长题面截断渲染，浏览器回传的
/// 是截断版，匹配口径必须与出站一致，否则"已回答"静默降级"拒绝+文本"；
/// 键用 input 里的题面**原文**）。该题答案恰 1 项 → 字符串，≥2 项 → 字符串数组。
///
/// 返回保序的键值对（序 = `input.questions` 的顺序，同一原文键只出一次）。
/// 至少命中一题才返回 `Some`；没命中、`entries` 为 `None`、input 不是对象或
/// `questions` 不是数组 → `None`。题面在 input 里但条目里没有（未答）的题
/// 不出现在结果里。
pub fn updated_input_answers(
    input: &Value,
    entries: Option<&[AnswerEntry]>,
) -> Option<Vec<(String, Value)>> {
    let entries = entries?;
    let questions = input.as_object()?.get("questions")?.as_array()?;
    let mut out: Vec<(String, Value)> = Vec::new();
    for q in questions {
        let Some(raw) = q
            .as_object()
            .and_then(|o| o.get("question"))
            .and_then(|v| v.as_str())
        else {
            continue;
        };
        let Some(entry) = entries
            .iter()
            .find(|e| e.question == truncate_chars(raw.trim(), QUESTION_MAX_CHARS))
        else {
            continue;
        };
        if out.iter().any(|(k, _)| k == raw) {
            continue;
        }
        let value = match entry.answers.as_slice() {
            [one] => Value::String(one.clone()),
            many => Value::Array(many.iter().map(|s| Value::String(s.clone())).collect()),
        };
        out.push((raw.to_string(), value));
    }
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn entry(question: &str, header: &str, answers: &[&str]) -> AnswerEntry {
        AnswerEntry {
            question: question.into(),
            header: header.into(),
            answers: answers.iter().map(|s| s.to_string()).collect(),
        }
    }

    // ---- parse_questions ----

    /// 合法入参：字段逐项、trim、缺省值（header → ""、multiSelect → false、
    /// options → 空、description → ""）。
    #[test]
    fn parse_questions_valid_defaults_and_trim() {
        let qs = parse_questions(
            r#"{"questions":[
                {"header":"  环境  ","question":"  要查哪个环境的日志？  ",
                 "options":[{"label":" 国服生产（cn） ","description":"  国服生产环境  "},
                            {"label":"国际（global）"}]},
                {"question":"还要做什么？"}
            ]}"#,
        )
        .expect("合法入参应解析");
        assert_eq!(
            qs,
            vec![
                Question {
                    header: "环境".into(),
                    question: "要查哪个环境的日志？".into(),
                    multi_select: false,
                    options: vec![
                        QuestionOption {
                            label: "国服生产（cn）".into(),
                            description: "国服生产环境".into(),
                        },
                        QuestionOption {
                            label: "国际（global）".into(),
                            description: String::new(),
                        },
                    ],
                },
                Question {
                    header: String::new(),
                    question: "还要做什么？".into(),
                    multi_select: false,
                    options: Vec::new(),
                },
            ]
        );
        // multiSelect 显式 true。
        let qs = parse_questions(
            r#"{"questions":[{"question":"Q","multiSelect":true,"options":[{"label":"a"}]}]}"#,
        )
        .unwrap();
        assert!(qs[0].multi_select);
        // header 非字符串 / null → ""（不判负）。
        for odd in [
            r#"{"questions":[{"question":"Q","header":42}]}"#,
            r#"{"questions":[{"question":"Q","header":null}]}"#,
        ] {
            assert_eq!(parse_questions(odd).unwrap()[0].header, "", "{odd}");
        }
        // description 非字符串 / null → ""（不判负）。
        for odd in [
            r#"{"questions":[{"question":"Q","options":[{"label":"a","description":7}]}]}"#,
            r#"{"questions":[{"question":"Q","options":[{"label":"a","description":null}]}]}"#,
        ] {
            assert_eq!(
                parse_questions(odd).unwrap()[0].options[0].description,
                "",
                "{odd}"
            );
        }
    }

    /// 判负面：非 JSON / 顶层非对象 / questions 缺失或非数组 / 数量超限 /
    /// 类型错 / trim 后为空——整体 None（调用方降级通用审批）。
    #[test]
    fn parse_questions_rejects_malformed() {
        let bad = [
            // 非 JSON（超长被截断的 input 也落在这里）。
            "not json",
            r#"{"questions":[{"question":"Q"}"#,
            // 顶层非对象。
            r#"[{"question":"Q"}]"#,
            // questions 缺失 / 非数组 / 空数组。
            r#"{}"#,
            r#"{"questions":{"question":"Q"}}"#,
            r#"{"questions":[]}"#,
            // 题目条目非对象 / question 缺失 / 非字符串 / trim 后为空。
            r#"{"questions":["Q"]}"#,
            r#"{"questions":[{"header":"h"}]}"#,
            r#"{"questions":[{"question":42}]}"#,
            r#"{"questions":[{"question":"   "}]}"#,
            // multiSelect 存在但非 bool。
            r#"{"questions":[{"question":"Q","multiSelect":"yes"}]}"#,
            r#"{"questions":[{"question":"Q","multiSelect":null}]}"#,
            // options 存在但非数组。
            r#"{"questions":[{"question":"Q","options":"a"}]}"#,
            r#"{"questions":[{"question":"Q","options":null}]}"#,
            // 选项条目非对象 / label 缺失 / 非字符串 / trim 后为空。
            r#"{"questions":[{"question":"Q","options":["a"]}]}"#,
            r#"{"questions":[{"question":"Q","options":[{}]}]}"#,
            r#"{"questions":[{"question":"Q","options":[{"label":1}]}]}"#,
            r#"{"questions":[{"question":"Q","options":[{"label":"  "}]}]}"#,
            // 一题合规、另一题畸形 → 整体 None。
            r#"{"questions":[{"question":"ok"},{"question":""}]}"#,
        ];
        for b in bad {
            assert!(parse_questions(b).is_none(), "应判负: {b}");
        }
    }

    /// 数量上限边界：题数 8 合法、9 判负；选项 16 合法、17 判负。
    #[test]
    fn parse_questions_count_limits() {
        let mk = |n: usize| {
            let qs: Vec<Value> = (0..n)
                .map(|i| json!({"question": format!("Q{i}"), "options": [{"label": "a"}]}))
                .collect();
            json!({ "questions": qs }).to_string()
        };
        assert_eq!(parse_questions(&mk(8)).unwrap().len(), 8, "题数 8 合法");
        assert!(parse_questions(&mk(9)).is_none(), "题数 9 判负");

        let opts = |n: usize| -> Vec<Value> {
            (0..n).map(|i| json!({"label": format!("o{i}")})).collect()
        };
        let with =
            |n: usize| json!({"questions": [{"question": "Q", "options": opts(n)}]}).to_string();
        assert_eq!(
            parse_questions(&with(16)).unwrap()[0].options.len(),
            16,
            "选项 16 合法"
        );
        assert!(parse_questions(&with(17)).is_none(), "选项 17 判负");
        // options 空数组合法（纯自由输入题）。
        assert!(parse_questions(r#"{"questions":[{"question":"Q","options":[]}]}"#).is_some());
    }

    /// 超长字符串**截断**而不是判负（按 chars 计，不切字符）：question /
    /// header / label / description 四项；恰好等于上限不截断。
    #[test]
    fn parse_questions_truncates_overlong_strings() {
        let long_q = "题".repeat(QUESTION_MAX_CHARS + 5);
        let long_h = "h".repeat(HEADER_MAX_CHARS + 3);
        let long_l = "标".repeat(LABEL_MAX_CHARS + 1);
        let long_d = "d".repeat(DESCRIPTION_MAX_CHARS + 9);
        let input = json!({"questions": [{
            "header": long_h, "question": long_q,
            "options": [{"label": long_l, "description": long_d}],
        }]})
        .to_string();
        let q = &parse_questions(&input).expect("超长应截断而非判负")[0];
        assert_eq!(q.question.chars().count(), QUESTION_MAX_CHARS);
        assert_eq!(q.header.chars().count(), HEADER_MAX_CHARS);
        assert_eq!(q.options[0].label.chars().count(), LABEL_MAX_CHARS);
        assert_eq!(
            q.options[0].description.chars().count(),
            DESCRIPTION_MAX_CHARS
        );
        // 恰好等于上限：原样保留。
        let exact = json!({"questions": [{
            "question": "q".repeat(QUESTION_MAX_CHARS),
            "header": "h".repeat(HEADER_MAX_CHARS),
            "options": [{"label": "l".repeat(LABEL_MAX_CHARS), "description": "d".repeat(DESCRIPTION_MAX_CHARS)}],
        }]})
        .to_string();
        let q = &parse_questions(&exact).unwrap()[0];
        assert_eq!(q.question.chars().count(), QUESTION_MAX_CHARS);
        assert_eq!(q.header.chars().count(), HEADER_MAX_CHARS);
        assert_eq!(q.options[0].label.chars().count(), LABEL_MAX_CHARS);
        assert_eq!(
            q.options[0].description.chars().count(),
            DESCRIPTION_MAX_CHARS
        );
    }

    /// 帧上的序列化形态（网关出站 `questions` 条目）：键序
    /// `header, question, multiSelect, options`，option 键序 `label, description`
    /// （struct 声明序；`multiSelect` 是 camelCase 键）。
    #[test]
    fn question_serializes_in_contract_key_order() {
        let qs = parse_questions(
            r#"{"questions":[{"header":"环境","question":"Q","multiSelect":true,
                "options":[{"label":"a","description":"d"}]}]}"#,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_string(&qs).unwrap(),
            r#"[{"header":"环境","question":"Q","multiSelect":true,"options":[{"label":"a","description":"d"}]}]"#
        );
        // 空串字段照常输出（键不省略）。
        let qs = parse_questions(r#"{"questions":[{"question":"Q"}]}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&qs).unwrap(),
            r#"[{"header":"","question":"Q","multiSelect":false,"options":[]}]"#
        );
    }

    // ---- parse_answer_entries ----

    /// 合法入站答案：trim、去重保序、空 header 归一为空串。
    #[test]
    fn parse_answer_entries_valid_dedups_and_trims() {
        let v = json!([
            {"question": "  Q1  ", "header": "  环境  ", "answers": [" 国服生产（cn） ", "国际", "国服生产（cn）"]},
            {"question": "Q2", "answers": ["单测"]},
        ]);
        assert_eq!(
            parse_answer_entries(&v).unwrap(),
            vec![
                entry("Q1", "环境", &["国服生产（cn）", "国际"]),
                entry("Q2", "", &["单测"]),
            ]
        );
        // header trim 后为空 → 空串（编码时省略键）。
        let v = json!([{"question": "Q", "header": "   ", "answers": ["a"]}]);
        assert_eq!(parse_answer_entries(&v).unwrap()[0].header, "");
    }

    /// 判负面：非数组 / 空 / 超长 / 类型错 / trim 后为空 / 题面重复 / 字段超长。
    #[test]
    fn parse_answer_entries_rejects_malformed() {
        let bad = [
            json!(null),
            json!("x"),
            json!({}),
            json!([]),
            // 条目非对象。
            json!(["Q"]),
            // question 缺失 / 非字符串 / 空白。
            json!([{"answers": ["a"]}]),
            json!([{"question": 1, "answers": ["a"]}]),
            json!([{"question": " ", "answers": ["a"]}]),
            // header 存在但非字符串。
            json!([{"question": "Q", "header": 3, "answers": ["a"]}]),
            json!([{"question": "Q", "header": null, "answers": ["a"]}]),
            // answers 缺失 / 非数组 / 空。
            json!([{"question": "Q"}]),
            json!([{"question": "Q", "answers": "a"}]),
            json!([{"question": "Q", "answers": []}]),
            // 答案项非字符串 / 空白。
            json!([{"question": "Q", "answers": [1]}]),
            json!([{"question": "Q", "answers": ["  "]}]),
            // 题面重复。
            json!([{"question": "Q", "answers": ["a"]}, {"question": " Q ", "answers": ["b"]}]),
            // 字段超长（入站口径：判负，不截断）。
            json!([{"question": "q".repeat(QUESTION_MAX_CHARS + 1), "answers": ["a"]}]),
            json!([{"question": "Q", "header": "h".repeat(HEADER_MAX_CHARS + 1), "answers": ["a"]}]),
            json!([{"question": "Q", "answers": ["a".repeat(ANSWER_MAX_CHARS + 1)]}]),
        ];
        for b in bad {
            assert!(parse_answer_entries(&b).is_none(), "应判负: {b}");
        }
    }

    /// 数量与长度边界：条目 8 合法、9 判负；答案 16 合法、17 判负；各字段
    /// 恰好等于上限合法。
    #[test]
    fn parse_answer_entries_limits() {
        let entries = |n: usize| {
            json!((0..n)
                .map(|i| json!({"question": format!("Q{i}"), "answers": ["a"]}))
                .collect::<Vec<_>>())
        };
        assert_eq!(parse_answer_entries(&entries(8)).unwrap().len(), 8);
        assert!(parse_answer_entries(&entries(9)).is_none());

        let answers = |n: usize| json!((0..n).map(|i| format!("a{i}")).collect::<Vec<_>>());
        assert_eq!(
            parse_answer_entries(&json!([{"question": "Q", "answers": answers(16)}])).unwrap()[0]
                .answers
                .len(),
            16
        );
        assert!(
            parse_answer_entries(&json!([{"question": "Q", "answers": answers(17)}])).is_none()
        );

        let exact = json!([{
            "question": "q".repeat(QUESTION_MAX_CHARS),
            "header": "h".repeat(HEADER_MAX_CHARS),
            "answers": ["a".repeat(ANSWER_MAX_CHARS)],
        }]);
        let got = parse_answer_entries(&exact).expect("恰好等于上限合法");
        assert_eq!(got[0].question.chars().count(), QUESTION_MAX_CHARS);
        assert_eq!(got[0].header.chars().count(), HEADER_MAX_CHARS);
        assert_eq!(got[0].answers[0].chars().count(), ANSWER_MAX_CHARS);
    }

    // ---- answer_summary ----

    /// 单条目：只出答案（「、」连接）；多条目：`题头=答案`（header 优先）
    /// 以「；」连接；空集合 → 空串。
    #[test]
    fn answer_summary_single_and_multi() {
        assert_eq!(
            answer_summary(&[entry("Q", "环境", &["国服生产（cn）"])]),
            "国服生产（cn）"
        );
        assert_eq!(
            answer_summary(&[entry("Q", "环境", &["单测", "性能回归"])]),
            "单测、性能回归"
        );
        assert_eq!(
            answer_summary(&[
                entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
                entry("检查项", "", &["单测", "性能回归"]),
            ]),
            "环境=国服生产（cn）；检查项=单测、性能回归"
        );
        assert_eq!(answer_summary(&[]), "");
    }

    // ---- encode / parse answer text ----

    /// `ask:` 文本逐字节形态：外层只有键 `a`，条目键序 `question, header,
    /// answers`，`header` 为空省略键，紧凑输出、中文与全角标点不转义。
    #[test]
    fn encode_answer_text_byte_level() {
        assert_eq!(
            encode_answer_text(&[entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"],)]),
            r#"ask:{"a":[{"question":"要查哪个环境的日志？","header":"环境","answers":["国服生产（cn）"]}]}"#
        );
        assert_eq!(
            encode_answer_text(&[entry("Q", "", &["a", "b"])]),
            r#"ask:{"a":[{"question":"Q","answers":["a","b"]}]}"#
        );
        assert_eq!(
            encode_answer_text(&[
                entry("Q1", "环境", &["国服生产（cn）"]),
                entry("Q2", "", &["单测", "性能回归"]),
            ]),
            r#"ask:{"a":[{"question":"Q1","header":"环境","answers":["国服生产（cn）"]},{"question":"Q2","answers":["单测","性能回归"]}]}"#
        );
        // 需要转义的字符按 serde_json 默认规则处理（引号 / 反斜杠 / 控制字符）。
        assert_eq!(
            encode_answer_text(&[entry("Q", "", &["说\"hi\"\n\\path\ttab"])]),
            r#"ask:{"a":[{"question":"Q","answers":["说\"hi\"\n\\path\ttab"]}]}"#
        );
    }

    /// encode → parse 往返恒等；parse 只认 encode 的形态。
    #[test]
    fn answer_text_roundtrip() {
        let entries = vec![
            entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
            entry("检查项", "", &["单测", "性能回归"]),
            entry("带 \"引号\" 与 \\ 反斜杠", "转义", &["line1\nline2"]),
        ];
        assert_eq!(
            parse_answer_text(&encode_answer_text(&entries)),
            Some(entries)
        );
    }

    /// [`parse_answer_text`] 只认 `ask:` + `{` + `{"a":[…]}`：既有的
    /// `ask:<选项>` 回调形态（含选项文本以 `{` 开头）与非结构化文本一律 None
    /// （调用方回落既有分支）。
    #[test]
    fn parse_answer_text_only_accepts_encoded_shape() {
        for text in [
            "",
            "y",
            "ask:",
            "ask:先做数据库迁移",
            // `{` 开头但不是 JSON（选项文本恰好以花括号起头）。
            "ask:{not json}",
            // 合法 JSON 但不是对象 / 没有 a / a 不是数组 / a 不合规。
            "ask:[1]",
            "ask:{}",
            r#"ask:{"b":[]}"#,
            r#"ask:{"a":{}}"#,
            r#"ask:{"a":[]}"#,
            r#"ask:{"a":[{"question":"Q"}]}"#,
            // 没有 `{"a":[…]}` 包装：顶层直接是合法的 answers 数组也不是 encode 形态。
            r#"ask:[{"question":"Q","answers":["a"]}]"#,
            r#"ask:{"question":"Q","answers":["a"]}"#,
            // `ask:` 与 `{` 之间夹空白：JSON 解析器容忍前导空白、内容也合法，但不是
            // encode 的形态——只有「`{` 开头」这道形状判定能拦住它。
            r#"ask: {"a":[{"question":"Q","answers":["a"]}]}"#,
        ] {
            assert!(parse_answer_text(text).is_none(), "不应识别: {text:?}");
        }
        // 合法形态：尾部空白可被 JSON 解析器容忍。
        assert_eq!(
            parse_answer_text(r#"ask:{"a":[{"question":"Q","answers":["a"]}]}  "#),
            Some(vec![entry("Q", "", &["a"])])
        );
    }

    // ---- updated_input_answers ----

    fn auq_input() -> Value {
        json!({"questions": [
            {"header": "环境", "question": "要查哪个环境的日志？", "multiSelect": false,
             "options": [{"label": "国服生产（cn）", "description": "国服生产环境"}]},
            {"header": "检查项", "question": "跑哪些检查？", "multiSelect": true,
             "options": [{"label": "单测"}, {"label": "性能回归"}]},
            {"header": "备注", "question": "还有什么要补充？", "options": []},
        ], "metadata": {"x": 1}})
    }

    /// 回填形态：键 = input 里的题面**原文**、序 = input.questions 的顺序
    /// （与条目给出的顺序无关）；单答案是字符串、多答案是字符串数组；未答
    /// 的题不出现。
    #[test]
    fn updated_input_answers_shapes_and_order() {
        // 条目顺序故意与 input 相反；未答第三题。
        let entries = vec![
            entry("跑哪些检查？", "检查项", &["单测", "性能回归"]),
            entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
        ];
        assert_eq!(
            updated_input_answers(&auq_input(), Some(&entries)),
            Some(vec![
                (
                    "要查哪个环境的日志？".to_string(),
                    Value::String("国服生产（cn）".to_string())
                ),
                (
                    "跑哪些检查？".to_string(),
                    Value::Array(vec![
                        Value::String("单测".to_string()),
                        Value::String("性能回归".to_string()),
                    ])
                ),
            ])
        );
        // 只答第三题（自由输入）：只出现第三题。
        let one = vec![entry("还有什么要补充？", "", &["没有了"])];
        assert_eq!(
            updated_input_answers(&auq_input(), Some(&one)),
            Some(vec![(
                "还有什么要补充？".to_string(),
                Value::String("没有了".to_string())
            )])
        );
    }

    /// 回填判负面：没命中 / entries 为 None 或空 / input 非对象 / questions
    /// 非数组 → None。
    #[test]
    fn updated_input_answers_none_cases() {
        let entries = vec![entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"])];
        assert!(
            updated_input_answers(&auq_input(), None).is_none(),
            "entries=None"
        );
        assert!(
            updated_input_answers(&auq_input(), Some(&[])).is_none(),
            "空条目"
        );
        // 题面对不上（答非所问）。
        let off = vec![entry("别的题", "", &["a"])];
        assert!(updated_input_answers(&auq_input(), Some(&off)).is_none());
        assert!(
            updated_input_answers(&json!({}), Some(&entries)).is_none(),
            "无 questions"
        );
        assert!(updated_input_answers(&json!({"questions": "x"}), Some(&entries)).is_none());
        assert!(updated_input_answers(&json!("str"), Some(&entries)).is_none());
        // questions 条目里 question 非字符串：跳过（不 panic）。
        assert!(
            updated_input_answers(&json!({"questions": [1, {"question": 2}]}), Some(&entries))
                .is_none()
        );
    }

    /// 题面匹配用 trim 后的值（两侧同口径），键保留 input 原文；**原文完全
    /// 相同**的键只出一次（JSON 对象不能有重复键），原文不同的题各自成键。
    #[test]
    fn updated_input_answers_matches_trimmed_and_dedups_keys() {
        let entries = vec![entry("Q", "", &["a"])];
        // input 题面带首尾空白：仍能匹配（trim 后比较），键是原文。
        let input = json!({"questions": [{"question": "  Q  "}]});
        assert_eq!(
            updated_input_answers(&input, Some(&entries)),
            Some(vec![("  Q  ".to_string(), Value::String("a".to_string()))]),
            "键 = input 里的题面原文（不 trim）"
        );
        // 原文完全相同的多题：只出一次。
        let input = json!({"questions": [{"question": "Q"}, {"question": "Q"}]});
        assert_eq!(
            updated_input_answers(&input, Some(&entries)),
            Some(vec![("Q".to_string(), Value::String("a".to_string()))]),
            "同一原文键只出一次"
        );
        // 原文不同（仅空白差异）的题：各自成键（Claude Code 按原文取答案）。
        let input = json!({"questions": [{"question": "Q"}, {"question": " Q "}]});
        assert_eq!(
            updated_input_answers(&input, Some(&entries)),
            Some(vec![
                ("Q".to_string(), Value::String("a".to_string())),
                (" Q ".to_string(), Value::String("a".to_string())),
            ]),
            "原文不同的题各自成键"
        );
    }

    /// D2（v1.47 顺车）：出站对超长题面**截断**（`parse_questions` 口径），
    /// 浏览器提交的 `question` 是截断版——匹配按**截断后**比较仍命中（修复前
    /// 按原文匹配必失，"已回答"静默降级"拒绝+文本"）；键仍写 input 原文。
    #[test]
    fn updated_input_answers_matches_truncated_question_key_keeps_original() {
        let original = format!("{}超长尾部", "题".repeat(QUESTION_MAX_CHARS));
        let input = json!({"questions": [{"question": original}]});
        let entries = vec![entry(&"题".repeat(QUESTION_MAX_CHARS), "", &["a"])];
        let got = updated_input_answers(&input, Some(&entries)).expect("截断题面应命中");
        assert_eq!(
            got,
            vec![(original.clone(), Value::String("a".to_string()))],
            "键 = input 原文（未截断的完整题面）"
        );
        assert_eq!(got[0].0.chars().count(), QUESTION_MAX_CHARS + 4);
        // 恰好等于上限不截断：原样命中（边界不变）。
        let exact = json!({"questions": [{"question": "q".repeat(QUESTION_MAX_CHARS)}]});
        let entries = vec![entry(&"q".repeat(QUESTION_MAX_CHARS), "", &["b"])];
        assert_eq!(
            updated_input_answers(&exact, Some(&entries)),
            Some(vec![(
                "q".repeat(QUESTION_MAX_CHARS),
                Value::String("b".to_string())
            )])
        );
    }

    /// 前缀字面量锚定既有飞书问题卡分支的模型可见文案（`parse_reply` 的
    /// `ask:<选项>` 分支），两处不得漂移。
    #[test]
    fn user_choice_prefix_matches_legacy_ask_branch() {
        assert_eq!(USER_CHOICE_PREFIX, "用户选择：");
        let r = crate::permission::parse_reply("ask:先做数据库迁移");
        assert_eq!(r.message.as_deref(), Some("用户选择：先做数据库迁移"));
        assert_eq!(QUESTION_TOOL, "AskUserQuestion");
    }
}
