//! agent 子进程策略（跨后端共享的唯一事实来源）。
//!
//! 背景（v1.18 review 设计项）：CLI 路径（`spawn_cli_backend` 的
//! `env_clear` + 透传）与 ACP 路径（`/usr/bin/env -i NAME=value ...` argv
//! 注入）此前各自维护一份 env 白名单与值校验——v8 H2 的教训正是「同一防线
//! 修了旧路径漏了新路径」。两路径从此模块取同一份清单与校验。
//!
//! 行长上限（CLI 8MB/64KB）**不在此列**：ACP 路径的 stdout/stderr 由 SDK
//! `connect_with` 自持（无注入点，v8 M2 已评估并文档化），统一需上游配合。

/// 运行 agent 子进程所需的最小环境变量集（S-2 消毒后仅透传这些；各 backend
/// 的凭据类 key 由调用方经 `passthrough_env` / ACP 命令前导另行声明）。
/// v1.21 review：补网络代理与证书链——企业网/本机代理（HTTPS_PROXY 等）部署
/// 下缺这些键时 agent 静默无法联网，错误表现为笼统的连接失败。
/// v1.22：代理族键（HTTP_PROXY…NO_PROXY 及小写）须同门同命——任一键值未过
/// [`env_value_safe`] 时调用方应整族跳过，避免「有代理无排除」半注入态把
/// 回环流量强推进代理（真机 502 根因，见 [`env_value_safe`] 文档）。清单见
/// [`PROXY_FAMILY_KEYS`]。
pub const AGENT_RUNTIME_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    "TMPDIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
];

/// 代理族键（HTTP_PROXY…NO_PROXY 及小写共 8 键）：与 [`AGENT_RUNTIME_ENV`]
/// 的代理段同址单一事实源（v1.62.0 前由调用方 acp.rs 手抄本地副本 + 测试漂
/// 移钉提醒，契约与清单分址正是 v1.61.0 fate-binding 缺口的成因形态）。消费
/// 方 `sanitized_agent_command`（acp.rs 消毒循环）按「同门同命」契约消费：
/// 族内任一键值未过 [`env_value_safe`] 即整族跳过（fate-binding 归调用方，
/// 见 [`env_value_safe`] 文档）。清单漂移由两侧钉测试看护（本模块
/// `proxy_family_keys_subset_of_runtime_env` 与 acp.rs
/// `proxy_family_all_safe_injects_and_keys_pinned`）。
pub const PROXY_FAMILY_KEYS: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// env 值安全性：ACP 路径把 `NAME=value` 作为 argv 注入 `/usr/bin/env`，值含
/// 空白/引号/特殊字符会拆参改变 spawn 行为（甚至注入额外参数）——不安全值
/// 跳过注入并告警（调用方负责）。CLI 路径经 `Command::env` 注入无此约束，
/// 但复用同一校验可避免两边语义分叉。
///
/// v1.22 修复（真机 502 根因）：NO_PROXY/no_proxy 的原生形态是**逗号分隔的
/// host/IP 列表**（宿主常见 `127.0.0.1,localhost,::1`），旧字符集拒逗号导致
/// ACP 路径「https_proxy 照注、NO_PROXY 丢弃」的半注入态——agent 对回环
/// gateway（ANTHROPIC_BASE_URL=http://127.0.0.1:*）的请求被强推入代理断流。
/// 故新增 [`host_list_shape`] 形态门放行逗号。威胁模型论证：ACP 命令串经
/// `shell_words::split`（POSIX 引用规则，特殊字符仅空白/`'`/`"`/`\`/行首
/// `#`，无 glob、无 `$` 展开）切分后直接 exec argv，`/usr/bin/env` 再对每个
/// 赋值 putenv 原样落盘——逗号两层均无拆参/展开语义；列表段内字符（主机名/
/// IPv4/IPv6/端口/CIDR/通配符）全部 argv 惰性，元字符（空白/引号/`;`/`#`/
/// `$` 等）照拒。本函数 value-only、键无关，形态门对一切白名单键生效——
/// 可接受：host 列表形态对任意键都不构成 argv 危害，而按键放行需调用方
/// （acp.rs 消毒循环）跨键配合。
///
/// 代理族键（http(s)_proxy / ALL_PROXY / NO_PROXY / no_proxy）须**同门同命**：
/// 任一键值被拒时调用方应整族跳过并 warn，不得产生「有代理无排除」半注入态
/// （把回环流量强推进代理）。该 fate-binding 是跨键决策，归调用方（acp.rs
/// 消毒循环）职责；本模块只锚定逐键判定。
pub fn env_value_safe(v: &str) -> bool {
    if v.is_empty() {
        return false;
    }
    if host_list_shape(v) {
        return true;
    }
    v.chars()
        .all(|c| c.is_ascii_alphanumeric() || "._/:=+-@[]".contains(c))
}

/// host/IP 列表形态（NO_PROXY/no_proxy 原生语法）：逗号分隔、段非空、段内
/// 仅 argv 惰性字符——主机名标签（字母数字/`.`/`-`/`_`）、IPv4（`.`）、IPv6
///（`:`/`[`/`]`）、端口（`:`）、CIDR 段（`/`）、通配符（`*`，bare `*` 与
/// `*.corp.com` 均为现实部署形态；exec argv 层无 shell glob）。除 `*` 外均
/// 已在原字符集内，即本门唯一新放行的是逗号（及其列表结构约束）。
fn host_list_shape(v: &str) -> bool {
    v.split(',').all(|seg| {
        !seg.is_empty()
            && seg
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "._-:/[]*".contains(c))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_env_covers_process_basics() {
        // 与旧两处白名单逐项一致（漂移即测试失败）。
        for key in [
            "PATH",
            "HOME",
            "USER",
            "LOGNAME",
            "LANG",
            "LC_ALL",
            "LC_CTYPE",
            "TZ",
            "TMPDIR",
            "HTTPS_PROXY",
            "SSL_CERT_FILE",
        ] {
            assert!(AGENT_RUNTIME_ENV.contains(&key), "缺 {key}");
        }
        assert_eq!(
            AGENT_RUNTIME_ENV.len(),
            19,
            "白名单应恰好 19 项（9 基础 + 10 网络/证书）"
        );
    }

    /// 包含钉：代理族 8 键（[`PROXY_FAMILY_KEYS`]）须全部落在
    /// [`AGENT_RUNTIME_ENV`] 内——上提后契约与清单同址，任何一侧增删代理键
    /// 漂移即此处红（对齐 `runtime_env_covers_process_basics` 的断言形态）。
    #[test]
    fn proxy_family_keys_subset_of_runtime_env() {
        assert_eq!(
            PROXY_FAMILY_KEYS.len(),
            8,
            "代理族应恰好 8 键（4 大写 + 4 小写）"
        );
        for key in PROXY_FAMILY_KEYS {
            assert!(
                AGENT_RUNTIME_ENV.contains(key),
                "代理键 {key} 应在 AGENT_RUNTIME_ENV"
            );
        }
    }

    #[test]
    fn env_value_safe_rejects_argv_hazards() {
        assert!(env_value_safe("/usr/local/bin"));
        assert!(env_value_safe("en_US.UTF-8"));
        assert!(env_value_safe("glm-5.3[1M]"));
        assert!(!env_value_safe(""), "空值不安全");
        assert!(!env_value_safe("a b"), "空白拆参");
        assert!(!env_value_safe("a;b"), "shell 元字符");
        assert!(!env_value_safe("$(x)"), "命令替换");
        assert!(!env_value_safe("a'b"), "引号");
    }

    /// v1.22：NO_PROXY 原生形态（逗号分隔 host/IP 列表）应放行——真机 502
    /// 根因值即 `127.0.0.1,localhost,::1`，旧字符集拒逗号导致半注入态。
    #[test]
    fn env_value_safe_accepts_comma_separated_host_list() {
        assert!(env_value_safe("127.0.0.1,localhost,::1"), "生产宿主形态");
        assert!(env_value_safe("localhost"), "单 host（无逗号回归锚点）");
        assert!(env_value_safe("::1"), "裸 IPv6（原集合本就放行）");
        assert!(
            env_value_safe(".corp.example.com,host-1"),
            "域后缀 + 主机名"
        );
        assert!(env_value_safe("10.0.0.0/8,.corp.example.com"), "CIDR 段");
        assert!(env_value_safe("*.corp.example.com,localhost"), "通配符域");
        assert!(env_value_safe("*"), "bare 通配（exec 层无 shell glob）");
        assert!(
            env_value_safe("[::1]:8080,localhost:8080"),
            "带括号 IPv6/端口"
        );
    }

    /// 形态门不是元字符走私通道：段内出现 argv 危害字符、或段为空，一律照拒。
    #[test]
    fn env_value_safe_host_list_still_rejects_argv_hazards() {
        assert!(!env_value_safe("a,b c"), "空白拆参");
        assert!(!env_value_safe("a,b;c"), "shell 元字符");
        assert!(!env_value_safe("a,'b',c"), "引号破形");
        assert!(!env_value_safe("a,$(x)"), "命令替换");
        assert!(!env_value_safe("a#b,c"), "注释截断");
        assert!(!env_value_safe("a,b,"), "尾空段");
        assert!(!env_value_safe(",a,b"), "首空段");
        assert!(!env_value_safe("a,,b"), "中空段");
        assert!(!env_value_safe(","), "纯逗号");
    }

    /// 半注入态锚定：代理族键同门同过——生产 502 场景（https_proxy 已注 +
    /// 逗号 NO_PROXY 被拒）修复后两键判定一致，必然同时注入。反向锚点：值
    /// 确含 argv 危害字符时（如手写带空格的 NO_PROXY）门仍拒，此时调用方
    /// （acp.rs 消毒循环）须整族跳过并 warn——fate-binding 归调用方，本模块
    /// 只锚定逐键判定输入。
    #[test]
    fn proxy_family_gate_is_consistent_for_comma_no_proxy() {
        for proxy_val in [
            "http://127.0.0.1:7897",
            "http://proxy.corp.example.com:3128",
        ] {
            assert!(env_value_safe(proxy_val), "代理值应过闸: {proxy_val}");
        }
        for no_proxy_val in ["127.0.0.1,localhost,::1", ".corp.example.com"] {
            assert!(
                env_value_safe(no_proxy_val),
                "NO_PROXY 值应过闸: {no_proxy_val}"
            );
        }
        assert!(
            !env_value_safe("127.0.0.1, localhost"),
            "带空格手写 NO_PROXY 仍拒（调用方须整族跳过）"
        );
    }
}
