#!/usr/bin/env bash
# ============================================================================
# check_docs.sh —— 文档单一事实源断言（历史债务批 B2 · 任务 3）
#
# 历史上三次文档漂移：ARCHITECTURE 写 schema v9 实为更高、README 写旧版本、
# CLAUDE.md 指向旧 review 轮次。本脚本把「文档声称的当前值」与代码/目录里的
# 事实源对齐，漂移时失败信息直接给出 文件:行号 + 原句。
#
# 断言规则（事实源 → 被检文档）：
#   1. schema 版本：crates/store/src/schema.rs 的 SCHEMA_VERSION
#      ← README.md 与 docs/ARCHITECTURE.md 中的 `schema vN`
#      - 所有出现的 vN 必须 ≤ SCHEMA_VERSION（历史指称允许，如「v12 起」）；
#      - 「当前指称」必须 == SCHEMA_VERSION，取「当前指称」的机读形态为三类：
#        a) `v<n>→v<m>` 迁移区间终点 m（描述完整迁移链，终点=当前）；
#        b) `存储（schema vN`（§5 小节标题形态）；
#        c) 同行含 `schema vN` 且含「线性迁移 / 当前 / curr」。
#        取舍说明：自然语言里「当前」语义难以穷尽，以上三类覆盖本仓文档实际
#        使用过的全部「当前」写法；判不准的一律按「历史指称 ≤」放行，宁漏勿误杀。
#   2. review 轮次：docs/ 下最大编号的 CODE_REVIEW_vN.md（只看 docs/ 根，
#      docs/internal/ 是历史归档）
#      ← CLAUDE.md 同行含 CODE_REVIEW 且含「当前」的 vN；
#      ← README.md 同行含「最新一轮」的 CODE_REVIEW_vN；
#      ← Cargo.toml 注释里 code[-_ ]review 形态的 vN（历史指称，允许 ≤ 最大
#        编号；引用 docs/ 不存在的轮次——修复批注释先于文档落盘/文档漏归档——
#        在此拦截）。
#   3. 版本号：Cargo.toml [workspace.package] version
#      ← README.md「当前版本 / 当前 release / 当前稳定版」后的 vX.Y.Z。
#        取舍说明：本仓 README 的既定写法是「以 CHANGELOG.md 最新版本为准」
#        （不落具体数字，天然防漂移）——本规则只在 README 真写出数字时才生效。
#   4. 网关限流档位不变量：relay src/lib.rs 的 GATEWAY_RATE_MAX_FRAMES 与其
#      const 断言乘数（跨 crate 镜像字面量）
#      ← crates/web/src/e2e.rs 的 MAX_KEYS_TOTAL 与 crates/core/src/card_session.rs
#        的 CARD_THROTTLE 毫秒数。relay 不依赖 web/core crate，档位下限不变量
#        在 relay 里只能字面量钉死——断言乘数 ≠ 事实源提取值、或档位 < 密钥
#        全表 × 流式帧率 × 断言并发数均判红（v1.42 掐断网关 / v1.44 漏重估，
#        同型两犯的根因防护；换算口径见 relay GATEWAY_RATE_MAX_FRAMES doc）。
#
# 依赖：bash + grep/sed/awk（macOS Bash 3.2 与 GNU 均可，无额外依赖）。
# CI：.github/workflows/ci.yml 的 docs job；本地：bash scripts/check_docs.sh
# ============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
# 字节语义统一（多字节中文字面量按字面字节匹配，跨 BSD/GNU 行为一致）。
export LC_ALL=C

fail=0
err() {
    printf '✗ %s\n' "$1" >&2
    fail=$((fail + 1))
}

# ---------------------------------------------------------------------------
# 事实源提取
# ---------------------------------------------------------------------------
SCHEMA=$(sed -n 's/^pub const SCHEMA_VERSION: i64 = \([0-9][0-9]*\);.*/\1/p' \
    crates/store/src/schema.rs | head -n 1)
if [ -z "$SCHEMA" ]; then
    err "crates/store/src/schema.rs: 提取不到 SCHEMA_VERSION（pub const SCHEMA_VERSION: i64 = N;）"
fi

VERSION=$(awk '
    /^\[workspace\.package\]$/ { in_ws = 1; next }
    in_ws && /^version[[:space:]]*=/ {
        sub(/^version[[:space:]]*=[[:space:]]*"/, "")
        sub(/".*$/, "")
        print
        exit
    }' Cargo.toml)
if [ -z "$VERSION" ]; then
    err "Cargo.toml: 提取不到 [workspace.package] 的 version"
fi

MAX_REVIEW=0
for p in docs/CODE_REVIEW_v*.md; do
    [ -e "$p" ] || continue
    b=${p##*/}
    n=${b#CODE_REVIEW_v}
    n=${n%.md}
    case $n in
    '' | *[!0-9]*) continue ;;
    esac
    if [ "$n" -gt "$MAX_REVIEW" ]; then MAX_REVIEW=$n; fi
done
if [ "$MAX_REVIEW" -eq 0 ]; then
    err "docs/: 找不到任何 CODE_REVIEW_vN.md（无法确定当前 review 轮次）"
fi

# ---------------------------------------------------------------------------
# 规则 1：schema vN（README.md + docs/ARCHITECTURE.md）
# ---------------------------------------------------------------------------
# 用法：check_line_le <文件> <行号> <原句> —— 句内每个 schema vN 都须 ≤ SCHEMA。
check_line_le() {
    f=$1 no=$2 line=$3
    # grep -o 一次枚举句内全部指称（免手工剥离循环——指称不一定在行尾）。
    # `|| true`：无匹配时 grep 退出 1，pipefail + set -e 会误杀脚本（这是合法的
    # 「本行无 schema 指称」）。
    nums=$(printf '%s' "$line" | grep -oE 'schema v[0-9]+' | sed -E 's/^schema v//' || true)
    for n in $nums; do
        if [ "$n" -gt "$SCHEMA" ]; then
            err "$f:$no 文档指称 schema v$n 超过实际 SCHEMA_VERSION=$SCHEMA：$line"
        fi
    done
}

check_schema_file() {
    f=$1
    # grep -n ''：全行编号（lineno:content），按首个冒号切分（内容可再含冒号）。
    while IFS= read -r numbered; do
        no=${numbered%%:*}
        line=${numbered#*:}

        # 历史指称：≤ 实际版本。
        check_line_le "$f" "$no" "$line"

        # 当前指称 a：v<n>→v<m> 迁移区间终点。
        if printf '%s' "$line" | grep -qE 'v[0-9]+→v[0-9]+'; then
            m=$(printf '%s' "$line" | sed -E 's/.*v[0-9]+→v([0-9]+).*/\1/')
            if [ "$m" != "$SCHEMA" ]; then
                err "$f:$no 迁移区间终点 v$m ≠ 实际 SCHEMA_VERSION=$SCHEMA：$line"
            fi
        fi

        # 当前指称 b：存储（schema vN）小节标题。
        if printf '%s' "$line" | grep -q '存储（schema v'; then
            n=$(printf '%s' "$line" | sed -E 's/.*存储（schema v([0-9]+).*/\1/')
            if [ "$n" != "$SCHEMA" ]; then
                err "$f:$no 存储小节标题 schema v$n ≠ 实际 SCHEMA_VERSION=$SCHEMA：$line"
            fi
        fi

        # 当前指称 c：同行含 schema vN 且含「线性迁移 / 当前 / curr」。
        # 排除区间形态 `schema v<n>→v<m>`——区间起点 v<n> 是历史值（终点已由
        # 规则 a 单独校验），否则会被本规则误判为「当前指称」。
        if printf '%s' "$line" | grep -qE 'schema v[0-9]+' &&
            ! printf '%s' "$line" | grep -qE 'schema v[0-9]+→' &&
            printf '%s' "$line" | grep -qE '线性迁移|当前|curr'; then
            n=$(printf '%s' "$line" | sed -E 's/.*schema v([0-9]+).*/\1/')
            if [ "$n" != "$SCHEMA" ]; then
                err "$f:$no 「当前 schema」指称 v$n ≠ 实际 SCHEMA_VERSION=$SCHEMA：$line"
            fi
        fi
    done < <(grep -n '' "$f")
}

check_schema_file README.md
check_schema_file docs/ARCHITECTURE.md

# ---------------------------------------------------------------------------
# 规则 2：review 轮次（CLAUDE.md「当前」+ README.md「最新一轮」）
# ---------------------------------------------------------------------------
while IFS= read -r numbered; do
    no=${numbered%%:*}
    line=${numbered#*:}
    if printf '%s' "$line" | grep -q 'CODE_REVIEW' &&
        printf '%s' "$line" | grep -q '当前'; then
        n=$(printf '%s' "$line" | sed -E 's/.*[^0-9]v([0-9]+).*/\1/')
        if [ "$n" != "$MAX_REVIEW" ]; then
            err "CLAUDE.md:$no 「当前」review 轮次 v$n ≠ docs/ 下最大编号 CODE_REVIEW_v$MAX_REVIEW.md：$line"
        fi
    fi
done < <(grep -n '' CLAUDE.md)

while IFS= read -r numbered; do
    no=${numbered%%:*}
    line=${numbered#*:}
    if printf '%s' "$line" | grep -q '最新一轮' &&
        printf '%s' "$line" | grep -qE 'CODE_REVIEW_v[0-9]+'; then
        n=$(printf '%s' "$line" | sed -E 's/.*CODE_REVIEW_v([0-9]+).*/\1/')
        if [ "$n" != "$MAX_REVIEW" ]; then
            err "README.md:$no 「最新一轮」指向 CODE_REVIEW_v$n ≠ docs/ 下最大编号 CODE_REVIEW_v$MAX_REVIEW.md：$line"
        fi
    fi
done < <(grep -n '' README.md)

# Cargo.toml 注释的轮次指称是历史归属（该依赖出自哪轮修复批），允许 ≤ 最大编号
# ——与 CLAUDE.md/README 的「当前指称」不同，不要求 == MAX_REVIEW。大小写与
# 连字符/下划线变体一并覆盖（仓库现有两种写法：CODE_REVIEW_v13、code-review v13）。
while IFS= read -r numbered; do
    no=${numbered%%:*}
    line=${numbered#*:}
    # `|| true`：无匹配时 grep 退出 1，pipefail + set -e 会误杀（合法的「本行无指称」）。
    # grep -o 逐匹配一行，再对每行取末尾 vN 的数字——不能把匹配串交给 for 分词：
    # `code-review v13` 含空格，按 IFS 拆开后前缀词会被 ${ref##*[Vv]} 剥成垃圾。
    nums=$(printf '%s' "$line" | grep -oiE 'code[-_ ]review[-_ ]?v[0-9]+' \
        | sed -E 's/.*[Vv]//' || true)
    for n in $nums; do
        if [ "$n" -gt "$MAX_REVIEW" ]; then
            err "Cargo.toml:$no 注释引用 code-review v$n 超过 docs/ 下最大编号 CODE_REVIEW_v$MAX_REVIEW.md（轮次文档未落盘？）：$line"
        fi
    done
done < <(grep -n '' Cargo.toml)

# ---------------------------------------------------------------------------
# 规则 3：README「当前版本 vX.Y.Z」= Cargo.toml [workspace.package] version
# ---------------------------------------------------------------------------
while IFS= read -r numbered; do
    no=${numbered%%:*}
    line=${numbered#*:}
    if printf '%s' "$line" | grep -qE '当前(版本|release|稳定版)' &&
        printf '%s' "$line" | grep -qE 'v[0-9]+\.[0-9]+\.[0-9]+'; then
        v=$(printf '%s' "$line" | sed -E 's/.*v([0-9]+\.[0-9]+\.[0-9]+).*/\1/')
        if [ "$v" != "$VERSION" ]; then
            err "README.md:$no 「当前版本」写 v$v ≠ Cargo.toml workspace version $VERSION：$line"
        fi
    fi
done < <(grep -n '' README.md)

# ---------------------------------------------------------------------------
# 规则 4：网关限流档位不变量（relay GATEWAY_RATE_MAX_FRAMES ← web/core 事实源）
# ---------------------------------------------------------------------------
MAX_KEYS_TOTAL=$(sed -n 's/^pub(crate) const MAX_KEYS_TOTAL: usize = \([0-9][0-9]*\);.*/\1/p' \
    crates/web/src/e2e.rs | head -n 1)
if [ -z "$MAX_KEYS_TOTAL" ]; then
    err "crates/web/src/e2e.rs: 提取不到 MAX_KEYS_TOTAL（pub(crate) const MAX_KEYS_TOTAL: usize = N;）"
fi

CARD_THROTTLE_MS=$(sed -n 's/^const CARD_THROTTLE: Duration = Duration::from_millis(\([0-9][0-9]*\));.*/\1/p' \
    crates/core/src/card_session.rs | head -n 1)
if [ -z "$CARD_THROTTLE_MS" ]; then
    err "crates/core/src/card_session.rs: 提取不到 CARD_THROTTLE（const CARD_THROTTLE: Duration = Duration::from_millis(N);）"
fi

GATEWAY_TIER=$(sed -n 's/^const GATEWAY_RATE_MAX_FRAMES: usize = \([0-9][0-9]*\);.*/\1/p' \
    crates/relay/src/lib.rs | head -n 1)
if [ -z "$GATEWAY_TIER" ]; then
    err "crates/relay/src/lib.rs: 提取不到 GATEWAY_RATE_MAX_FRAMES（const GATEWAY_RATE_MAX_FRAMES: usize = N;）"
fi

# 限流窗口（relay RATE_WINDOW，事实源 lib.rs 单文件——webauthn.rs 另有同名 60s
# 常量，sed 限定文件即无歧义）。
RATE_WINDOW_SECS=$(sed -n 's/^const RATE_WINDOW: Duration = Duration::from_secs(\([0-9][0-9]*\));.*/\1/p' \
    crates/relay/src/lib.rs | head -n 1)
if [ -z "$RATE_WINDOW_SECS" ]; then
    err "crates/relay/src/lib.rs: 提取不到 RATE_WINDOW（const RATE_WINDOW: Duration = Duration::from_secs(N);）"
fi
RATE_WINDOW_MS=$((RATE_WINDOW_SECS * 1000))

# relay const 断言行：`GATEWAY_RATE_MAX_FRAMES >= K * F * C`——K（密钥全表）/
# F（流式帧率）是从 web/core 镜像来的乘数字面量，C（双并发）是只存在于该行
# 的建模常数。`|| true`：无匹配时 grep 退出 1，pipefail + set -e 会误杀脚本
# （「断言行缺失」是漂移，下方单独报错而非直接死）。
TIER_ASSERT=$(grep -n 'GATEWAY_RATE_MAX_FRAMES >= ' crates/relay/src/lib.rs | head -n 1 || true)
tier_no=${TIER_ASSERT%%:*}
tier_line=${TIER_ASSERT#*:}
tier_mults=$(printf '%s' "$tier_line" | sed -n 's/.*GATEWAY_RATE_MAX_FRAMES >= \([0-9][0-9]*\) \* \([0-9][0-9]*\) \* \([0-9][0-9]*\).*/\1 \2 \3/p')
if [ -z "$tier_mults" ]; then
    err "crates/relay/src/lib.rs: 提取不到档位下限 const 断言的三个乘数（GATEWAY_RATE_MAX_FRAMES >= K * F * C）"
fi

frames_per_window=''
if [ -n "$CARD_THROTTLE_MS" ] && [ "$CARD_THROTTLE_MS" -gt 0 ]; then
    # 单流式帧率 = 限流窗口（relay RATE_WINDOW，上方从事实源提取）÷ 节流间隔。
    # 整除时精确（当前 10000ms ÷ 500ms = 20 帧 / 10s）；不整除向下取整（档位
    # 下限口径，至多差 1 帧 × 密钥数）。
    frames_per_window=$((RATE_WINDOW_MS / CARD_THROTTLE_MS))
fi

if [ -n "$tier_mults" ]; then
    key_mult=${tier_mults%% *}
    rate_mult=${tier_mults#* }
    rate_mult=${rate_mult%% *}
    concur_mult=${tier_mults##* }
    if [ -n "$MAX_KEYS_TOTAL" ] && [ "$key_mult" -ne "$MAX_KEYS_TOTAL" ]; then
        err "crates/relay/src/lib.rs:$tier_no 档位断言密钥乘数 $key_mult ≠ web 事实源 MAX_KEYS_TOTAL=$MAX_KEYS_TOTAL（crates/web/src/e2e.rs）：$tier_line"
    fi
    if [ -n "$frames_per_window" ] && [ "$rate_mult" -ne "$frames_per_window" ]; then
        err "crates/relay/src/lib.rs:$tier_no 档位断言帧率乘数 $rate_mult ≠ core 事实源换算 ${RATE_WINDOW_MS}ms ÷ CARD_THROTTLE=${CARD_THROTTLE_MS}ms = $frames_per_window（crates/core/src/card_session.rs）：$tier_line"
    fi
    if [ -n "$MAX_KEYS_TOTAL" ] && [ -n "$frames_per_window" ] && [ -n "$GATEWAY_TIER" ]; then
        tier_floor=$((MAX_KEYS_TOTAL * frames_per_window * concur_mult))
        if [ "$GATEWAY_TIER" -lt "$tier_floor" ]; then
            err "crates/relay/src/lib.rs 网关档 $GATEWAY_TIER < 密钥全表 $MAX_KEYS_TOTAL × 流式帧率 $frames_per_window/10s × 并发 $concur_mult = $tier_floor：档位须重估（推导见 GATEWAY_RATE_MAX_FRAMES doc）"
        fi
    fi
fi

# ---------------------------------------------------------------------------
# 汇总
# ---------------------------------------------------------------------------
if [ "$fail" -gt 0 ]; then
    printf 'docs 单一事实源检查失败：%d 处漂移（修正文档或事实源后重跑）\n' "$fail" >&2
    exit 1
fi
printf '✓ docs 单一事实源检查通过（schema v%s / CODE_REVIEW v%s / workspace %s / 网关档 %s ≥ %s×%s×%s）\n' \
    "$SCHEMA" "$MAX_REVIEW" "$VERSION" "$GATEWAY_TIER" "$MAX_KEYS_TOTAL" "$frames_per_window" "$concur_mult"
