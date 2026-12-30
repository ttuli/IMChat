#!/bin/bash
#
# IM2 Docker 镜像构建与推送脚本（供 CI/CD 调用）
#
# 构建与推送策略:
#   1. 所有服务共用根目录 Dockerfile 的同一个 builder 阶段，由 `docker buildx bake --load`
#      一次性编译并加载到本地 Docker daemon（公共阶段自动去重，且不受远端推送超时影响）；
#   2. 受控并发（默认 3 个服务同时）推送 :${TAG} 到镜像仓库，避免 13 个服务同时抢占跨境带宽
#      导致个人版 ACR 限速/丢包；单个服务失败时仅重试该服务，不重推已成功服务；
#   3. 每个服务 :${TAG} 推送成功后，通过 `docker buildx imagetools create` 在服务端直接打
#      :latest 标签（零层上传，~1s 完成），失败时兜底回退到 `docker tag + push`。
#
# 用法:
#   构建并推送所有镜像:    TAG=xxx REGISTRY=xxx ./scripts/docker.sh build-push
#   构建并推送指定服务:    TAG=xxx REGISTRY=xxx ./scripts/docker.sh build-push user-api group-rpc
#
# 环境变量:
#   REGISTRY          镜像仓库前缀 (默认 registry.cn-shenzhen.aliyuncs.com/im2)
#   TAG               镜像标签 (默认 latest)
#   BUILD_CACHE       buildx 跨次构建缓存后端: none(默认) | gha | registry
#                     - none:     不使用跨次缓存 (本地构建)
#                     - gha:      GitHub Actions 缓存 (需在 CI 导出 ACTIONS_* 运行时令牌)
#                     - registry: 缓存推送到 ${REGISTRY}/buildcache (需 registry 允许自动创建仓库)
#   PUSH_CONCURRENCY  并发推送服务数 (默认 3)
#   PUSH_MAX_RETRIES  单服务推送失败重试次数 (默认 3)
#

set -euo pipefail

# ========== 路径 ==========

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BAKE_FILE="${PROJECT_ROOT}/docker-bake.hcl"

# ========== 颜色 ==========

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

log_info()   { echo -e "${GREEN}[INFO]${NC}  $*"; }
log_warn()   { echo -e "${YELLOW}[WARN]${NC}  $*"; }
log_error()  { echo -e "${RED}[ERROR]${NC} $*"; }
log_header() { echo -e "\n${BOLD}${CYAN}=== $* ===${NC}\n"; }

# ========== 配置 ==========

REGISTRY="${REGISTRY:-registry.cn-shenzhen.aliyuncs.com/im2}"
TAG="${TAG:-latest}"
BUILD_CACHE="${BUILD_CACHE:-none}"
PUSH_CONCURRENCY="${PUSH_CONCURRENCY:-3}"
PUSH_MAX_RETRIES="${PUSH_MAX_RETRIES:-3}"

if ! [[ "$PUSH_CONCURRENCY" =~ ^[1-9][0-9]*$ ]]; then
    log_error "无效 PUSH_CONCURRENCY: ${PUSH_CONCURRENCY} (必须为正整数)"
    exit 1
fi
if ! [[ "$PUSH_MAX_RETRIES" =~ ^[1-9][0-9]*$ ]]; then
    log_error "无效 PUSH_MAX_RETRIES: ${PUSH_MAX_RETRIES} (必须为正整数)"
    exit 1
fi

# docker-bake.hcl 通过环境变量读取 REGISTRY/TAG
export REGISTRY TAG

# 可构建的服务列表（与 docker-bake.hcl 中的 target 一一对应）
SERVICES=(
    idgen-rpc user-rpc auth-rpc group-rpc message-rpc llm-rpc
    user-api auth-api group-api message-api file-api llm-api
    websocket
)

# ========== 构建缓存 ==========

# 生成 buildx 缓存参数，结果写入全局数组 CACHE_ARGS
# 所有目标共享同一个 builder 与 runtime 基础层：仅由单个代表 target 写入共享缓存，
# 避免 bake 并行 target 同时写同一 scope 导致缓存索引与 blob 相互覆盖。
# 参数:
#   $1 cache_writer: 唯一负责写入共享缓存的 target 名
#   $2 skip_from:    传 "skip-from" 时跳过 cache-from，仅写 cache-to（远端缓存损坏/淘汰时自愈重试）
build_cache_args() {
    local cache_writer="$1"
    local skip_from="${2:-}"
    CACHE_ARGS=()
    case "$BUILD_CACHE" in
        none) ;;
        gha)
            local scope="${GHA_CACHE_SCOPE:-im2-shared-v2}"
            if [[ "$skip_from" != "skip-from" ]]; then
                CACHE_ARGS+=(--set "*.cache-from=type=gha,scope=${scope}")
            fi
            CACHE_ARGS+=(--set "${cache_writer}.cache-to=type=gha,mode=max,scope=${scope},ignore-error=true")
            ;;
        registry)
            # image-manifest/oci-mediatypes 提升对各类 registry(含 ACR) 的兼容性
            local ref="${REGISTRY}/buildcache:shared"
            if [[ "$skip_from" != "skip-from" ]]; then
                CACHE_ARGS+=(--set "*.cache-from=type=registry,ref=${ref}")
            fi
            CACHE_ARGS+=(--set "${cache_writer}.cache-to=type=registry,ref=${ref},mode=max,image-manifest=true,oci-mediatypes=true,ignore-error=true")
            ;;
        *)
            log_error "未知 BUILD_CACHE: ${BUILD_CACHE} (可选 none|gha|registry)"
            exit 1
            ;;
    esac
}

# ========== 单服务推送与打 latest ==========

tag_latest_for_service() {
    local svc="$1"
    local src="${REGISTRY}/${svc}:${TAG}"
    local dst="${REGISTRY}/${svc}:latest"

    if [[ "$TAG" == "latest" ]]; then
        return 0
    fi

    local attempt
    for (( attempt = 1; attempt <= PUSH_MAX_RETRIES; attempt++ )); do
        if docker buildx imagetools create -t "$dst" "$src"; then
            return 0
        fi
        if (( attempt < PUSH_MAX_RETRIES )); then
            local delay=$(( attempt * 3 ))
            log_warn "[${svc}] imagetools 更新 latest 失败 (第 ${attempt}/${PUSH_MAX_RETRIES} 次)，${delay}s 后重试..."
            sleep "$delay"
        fi
    done

    # 兜底：若目标 registry 对 imagetools manifest 复制存在兼容问题，回退到 docker tag + push（层已存在，跳过上传）
    log_warn "[${svc}] imagetools 多次失败，回退为 docker tag + push 更新 latest..."
    docker tag "$src" "$dst"
    for (( attempt = 1; attempt <= PUSH_MAX_RETRIES; attempt++ )); do
        if docker push "$dst"; then
            docker rmi "$dst" >/dev/null 2>&1 || true
            return 0
        fi
        if (( attempt < PUSH_MAX_RETRIES )); then
            local delay=$(( attempt * 5 ))
            log_warn "[${svc}] 推送 latest 失败 (第 ${attempt}/${PUSH_MAX_RETRIES} 次)，${delay}s 后重试..."
            sleep "$delay"
        fi
    done
    docker rmi "$dst" >/dev/null 2>&1 || true
    return 1
}

push_one_service() {
    local svc="$1"
    local image="${REGISTRY}/${svc}:${TAG}"
    local start_ts=$SECONDS
    local pushed=0
    local attempt

    for (( attempt = 1; attempt <= PUSH_MAX_RETRIES; attempt++ )); do
        log_info "[${svc}] 开始推送 ${image} (第 ${attempt}/${PUSH_MAX_RETRIES} 次)..."
        if docker push "$image"; then
            pushed=1
            break
        fi
        if (( attempt < PUSH_MAX_RETRIES )); then
            local delay=$(( attempt * 5 ))
            log_warn "[${svc}] 推送失败，${delay}s 后重试..."
            sleep "$delay"
        fi
    done

    if (( pushed == 0 )); then
        log_error "[${svc}] 推送 ${image} 连续失败 ${PUSH_MAX_RETRIES} 次"
        return 1
    fi

    if ! tag_latest_for_service "$svc"; then
        log_error "[${svc}] 更新 latest 标签失败"
        return 1
    fi

    docker rmi "$image" >/dev/null 2>&1 || true
    local elapsed=$(( SECONDS - start_ts ))
    log_info "${GREEN}✓${NC} [${svc}] 推送并同步 latest 完成 (${elapsed}s)"
    return 0
}

# ========== 构建并推送 ==========

do_build_push() {
    local requested=("$@")
    local targets=()
    local svc_list=()

    if [[ ${#requested[@]} -eq 0 || "${requested[0]}" == "all" ]]; then
        log_header "构建并推送所有 IM2 镜像 → ${REGISTRY} (TAG: ${TAG}, CACHE: ${BUILD_CACHE}, CONCURRENCY: ${PUSH_CONCURRENCY})"
        targets=("default")
        svc_list=("${SERVICES[@]}")
    else
        local svc known matched
        for svc in "${requested[@]}"; do
            matched=""
            for known in "${SERVICES[@]}"; do
                [[ "$svc" == "$known" ]] && matched=1 && break
            done
            if [[ -z "$matched" ]]; then
                log_error "未知服务: $svc (可选: ${SERVICES[*]})"
                exit 1
            fi
        done
        log_header "构建并推送 IM2 镜像 [${requested[*]}] → ${REGISTRY} (TAG: ${TAG}, CACHE: ${BUILD_CACHE}, CONCURRENCY: ${PUSH_CONCURRENCY})"
        targets=("${requested[@]}")
        svc_list=("${requested[@]}")
    fi

    local cache_writer="${svc_list[0]}"

    # ---- 阶段 1：一次性编译并加载到本地 Docker daemon（公共 builder 阶段只跑一次） ----
    log_header "阶段 1/2: 构建镜像并加载到本地 (targets: ${svc_list[*]})"
    local build_start=$SECONDS
    build_cache_args "$cache_writer"

    if ! docker buildx bake \
        -f "$BAKE_FILE" \
        --load \
        ${CACHE_ARGS[@]+"${CACHE_ARGS[@]}"} \
        "${targets[@]}"; then
        if [[ "$BUILD_CACHE" != "none" ]]; then
            log_warn "带远端缓存构建失败，跳过 cache-from 重新构建并刷新缓存 (${cache_writer})..."
            build_cache_args "$cache_writer" "skip-from"
            if ! docker buildx bake \
                -f "$BAKE_FILE" \
                --load \
                ${CACHE_ARGS[@]+"${CACHE_ARGS[@]}"} \
                "${targets[@]}"; then
                log_error "✗ 构建失败: ${svc_list[*]}"
                exit 1
            fi
        else
            log_error "✗ 构建失败: ${svc_list[*]}"
            exit 1
        fi
    fi
    log_info "${GREEN}✓${NC} 构建阶段完成 ($(( SECONDS - build_start ))s)"

    # ---- 阶段 2：小并发推送 :${TAG}（单服务独立重试）+ 服务端打 :latest ----
    log_header "阶段 2/2: 推送镜像 (共 ${#svc_list[@]} 个服务，并发上限 ${PUSH_CONCURRENCY})"
    local push_start=$SECONDS
    local status_dir
    status_dir="$(mktemp -d)"

    local active=0
    local svc
    for svc in "${svc_list[@]}"; do
        (
            if ! push_one_service "$svc"; then
                touch "${status_dir}/${svc}.fail"
            fi
        ) &
        active=$(( active + 1 ))
        if (( active >= PUSH_CONCURRENCY )); then
            wait -n || true
            active=$(( active - 1 ))
        fi
    done
    wait || true

    local failed_services=()
    for svc in "${svc_list[@]}"; do
        if [[ -f "${status_dir}/${svc}.fail" ]]; then
            failed_services+=("$svc")
        fi
    done
    rm -rf "$status_dir"

    if (( ${#failed_services[@]} > 0 )); then
        log_error "✗ 以下服务推送失败: ${failed_services[*]}"
        exit 1
    fi

    log_info "${GREEN}✓${NC} 全部镜像推送完成 ($(( SECONDS - push_start ))s, TAG=${TAG} + latest): ${BOLD}${svc_list[*]}${NC}"

    log_header "清理悬挂镜像"
    docker image prune -f --filter "dangling=true" || true
    log_info "全部完成！TAG=${BOLD}${TAG}${NC}"
}

# ========== 参数解析 ==========

ACTION="${1:-}"
shift || true

case "$ACTION" in
    build-push) do_build_push "$@" ;;
    *)
        log_error "用法: $0 build-push [服务名... | all]"
        exit 1
        ;;
esac
