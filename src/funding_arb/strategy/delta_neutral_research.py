"""Strictly read-only OKX Delta Neutral Strategy (`stgyType=1`) research & precheck."""

from contextlib import suppress
from decimal import Decimal
from typing import Any

from funding_arb.core.types import (
    DeltaNeutralCcyComparison,
    DeltaNeutralResearchReport,
    OkxAccountProfile,
    now_ms,
)


async def analyze_delta_neutral_strategy(
    market_gateway: Any,
    *,
    auth_gateway: Any | None = None,
) -> DeltaNeutralResearchReport:
    """
    Read-only investigation of OKX `stgyType=0` (general) vs `stgyType=1` (Delta Neutral) quotas,
    current account configuration, and `/api/v5/account/precheck-set-delta-neutral`.

    NEVER switches account mode or `stgyType` automatically.
    """
    ts = now_ms()
    pub_default = await market_gateway.get_public_interest_rate_loan_quota()
    pub_dn: dict[str, Any] = {}
    with suppress(Exception):
        pub_dn = await market_gateway.get_public_interest_rate_loan_quota(stgy_type="1")

    profile: OkxAccountProfile | None = None
    precheck_raw: dict[str, str] = {}
    precheck_eligible: bool | None = None
    precheck_reason = "未配置实盘交易凭据，仅展示公开档位借币限额对比"

    if auth_gateway is not None:
        with suppress(Exception):
            profile = await auth_gateway.get_account_config()
        precheck_fn = getattr(auth_gateway, "precheck_delta_neutral", None)
        if callable(precheck_fn):
            try:
                raw = await precheck_fn(stgy_type="1")
                precheck_raw = {str(k): str(v) for k, v in (raw or {}).items()}
                code_str = str((raw or {}).get("result") or (raw or {}).get("eligible") or "").lower()
                if code_str in {"true", "1", "pass", "ok"}:
                    precheck_eligible = True
                    precheck_reason = "precheck-set-delta-neutral 返回满足切换条件（当前仅只读检查，未做任何变更）"
                elif code_str in {"false", "0", "fail"}:
                    precheck_eligible = False
                    precheck_reason = str((raw or {}).get("reason") or (raw or {}).get("msg") or "precheck 未通过")
                elif raw:
                    precheck_eligible = None
                    precheck_reason = f"OKX precheck 返回: {precheck_raw}"
            except Exception as exc:
                precheck_eligible = False
                precheck_reason = f"precheck 查询失败: {exc}"

    current_stgy = profile.stgy_type if profile is not None else "unknown"
    current_acct_lv = profile.acct_lv if profile is not None else "unknown"
    current_vip = (profile.level if profile and profile.level else "VIP 1")

    # Compare stgyType=0 vs stgyType=1 across config[] rows and basic quotas
    merged_cfg = list(pub_default.get("config") or []) + list(pub_dn.get("config") or [])
    by_ccy_lv_stgy: dict[tuple[str, str, str], Decimal | None] = {}
    all_ccys: set[str] = set()
    for row in merged_cfg:
        ccy = str(row.get("ccy") or "").upper()
        lv = str(row.get("level") or "")
        st = str(row.get("stgyType") or "0")
        q = row.get("quota")
        if ccy:
            all_ccys.add(ccy)
            by_ccy_lv_stgy[(ccy, lv, st)] = q

    # Also inspect public basic map for common base currencies
    basic_map = pub_default.get("basic") or {}
    vip_tiers = {str(v.get("level") or ""): v for v in (pub_default.get("vip") or [])}
    reg_tiers = {str(v.get("level") or ""): v for v in (pub_default.get("regular") or [])}
    tier_info = vip_tiers.get(current_vip) or reg_tiers.get(current_vip)
    tier_coef = Decimal(str(tier_info.get("loanQuotaCoef") or "1")) if tier_info else Decimal("1")

    comparisons: list[DeltaNeutralCcyComparison] = []
    independent_ccys: set[str] = set()

    for ccy in sorted(all_ccys):
        # Match user's level if present, else show first VIP/non-empty stgyType=1 tier
        levels_for_ccy = sorted({lv for (c, lv, _) in by_ccy_lv_stgy if c == ccy})
        chosen_lv = current_vip if current_vip in levels_for_ccy else (levels_for_ccy[0] if levels_for_ccy else "")
        q0 = by_ccy_lv_stgy.get((ccy, chosen_lv, "0"))
        if q0 is None and ccy in basic_map and basic_map[ccy].get("quota") is not None:
            q0 = basic_map[ccy]["quota"] * tier_coef
        q1 = by_ccy_lv_stgy.get((ccy, chosen_lv, "1"))
        has_indep = q1 is not None and (q0 is None or q1 != q0)
        if has_indep:
            independent_ccys.add(ccy)
        delta = (q1 - q0) if (q1 is not None and q0 is not None) else None
        comparisons.append(
            DeltaNeutralCcyComparison(
                ccy=ccy,
                general_quota=q0,
                delta_neutral_quota=q1,
                vip_level=chosen_lv or current_vip,
                has_independent_quota=has_indep,
                delta_vs_general=delta,
            )
        )

    # Also list any config rows across levels where stgyType=1 gives independent quota
    for (ccy, lv, st), q in sorted(by_ccy_lv_stgy.items()):
        if st == "1" and q is not None:
            independent_ccys.add(ccy)
            if not any(c.ccy == ccy and c.vip_level == lv for c in comparisons):
                q0 = by_ccy_lv_stgy.get((ccy, lv, "0"))
                if q0 is None and ccy in basic_map and basic_map[ccy].get("quota") is not None:
                    q0 = basic_map[ccy]["quota"]
                comparisons.append(
                    DeltaNeutralCcyComparison(
                        ccy=ccy,
                        general_quota=q0,
                        delta_neutral_quota=q,
                        vip_level=lv,
                        has_independent_quota=(q0 is None or q != q0),
                        delta_vs_general=(q - q0) if q0 is not None else None,
                    )
                )

    pool_note = (
        "重要提示：Delta 中性策略 (stgyType=1) 对部分稳定币 (如 USDT/USDC) 提供独立的账户借币限额配置，"
        "但独立账户限额不等于独立的平台借币资金池；实际小币种反套能否借到币仍受全市场池子深度与实时可借量约束。"
        "本功能仅作只读研究与预检，绝不自动切换账户模式，如需验证请由用户在独立套利子账户手动开启。"
    )

    return DeltaNeutralResearchReport(
        current_stgy_type=current_stgy,
        current_acct_lv=current_acct_lv,
        current_vip_level=current_vip,
        precheck_eligible=precheck_eligible,
        precheck_raw=precheck_raw,
        precheck_reason=precheck_reason,
        independent_quota_ccys=tuple(sorted(independent_ccys)),
        comparisons=tuple(comparisons),
        pool_caveat_note=pool_note,
        checked_ts_ms=ts,
    )
